//! Swap pricing and quotes for the public `/v2/pair-price` and `/v2/swap-eta`
//! endpoints, and the frozen `/v1/swap-eta` checks. All pure/self-contained
//! and unit-tested here:
//!  * [`SettlementStats`] — an **in-memory, ephemeral** rolling window of recent
//!    settlement durations per directed pair (no DB storage). The executor owns
//!    one, records into it on each successful settlement, and publishes it over a
//!    `watch` channel; the price-API thread reads it to compute a 24h median,
//!    and whether the executor is taking batches (`executor_accepting`).
//!  * [`walk_levels`] — the matcher's walk (ADR 0007) on the mirrored
//!    levels, with a probe order added; [`remembered_price`] — the price it
//!    would find with a pair's remembered makers' order back.
//!  * [`fill_price`] — the price an ask is built from: the expected price
//!    less the fee.
//!  * [`judge`] — the [`Verdict`] on the order a wallet is about to sign:
//!    where its price sits against the expected batch price, and how much of
//!    it the live book can fill.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use miden_protocol::asset::{AssetAmount, FungibleAsset};
use miden_protocol::note::NoteId;
use miden_protocol::Word;
use ruint::aliases::U256;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Serialize;

use crate::book_feed::{BookLevel, QueuedOrder};
use crate::clearing::bounded::{self, compare, Band, Leg, Legs, Walked};
use crate::clearing::RateKey;
use crate::clearing::{
    checked_mul, eligible_units, full_fill_fee, mul_div_floor, BatchPrice, ClearingConfig,
    ClearingError, ClearingOutcome, MatchOrder, OrderSide, PairBatch, PairMatcher, PPM_DENOMINATOR,
};
use crate::price::{OrderMarket, PricePrecision};
use crate::types::{TokenId, UnixSecs};

/// Retention window for settlement samples (24h).
pub const WINDOW_SECS: u64 = 24 * 60 * 60;
/// Hard per-pair cap on retained samples — a memory bound for a hot pair.
///
/// NOTE: this makes `median24h_seconds` **approximate** for any pair that sees
/// more than `MAX_SAMPLES_PER_PAIR` settlements inside the 24h window: once the
/// cap is hit, the oldest-but-still-fresh sample is dropped, so the reported
/// median is the median of the most recent `MAX_SAMPLES_PER_PAIR`, not of the
/// full window. Accepted trade-off: bounds memory for hot pairs.
const MAX_SAMPLES_PER_PAIR: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sample {
    pub(crate) at_unix: UnixSecs,
    pub(crate) duration_secs: u64,
}

/// In-memory rolling window of recent settlement durations, keyed by directed
/// `(offered, requested)` pair. Ephemeral — empty after restart, rebuilds as
/// settlements happen. `Clone` so the executor can publish an `Arc<Self>` snapshot.
#[derive(Clone, Debug, Default)]
pub struct SettlementStats {
    by_pair: HashMap<(TokenId, TokenId), VecDeque<Sample>>,
    /// Whether the executor takes batches: `false` before it starts and while
    /// it is in verification mode (no fee headroom, node or database down).
    pub executor_accepting: bool,
}

impl SettlementStats {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that a `pair` order settled in `duration_secs`, observed at
    /// `now_unix`. Prunes samples older than [`WINDOW_SECS`] and caps per-pair
    /// length at [`MAX_SAMPLES_PER_PAIR`].
    pub fn record(&mut self, pair: (TokenId, TokenId), now_unix: UnixSecs, duration_secs: u64) {
        let q = self.by_pair.entry(pair).or_default();
        q.push_back(Sample {
            at_unix: now_unix,
            duration_secs,
        });

        let cutoff = now_unix.saturating_sub(WINDOW_SECS);
        while q.front().map_or(false, |s| s.at_unix < cutoff) {
            q.pop_front();
        }
        while q.len() > MAX_SAMPLES_PER_PAIR {
            q.pop_front();
        }
    }

    /// Every pair's retained samples, oldest first.
    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&(TokenId, TokenId), &VecDeque<Sample>)> {
        self.by_pair.iter()
    }

    /// `pair`'s retained samples, oldest first.
    pub(crate) fn samples(&self, pair: &(TokenId, TokenId)) -> Option<&VecDeque<Sample>> {
        self.by_pair.get(pair)
    }

    /// Replace `pair`'s samples (the quote host's copy), keeping at most
    /// [`MAX_SAMPLES_PER_PAIR`], the newest.
    pub(crate) fn set_samples(&mut self, pair: (TokenId, TokenId), mut samples: VecDeque<Sample>) {
        while samples.len() > MAX_SAMPLES_PER_PAIR {
            samples.pop_front();
        }
        self.by_pair.insert(pair, samples);
    }

    /// Median settlement seconds for `pair` over the last window as of
    /// `now_unix`. `None` if there are no fresh samples for the pair.
    pub fn median_secs(&self, pair: (TokenId, TokenId), now_unix: UnixSecs) -> Option<u64> {
        let q = self.by_pair.get(&pair)?;
        let cutoff = now_unix.saturating_sub(WINDOW_SECS);
        let mut durs: Vec<u64> = q
            .iter()
            .filter(|s| s.at_unix >= cutoff)
            .map(|s| s.duration_secs)
            .collect();
        median_of(&mut durs)
    }
}

/// Median of `v` (sorts it in place). `None` if empty. Even-length → mean of the
/// two middle values (floored).
pub fn median_of(v: &mut [u64]) -> Option<u64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        // u128 to avoid overflow on the sum of two large durations.
        ((v[n / 2 - 1] as u128 + v[n / 2] as u128) / 2) as u64
    })
}

/// Where an order's price sits against the price the matcher clears at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PriceBand {
    /// Clears at the current price.
    AtMarket,
    /// Clears once the price moves at most the tolerance the order's way.
    Tolerated,
    /// Further from the market than the tolerance.
    OffMarket,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FillStatus {
    Full,
    Partial,
    None,
}

/// Why a quote says [`FillStatus::None`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum NoFillReason {
    /// The order is [`PriceBand::OffMarket`].
    Price,
    /// Priced well enough, but the book holds nothing for it.
    Liquidity,
    /// The pair has no clearing market.
    NoMarket,
    /// The pair's market has no fresh price right now.
    NoPrice,
}

/// The settings every verdict is reached with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct VerdictTerms {
    /// The clearing fee, exactly as the matcher charges it.
    pub fee_ppm: u32,
    /// How far (bps) the price may still have to move in the order's favour.
    pub tolerance_bps: u64,
}

/// The order the wallet is about to sign.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ProposedOrder {
    pub offered: u64,
    pub requested: u64,
    /// The note's smallest partial fill, in requested units; 0 means none,
    /// as in PSWAP.
    pub min_fill_step: u64,
}

/// What the matcher would do with a [`ProposedOrder`] now. Amounts are base
/// units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Verdict {
    pub band: PriceBand,
    pub status: FillStatus,
    /// How much of the order the book fills: all of it, part of it, or zero.
    pub fillable_offered: u64,
    pub fillable_requested: u64,
    /// The most of the offered token an order at this rate fills now, after
    /// the same-side orders ahead of it; not capped by the order's size.
    /// `None` off market.
    pub max_offered: Option<u64>,
    /// What a full fill pays at the current price, as the matcher settles it.
    pub expected_requested: u64,
    /// The fee on that full fill, in the requested token.
    pub fee: u64,
}

impl Verdict {
    /// Why nothing fills, when nothing does.
    pub(crate) fn reason(&self) -> Option<NoFillReason> {
        match (self.status, self.band) {
            (FillStatus::None, PriceBand::OffMarket) => Some(NoFillReason::Price),
            (FillStatus::None, _) => Some(NoFillReason::Liquidity),
            _ => None,
        }
    }
}

/// What the matcher would do now with `order` on `side` of its clearing
/// pair, at `price` (the expected batch price, [`expected_price`]: the mid on
/// a pair without a band). `tokens` are the order's (offered, requested)
/// tokens; `same_side` and `opposite` are the pair's live orders on the
/// order's side and the other, in the matcher's queue order.
///
/// The price band comes from the matcher's eligibility rule
/// ([`eligible_units`]); a tolerated order is judged at its trigger price,
/// the first price it would clear at. The fill is the matcher's own: the
/// pair's batch is built as a tick builds it (each side's eligible orders,
/// best first, up to the window), the order joining its rate last, and
/// cleared by [`PairMatcher::clear`]. So every order's minimum fill counts,
/// the order's own included, and the answer is what one tick would do with
/// this book. `max_offered` comes from a second clearing, with the order
/// made as large as an amount can be and no minimum. Not modelled: external
/// liquidity routing.
pub(crate) fn judge(
    side: OrderSide,
    price: BatchPrice,
    terms: VerdictTerms,
    order: ProposedOrder,
    tokens: (TokenId, TokenId),
    same_side: &[QueuedOrder],
    opposite: &[QueuedOrder],
) -> Result<Verdict, ClearingError> {
    let ProposedOrder {
        offered, requested, ..
    } = order;
    let fee_ppm = terms.fee_ppm;
    let requested_amount = AssetAmount::new(requested)?;

    // A full fill at the current price, as `MatchOrder::execution` settles it.
    let worth_now = value(side, price, offered)?;
    let fee = full_fill_fee(worth_now, requested_amount, fee_ppm)?;
    let expected_requested = to_u64((worth_now - fee).max(U256::from(requested)))?;
    let unfilled = |band| Verdict {
        band,
        status: FillStatus::None,
        fillable_offered: 0,
        fillable_requested: 0,
        max_offered: None,
        expected_requested,
        fee: u64::try_from(fee).unwrap_or(u64::MAX),
    };

    // The price the order is judged at.
    let eligible_at = |at| eligible_units(side, at, fee_ppm, offered, requested);
    let (band, clear_at) = if eligible_at(price)?.is_some() {
        (PriceBand::AtMarket, price)
    } else if eligible_at(tolerance_edge(side, price, terms.tolerance_bps)?)?.is_some() {
        (
            PriceBand::Tolerated,
            trigger_price(side, fee_ppm, offered, requested)?,
        )
    } else {
        return Ok(unfilled(PriceBand::OffMarket));
    };

    let pair = QuotePair {
        side,
        price: clear_at,
        config: ClearingConfig {
            protocol_fee_ppm: fee_ppm,
            ..ClearingConfig::default()
        },
        tokens,
        same_side,
        opposite,
    };
    let (status, fillable_offered, fillable_requested) = match pair.fill(order)? {
        Some(fill) if fill.paid >= requested => (FillStatus::Full, offered, requested),
        Some(fill) if fill.released > 0 => (FillStatus::Partial, fill.released, fill.paid),
        _ => (FillStatus::None, 0, 0),
    };
    // As large an order at the same rate as an amount allows, with no
    // minimum: how much of the offered token the book takes at this rate.
    let scale = AssetAmount::MAX.as_u64() / offered.max(requested).max(1);
    let largest = ProposedOrder {
        offered: offered * scale,
        requested: requested * scale,
        min_fill_step: 0,
    };
    let max_offered = pair.fill(largest)?.map_or(0, |fill| fill.released);
    Ok(Verdict {
        status,
        fillable_offered,
        fillable_requested,
        max_offered: Some(max_offered),
        ..unfilled(band)
    })
}

/// One order's fill in a clearing: what it is paid (requested units) and
/// what its note gives out (offered units).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QuoteFill {
    paid: u64,
    released: u64,
}

/// A pair's live orders, cleared at `price` the way one tick clears them.
struct QuotePair<'a> {
    side: OrderSide,
    price: BatchPrice,
    config: ClearingConfig,
    /// The (offered, requested) tokens of an order on `side`.
    tokens: (TokenId, TokenId),
    same_side: &'a [QueuedOrder],
    opposite: &'a [QueuedOrder],
}

impl QuotePair<'_> {
    /// What one tick fills of `order` with the pair's orders, `order` added
    /// last at its rate on `side`; `None` when it is not filled.
    fn fill(&self, order: ProposedOrder) -> Result<Option<QuoteFill>, ClearingError> {
        let ours = QueuedOrder {
            offered: order.offered,
            requested: order.requested,
            min_fill_step: order.min_fill_step,
        };
        let rate = RateKey::new(order.requested, order.offered);
        let at = self
            .same_side
            .partition_point(|queued| RateKey::new(queued.requested, queued.offered) <= rate);
        let ours_id = quote_order_id(0, 0);
        let same_side = self.same_side[..at]
            .iter()
            .enumerate()
            .map(|(i, queued)| (quote_order_id(1, i), *queued))
            .chain(std::iter::once((ours_id, ours)))
            .chain(
                self.same_side[at..]
                    .iter()
                    .enumerate()
                    .map(|(i, queued)| (quote_order_id(1, at + i), *queued)),
            );
        let opposite = self
            .opposite
            .iter()
            .enumerate()
            .map(|(i, queued)| (quote_order_id(2, i), *queued));
        let (offered_token, requested_token) = self.tokens;
        let same_side = self.admit(same_side, self.side, (offered_token, requested_token))?;
        let opposite = self.admit(
            opposite,
            self.side.opposite(),
            (requested_token, offered_token),
        )?;
        let (sells, buys) = match self.side {
            OrderSide::SellBase => (same_side, opposite),
            OrderSide::BuyBase => (opposite, same_side),
        };
        let batch = PairBatch::new(self.price, sells, buys);
        let ClearingOutcome::Accepted(plan) = PairMatcher::new(&batch, &self.config).clear()?
        else {
            return Ok(None);
        };
        Ok(plan
            .candidate
            .executions
            .iter()
            .find(|execution| execution.order_id == ours_id)
            .map(|execution| QuoteFill {
                paid: execution.payment.amount().as_u64(),
                released: execution.release.amount().as_u64(),
            }))
    }

    /// One side's batch orders, as the matcher admits them: eligible at the
    /// price, best first, up to the window; eligibility is monotone in queue
    /// order, so the first order that is not eligible ends the side.
    fn admit(
        &self,
        queue: impl Iterator<Item = (NoteId, QueuedOrder)>,
        side: OrderSide,
        (offered_token, requested_token): (TokenId, TokenId),
    ) -> Result<Vec<MatchOrder<'static>>, ClearingError> {
        let mut admitted = Vec::new();
        for (id, queued) in queue {
            if admitted.len() == self.config.max_orders_per_side {
                break;
            }
            let Some(order) = MatchOrder::for_quote(
                id,
                FungibleAsset::new(offered_token, queued.offered)?,
                FungibleAsset::new(requested_token, queued.requested)?,
                AssetAmount::new(queued.min_fill_step)?,
                side,
                self.price,
                self.config.protocol_fee_ppm,
            )?
            else {
                break;
            };
            admitted.push(order);
        }
        Ok(admitted)
    }
}

/// An ID that tells a quote's orders apart in its clearing: `group` 0 is the
/// order quoted, 1 its side's orders, 2 the other side's.
fn quote_order_id(group: u32, index: usize) -> NoteId {
    let index = u64::try_from(index).unwrap_or(u64::MAX);
    NoteId::from_raw(Word::from([group, 0, (index >> 32) as u32, index as u32]))
}

/// What the price API adds to the mirrored book before walking it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Probe {
    /// `/v2/pair-price`: one order of the pair's reference size on the
    /// asked side, its limit at the band's edge, last in its queue.
    Reference,
    /// `/v2/swap-eta`: the order the wallet is about to sign.
    Order(ProposedOrder),
}

/// The batch price the matcher's walk finds now (ADR 0007) on the mirrored
/// levels with `probe` added, or the mid when the pair has no band or nothing
/// crosses. `sells` and `buys` are the pair's two sides, best first.
///
/// Levels carry no maker identity, and the matcher's walk does not look at
/// makers either. A level counts as one order toward the per-side cap
/// (issue #64).
#[cfg(test)]
pub(crate) fn expected_price(
    market: &OrderMarket,
    fee_ppm: u32,
    sells: &[BookLevel],
    buys: &[BookLevel],
    probe: Probe,
) -> Result<BatchPrice, ClearingError> {
    Ok(walk_levels(market, fee_ppm, sells, buys, probe)?
        .map_or(market.price, |walked| walked.price))
}

/// [`expected_price`]'s walk without its mid fallback: `None` when the pair
/// has no band or nothing crosses inside it.
pub(crate) fn walk_levels(
    market: &OrderMarket,
    fee_ppm: u32,
    sells: &[BookLevel],
    buys: &[BookLevel],
    probe: Probe,
) -> Result<Option<Walked<()>>, ClearingError> {
    if market.rules.band_bps == 0 {
        return Ok(None);
    }
    let band = Band::new(market.price, market.rules.band_bps)?;
    let extra = match probe {
        Probe::Reference => reference_leg(market, &band)?,
        Probe::Order(order) => {
            let (offered, requested) = (order.offered, order.requested);
            Some(match market.side {
                OrderSide::SellBase => {
                    Leg::sell((), offered, requested, offered, fee_ppm, band.mid)?
                }
                OrderSide::BuyBase => Leg::buy((), offered, requested, offered, fee_ppm, band.mid)?,
            })
        }
    };
    let mut legs = LevelLegs {
        sells: sells.iter(),
        buys: buys.iter(),
        fee_ppm,
        mid: band.mid,
        extra: extra.map(|leg| (market.side, leg)),
        peeked: [None, None],
    };
    // The matcher runs with the default cap; it is not configurable.
    let cap = ClearingConfig::default().max_orders_per_side;
    bounded::walk(&band, cap, &mut legs)
}

/// How long a remembered price is used after the book stops crossing
/// inside the band: longer than a settlement or a maker's re-quote, short
/// enough that a maker who stopped quoting is not shown for long.
pub(crate) const REMEMBER_FOR: Duration = Duration::from_secs(10);

/// The makers' price a pair's reference walk (`/v2/pair-price`) last found
/// in the book, for one direction. While the book has nothing crossing
/// inside the band, quotes price from it instead of the mid, for at most
/// [`REMEMBER_FOR`] after the book went empty.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Remembered {
    /// The limit of the makers' order the walk last paired with the
    /// reference order: an ask for a buyer, a bid for a seller.
    pub(crate) limit: BatchPrice,
    /// When a book change first left nothing crossing; `None` while the
    /// last walk still found the makers.
    pub(crate) empty_since: Option<tokio::time::Instant>,
}

impl Remembered {
    /// From a reference walk that found the makers.
    pub(crate) fn found(side: OrderSide, walked: &Walked<()>) -> Self {
        Self {
            limit: match side {
                OrderSide::BuyBase => walked.sell_limit,
                OrderSide::SellBase => walked.buy_limit,
            },
            empty_since: None,
        }
    }

    /// Still usable at `now`.
    pub(crate) fn alive(&self, now: tokio::time::Instant) -> bool {
        self.empty_since
            .is_none_or(|since| now.saturating_duration_since(since) <= REMEMBER_FOR)
    }
}

/// Remembered prices by directed `(offered, requested)` pair.
pub type RememberedPrices = HashMap<(TokenId, TokenId), Remembered>;

/// The price the clearing would find now if the remembered makers' order
/// were back, with the reference order on the asked side: the walk's rule
/// for one crossing pair (ADR 0007). `None` when the pair has no band or
/// the remembered limit is outside the current band (then: the mid).
pub(crate) fn remembered_price(
    market: &OrderMarket,
    remembered: &Remembered,
) -> Result<Option<BatchPrice>, ClearingError> {
    if market.rules.band_bps == 0 {
        return Ok(None);
    }
    let band = Band::new(market.price, market.rules.band_bps)?;
    let limit = remembered.limit;
    Ok(match market.side {
        // The makers' ask against a buy at the band's top.
        OrderSide::BuyBase => {
            if compare(limit, band.high)? == Ordering::Greater {
                None
            } else if compare(band.mid, limit)? == Ordering::Less {
                Some(limit)
            } else {
                Some(band.mid)
            }
        }
        // The makers' bid against a sell at the band's bottom.
        OrderSide::SellBase => {
            if compare(limit, band.low)? == Ordering::Less {
                None
            } else if compare(band.mid, limit)? == Ordering::Greater {
                Some(limit)
            } else {
                Some(band.mid)
            }
        }
    })
}

/// The pretend order of `/v2/pair-price`: the pair's reference amount of
/// quote, on the asked side, with its limit at the band's edge so that its
/// own limit never sets the price. `None` without a reference amount.
fn reference_leg(market: &OrderMarket, band: &Band) -> Result<Option<Leg<()>>, ClearingError> {
    let Some(amount) = market.rules.reference_amount else {
        return Ok(None);
    };
    let quote_decimals = match market.side {
        OrderSide::SellBase => market.requested_decimals,
        OrderSide::BuyBase => market.offered_decimals,
    };
    let units = 10u64
        .checked_pow(u32::from(quote_decimals))
        .and_then(|scale| Decimal::from(scale).checked_mul(amount))
        .and_then(|units| units.floor().to_u64())
        .ok_or(ClearingError::ArithmeticOverflow)?;
    if units == 0 {
        return Ok(None);
    }
    Ok(Some(Leg {
        tag: (),
        limit: match market.side {
            OrderSide::SellBase => band.low,
            OrderSide::BuyBase => band.high,
        },
        // A value of `units` quote, in the walk's units on either side.
        remaining: checked_mul(units, band.mid.base_units)?,
    }))
}

/// The mirrored levels as the walk's legs, with one extra leg joining its
/// side last among the levels at its limit.
struct LevelLegs<'a> {
    sells: std::slice::Iter<'a, BookLevel>,
    buys: std::slice::Iter<'a, BookLevel>,
    fee_ppm: u32,
    mid: BatchPrice,
    extra: Option<(OrderSide, Leg<()>)>,
    /// The next level of each side, sells first, once read.
    peeked: [Option<Leg<()>>; 2],
}

impl Legs<()> for LevelLegs<'_> {
    fn next(&mut self, side: OrderSide) -> Result<Option<Leg<()>>, ClearingError> {
        let at = usize::from(side == OrderSide::BuyBase);
        if self.peeked[at].is_none() {
            let level = match side {
                OrderSide::SellBase => self.sells.next(),
                OrderSide::BuyBase => self.buys.next(),
            };
            self.peeked[at] = match level {
                Some(level) => {
                    let (offered, requested) = (level.rate.offered, level.rate.requested);
                    let (fee, mid) = (self.fee_ppm, self.mid);
                    Some(match side {
                        OrderSide::SellBase => {
                            Leg::sell((), offered, requested, level.volume, fee, mid)?
                        }
                        OrderSide::BuyBase => {
                            Leg::buy((), offered, requested, level.volume, fee, mid)?
                        }
                    })
                }
                None => None,
            };
        }
        if let Some((extra_side, extra)) = self.extra.filter(|(extra_side, _)| *extra_side == side)
        {
            // Strictly better than the next level: equal limits go first.
            let first = match self.peeked[at] {
                None => true,
                Some(level) => {
                    let order = compare(extra.limit, level.limit)?;
                    match extra_side {
                        OrderSide::SellBase => order == Ordering::Less,
                        OrderSide::BuyBase => order == Ordering::Greater,
                    }
                }
            };
            if first {
                self.extra = None;
                return Ok(Some(extra));
            }
        }
        Ok(self.peeked[at].take())
    }
}

/// `price`, in quote units per base unit of the pair, as whole requested
/// tokens per whole offered token on `market`'s side, rounded toward zero at
/// 18 places, or at fewer when a large price leaves a `Decimal` no room for
/// 18. The mid itself comes back exactly as `market.market`.
pub(crate) fn whole_price(market: &OrderMarket, price: BatchPrice) -> Option<Decimal> {
    if price == market.price {
        return Some(market.market);
    }
    let (requested, offered) = match market.side {
        OrderSide::SellBase => (price.quote_units, price.base_units),
        OrderSide::BuyBase => (price.base_units, price.quote_units),
    };
    let ten = |power: u8| U256::from(10u8).checked_pow(U256::from(power));
    let numerator = requested.checked_mul(ten(market.offered_decimals)?)?;
    let denominator = offered.checked_mul(ten(market.requested_decimals)?)?;
    (0..=18u8).rev().find_map(|places| {
        let mantissa = i128::try_from(numerator.checked_mul(ten(places)?)? / denominator).ok()?;
        Some(
            Decimal::try_from_i128_with_scale(mantissa, u32::from(places))
                .ok()?
                .normalize(),
        )
    })
}

/// The price an ask is built from, per whole offered token, in whole
/// requested tokens: `expected` (the expected batch price) after the fee as
/// the order's side pays it (selling the base: × (1 − fee); buying it:
/// ÷ (1 + fee)), rounded toward zero at 18 places so an ask built from it
/// never overshoots. A full fill pays the batch price less the fee.
pub(crate) fn fill_price(side: OrderSide, expected: Decimal, fee_ppm: u32) -> Option<Decimal> {
    let ppm = Decimal::from(PPM_DENOMINATOR);
    let fee = Decimal::from(fee_ppm);
    let fill = match side {
        OrderSide::SellBase => expected.checked_mul((ppm - fee).checked_div(ppm)?),
        OrderSide::BuyBase => expected.checked_mul(ppm.checked_div(ppm + fee)?),
    }?;
    Some(
        fill.round_dp_with_strategy(18, RoundingStrategy::ToZero)
            .normalize(),
    )
}

/// `price` moved `tolerance_bps` in the order's favour: the order's own rate
/// (requested per offered) grows by that much.
fn tolerance_edge(
    side: OrderSide,
    price: BatchPrice,
    tolerance_bps: u64,
) -> Result<BatchPrice, ClearingError> {
    const BPS: u64 = 10_000;
    let (quote_factor, base_factor) = match side {
        OrderSide::SellBase => (BPS + tolerance_bps, BPS),
        OrderSide::BuyBase => (BPS, BPS + tolerance_bps),
    };
    BatchPrice::new(
        checked_mul(price.quote_units, quote_factor)?,
        checked_mul(price.base_units, base_factor)?,
    )
}

/// The price at which an order just becomes eligible after the fee:
/// [`eligible_units`]'s boundary solved for the price.
fn trigger_price(
    side: OrderSide,
    fee_ppm: u32,
    offered: u64,
    requested: u64,
) -> Result<BatchPrice, ClearingError> {
    match side {
        // requested × 10^6 = offered × price × (10^6 − fee)
        OrderSide::SellBase => BatchPrice::new(
            checked_mul(requested, PPM_DENOMINATOR)?,
            checked_mul(offered, PPM_DENOMINATOR - fee_ppm)?,
        ),
        // offered × 10^6 = requested × price × (10^6 + fee)
        OrderSide::BuyBase => BatchPrice::new(
            checked_mul(offered, PPM_DENOMINATOR)?,
            checked_mul(requested, PPM_DENOMINATOR + fee_ppm)?,
        ),
    }
}

/// What `offered` is worth at `price`, in requested units, rounded down.
fn value(side: OrderSide, price: BatchPrice, offered: u64) -> Result<U256, ClearingError> {
    match side {
        OrderSide::SellBase => mul_div_floor(offered, price.quote_units, price.base_units),
        OrderSide::BuyBase => mul_div_floor(offered, price.base_units, price.quote_units),
    }
}

fn to_u64(value: U256) -> Result<u64, ClearingError> {
    u64::try_from(value).map_err(|_| ClearingError::ArithmeticOverflow)
}

// ── v1 (frozen) ──────────────────────────────────────────────────────────────
// `/v1/swap-eta` keeps its original answers for wallets built against it;
// new wallets use `/v2` and [`judge`].

/// Can an order offering `offered_a` of token A and requesting `requested_b` of
/// token B fill against `best` — the top level of the **opposite** pair (B→A)?
///
/// Crossing is strict (`>`), the rule of the matching engine this route was
/// built against; additionally the top level must hold enough volume
/// (`best.volume >= requested_b`).
pub(crate) fn eval_can_fill(offered_a: u64, requested_b: u64, best: Option<BookLevel>) -> bool {
    let Some(best) = best else {
        return false;
    };
    // Cross iff  offered_a * best.offered  >  requested_b * best.requested.
    let cross = (offered_a as u128) * (best.rate.offered as u128)
        > (requested_b as u128) * (best.rate.requested as u128);
    cross && best.volume >= requested_b
}

/// Is the order priced worse than the market (off-market)?
///
/// `market` is the pair's Binance midpoint in whole B per whole A. Returns
/// `(off_market, market_price)`. `off_market = Some(true)` when the order asks
/// for more B than its A is worth at `market`, by more than `tol_bps`.
/// `off_market` is `None` without a market price or either token's decimals;
/// `market_price` (B per A, exact up to 18 decimal places, like the price
/// API's `full` precision) is present whenever `market` is.
pub(crate) fn eval_off_market(
    offered_a: u64,
    d_a: Option<u8>,
    requested_b: u64,
    d_b: Option<u8>,
    market: Option<Decimal>,
    tol_bps: u64,
) -> (Option<bool>, Option<String>) {
    let Some(market) = market else {
        return (None, None);
    };
    let market_price = Some(PricePrecision::Full.format(market));
    let (Some(d_a), Some(d_b)) = (d_a, d_b) else {
        return (None, market_price);
    };
    // On overflow → unknown (conservative).
    let off = BatchPrice::from_whole_price(market, d_a, d_b)
        .and_then(|price| price.exceeds(offered_a, requested_b, tol_bps))
        .ok();
    (off, market_price)
}

#[cfg(test)]
mod tests {
    use super::*;
    use miden_protocol::account::AccountId;
    use miden_protocol::testing::account_id::{
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
    };

    fn tok_a() -> TokenId {
        AccountId::try_from(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET).unwrap()
    }
    fn tok_b() -> TokenId {
        AccountId::try_from(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1).unwrap()
    }
    fn level(requested: u64, offered: u64, volume: u64) -> BookLevel {
        BookLevel {
            rate: RateKey::new(requested, offered),
            volume,
        }
    }

    /// `levels` as orders: each level one order offering its volume at the
    /// level's rate (requested rounded up), with no minimum fill.
    fn queue(levels: &[BookLevel]) -> Vec<QueuedOrder> {
        levels
            .iter()
            .map(|level| QueuedOrder {
                offered: level.volume,
                requested: u64::try_from(
                    (u128::from(level.volume) * u128::from(level.rate.requested))
                        .div_ceil(u128::from(level.rate.offered)),
                )
                .unwrap(),
                min_fill_step: 0,
            })
            .collect()
    }

    /// [`judge`] on the A/B pair (base A), with `same` and `opposite` as
    /// one order per level.
    fn judge_levels(
        side: OrderSide,
        price: BatchPrice,
        terms: VerdictTerms,
        order: ProposedOrder,
        same: &[BookLevel],
        opposite: &[BookLevel],
    ) -> Result<Verdict, ClearingError> {
        let tokens = match side {
            OrderSide::SellBase => (tok_a(), tok_b()),
            OrderSide::BuyBase => (tok_b(), tok_a()),
        };
        judge(
            side,
            price,
            terms,
            order,
            tokens,
            &queue(same),
            &queue(opposite),
        )
    }

    /// The A/B pair at 2 B per A, with a 30 bps band and `reference` B as
    /// the pretend order's size (0-decimal tokens).
    fn banded(side: OrderSide, reference: u64) -> OrderMarket {
        OrderMarket {
            side,
            price: BatchPrice::from_ratio(2, 1).unwrap(),
            market: match side {
                OrderSide::SellBase => Decimal::from(2),
                OrderSide::BuyBase => Decimal::new(5, 1),
            },
            received_at: std::time::Instant::now(),
            offered_decimals: 0,
            requested_decimals: 0,
            rules: crate::price::PairRules {
                band_bps: 30,
                quote_ttl: None,
                reference_amount: Some(Decimal::from(reference)),
            },
        }
    }

    // ── remembered price ─────────────────────────────────────────────────
    /// The remembered rule gives what the walk itself gives with that one
    /// makers' order back, at the mid it was found at and at moved mids:
    /// inside the band, below or above the mid, and outside the band.
    #[test]
    fn the_remembered_price_is_the_walks_price_with_the_order_back() {
        let at = |side, quote: u64| {
            let mut market = banded(side, 10);
            market.price = BatchPrice::from_ratio(quote, 1_000).unwrap();
            market
        };
        // Asks (for buyers) and bids (for sellers) around the 2 B per A mid.
        let asks = [1_990, 1_999, 2_001, 2_005, 2_009, 2_020].map(|b| level(b, 1_000, 1_000));
        let bids = [1_980, 1_991, 1_995, 1_999, 2_001, 2_010].map(|b| level(1_000, b, 2_000));
        let mids = [1_990, 1_996, 2_000, 2_004, 2_012];
        let (mut checked, mut recalled) = (0, 0);
        for (side, levels) in [(OrderSide::BuyBase, &asks), (OrderSide::SellBase, &bids)] {
            for maker in levels {
                let (sells, buys): (&[_], &[_]) = match side {
                    OrderSide::BuyBase => (std::slice::from_ref(maker), &[]),
                    OrderSide::SellBase => (&[], std::slice::from_ref(maker)),
                };
                let found =
                    walk_levels(&at(side, 2_000), 0, sells, buys, Probe::Reference).unwrap();
                let Some(walked) = found else {
                    continue;
                };
                let memory = Remembered::found(side, &walked);
                for mid in mids {
                    let market = at(side, mid);
                    let walk = walk_levels(&market, 0, sells, buys, Probe::Reference)
                        .unwrap()
                        .map(|walked| walked.price);
                    checked += 1;
                    recalled += usize::from(walk.is_some_and(|price| price != market.price));
                    assert_eq!(
                        remembered_price(&market, &memory).unwrap(),
                        walk,
                        "{side:?} maker {:?} mid {mid}",
                        maker.rate
                    );
                }
            }
        }
        // Not vacuous: makers inside the band, some setting the price.
        assert!(
            checked >= 30 && recalled >= 6,
            "{checked} checked, {recalled} recalled"
        );
    }

    #[test]
    fn a_pair_without_a_band_remembers_nothing() {
        let mut market = banded(OrderSide::BuyBase, 10);
        market.rules.band_bps = 0;
        let asks = [level(2_001, 1_000, 1_000)];
        assert!(walk_levels(&market, 0, &asks, &[], Probe::Reference)
            .unwrap()
            .is_none());
        let memory = Remembered {
            limit: BatchPrice::from_ratio(2_001, 1_000).unwrap(),
            empty_since: None,
        };
        assert_eq!(remembered_price(&market, &memory).unwrap(), None);
    }

    #[test]
    fn a_remembered_price_lives_ten_seconds_after_the_book_empties() {
        let start = tokio::time::Instant::now();
        let mut memory = Remembered {
            limit: BatchPrice::from_ratio(2_001, 1_000).unwrap(),
            empty_since: None,
        };
        // Found in the book: alive however long ago.
        assert!(memory.alive(start + Duration::from_secs(3_600)));
        memory.empty_since = Some(start);
        assert!(memory.alive(start + REMEMBER_FOR));
        assert!(!memory.alive(start + REMEMBER_FOR + Duration::from_millis(1)));
    }

    // ── expected price ────────────────────────────────────────────────────
    /// A token with more decimals than a `u64` power of ten holds is an
    /// error the caller can fall back from, not a panic.
    #[test]
    fn a_reference_in_a_token_with_huge_decimals_is_an_error() {
        let mut market = banded(OrderSide::BuyBase, 10);
        market.offered_decimals = 20;
        assert!(matches!(
            expected_price(
                &market,
                0,
                &[level(2_001, 1_000, 1_000)],
                &[],
                Probe::Reference
            ),
            Err(ClearingError::ArithmeticOverflow)
        ));
    }

    /// A price too large for 18 places is given with fewer, not refused.
    #[test]
    fn a_huge_whole_price_keeps_fewer_places() {
        let market = banded(OrderSide::SellBase, 10);
        let huge =
            BatchPrice::new(U256::from(10u8).pow(U256::from(20u8)), U256::from(3u8)).unwrap();
        assert_eq!(
            whole_price(&market, huge),
            Some("33333333333333333333.333333333".parse().unwrap())
        );
        let normal = BatchPrice::from_ratio(2_001, 1_000).unwrap();
        assert_eq!(whole_price(&market, normal), Some("2.001".parse().unwrap()));
    }

    /// A bigger reference buy reaches deeper asks, so its price never falls;
    /// its own limit at the band's top never sets the price.
    #[test]
    fn the_reference_buy_climbs_the_asks_and_never_sets_the_price() {
        // Asks of 1,000 A (2,000 B at the mid) each at +5, +10 and +20 bps.
        let asks = [
            level(2_001, 1_000, 1_000),
            level(2_002, 1_000, 1_000),
            level(2_004, 1_000, 1_000),
        ];
        let mut last = BatchPrice::from_ratio(1, 1).unwrap();
        let mut seen = Vec::new();
        for reference in [10, 2_500, 4_500, 10_000] {
            let market = banded(OrderSide::BuyBase, reference);
            let price = expected_price(&market, 0, &asks, &[], Probe::Reference).unwrap();
            assert_ne!(compare(price, last).unwrap(), Ordering::Less, "{reference}");
            assert_ne!(
                price,
                Band::new(market.price, 30).unwrap().high,
                "{reference}"
            );
            seen.push(price);
            last = price;
        }
        let at = |requested| BatchPrice::from_ratio(requested, 1_000).unwrap();
        assert_eq!(seen, [at(2_001), at(2_002), at(2_004), at(2_004)]);
    }

    // ── median ────────────────────────────────────────────────────────────
    #[test]
    fn median_odd_even_empty() {
        assert_eq!(median_of(&mut []), None);
        assert_eq!(median_of(&mut [7]), Some(7));
        assert_eq!(median_of(&mut [3, 1, 2]), Some(2));
        assert_eq!(median_of(&mut [4, 1, 3, 2]), Some(2)); // (2+3)/2 = 2 (floored)
        assert_eq!(median_of(&mut [10, 20]), Some(15));
    }

    // ── SettlementStats ───────────────────────────────────────────────────
    #[test]
    fn stats_records_and_medians_per_pair() {
        let mut s = SettlementStats::new();
        let now = 1_000_000u64;
        for d in [10u64, 30, 20] {
            s.record((tok_a(), tok_b()), now, d);
        }
        // A different direction is tracked separately.
        s.record((tok_b(), tok_a()), now, 99);
        assert_eq!(s.median_secs((tok_a(), tok_b()), now), Some(20));
        assert_eq!(s.median_secs((tok_b(), tok_a()), now), Some(99));
        assert_eq!(s.median_secs((tok_a(), tok_a()), now), None); // never recorded
    }

    #[test]
    fn stats_prunes_stale_samples() {
        let mut s = SettlementStats::new();
        let pair = (tok_a(), tok_b());
        // An old sample and a fresh one; querying at `now` drops the old.
        s.record(pair, 100, 5); // very old
        let now = 100 + WINDOW_SECS + 10;
        s.record(pair, now, 50); // fresh — this record() call prunes the old one
        assert_eq!(s.median_secs(pair, now), Some(50));
    }

    // ── quote ─────────────────────────────────────────────────────────────
    // A/B pair: base A, quote B, 2 B units per A unit. Fee 0.1%, tolerance
    // 0.5%: a seller's fill price is 1.998 B per A, the edge of the
    // tolerance 2.00799.
    const TERMS: VerdictTerms = VerdictTerms {
        fee_ppm: 1_000,
        tolerance_bps: 50,
    };

    fn two() -> BatchPrice {
        BatchPrice::from_ratio(2, 1).unwrap()
    }

    fn order(offered: u64, requested: u64) -> ProposedOrder {
        ProposedOrder {
            offered,
            requested,
            min_fill_step: 0,
        }
    }

    /// Sell 1_000_000 A units for `requested` B against `same` and `opposite`.
    fn sell(requested: u64, same: &[BookLevel], opposite: &[BookLevel]) -> Verdict {
        let order = order(1_000_000, requested);
        judge_levels(OrderSide::SellBase, two(), TERMS, order, same, opposite).unwrap()
    }

    /// A buyer of A paying 2.14 B per A: eligible at 2 and at 2.01.
    fn deep_buyers(volume: u64) -> Vec<BookLevel> {
        vec![level(1_400_000, 3_000_000, volume)]
    }

    #[test]
    fn at_market_order_with_depth_fills_fully_at_market_minus_fee() {
        let q = sell(1_990_000, &[], &deep_buyers(3_000_000));
        assert_eq!(q.band, PriceBand::AtMarket);
        assert_eq!(q.status, FillStatus::Full);
        assert_eq!(q.reason(), None);
        assert_eq!(
            (q.fillable_offered, q.fillable_requested),
            (1_000_000, 1_990_000)
        );
        // The book takes 3_000_000 B: 1_500_000 A, more than this order.
        assert_eq!(q.max_offered, Some(1_500_000));
        // Worth 2_000_000 B; the 0.1% fee leaves 1_998_000, above the ask.
        assert_eq!(q.expected_requested, 1_998_000);
        assert_eq!(q.fee, 2_000);
    }

    #[test]
    fn thin_book_fills_part_at_the_notes_own_ratio() {
        // 1_000_000 B against an order worth 2_000_000 B: half of it.
        let q = sell(1_990_000, &[], &deep_buyers(1_000_000));
        assert_eq!(q.status, FillStatus::Partial);
        assert_eq!(
            (q.fillable_offered, q.fillable_requested),
            (500_000, 995_000)
        );
        assert_eq!(q.max_offered, Some(500_000));
    }

    #[test]
    fn same_side_orders_ahead_are_served_first() {
        let better = level(1_900_000, 1_000_000, 1_000_000); // worth 2_000_000 B
        let equal = level(1_990_000, 1_000_000, 250_000); // earlier at our rate
        let worse = level(1_995_000, 1_000_000, 9_000_000); // behind us
        let q = sell(1_990_000, &[better, equal, worse], &deep_buyers(3_000_000));
        // 3_000_000 − 2_000_000 − 500_000 leaves 500_000 B of 2_000_000.
        assert_eq!(q.status, FillStatus::Partial);
        assert_eq!(
            (q.fillable_offered, q.fillable_requested),
            (250_000, 497_500)
        );
        assert_eq!(q.max_offered, Some(250_000));
    }

    #[test]
    fn buyers_ahead_are_served_first_too() {
        // Offer 2_000_000 B for 990_000 A (worth 1_000_000 A at 2 B per A).
        // A buyer at a better rate takes 1_000_000 A of the 1_500_000 A sold.
        let ahead = level(900_000, 2_000_000, 2_000_000);
        let sellers = [level(1_900_000, 1_000_000, 1_500_000)];
        let order = order(2_000_000, 990_000);
        let q = judge_levels(OrderSide::BuyBase, two(), TERMS, order, &[ahead], &sellers).unwrap();
        assert_eq!(q.status, FillStatus::Partial);
        assert_eq!(
            (q.fillable_offered, q.fillable_requested),
            (1_000_000, 495_000)
        );
        assert_eq!(q.max_offered, Some(1_000_000));
    }

    #[test]
    fn nothing_left_or_nothing_eligible_is_none_for_liquidity() {
        for opposite in [vec![], vec![level(1_000_000, 1_000_000, 50_000_000)]] {
            let q = sell(1_990_000, &[], &opposite);
            assert_eq!(q.band, PriceBand::AtMarket);
            assert_eq!(q.status, FillStatus::None);
            assert_eq!(q.reason(), Some(NoFillReason::Liquidity));
            assert_eq!((q.fillable_offered, q.fillable_requested), (0, 0));
            assert_eq!(q.max_offered, Some(0));
        }
    }

    #[test]
    fn a_partial_fill_must_reach_the_min_fill_step() {
        let with_step = |min_fill_step, buyers| {
            let order = ProposedOrder {
                min_fill_step,
                ..order(1_000_000, 1_990_000)
            };
            judge_levels(
                OrderSide::SellBase,
                two(),
                TERMS,
                order,
                &[],
                &deep_buyers(buyers),
            )
            .unwrap()
        };
        let q = with_step(1_000_000, 1_000_000);
        assert_eq!(q.reason(), Some(NoFillReason::Liquidity));
        // A step above the whole order means all or nothing.
        assert_eq!(with_step(5_000_000, 1_000_000).status, FillStatus::None);
        assert_eq!(with_step(5_000_000, 3_000_000).status, FillStatus::Full);
        // 0 is PSWAP's "no step": any partial fill counts.
        assert_eq!(with_step(0, 1_000_000).status, FillStatus::Partial);
    }

    #[test]
    fn buyers_fill_whole_base_units_only() {
        // Worth 2_000 B. Buyers for 1_999 B buy floor(1_999 / 2) = 999 A at
        // 2 B per A, so the matcher fills 999 of the 1_000 A (paid at the
        // note's own ratio), not the whole note.
        let order = order(1_000, 1_000);
        let q = judge_levels(
            OrderSide::SellBase,
            two(),
            TERMS,
            order,
            &[],
            &deep_buyers(1_999),
        )
        .unwrap();
        assert_eq!(q.status, FillStatus::Partial);
        assert_eq!((q.fillable_offered, q.fillable_requested), (999, 999));
        assert_eq!(q.max_offered, Some(999));
    }

    #[test]
    fn a_tolerated_order_is_judged_at_its_trigger_price() {
        // 2.005 B per A: above the 1.998 fill price, below the 2.00799 edge.
        // It starts to fill at 2.005 / 0.999 = 2.007007 B per A.
        let q = sell(2_005_000, &[], &deep_buyers(3_000_000));
        assert_eq!(q.band, PriceBand::Tolerated);
        assert_eq!(q.status, FillStatus::Full);
        // Today it is worth less than it asks: no surplus, so no fee, and a
        // fill pays the ask.
        assert_eq!(q.expected_requested, 2_005_000);
        assert_eq!(q.fee, 0);
        // A buyer at 2.011 B per A still buys at 2.007007 (up to 2.008991)…
        let buyer_at = |pays| level(1_000_000, pays, 1_000_000);
        let q = sell(2_005_000, &[], &[buyer_at(2_011_000)]);
        assert_eq!(q.status, FillStatus::Partial);
        assert_eq!(
            (q.fillable_offered, q.fillable_requested),
            (498_254, 999_000)
        );
        assert_eq!(q.max_offered, Some(498_254));
        // …one at 2.0075 (up to 2.005494) does not.
        let q = sell(2_005_000, &[], &[buyer_at(2_007_500)]);
        assert_eq!(q.reason(), Some(NoFillReason::Liquidity));
    }

    #[test]
    fn ask_past_the_tolerance_is_off_market() {
        assert_eq!(sell(2_007_990, &[], &[]).band, PriceBand::Tolerated);
        let q = sell(2_007_991, &[], &deep_buyers(3_000_000));
        assert_eq!(q.band, PriceBand::OffMarket);
        assert_eq!(q.status, FillStatus::None);
        assert_eq!(q.reason(), Some(NoFillReason::Price));
        assert_eq!(q.max_offered, None);
    }

    #[test]
    fn buyer_side_uses_the_buyers_fee_rule() {
        // Offer 2_000_000 B for A at 2 B per A: at most 2e6 / 2.002 = 999_000 A.
        let sellers = [level(1_900_000, 1_000_000, 1_000_000)];
        let at = |requested| {
            let order = order(2_000_000, requested);
            judge_levels(OrderSide::BuyBase, two(), TERMS, order, &[], &sellers).unwrap()
        };
        let q = at(999_000);
        assert_eq!(q.band, PriceBand::AtMarket);
        assert_eq!(q.status, FillStatus::Full);
        // Worth 1_000_000 A; the fee is capped at the 1_000 A surplus.
        assert_eq!((q.expected_requested, q.fee), (999_000, 1_000));
        assert_eq!(at(999_001).band, PriceBand::Tolerated);
        // The buyer's rule is looser than 1 − fee: the fee stops at the surplus.
        let order = order(4_000_000, 1_998_001);
        let q = judge_levels(OrderSide::BuyBase, two(), TERMS, order, &[], &sellers).unwrap();
        assert_eq!(q.band, PriceBand::AtMarket);
        assert_eq!((q.expected_requested, q.fee), (1_998_001, 1_999));
    }

    #[test]
    fn docs_example_sells_one_eth_for_usdt() {
        // docs/price-api.md: ETH 18 decimals, USDT 6, mid 2500, fee 0.1%. The
        // wallet asks the fill price less 0.5% slippage, 2485.0125 USDT, and
        // buyers for 3.2 ETH (8000 USDT, at 2580.6 USDT per ETH) rest.
        let price = BatchPrice::from_whole_price(Decimal::from(2500), 18, 6).unwrap();
        let eth = 1_000_000_000_000_000_000;
        let buyers = [level(
            3_100_000_000_000_000_000,
            8_000_000_000,
            8_000_000_000,
        )];
        let order = order(eth, 2_485_012_500);
        let v = judge_levels(OrderSide::SellBase, price, TERMS, order, &[], &buyers).unwrap();
        assert_eq!((v.band, v.status), (PriceBand::AtMarket, FillStatus::Full));
        assert_eq!(
            (v.fillable_offered, v.fillable_requested),
            (eth, 2_485_012_500)
        );
        assert_eq!(v.max_offered, Some(3_200_000_000_000_000_000));
        assert_eq!((v.expected_requested, v.fee), (2_497_500_000, 2_500_000));
    }

    #[test]
    fn an_ask_built_from_the_fill_price_is_at_market() {
        // Buying ETH (18 decimals) with 10_000 USDT (6), mid 2500: the fill
        // price 0.0003996003996003996… is cut, not rounded up, at 18 places.
        let price = BatchPrice::from_whole_price(Decimal::from(2500), 18, 6).unwrap();
        let fill = fill_price(
            OrderSide::BuyBase,
            Decimal::ONE / Decimal::from(2500),
            1_000,
        )
        .unwrap();
        assert_eq!(fill.to_string(), "0.000399600399600399");
        let usdt = 10_000_000_000u64;
        let eth = (Decimal::from(usdt) * fill * Decimal::from(10u64.pow(12))).floor();
        let order = order(usdt, eth.try_into().unwrap());
        let q = judge_levels(OrderSide::BuyBase, price, TERMS, order, &[], &[]).unwrap();
        assert_eq!(q.band, PriceBand::AtMarket);
    }

    #[test]
    fn fill_price_follows_the_side_and_fee() {
        let fill = fill_price(OrderSide::SellBase, Decimal::from(2500), 1_000).unwrap();
        assert_eq!(fill, Decimal::new(24975, 1));
        let fill = fill_price(OrderSide::BuyBase, Decimal::TWO, 1_000).unwrap();
        assert_eq!(fill.to_string(), "1.998001998001998001");
    }

    // ── v1: eval_can_fill ─────────────────────────────────────────────────────
    #[test]
    fn can_fill_crosses_with_enough_volume() {
        // user offers 100 A, wants 200 B; opposite best offers 300 B for 100 A.
        // cross: 100*300 > 200*100 → 30000 > 20000 ✓. volume 300 >= 200 ✓.
        assert!(eval_can_fill(100, 200, Some(level(100, 300, 300))));
    }

    #[test]
    fn can_fill_crosses_but_thin_volume() {
        // Same rate cross, but only 50 B available < 200 requested → not fillable.
        assert!(!eval_can_fill(100, 200, Some(level(100, 300, 50))));
    }

    #[test]
    fn can_fill_no_cross() {
        // Opposite best gives only 1.5 B per A (offers 150 B for 100 A); user wants
        // 2 B per A → 100*150 > 200*100? 15000 > 20000? no → doesn't cross.
        assert!(!eval_can_fill(100, 200, Some(level(100, 150, 1000))));
    }

    #[test]
    fn can_fill_no_book_entry() {
        assert!(!eval_can_fill(100, 200, None));
    }

    // ── eval_off_market (asymmetric decimals) ─────────────────────────────
    // 1 A (8 decimals) = 2 B (6 decimals) at the market midpoint.
    fn market_two() -> Option<Decimal> {
        Some(Decimal::TWO)
    }

    #[test]
    fn off_market_fair_note_is_false() {
        // offer 1 A (1e8), request 2 B (2e6): exactly the market.
        let (off, mkt) =
            eval_off_market(100_000_000, Some(8), 2_000_000, Some(6), market_two(), 50);
        assert_eq!(off, Some(false));
        assert_eq!(mkt.as_deref(), Some("2"));
    }

    #[test]
    fn off_market_greedy_note_is_true() {
        // offer 1 A, request 4 B → asks twice the market → off-market.
        let (off, mkt) =
            eval_off_market(100_000_000, Some(8), 4_000_000, Some(6), market_two(), 50);
        assert_eq!(off, Some(true));
        assert_eq!(mkt.as_deref(), Some("2"));
    }

    #[test]
    fn off_market_tolerance_is_exact() {
        // 2.01 B for 1 A is exactly 50 bps above the market: still within.
        let (off, _) = eval_off_market(100_000_000, Some(8), 2_010_000, Some(6), market_two(), 50);
        assert_eq!(off, Some(false));
        let (off, _) = eval_off_market(100_000_000, Some(8), 2_010_001, Some(6), market_two(), 50);
        assert_eq!(off, Some(true));
    }

    #[test]
    fn off_market_generous_note_is_false() {
        // offer 1 A, request 1 B → gives more than it asks.
        let (off, _) = eval_off_market(100_000_000, Some(8), 1_000_000, Some(6), market_two(), 50);
        assert_eq!(off, Some(false));
    }

    #[test]
    fn off_market_unpriced_is_none() {
        let (off, mkt) = eval_off_market(1, Some(8), 1, Some(6), None, 50);
        assert_eq!(off, None);
        assert_eq!(mkt, None);
    }

    #[test]
    fn off_market_missing_decimals_keeps_market_price() {
        // Market known, decimals unknown → flag unknown but market price present.
        let (off, mkt) = eval_off_market(1, None, 1, Some(6), market_two(), 50);
        assert_eq!(off, None);
        assert_eq!(mkt.as_deref(), Some("2"));
    }

    #[test]
    fn market_price_is_rounded_to_eighteen_places() {
        let third = Some(Decimal::ONE / Decimal::from(3));
        let (_, mkt) = eval_off_market(1, Some(0), 1, Some(0), third, 0);
        assert_eq!(mkt.as_deref(), Some("0.333333333333333333"));
    }
}
