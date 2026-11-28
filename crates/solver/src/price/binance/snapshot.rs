//! The publisher's merged quote state and the snapshot it publishes.
//!
//! Both readers offer observations for the same symbols. Per symbol, the
//! highest Binance update ID wins; an equal or lower ID changes nothing, so a
//! duplicate never renews a quote's age. A newer identifiable quote that
//! failed validation makes the symbol invalid, and an older good quote cannot
//! revive it. An equal ID with different content is reported as a conflict,
//! which is how a divergence between the two endpoints would show.
//!
//! A snapshot carries the TTL, so the matcher and the price API apply the
//! same freshness rule: a quote is fresh while `now - received_at < ttl`.
//! Callers read `now` after taking the snapshot; a receipt time after `now`
//! is reported as [`PriceUnavailable::FutureReceipt`] rather than treated as
//! fresh.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_decimal::Decimal;

use super::market::{Markets, Orientation, PairSource, Symbol, Valuation};
use super::ticker::QuoteRejection;
use crate::clearing::{BatchPrice, OrderSide};
use crate::types::TokenId;

/// One reader's parsed `bookTicker` update for a subscribed symbol.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Observation {
    /// Index into [`Markets::symbols`].
    pub(crate) symbol: usize,
    pub(crate) update_id: u64,
    /// Monotonic local time the socket delivered the frame.
    pub(crate) received_at: Instant,
    /// The midpoint, or why this quote is invalid.
    pub(crate) mid: Result<Decimal, QuoteRejection>,
}

/// A validated quote: Binance's `quote per base` midpoint for one symbol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Quote {
    pub(crate) update_id: u64,
    pub(crate) mid: Decimal,
    pub(crate) received_at: Instant,
}

/// The published state of one subscribed symbol. `Valid` says the newest
/// update passed validation, not that it is fresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SymbolQuote {
    /// No update since the feed started.
    Missing,
    Valid(Quote),
    /// The newest identifiable update failed validation.
    Invalid {
        update_id: u64,
    },
}

impl SymbolQuote {
    /// The Binance update ID behind this state.
    fn update_id(&self) -> Option<u64> {
        match self {
            Self::Missing => None,
            Self::Valid(quote) => Some(quote.update_id),
            Self::Invalid { update_id } => Some(*update_id),
        }
    }
}

/// Why no price is available.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    strum::Display,
    strum::IntoStaticStr,
    strum::EnumCount,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum PriceUnavailable {
    /// No confirmed Binance market prices this pair or token.
    NoMarket,
    /// The market has had no update yet.
    NoQuote,
    /// The newest update failed validation, or its price does not fit the
    /// pair's token decimals.
    Invalid,
    /// The quote is at least the TTL old.
    Stale,
    /// The receipt time is after the caller's clock reading.
    FutureReceipt,
}

/// What offering an observation did to the published state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Offer {
    /// The symbol's state changed.
    Accepted,
    /// An equal or lower update ID, or an unknown symbol: nothing changed.
    NotNewer,
    /// The same update ID as the published state with different content;
    /// nothing changed, but the two sources disagree.
    Conflict,
}

/// A wallet valuation: one whole token in the valuation quote asset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Valued {
    pub(crate) price: Decimal,
    /// When the quote was received; `None` for the quote asset itself.
    pub(crate) received_at: Option<Instant>,
    /// Whether the quote is younger than the TTL.
    pub(crate) fresh: bool,
}

/// An order's clearing pair as [`PriceSnapshot::order_market`] sees it now.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct OrderMarket {
    /// The side of the pair the order takes.
    pub side: OrderSide,
    /// The pair's clearing price in base units, exactly as the matcher uses it.
    pub price: BatchPrice,
    /// The mid in whole requested tokens per whole offered token.
    pub market: Decimal,
    /// When the solver received the quote.
    pub received_at: Instant,
    pub offered_decimals: u8,
    pub requested_decimals: u8,
    /// The pair's own settings: its band and reference size.
    pub rules: super::market::PairRules,
}

/// Latest merged quote per subscribed symbol, with the markets they price and
/// the TTL that decides freshness. Consumers clone the `Arc` once per use.
/// The default snapshot has no markets: everything is unavailable.
#[derive(Clone, Debug, Default)]
pub struct PriceSnapshot {
    markets: Arc<Markets>,
    quotes: Vec<SymbolQuote>,
    ttl: Duration,
}

impl PriceSnapshot {
    /// An empty book for `markets`, whose quotes are fresh while younger
    /// than `ttl`.
    pub(super) fn new(markets: Arc<Markets>, ttl: Duration) -> Self {
        let quotes = vec![SymbolQuote::Missing; markets.symbols().len()];
        Self {
            markets,
            quotes,
            ttl,
        }
    }

    /// Apply one observation. Only the publisher calls this.
    pub(super) fn offer(&mut self, observation: &Observation) -> Offer {
        let Some(quote) = self.quotes.get_mut(observation.symbol) else {
            return Offer::NotNewer;
        };
        match quote.update_id() {
            Some(seen) if observation.update_id < seen => return Offer::NotNewer,
            Some(seen) if observation.update_id == seen => {
                let same = match (&*quote, &observation.mid) {
                    (SymbolQuote::Valid(published), Ok(mid)) => published.mid == *mid,
                    (SymbolQuote::Invalid { .. }, Err(_)) => true,
                    _ => false,
                };
                return if same {
                    Offer::NotNewer
                } else {
                    Offer::Conflict
                };
            }
            _ => {}
        }
        *quote = match observation.mid {
            Ok(mid) => SymbolQuote::Valid(Quote {
                update_id: observation.update_id,
                mid,
                received_at: observation.received_at,
            }),
            Err(_) => SymbolQuote::Invalid {
                update_id: observation.update_id,
            },
        };
        Offer::Accepted
    }

    pub(crate) fn markets(&self) -> &Markets {
        &self.markets
    }

    /// The same markets, shared: the quote feed compares them by pointer.
    pub(crate) fn markets_arc(&self) -> &Arc<Markets> {
        &self.markets
    }

    /// Each subscribed symbol's state, by index.
    pub(crate) fn symbol_quotes(&self) -> &[SymbolQuote] {
        &self.quotes
    }

    /// A snapshot rebuilt from its parts (the quote host's copy). `quotes`
    /// must hold one state per symbol of `markets`.
    pub(crate) fn from_parts(
        markets: Arc<Markets>,
        quotes: Vec<SymbolQuote>,
        ttl: Duration,
    ) -> Option<Self> {
        (quotes.len() == markets.symbols().len()).then_some(Self {
            markets,
            quotes,
            ttl,
        })
    }

    /// The clearing TTL.
    pub(crate) fn ttl(&self) -> Duration {
        self.ttl
    }

    /// A clearing pair's freshness: its own `quote_ttl_ms`, else the TTL.
    /// The matcher and the price API both judge a pair by it.
    fn pair_ttl(&self, pair: PairSource) -> Duration {
        pair.rules.quote_ttl.unwrap_or(self.ttl)
    }

    /// Every subscribed symbol with its current state.
    pub(crate) fn quotes(&self) -> impl Iterator<Item = (&Symbol, &SymbolQuote)> {
        self.markets.symbols().iter().zip(&self.quotes)
    }

    /// The valid quote of `symbol` and whether its age is below `ttl`.
    fn quote(
        &self,
        symbol: usize,
        ttl: Duration,
        now: Instant,
    ) -> Result<(Quote, bool), PriceUnavailable> {
        match self
            .quotes
            .get(symbol)
            .copied()
            .unwrap_or(SymbolQuote::Missing)
        {
            SymbolQuote::Missing => Err(PriceUnavailable::NoQuote),
            SymbolQuote::Invalid { .. } => Err(PriceUnavailable::Invalid),
            SymbolQuote::Valid(quote) => {
                let age = now
                    .checked_duration_since(quote.received_at)
                    .ok_or(PriceUnavailable::FutureReceipt)?;
                Ok((quote, age < ttl))
            }
        }
    }

    /// A confirmed clearing pair's price in base units, `quote` units per
    /// `base` unit, while its quote is fresh at `now`.
    pub(crate) fn pair_price(
        &self,
        base: TokenId,
        quote: TokenId,
        now: Instant,
    ) -> Result<BatchPrice, PriceUnavailable> {
        let pair = self
            .markets
            .pair(base, quote)
            .ok_or(PriceUnavailable::NoMarket)?;
        let (latest, fresh) = self.quote(pair.symbol, self.pair_ttl(pair), now)?;
        if !fresh {
            return Err(PriceUnavailable::Stale);
        }
        pair.in_base_units(latest.mid)
            .ok_or(PriceUnavailable::Invalid)
    }

    /// Whole `requested` tokens per whole `offered` token, for a clearing pair
    /// configured in either direction, while its quote is fresh at `now`.
    /// Where Binance quotes the other way round the price is `1 / mid`,
    /// rounded to the 28 significant digits a `Decimal` holds.
    pub(crate) fn market_price(
        &self,
        offered: TokenId,
        requested: TokenId,
        now: Instant,
    ) -> Result<Decimal, PriceUnavailable> {
        Ok(self.order_market(offered, requested, now)?.market)
    }

    /// Everything a swap answer needs about the clearing pair of an order
    /// offering `offered` for `requested`, from one fresh quote.
    pub(crate) fn order_market(
        &self,
        offered: TokenId,
        requested: TokenId,
        now: Instant,
    ) -> Result<OrderMarket, PriceUnavailable> {
        let (pair, buys_base) = match self.markets.pair(offered, requested) {
            Some(pair) => (pair, false),
            None => (
                self.markets
                    .pair(requested, offered)
                    .ok_or(PriceUnavailable::NoMarket)?,
                true,
            ),
        };
        let (latest, fresh) = self.quote(pair.symbol, self.pair_ttl(pair), now)?;
        if !fresh {
            return Err(PriceUnavailable::Stale);
        }
        // The midpoint prices Binance's base asset; is that `offered`?
        let market = if (pair.orientation == Orientation::Direct) != buys_base {
            latest.mid
        } else {
            Decimal::ONE
                .checked_div(latest.mid)
                .ok_or(PriceUnavailable::Invalid)?
        };
        let (side, offered_decimals, requested_decimals) = if buys_base {
            (OrderSide::BuyBase, pair.quote_decimals, pair.base_decimals)
        } else {
            (OrderSide::SellBase, pair.base_decimals, pair.quote_decimals)
        };
        Ok(OrderMarket {
            side,
            price: pair
                .in_base_units(latest.mid)
                .ok_or(PriceUnavailable::Invalid)?,
            market,
            received_at: latest.received_at,
            offered_decimals,
            requested_decimals,
            rules: pair.rules,
        })
    }

    /// One whole `token` in the valuation quote asset, under the same TTL as
    /// clearing. A stale quote is still returned, marked not fresh; callers
    /// decide whether to serve it.
    pub(crate) fn valuation(
        &self,
        token: TokenId,
        now: Instant,
    ) -> Result<Valued, PriceUnavailable> {
        match self
            .markets
            .valuation(token)
            .ok_or(PriceUnavailable::NoMarket)?
        {
            Valuation::Unit => Ok(Valued {
                price: Decimal::ONE,
                received_at: None,
                fresh: true,
            }),
            Valuation::Market(symbol) => {
                let (quote, fresh) = self.quote(symbol, self.ttl, now)?;
                Ok(Valued {
                    price: quote.mid,
                    received_at: Some(quote.received_at),
                    fresh,
                })
            }
        }
    }
}

#[cfg(test)]
impl PriceSnapshot {
    /// A snapshot as the feed would publish it, with quote TTL `ttl`. Each
    /// clearing pair `(base, quote, price, received_at)` gets a direct market
    /// quoting `price` whole quote tokens per whole base token; its tokens
    /// have 0 decimals, so a base unit is a whole token. Each valuation
    /// `(token, Some((price, received_at)))` values a token in the valuation
    /// quote; `None` makes the token that quote asset itself, which may also
    /// appear in pairs.
    pub(crate) fn for_tests(
        pairs: &[(TokenId, TokenId, &str, Instant)],
        valuations: &[(TokenId, Option<(&str, Instant)>)],
        ttl: Duration,
    ) -> Self {
        let decimals = pairs
            .iter()
            .flat_map(|(base, quote, ..)| [(*base, 0), (*quote, 0)])
            .collect();
        Self::build_for_tests(pairs, valuations, decimals, ttl, false)
    }

    /// Like [`Self::for_tests`] with the tokens' `decimals`.
    pub(crate) fn for_tests_with_decimals(
        pairs: &[(TokenId, TokenId, &str, Instant)],
        decimals: &[(TokenId, u8)],
        ttl: Duration,
    ) -> Self {
        let decimals = decimals.iter().copied().collect();
        Self::build_for_tests(pairs, &[], decimals, ttl, false)
    }

    /// Like [`Self::for_tests`] with the tokens' `decimals`, but every pair's
    /// symbol is listed the other way round (Binance's base is the pair's
    /// quote), as `ETHUSDC` prices a USDC/ETH pair. `price` is still whole
    /// quote tokens per whole base token; the stream carries `1 / price`.
    pub(crate) fn for_tests_reversed(
        pairs: &[(TokenId, TokenId, &str, Instant)],
        decimals: &[(TokenId, u8)],
        ttl: Duration,
    ) -> Self {
        let decimals = decimals.iter().copied().collect();
        Self::build_for_tests(pairs, &[], decimals, ttl, true)
    }

    /// The same snapshot (same markets) with symbol `index` in `quote`.
    pub(crate) fn with_quote(&self, index: usize, quote: SymbolQuote) -> Self {
        let mut snapshot = self.clone();
        snapshot.quotes[index] = quote;
        snapshot
    }

    /// The same snapshot with one clearing pair's own rules, as its
    /// `[[pairs]]` block would set them.
    pub(crate) fn with_pair_rules(
        mut self,
        base: TokenId,
        quote: TokenId,
        rules: super::market::PairRules,
    ) -> Self {
        Arc::make_mut(&mut self.markets).set_pair_rules(base, quote, rules);
        self
    }

    fn build_for_tests(
        pairs: &[(TokenId, TokenId, &str, Instant)],
        valuations: &[(TokenId, Option<(&str, Instant)>)],
        decimals: std::collections::HashMap<TokenId, u8>,
        ttl: Duration,
        reversed: bool,
    ) -> Self {
        use std::collections::HashMap;

        use super::market::{
            AssetCode, ClearingMarket, MarketIssue, MarketPlan, MarketUse, PairRules,
        };
        use super::test_support::{asset, listing, price};

        let quote_asset = asset("Q");
        let mut codes: HashMap<TokenId, AssetCode> = valuations
            .iter()
            .filter(|(_, valued)| valued.is_none())
            .map(|(token, _)| (*token, quote_asset.clone()))
            .collect();
        let tokens = pairs
            .iter()
            .flat_map(|(base, quote, ..)| [*base, *quote])
            .chain(valuations.iter().map(|(token, _)| *token));
        for token in tokens {
            let next = asset(&format!("A{}", codes.len()));
            codes.entry(token).or_insert(next);
        }
        let mut listings = HashMap::new();
        let mut quotes = Vec::new();
        let mut list = |base: &AssetCode, quote: &AssetCode, mid: Decimal, received_at| {
            let symbol = Symbol::of_assets(base, quote);
            let listed = listing(&base.to_string(), &quote.to_string());
            assert!(
                listings.insert(symbol.clone(), Some(listed)).is_none(),
                "{symbol} listed twice: a pair and a valuation share it"
            );
            quotes.push((symbol.clone(), mid, received_at));
            symbol
        };
        let clearing = pairs
            .iter()
            .map(|(base, quote, mid, received_at)| ClearingMarket {
                name: format!("{base}/{quote}"),
                base: *base,
                quote: *quote,
                rules: PairRules::default(),
                symbol: if reversed {
                    list(
                        &codes[quote],
                        &codes[base],
                        Decimal::ONE / price(mid),
                        *received_at,
                    )
                } else {
                    list(&codes[base], &codes[quote], price(mid), *received_at)
                },
            })
            .collect();
        for (token, valued) in valuations {
            if let Some((mid, received_at)) = valued {
                list(&codes[token], &quote_asset, price(mid), *received_at);
            }
        }
        let plan = MarketPlan::new(codes, clearing, quote_asset)
            .expect("valid test markets")
            .with_decimals(decimals);
        let (markets, issues) = plan.resolve(&listings);
        // Tokens without a valuation have no valuation market listed.
        let unasked = |issue: &MarketIssue| match issue.use_ {
            MarketUse::Valuation(token) => !valuations.iter().any(|(valued, _)| *valued == token),
            MarketUse::Clearing(_) => false,
        };
        assert!(issues.iter().all(unasked), "{issues:?}");
        let mut book = PriceSnapshot::new(Arc::new(markets), ttl);
        for (update_id, (symbol, mid, received_at)) in (1..).zip(quotes) {
            let symbol = book.markets.symbol_index(symbol.as_str()).expect("listed");
            book.offer(&Observation {
                symbol,
                update_id,
                received_at,
                mid: Ok(mid),
            });
        }
        book
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::price::binance::test_support::{
        btc, confirmed, eth, market, plan, price, reversed_eth_markets, usdt,
    };
    use crate::price::binance::ticker::{parse_frame, Frame, QuoteLimits};

    const TTL: Duration = Duration::from_secs(2);

    /// USDT/ETH configured with USDT as base, priced by ETHUSDT (reversed).
    fn book() -> PriceSnapshot {
        PriceSnapshot::new(Arc::new(reversed_eth_markets()), TTL)
    }

    /// USDT/ETH in base units at an ETHUSDT midpoint of `usdt_per_eth`:
    /// ETH has 18 decimals and USDT 6, so one USDT unit buys
    /// `10^18 / (usdt_per_eth × 10^6)` ETH units.
    fn usdt_eth(usdt_per_eth: u64) -> BatchPrice {
        BatchPrice::from_ratio(1_000_000_000_000, usdt_per_eth).unwrap()
    }

    fn observe(update_id: u64, received_at: Instant, mid: Option<&str>) -> Observation {
        Observation {
            symbol: 0,
            update_id,
            received_at,
            mid: mid.map(price).ok_or(QuoteRejection::Crossed),
        }
    }

    #[test]
    fn highest_update_id_wins() {
        let mut book = book();
        let start = Instant::now();
        assert_eq!(
            book.offer(&observe(10, start, Some("2000"))),
            Offer::Accepted
        );
        // Equal or lower IDs from the other reader change nothing, including age.
        let later = start + Duration::from_secs(1);
        assert_eq!(
            book.offer(&observe(10, later, Some("2000"))),
            Offer::NotNewer
        );
        assert_eq!(
            book.offer(&observe(9, later, Some("1999"))),
            Offer::NotNewer
        );
        let (_, quote) = book.quotes().next().unwrap();
        assert_eq!(
            *quote,
            SymbolQuote::Valid(Quote {
                update_id: 10,
                mid: price("2000"),
                received_at: start,
            })
        );
        // Unknown symbol indexes are ignored.
        assert_eq!(
            book.offer(&Observation {
                symbol: 7,
                ..observe(11, later, Some("1"))
            }),
            Offer::NotNewer
        );
    }

    /// The same update ID with different content is a conflict between the
    /// two endpoints; the published state stays as it was.
    #[test]
    fn same_id_with_different_content_is_a_conflict() {
        let mut book = book();
        let now = Instant::now();
        book.offer(&observe(10, now, Some("2000")));
        assert_eq!(book.offer(&observe(10, now, Some("2001"))), Offer::Conflict);
        assert_eq!(book.offer(&observe(10, now, None)), Offer::Conflict);
        assert_eq!(book.pair_price(usdt(), eth(), now), Ok(usdt_eth(2000)));
        book.offer(&observe(11, now, None));
        assert_eq!(book.offer(&observe(11, now, Some("2000"))), Offer::Conflict);
        assert_eq!(book.offer(&observe(11, now, None)), Offer::NotNewer);
    }

    #[test]
    fn newer_invalid_quote_blocks_older_good_quotes() {
        let mut book = book();
        let now = Instant::now();
        assert_eq!(book.offer(&observe(10, now, Some("2000"))), Offer::Accepted);
        assert_eq!(book.offer(&observe(11, now, None)), Offer::Accepted);
        assert_eq!(book.offer(&observe(10, now, Some("2000"))), Offer::NotNewer);
        assert_eq!(
            book.pair_price(usdt(), eth(), now),
            Err(PriceUnavailable::Invalid)
        );
        // Only a newer valid quote restores the pair.
        assert_eq!(book.offer(&observe(12, now, Some("2500"))), Offer::Accepted);
        assert_eq!(book.pair_price(usdt(), eth(), now), Ok(usdt_eth(2500)));
    }

    #[test]
    fn ttl_boundary_is_stale() {
        let mut snapshot = book();
        let received = Instant::now();
        snapshot.offer(&observe(1, received, Some("2000")));
        let just_inside = received + TTL - Duration::from_nanos(1);
        assert!(snapshot.pair_price(usdt(), eth(), just_inside).is_ok());
        assert_eq!(
            snapshot.pair_price(usdt(), eth(), received + TTL),
            Err(PriceUnavailable::Stale)
        );
        // A receipt after the reading is never usable.
        let before = received.checked_sub(Duration::from_millis(1)).unwrap();
        assert_eq!(
            snapshot.pair_price(usdt(), eth(), before),
            Err(PriceUnavailable::FutureReceipt)
        );
        // Valuation uses the same TTL and still reports a stale quote, marked
        // as such.
        assert!(snapshot.valuation(eth(), just_inside).unwrap().fresh);
        let valued = snapshot.valuation(eth(), received + TTL).unwrap();
        assert_eq!(valued.price, price("2000"));
        assert!(!valued.fresh);
        assert_eq!(valued.received_at, Some(received));
    }

    /// A pair's own `quote_ttl_ms` decides its freshness for the matcher and
    /// the price API alike; valuation keeps the snapshot's TTL.
    #[test]
    fn a_pair_ttl_overrides_the_snapshot_ttl() {
        let pair_ttl = Duration::from_millis(500);
        let rules = crate::price::PairRules {
            band_bps: 0,
            quote_ttl: Some(pair_ttl),
            reference_amount: None,
        };
        let mut snapshot = book().with_pair_rules(usdt(), eth(), rules);
        let received = Instant::now();
        snapshot.offer(&observe(1, received, Some("2000")));
        let just_inside = received + pair_ttl - Duration::from_nanos(1);
        assert_eq!(
            snapshot.pair_price(usdt(), eth(), just_inside),
            Ok(usdt_eth(2000))
        );
        let expired = received + pair_ttl;
        assert_eq!(
            snapshot.pair_price(usdt(), eth(), expired),
            Err(PriceUnavailable::Stale)
        );
        assert_eq!(
            snapshot.order_market(eth(), usdt(), expired).err(),
            Some(PriceUnavailable::Stale)
        );
        assert!(snapshot.valuation(eth(), expired).unwrap().fresh);
    }

    #[test]
    fn lookups_follow_confirmed_markets() {
        let mut snapshot = book();
        let now = Instant::now();
        assert_eq!(
            snapshot.pair_price(usdt(), eth(), now),
            Err(PriceUnavailable::NoQuote)
        );
        snapshot.offer(&observe(1, now, Some("2000")));
        // The matcher asks only for the configured direction.
        assert_eq!(
            snapshot.pair_price(eth(), usdt(), now),
            Err(PriceUnavailable::NoMarket)
        );
        // Swap guidance accepts either direction: requested per offered.
        assert_eq!(snapshot.market_price(eth(), usdt(), now), Ok(price("2000")));
        assert_eq!(
            snapshot.market_price(usdt(), eth(), now),
            Ok(price("0.0005"))
        );
        assert_eq!(
            snapshot.market_price(eth(), btc(), now),
            Err(PriceUnavailable::NoMarket)
        );
        // A swap answer finds the order's side of the configured pair, at
        // the matcher's own price, with the mid and decimals in its terms.
        let clearing = snapshot.pair_price(usdt(), eth(), now).unwrap();
        let selling = snapshot.order_market(usdt(), eth(), now).unwrap();
        assert_eq!(
            (
                selling.side,
                selling.price,
                selling.market,
                selling.received_at
            ),
            (OrderSide::SellBase, clearing, price("0.0005"), now)
        );
        let buying = snapshot.order_market(eth(), usdt(), now).unwrap();
        assert_eq!(
            (buying.side, buying.price, buying.market),
            (OrderSide::BuyBase, clearing, price("2000"))
        );
        assert_eq!(
            (buying.offered_decimals, buying.requested_decimals),
            (selling.requested_decimals, selling.offered_decimals)
        );
        assert_eq!(
            snapshot.order_market(eth(), btc(), now),
            Err(PriceUnavailable::NoMarket)
        );
        assert_eq!(
            snapshot.valuation(usdt(), now),
            Ok(Valued {
                price: Decimal::ONE,
                received_at: None,
                fresh: true
            })
        );
        assert_eq!(
            snapshot.valuation(btc(), now),
            Err(PriceUnavailable::NoMarket)
        );
        // The default snapshot prices nothing.
        assert_eq!(
            PriceSnapshot::default().valuation(usdt(), now),
            Err(PriceUnavailable::NoMarket)
        );
    }

    /// A reversed pair is priced at `1 / mid` exactly, not at the midpoint of
    /// the reciprocal bid and ask: the midpoint's ratio is flipped.
    #[test]
    fn reversed_pair_flips_the_midpoint() {
        let mut book = book();
        let now = Instant::now();
        let frame = r#"{"stream":"ethusdt@bookTicker","data":{"u":1,"s":"ETHUSDT","b":"2000","B":"1","a":"2002","A":"1"}}"#;
        let limits = QuoteLimits {
            max_spread_bps: 100,
            min_notional: None,
        };
        let Ok(Frame::Quote(observation)) = parse_frame(frame, book.markets(), limits, now) else {
            panic!("a quote frame");
        };
        book.offer(&observation);
        assert_eq!(book.pair_price(usdt(), eth(), now), Ok(usdt_eth(2001)));
    }

    /// The same midpoint in the configured direction: ETH/USDT on ETHUSDT.
    #[test]
    fn direct_pair_uses_the_midpoint_in_base_units() {
        let markets = confirmed(
            &plan(vec![market("ETH-USDT", eth(), usdt(), "ETHUSDT")]),
            &[("ETHUSDT", "ETH", "USDT")],
        );
        let mut book = PriceSnapshot::new(Arc::new(markets), TTL);
        let now = Instant::now();
        book.offer(&observe(1, now, Some("2001")));
        // 2001 × 10^6 USDT units per 10^18 ETH units.
        assert_eq!(
            book.pair_price(eth(), usdt(), now),
            Ok(usdt_eth(2001).inverse())
        );
    }
}
