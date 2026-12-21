//! The quote feed's wire format (`proto/quote/v1/feed.proto`): framing, and
//! conversions between the solver's types and the wire messages, both ways,
//! so the solver and the quote host share one definition.

use std::collections::VecDeque;
use std::time::Duration;

use prost::Message;
use ruint::aliases::U256;
use rust_decimal::Decimal;
use thiserror::Error;

use super::proto;
use crate::book_feed::{BookEntry, Pair};
use crate::clearing::BatchPrice;
use crate::clearing::RateKey;
use crate::db::postgres_models::RegisteredTokenRow;
use crate::price::{
    AssetCode, ClearingMarket, MarketPlan, Markets, MarketsParts, Orientation, PairRules,
    PairSource, Quote, Symbol, SymbolQuote,
};
use crate::price_api::AnswerTerms;
use crate::swap_eta::{Remembered, Sample};
use crate::types::TokenId;

/// The wire version this build speaks.
pub const PROTOCOL: u32 = 1;

/// The largest frame either side accepts: one pair's snapshot of about half a
/// million orders. A longer length prefix is a broken or hostile peer.
pub const MAX_FRAME_BYTES: usize = 64 << 20;

/// A frame that cannot be read, or a message that does not make sense.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum WireError {
    #[error("frame of {0} bytes is over the limit")]
    TooLong(usize),
    #[error("frame does not decode: {0}")]
    Decode(String),
    #[error("{0} is missing")]
    Missing(&'static str),
    #[error("{0} is invalid")]
    Invalid(&'static str),
}

/// Append `frame` to `out`: its length (4 bytes, big-endian), then its bytes.
/// The order link (`crate::order_link`) frames its messages the same way.
pub fn encode<M: Message>(frame: &M, out: &mut Vec<u8>) {
    let len = frame.encoded_len();
    out.reserve(4 + len);
    out.extend_from_slice(&(len as u32).to_be_bytes());
    frame.encode(out).expect("a Vec grows to hold any message");
}

/// Reads frames of `M` out of the bytes received so far.
#[derive(Debug)]
pub struct Decoder<M = proto::Frame> {
    buf: Vec<u8>,
    /// Where the unread bytes start.
    at: usize,
    /// The longest frame accepted.
    max: usize,
    frame: std::marker::PhantomData<M>,
}

impl Default for Decoder<proto::Frame> {
    fn default() -> Self {
        Self::with_limit(MAX_FRAME_BYTES)
    }
}

impl<M: Message + Default> Decoder<M> {
    /// A decoder refusing frames longer than `max` bytes.
    pub fn with_limit(max: usize) -> Self {
        Self {
            buf: Vec::new(),
            at: 0,
            max,
            frame: std::marker::PhantomData,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if self.at > 0 && self.at == self.buf.len() {
            self.buf.clear();
            self.at = 0;
        }
        self.buf.extend_from_slice(bytes);
    }

    /// The next whole frame, if one has arrived.
    pub fn next_frame(&mut self) -> Result<Option<M>, WireError> {
        let unread = &self.buf[self.at..];
        let Some(prefix) = unread.get(..4) else {
            return Ok(None);
        };
        let len = u32::from_be_bytes(prefix.try_into().expect("four bytes")) as usize;
        if len > self.max {
            return Err(WireError::TooLong(len));
        }
        let Some(body) = unread.get(4..4 + len) else {
            return Ok(None);
        };
        let frame = M::decode(body).map_err(|error| WireError::Decode(error.to_string()))?;
        self.at += 4 + len;
        // Keep the buffer from growing with what was read.
        if self.at > (1 << 20) && self.at * 2 > self.buf.len() {
            self.buf.drain(..self.at);
            self.at = 0;
        }
        Ok(Some(frame))
    }

    #[cfg(test)]
    /// Bytes received that are not a whole frame yet.
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.at
    }
}

// ── Plain values ─────────────────────────────────────────────────────────────

pub(crate) fn token_bytes(token: TokenId) -> Vec<u8> {
    <[u8; 15]>::from(token).to_vec()
}

pub(crate) fn token_from(bytes: &[u8]) -> Result<TokenId, WireError> {
    let bytes: [u8; 15] = bytes
        .try_into()
        .map_err(|_| WireError::Invalid("token id"))?;
    TokenId::try_from(bytes).map_err(|_| WireError::Invalid("token id"))
}

pub(crate) fn pair_to_wire((offered, requested): Pair) -> proto::DirectedPair {
    proto::DirectedPair {
        offered: token_bytes(offered),
        requested: token_bytes(requested),
    }
}

pub(crate) fn pair_from(pair: Option<&proto::DirectedPair>) -> Result<Pair, WireError> {
    let pair = pair.ok_or(WireError::Missing("pair"))?;
    Ok((token_from(&pair.offered)?, token_from(&pair.requested)?))
}

pub(crate) fn digest_to_wire(pair: Pair, digest: u128) -> proto::PairDigest {
    proto::PairDigest {
        pair: Some(pair_to_wire(pair)),
        digest: digest.to_le_bytes().to_vec(),
    }
}

pub(crate) fn digest_from(digest: &proto::PairDigest) -> Result<(Pair, u128), WireError> {
    let bytes: [u8; 16] = digest
        .digest
        .as_slice()
        .try_into()
        .map_err(|_| WireError::Invalid("digest"))?;
    Ok((pair_from(digest.pair.as_ref())?, u128::from_le_bytes(bytes)))
}

pub(crate) fn order_to_wire(entry: &BookEntry<u64>) -> proto::Order {
    proto::Order {
        id: entry.id,
        rate_requested: entry.rate.requested,
        rate_offered: entry.rate.offered,
        priority: entry.priority,
        min_fill_step: entry.min_fill_step,
    }
}

/// An order of `pair`. Zero amounts are refused: no live order has one, and
/// the quote code divides by them.
pub(crate) fn order_from(pair: Pair, order: &proto::Order) -> Result<BookEntry<u64>, WireError> {
    if order.rate_requested == 0 || order.rate_offered == 0 {
        return Err(WireError::Invalid("order amount"));
    }
    Ok(BookEntry {
        id: order.id,
        pair,
        rate: RateKey::new(order.rate_requested, order.rate_offered),
        priority: order.priority,
        min_fill_step: order.min_fill_step,
    })
}

pub(crate) fn price_to_wire(price: BatchPrice) -> proto::Price {
    proto::Price {
        quote_units: price.quote_units.to_be_bytes::<32>().to_vec(),
        base_units: price.base_units.to_be_bytes::<32>().to_vec(),
    }
}

pub(crate) fn price_from(price: Option<&proto::Price>) -> Result<BatchPrice, WireError> {
    let price = price.ok_or(WireError::Missing("price"))?;
    let units = |bytes: &[u8]| {
        (bytes.len() == 32)
            .then(|| U256::from_be_slice(bytes))
            .ok_or(WireError::Invalid("price"))
    };
    BatchPrice::new(units(&price.quote_units)?, units(&price.base_units)?)
        .map_err(|_| WireError::Invalid("price"))
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn decimals_from(value: u32) -> Result<u8, WireError> {
    u8::try_from(value).map_err(|_| WireError::Invalid("decimals"))
}

// ── Startup context ──────────────────────────────────────────────────────────

fn rules_to_wire(rules: PairRules) -> proto::PairRules {
    proto::PairRules {
        band_bps: u32::from(rules.band_bps),
        quote_ttl_ms: rules.quote_ttl.map(millis),
        reference_amount: rules.reference_amount.map(|amount| amount.to_string()),
    }
}

fn rules_from(rules: Option<&proto::PairRules>) -> Result<PairRules, WireError> {
    let rules = rules.ok_or(WireError::Missing("pair rules"))?;
    let reference_amount = rules
        .reference_amount
        .as_deref()
        .map(str::parse::<Decimal>)
        .transpose()
        .map_err(|_| WireError::Invalid("reference amount"))?;
    Ok(PairRules {
        band_bps: u16::try_from(rules.band_bps).map_err(|_| WireError::Invalid("band"))?,
        quote_ttl: rules.quote_ttl_ms.map(Duration::from_millis),
        reference_amount,
    })
}

/// What the solver loaded at startup: tokens, the market plan, answer terms.
#[derive(Clone, Debug)]
pub struct Context {
    pub tokens: Vec<RegisteredTokenRow>,
    pub plan: MarketPlan,
    pub terms: AnswerTerms,
}

pub(crate) fn context_to_wire(context: &Context) -> proto::Context {
    let plan = &context.plan;
    let terms = &context.terms;
    proto::Context {
        tokens: context
            .tokens
            .iter()
            .map(|row| proto::Token {
                id: row.token_id.clone(),
                decimals: row.decimals.and_then(|d| u32::try_from(d).ok()),
                ticker: row.ticker.clone(),
            })
            .collect(),
        assets: plan
            .tokens()
            .filter_map(|token| {
                Some(proto::AssetMapping {
                    token: token_bytes(token),
                    asset: plan.asset_code(token)?.to_string(),
                })
            })
            .collect(),
        clearing: plan
            .clearing_markets()
            .iter()
            .map(|market| proto::ClearingMarket {
                name: market.name.clone(),
                base: token_bytes(market.base),
                quote: token_bytes(market.quote),
                symbol: market.symbol.to_string(),
                rules: Some(rules_to_wire(market.rules)),
            })
            .collect(),
        valuation_quote: plan.valuation_quote().to_string(),
        terms: Some(proto::Terms {
            vs_currency: terms.vs_currency.clone(),
            precision: terms.precision.clone(),
            matching_trigger_ms: terms.swap_matching_trigger_ms,
            sync_ms: terms.swap_sync_ms,
            proving_ms: terms.swap_proving_ms,
            block_ms: terms.swap_block_ms,
            offmarket_tolerance_bps: terms.swap_offmarket_tolerance_bps,
            clearing_fee_ppm: terms.clearing_fee_ppm,
        }),
    }
}

pub(crate) fn context_from(context: Option<&proto::Context>) -> Result<Context, WireError> {
    let context = context.ok_or(WireError::Missing("context"))?;
    let tokens = context
        .tokens
        .iter()
        .map(|token| {
            token_from(&token.id)?;
            Ok(RegisteredTokenRow {
                token_id: token.id.clone(),
                decimals: token
                    .decimals
                    .map(|d| decimals_from(d).map(i32::from))
                    .transpose()?,
                ticker: token.ticker.clone(),
            })
        })
        .collect::<Result<_, WireError>>()?;
    let assets = context
        .assets
        .iter()
        .map(|mapping| {
            let asset =
                AssetCode::parse(&mapping.asset).map_err(|_| WireError::Invalid("asset code"))?;
            Ok((token_from(&mapping.token)?, asset))
        })
        .collect::<Result<Vec<_>, WireError>>()?;
    let clearing = context
        .clearing
        .iter()
        .map(|market| {
            Ok(ClearingMarket {
                name: market.name.clone(),
                base: token_from(&market.base)?,
                quote: token_from(&market.quote)?,
                symbol: Symbol::parse(&market.symbol).map_err(|_| WireError::Invalid("symbol"))?,
                rules: rules_from(market.rules.as_ref())?,
            })
        })
        .collect::<Result<Vec<_>, WireError>>()?;
    let quote = AssetCode::parse(&context.valuation_quote)
        .map_err(|_| WireError::Invalid("valuation quote"))?;
    let plan =
        MarketPlan::new(assets, clearing, quote).map_err(|_| WireError::Invalid("market plan"))?;
    let terms = context.terms.as_ref().ok_or(WireError::Missing("terms"))?;
    // Terms a solver's own config check would refuse: no arithmetic on them
    // may overflow on the receiving side.
    let longest = Duration::from_secs(600).as_millis() as u64;
    if terms.clearing_fee_ppm >= crate::clearing::PPM_DENOMINATOR
        || terms.offmarket_tolerance_bps > 10_000
        || [
            terms.matching_trigger_ms,
            terms.sync_ms,
            terms.proving_ms,
            terms.block_ms,
        ]
        .iter()
        .any(|&ms| ms > longest)
    {
        return Err(WireError::Invalid("terms"));
    }
    Ok(Context {
        tokens,
        plan,
        terms: AnswerTerms {
            vs_currency: terms.vs_currency.clone(),
            precision: terms.precision.clone(),
            swap_matching_trigger_ms: terms.matching_trigger_ms,
            swap_sync_ms: terms.sync_ms,
            swap_proving_ms: terms.proving_ms,
            swap_block_ms: terms.block_ms,
            swap_offmarket_tolerance_bps: terms.offmarket_tolerance_bps,
            clearing_fee_ppm: terms.clearing_fee_ppm,
        },
    })
}

// ── Prices ───────────────────────────────────────────────────────────────────

pub(crate) fn markets_to_wire(markets: &Markets, ttl: Duration) -> proto::Markets {
    let parts = markets.parts();
    proto::Markets {
        symbols: parts.symbols.iter().map(ToString::to_string).collect(),
        pairs: parts
            .pairs
            .iter()
            .map(|&((base, quote), source)| proto::ConfirmedPair {
                base: token_bytes(base),
                quote: token_bytes(quote),
                symbol: source.symbol as u32,
                reverse: source.orientation == Orientation::Reverse,
                base_decimals: u32::from(source.base_decimals),
                quote_decimals: u32::from(source.quote_decimals),
                rules: Some(rules_to_wire(source.rules)),
            })
            .collect(),
        valuations: parts
            .valuation
            .iter()
            .map(|&(token, symbol)| proto::Valuation {
                token: token_bytes(token),
                symbol: symbol.map(|index| index as u32),
            })
            .collect(),
        ttl_ms: millis(ttl),
    }
}

pub(crate) fn markets_from(wire: &proto::Markets) -> Result<(Markets, Duration), WireError> {
    let symbols = wire
        .symbols
        .iter()
        .map(|symbol| Symbol::parse(symbol).map_err(|_| WireError::Invalid("symbol")))
        .collect::<Result<_, _>>()?;
    let pairs = wire
        .pairs
        .iter()
        .map(|pair| {
            let source = PairSource {
                symbol: pair.symbol as usize,
                orientation: if pair.reverse {
                    Orientation::Reverse
                } else {
                    Orientation::Direct
                },
                base_decimals: decimals_from(pair.base_decimals)?,
                quote_decimals: decimals_from(pair.quote_decimals)?,
                rules: rules_from(pair.rules.as_ref())?,
            };
            Ok(((token_from(&pair.base)?, token_from(&pair.quote)?), source))
        })
        .collect::<Result<_, WireError>>()?;
    let valuation = wire
        .valuations
        .iter()
        .map(|valuation| {
            Ok((
                token_from(&valuation.token)?,
                valuation.symbol.map(|index| index as usize),
            ))
        })
        .collect::<Result<_, WireError>>()?;
    let parts = MarketsParts {
        symbols,
        pairs,
        valuation,
    };
    let markets = Markets::from_parts(parts).ok_or(WireError::Invalid("markets"))?;
    Ok((markets, Duration::from_millis(wire.ttl_ms)))
}

/// A symbol's state, its age taken at `now`.
pub(crate) fn quote_to_wire(
    symbol: usize,
    quote: &SymbolQuote,
    now: std::time::Instant,
) -> proto::SymbolQuote {
    let quote = match *quote {
        SymbolQuote::Missing => proto::symbol_quote::Quote::Missing(proto::Missing {}),
        SymbolQuote::Invalid { update_id } => {
            proto::symbol_quote::Quote::InvalidUpdateId(update_id)
        }
        SymbolQuote::Valid(valid) => proto::symbol_quote::Quote::Valid(proto::ValidQuote {
            update_id: valid.update_id,
            mid: valid.mid.to_string(),
            age_ms: millis(now.saturating_duration_since(valid.received_at)),
        }),
    };
    proto::SymbolQuote {
        symbol: symbol as u32,
        quote: Some(quote),
    }
}

/// A symbol's state; a valid quote is dated `age` plus `delay` before
/// `arrived`.
pub(crate) fn quote_from(
    quote: &proto::SymbolQuote,
    arrived: std::time::Instant,
    delay: Duration,
) -> Result<(usize, SymbolQuote), WireError> {
    let state = match quote.quote.as_ref().ok_or(WireError::Missing("quote"))? {
        proto::symbol_quote::Quote::Missing(_) => SymbolQuote::Missing,
        proto::symbol_quote::Quote::InvalidUpdateId(update_id) => SymbolQuote::Invalid {
            update_id: *update_id,
        },
        proto::symbol_quote::Quote::Valid(valid) => {
            let mid: Decimal = valid.mid.parse().map_err(|_| WireError::Invalid("mid"))?;
            let age = Duration::from_millis(valid.age_ms).saturating_add(delay);
            // Older than this clock can date: fail closed, as no quote.
            match arrived.checked_sub(age) {
                Some(received_at) => SymbolQuote::Valid(Quote {
                    update_id: valid.update_id,
                    mid,
                    received_at,
                }),
                None => SymbolQuote::Missing,
            }
        }
    };
    Ok((quote.symbol as usize, state))
}

// ── Remembered prices and settlement times ───────────────────────────────────

pub(crate) fn remembered_to_wire(
    pair: Pair,
    remembered: &Remembered,
    now: tokio::time::Instant,
) -> proto::RememberedPrice {
    proto::RememberedPrice {
        pair: Some(pair_to_wire(pair)),
        limit: Some(price_to_wire(remembered.limit)),
        empty_for_ms: remembered
            .empty_since
            .map(|since| millis(now.saturating_duration_since(since))),
    }
}

/// A pair's remembered price; `None` for the memory when its empty time is
/// older than this clock can date (it has long expired: forget it).
pub(crate) fn remembered_from(
    remembered: &proto::RememberedPrice,
    arrived: tokio::time::Instant,
    delay: Duration,
) -> Result<(Pair, Option<Remembered>), WireError> {
    let pair = pair_from(remembered.pair.as_ref())?;
    let limit = price_from(remembered.limit.as_ref())?;
    let empty_since = match remembered.empty_for_ms {
        None => None,
        Some(ms) => match arrived.checked_sub(Duration::from_millis(ms).saturating_add(delay)) {
            Some(since) => Some(since),
            None => return Ok((pair, None)),
        },
    };
    Ok((pair, Some(Remembered { limit, empty_since })))
}

pub(crate) fn samples_to_wire(pair: Pair, samples: &VecDeque<Sample>) -> proto::PairSamples {
    proto::PairSamples {
        pair: Some(pair_to_wire(pair)),
        samples: samples
            .iter()
            .map(|sample| proto::Sample {
                at_unix: sample.at_unix,
                duration_secs: sample.duration_secs,
            })
            .collect(),
    }
}

pub(crate) fn samples_from(
    samples: &proto::PairSamples,
) -> Result<(Pair, VecDeque<Sample>), WireError> {
    Ok((
        pair_from(samples.pair.as_ref())?,
        samples
            .samples
            .iter()
            .map(|sample| Sample {
                at_unix: sample.at_unix,
                duration_secs: sample.duration_secs,
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests;
