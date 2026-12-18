//! External liquidity routing: hand unmatched notes to allow-listed external
//! DEXes that quote for them, so they self-consume on-chain.
//!
//! - [`select`] — the pure, decimal-correct note-selection math (`select_notes`).
//! - shared channel payloads ([`QuotesSnapshot`], [`RouteBatch`]) below.
//! - [`routing`] — dispatch and RFQ reservations over the worker's shared book.
//!
//! The websocket wire protocol lives in the standalone `pswap-lp-sdk` crate
//! (`pswap_lp_sdk::protocol`) — the same definition external LPs import, so the
//! contract can't drift between the two sides.

mod routing;
pub mod select;
pub mod server;

pub use routing::Routing;
pub use select::{select_notes, Pair, Pick, Quote, Rate};
pub use server::{spawn_router_thread, RouterConfig};

use crate::types::{Amount, OrderId, TokenId};
use std::collections::HashMap;

/// Identifier for an external DEX connection (assigned by the router).
pub type DexId = u64;

/// One unmatched note offered to the DEXes: its pair and its amounts.
#[derive(Debug, Clone)]
pub struct Order {
    pub id: OrderId,
    pub offered_token: TokenId,
    pub requested_token: TokenId,
    /// Total offered amount.
    pub offered: Amount,
    /// Total requested amount.
    pub requested: Amount,
}

/// Latest standing quotes from all connected DEXes, **grouped by pair** and each
/// list sorted by rate (`supply/demand`) descending — most generous first.
/// Published by the router on the `quotes` watch channel and read (filtered by
/// freshness) by the matcher each tick. The per-pair grouping + rate sort is done
/// once on quote change (see `router::server`), so the matcher reads it ready.
pub type QuotesSnapshot = HashMap<Pair, Vec<Quote>>;

/// A batch of notes the matcher sends the router to deliver to DEXes, over the
/// `route` mpsc channel using a nonblocking reservation (never blocks the tick).
#[derive(Clone, Debug)]
pub struct RouteBatch {
    pub items: Vec<RoutedNote>,
}

/// One note to deliver to one DEX over its websocket connection.
#[derive(Clone, Debug)]
pub struct RoutedNote {
    pub dex: DexId,
    pub note_id: OrderId,
    /// requested-token amount the DEX should fill.
    pub fill: Amount,
    /// The quote's pair — the router drops the used quote so it isn't re-hit.
    pub pair: Pair,
    /// Serialized PSWAP note bytes for the DEX to consume on-chain.
    pub note_bytes: Vec<u8>,
}
