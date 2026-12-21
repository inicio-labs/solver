//! The receiving end's copy of what the feed carries, built from frames: the
//! book (keyed by feed numbers, with price levels), the prices, the
//! remembered makers' prices and the settlement times. The quote host keeps
//! one and answers from it; tests keep one to check the solver's side.
//!
//! A snapshot builds a copy from nothing; batches move it on. A batch whose
//! range does not start right after the copy's seq is a gap, and a batch or
//! snapshot after which a pair's digest differs from the solver's is a
//! mismatch: either way the copy must not be used again, and the connection
//! starts over from a snapshot.

use std::sync::Arc;
use std::time::{Duration, Instant};

use thiserror::Error;

use super::proto::{self, frame::Kind};
use super::wire::{self, WireError};
use crate::book_feed::QuoteBook;
use crate::book_feed::{BookBatch, BookCopy, OrderState};
use crate::price::{Markets, PriceSnapshot, SymbolQuote};
use crate::swap_eta::{RememberedPrices, SettlementStats};

/// Why a frame cannot be applied.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CopyError {
    #[error(transparent)]
    Wire(#[from] WireError),
    /// A batch or heartbeat that does not follow the copy's seq.
    #[error("frame for seq {got} after seq {have}")]
    Gap { have: u64, got: u64 },
    /// A pair differs from the solver's book after the frame.
    #[error("a pair's digest differs from the solver's")]
    Mismatch,
    /// A frame that does not belong here (a batch during a snapshot, ...).
    #[error("unexpected {0} frame")]
    Unexpected(&'static str),
}

/// When a frame arrived, on both clocks, and how much later than the
/// earliest frame of its session (the feed's lag): ages on the wire are
/// counted from when the solver built the frame.
#[derive(Clone, Copy, Debug)]
pub struct Arrival {
    pub at: Instant,
    pub at_tokio: tokio::time::Instant,
    pub delay: Duration,
}

impl Arrival {
    #[cfg(test)]
    pub fn now(delay: Duration) -> Self {
        Self {
            at: Instant::now(),
            at_tokio: tokio::time::Instant::now(),
            delay,
        }
    }
}

/// What a `Hello` says about the solver process that sent it.
#[derive(Debug, Clone)]
pub struct Hello {
    pub protocol: u32,
    pub network: String,
    pub owner_epoch: u64,
    pub nonce: u64,
    pub build: String,
    pub context: wire::Context,
}

impl Hello {
    pub fn read(hello: &proto::Hello) -> Result<Self, WireError> {
        let session = hello
            .session
            .as_ref()
            .ok_or(WireError::Missing("session"))?;
        Ok(Self {
            protocol: hello.protocol,
            network: hello.network.clone(),
            owner_epoch: session.owner_epoch,
            nonce: session.nonce,
            build: hello.build.clone(),
            context: wire::context_from(hello.context.as_ref())?,
        })
    }

    /// The session, as `(owner_epoch, nonce)`.
    pub fn session(&self) -> (u64, u64) {
        (self.owner_epoch, self.nonce)
    }
}

/// Which of the copy's parts a frame changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Changed {
    pub book: bool,
    pub prices: bool,
    pub remembered: bool,
    pub stats: bool,
}

impl Changed {
    pub fn all() -> Self {
        Self {
            book: true,
            prices: true,
            remembered: true,
            stats: true,
        }
    }

    fn of(state: &proto::State) -> Self {
        Self {
            book: false,
            prices: state.markets.is_some() || !state.quotes.is_empty(),
            remembered: !state.remembered.is_empty() || !state.forgotten.is_empty(),
            stats: !state.settlements.is_empty() || state.executor_accepting.is_some(),
        }
    }
}

/// The book, prices, remembered prices and settlement times at `seq`.
#[derive(Debug, Clone)]
pub struct FeedCopy {
    pub(crate) book: BookCopy<u64>,
    markets: Arc<Markets>,
    ttl: Duration,
    quotes: Vec<SymbolQuote>,
    remembered: RememberedPrices,
    stats: SettlementStats,
    seq: u64,
}

impl FeedCopy {
    fn empty(seq: u64) -> Self {
        Self {
            book: BookCopy::with_levels(),
            markets: Arc::new(Markets::default()),
            ttl: Duration::ZERO,
            quotes: Vec::new(),
            remembered: RememberedPrices::new(),
            stats: SettlementStats::default(),
            seq,
        }
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Live orders held.
    pub fn orders(&self) -> usize {
        self.book.len()
    }

    /// The book as the price API reads it: levels and queues.
    pub fn book(&self) -> QuoteBook {
        self.book.quote_book()
    }

    pub fn prices(&self) -> PriceSnapshot {
        PriceSnapshot::from_parts(Arc::clone(&self.markets), self.quotes.clone(), self.ttl)
            .expect("the copy keeps one quote per symbol")
    }

    pub fn remembered(&self) -> RememberedPrices {
        self.remembered.clone()
    }

    pub fn stats(&self) -> SettlementStats {
        self.stats.clone()
    }

    /// Apply the non-order state a frame carries.
    fn apply_state(&mut self, state: &proto::State, arrival: Arrival) -> Result<(), WireError> {
        if let Some(markets) = &state.markets {
            let (markets, ttl) = wire::markets_from(markets)?;
            self.quotes = vec![SymbolQuote::Missing; markets.symbols().len()];
            self.markets = Arc::new(markets);
            self.ttl = ttl;
        }
        for quote in &state.quotes {
            let (index, quote) = wire::quote_from(quote, arrival.at, arrival.delay)?;
            *self
                .quotes
                .get_mut(index)
                .ok_or(WireError::Invalid("quote symbol"))? = quote;
        }
        for memory in &state.remembered {
            match wire::remembered_from(memory, arrival.at_tokio, arrival.delay)? {
                (pair, Some(memory)) => self.remembered.insert(pair, memory),
                (pair, None) => self.remembered.remove(&pair),
            };
        }
        for pair in &state.forgotten {
            self.remembered.remove(&wire::pair_from(Some(pair))?);
        }
        for samples in &state.settlements {
            let (pair, samples) = wire::samples_from(samples)?;
            self.stats.set_samples(pair, samples);
        }
        if let Some(accepting) = state.executor_accepting {
            self.stats.executor_accepting = accepting;
        }
        Ok(())
    }

    /// Apply `batch` (a [`proto::Batch`]) or check a heartbeat; what changed.
    /// A failed batch may leave the copy half applied: drop it.
    pub fn apply(&mut self, frame: &proto::Frame, arrival: Arrival) -> Result<Changed, CopyError> {
        match frame.kind.as_ref() {
            Some(Kind::Batch(batch)) => self.apply_batch(batch, arrival),
            Some(Kind::Heartbeat(beat)) if beat.seq == self.seq => Ok(Changed::default()),
            Some(Kind::Heartbeat(beat)) => Err(CopyError::Gap {
                have: self.seq,
                got: beat.seq,
            }),
            Some(Kind::Hello(_)) => Err(CopyError::Unexpected("hello")),
            Some(_) => Err(CopyError::Unexpected("snapshot")),
            None => Err(WireError::Missing("frame").into()),
        }
    }

    fn apply_batch(
        &mut self,
        batch: &proto::Batch,
        arrival: Arrival,
    ) -> Result<Changed, CopyError> {
        if self.seq.checked_add(1) != Some(batch.from_seq) || batch.to_seq < batch.from_seq {
            return Err(CopyError::Gap {
                have: self.seq,
                got: batch.from_seq,
            });
        }
        let mut orders = Vec::new();
        for pair_orders in &batch.live {
            let pair = wire::pair_from(pair_orders.pair.as_ref())?;
            for order in &pair_orders.orders {
                orders.push(OrderState::Live(wire::order_from(pair, order)?));
            }
        }
        orders.extend(batch.gone.iter().map(|&id| OrderState::Gone(id)));
        let digests = batch
            .digests
            .iter()
            .map(wire::digest_from)
            .collect::<Result<_, _>>()?;
        // The copy works out which pairs it changed and wants a digest for
        // each, not only for the pairs the batch lists.
        let applied = self.book.apply(&BookBatch { orders, digests });
        if applied.mismatched > 0 {
            return Err(CopyError::Mismatch);
        }
        let mut changed = Changed::default();
        if let Some(state) = &batch.state {
            self.apply_state(state, arrival)?;
            changed = Changed::of(state);
        }
        changed.book =
            !batch.live.is_empty() || !batch.gone.is_empty() || !batch.digests.is_empty();
        self.seq = batch.to_seq;
        Ok(changed)
    }
}

/// A snapshot arriving frame by frame.
#[derive(Debug)]
pub struct SnapshotBuilder {
    copy: FeedCopy,
    expected: u32,
    received: u32,
}

impl SnapshotBuilder {
    /// Start from a [`proto::SnapshotBegin`].
    pub fn begin(begin: &proto::SnapshotBegin, arrival: Arrival) -> Result<Self, CopyError> {
        let mut copy = FeedCopy::empty(begin.seq);
        copy.apply_state(
            begin.state.as_ref().ok_or(WireError::Missing("state"))?,
            arrival,
        )?;
        Ok(Self {
            copy,
            expected: begin.pairs,
            received: 0,
        })
    }

    /// Add the next frame: `Ok(Some(copy))` once the snapshot is complete
    /// and every pair's digest is the solver's.
    pub fn add(&mut self, frame: &proto::Frame) -> Result<Option<FeedCopy>, CopyError> {
        match frame.kind.as_ref() {
            Some(Kind::SnapshotPair(pair)) => {
                let orders = pair.orders.as_ref().ok_or(WireError::Missing("orders"))?;
                let pair = wire::pair_from(orders.pair.as_ref())?;
                for order in &orders.orders {
                    let entry = wire::order_from(pair, order)?;
                    if self.copy.book.get(&entry.id).is_some() {
                        return Err(WireError::Invalid("order id").into());
                    }
                    self.copy.book.insert(entry);
                }
                self.received += 1;
                if self.received > self.expected {
                    return Err(CopyError::Unexpected("snapshot pair"));
                }
                Ok(None)
            }
            Some(Kind::SnapshotEnd(end)) => {
                if end.seq != self.copy.seq || self.received != self.expected {
                    return Err(CopyError::Unexpected("snapshot end"));
                }
                let sent = end
                    .digests
                    .iter()
                    .map(wire::digest_from)
                    .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
                let held: std::collections::HashMap<_, _> = self.copy.book.digests().collect();
                if sent != held {
                    return Err(CopyError::Mismatch);
                }
                Ok(Some(std::mem::replace(&mut self.copy, FeedCopy::empty(0))))
            }
            Some(Kind::Hello(_)) => Err(CopyError::Unexpected("hello")),
            Some(_) => Err(CopyError::Unexpected("batch")),
            None => Err(WireError::Missing("frame").into()),
        }
    }
}

#[cfg(test)]
mod tests;
