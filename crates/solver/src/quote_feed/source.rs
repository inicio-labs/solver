//! The solver's feed thread.
//!
//! It is the only reader of the matcher's [`BookBatch`]es. Each round (at
//! most every [`ROUND_INTERVAL`], as soon as a batch, a price or a settlement
//! time arrives) it applies what arrived to [`FeedState`]: its copy of the
//! book, keyed by feed numbers instead of note IDs, the latest prices, the
//! remembered makers' prices (worked out here, on the solver's clock) and the
//! settlement times, and marks what changed for every quote host connection
//! (a test can also have it publish the book and remembered prices, to run
//! a price API on the solver's own state).
//!
//! Each configured endpoint has a writer: it connects, sends a `Hello` and a
//! snapshot, then whenever a round changed something one `Batch` with the
//! latest state of everything changed since its last frame (rounds that come
//! while a write is in progress merge into the next frame), and a
//! `Heartbeat` after a quiet second. It never reads the socket. A write that
//! makes no progress for [`WRITE_STALL`], or fails, drops the connection; the
//! writer reconnects with backoff and starts again from a snapshot. A writer
//! that panics is restarted. Nothing a quote host does can slow the matcher:
//! the thread has its own runtime, a lower priority, and the matcher's
//! channel never waits on it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use miden_protocol::note::NoteId;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::proto::{self, frame::Kind};
use super::wire::{self, Context};
use crate::book_feed::{BookBatch, BookCopy, OrderState, Pair};
use crate::matching::types::SwapBookSnapshot;
use crate::price::PriceSnapshot;
use crate::price_api::remember_prices;
use crate::swap_eta::{RememberedPrices, SettlementStats};

/// Book changes are applied at most this often (the old in-process mirror's
/// pace); a change arriving later than this after the last one is applied
/// at once.
pub(crate) const ROUND_INTERVAL: Duration = Duration::from_millis(250);
/// Rounds with only price or settlement changes run at most this often.
const PRICE_ROUND: Duration = Duration::from_millis(100);
/// A connection that has this many order states pending (it cannot keep up
/// with the book) is dropped; it comes back with a snapshot.
const PENDING_CAP: usize = 250_000;
/// Orders per `SnapshotPair` frame: about 2 MB, far under the frame limit.
const SNAPSHOT_CHUNK: usize = 50_000;
/// A connection with nothing to send gets a heartbeat after this long.
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(1);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// A write that makes no progress for this long drops the connection. Not a
/// limit on a whole frame: a large snapshot on a slow link still gets through.
pub(crate) const WRITE_STALL: Duration = Duration::from_secs(5);
/// Unacknowledged data older than this makes the kernel close the connection.
const USER_TIMEOUT: Duration = Duration::from_secs(10);
/// The receive buffer the solver asks for: it never reads.
const RECEIVE_BUFFER: u32 = 4096;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A connection that lasted this long resets the backoff.
const STABLE: Duration = Duration::from_secs(30);

/// Feed number for a `Gone` of a note the copy never held: an order the
/// matcher's index took in and let go within one step is sent `Gone` without
/// ever having been sent `Live`. Applying it counts as applied (the backlog
/// gauge) and changes nothing.
const UNKNOWN: u64 = u64::MAX;

/// What every `Hello` of this solver process says.
#[derive(Clone, Debug)]
pub struct Session {
    pub network: String,
    pub owner_epoch: u64,
    pub nonce: u64,
    pub build: String,
    pub context: Context,
}

impl Session {
    pub(crate) fn hello(&self) -> proto::Frame {
        proto::Frame {
            kind: Some(Kind::Hello(proto::Hello {
                protocol: wire::PROTOCOL,
                network: self.network.clone(),
                session: Some(proto::Session {
                    owner_epoch: self.owner_epoch,
                    nonce: self.nonce,
                }),
                build: self.build.clone(),
                context: Some(wire::context_to_wire(&self.context)),
            })),
        }
    }
}

/// What changed since a connection's last frame, by key; the values are read
/// from [`FeedState`] when the frame is built, so they are the latest.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Touched {
    pub(crate) orders: HashSet<u64>,
    pub(crate) pairs: HashSet<Pair>,
    pub(crate) markets: bool,
    pub(crate) quotes: BTreeSet<usize>,
    pub(crate) remembered: HashSet<Pair>,
    pub(crate) settlements: HashSet<Pair>,
    pub(crate) accepting: bool,
    /// A connection's pending set grew past [`PENDING_CAP`].
    pub(crate) overflowed: bool,
}

impl Touched {
    pub(crate) fn is_empty(&self) -> bool {
        self.orders.is_empty()
            && self.pairs.is_empty()
            && !self.markets
            && self.quotes.is_empty()
            && self.remembered.is_empty()
            && self.settlements.is_empty()
            && !self.accepting
    }

    fn merge(&mut self, other: &Touched) {
        self.orders.extend(&other.orders);
        self.pairs.extend(&other.pairs);
        self.markets |= other.markets;
        self.quotes.extend(&other.quotes);
        self.remembered.extend(&other.remembered);
        self.settlements.extend(&other.settlements);
        self.accepting |= other.accepting;
    }
}

/// What a round changed, for a price API on the solver's own state (tests)
/// and the writers.
#[derive(Debug, Default)]
pub(crate) struct Round {
    /// The new book and remembered prices, when the book changed.
    pub(crate) published: Option<(Arc<RememberedPrices>, Arc<SwapBookSnapshot>)>,
    /// Whether anything changed (the round counter moved).
    pub(crate) advanced: bool,
}

/// The feed thread's state, shared by its round loop and its writers.
#[derive(Debug)]
pub struct FeedState {
    /// The matcher's book, orders named by feed numbers, with price levels.
    book: BookCopy<u64>,
    /// The feed number of each order in `book`.
    ids: HashMap<NoteId, u64>,
    next_id: u64,
    prices: Arc<PriceSnapshot>,
    remembered: RememberedPrices,
    stats: Arc<SettlementStats>,
    /// The levels published last, the "before" of the next round.
    published: Arc<SwapBookSnapshot>,
    /// Rounds that changed something.
    seq: u64,
    started: Instant,
    /// Per open connection, what it has not been sent.
    pending: HashMap<u64, Touched>,
    next_connection: u64,
    /// The matcher's digest of each pair this copy differs on (a bug,
    /// logged by the copy). Quote hosts get the matcher's, so their check
    /// fails and they answer `not_ready` instead of from a wrong book.
    out_of_step: HashMap<Pair, u128>,
}

impl FeedState {
    pub fn new(prices: Arc<PriceSnapshot>, stats: Arc<SettlementStats>) -> Self {
        Self {
            book: BookCopy::with_levels(),
            ids: HashMap::new(),
            next_id: 0,
            prices,
            remembered: RememberedPrices::new(),
            stats,
            published: Arc::new(SwapBookSnapshot::default()),
            seq: 0,
            started: Instant::now(),
            pending: HashMap::new(),
            next_connection: 0,
            out_of_step: HashMap::new(),
        }
    }

    /// The digest a quote host must find for `pair`: the matcher's.
    fn digest(&self, pair: Pair) -> u128 {
        self.out_of_step
            .get(&pair)
            .copied()
            .unwrap_or_else(|| self.book.digest(pair))
    }

    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }

    #[cfg(test)]
    pub(crate) fn book(&self) -> &BookCopy<u64> {
        &self.book
    }

    #[cfg(test)]
    pub(crate) fn remembered(&self) -> &RememberedPrices {
        &self.remembered
    }

    /// Name `batch`'s orders by feed number: a new number for an order not
    /// held, the held one's for a state of it, and the held one's (forgotten
    /// after) for its `Gone`.
    fn translate(&mut self, batch: BookBatch, touched: &mut HashSet<u64>) -> BookBatch<u64> {
        let orders = batch
            .orders
            .into_iter()
            .map(|state| match state {
                OrderState::Live(entry) => {
                    let id = *self.ids.entry(entry.id).or_insert_with(|| {
                        self.next_id += 1;
                        self.next_id
                    });
                    touched.insert(id);
                    OrderState::Live(entry.with_id(id))
                }
                OrderState::Gone(note) => match self.ids.remove(&note) {
                    Some(id) => {
                        touched.insert(id);
                        OrderState::Gone(id)
                    }
                    None => OrderState::Gone(UNKNOWN),
                },
            })
            .collect();
        BookBatch {
            orders,
            digests: batch.digests,
        }
    }

    /// Apply what arrived since the last round.
    pub(crate) fn round(
        &mut self,
        batches: Vec<BookBatch>,
        prices: Arc<PriceSnapshot>,
        stats: Arc<SettlementStats>,
        fee_ppm: u32,
        now: tokio::time::Instant,
    ) -> Round {
        let mut touched = Touched::default();
        // The book, checked against the matcher's digests.
        for batch in batches {
            let batch = self.translate(batch, &mut touched.orders);
            touched.pairs.extend(self.book.apply(&batch).touched);
            for &(pair, matcher) in &batch.digests {
                if self.book.digest(pair) == matcher {
                    self.out_of_step.remove(&pair);
                } else {
                    self.out_of_step.insert(pair, matcher);
                }
            }
        }
        // Prices: every symbol when the markets changed, else those whose
        // state did.
        if !Arc::ptr_eq(&prices, &self.prices) {
            if Arc::ptr_eq(prices.markets_arc(), self.prices.markets_arc()) {
                let old = self.prices.symbol_quotes();
                touched.quotes.extend(
                    prices
                        .symbol_quotes()
                        .iter()
                        .enumerate()
                        .filter(|&(index, quote)| old.get(index) != Some(quote))
                        .map(|(index, _)| index),
                );
            } else {
                touched.markets = true;
                touched.quotes.extend(0..prices.symbol_quotes().len());
            }
            self.prices = prices;
        }
        // Settlement times: each pair whose samples changed.
        if !Arc::ptr_eq(&stats, &self.stats) {
            touched.settlements.extend(
                stats
                    .pairs()
                    .filter(|(pair, samples)| self.stats.samples(pair) != Some(*samples))
                    .map(|(pair, _)| *pair),
            );
            touched.accepting = stats.executor_accepting != self.stats.executor_accepting;
            self.stats = stats;
        }
        // The book changed: remember the makers' prices of the pairs it
        // touched, then publish both.
        let mut published = None;
        if !touched.pairs.is_empty() {
            let directions: HashSet<Pair> = touched
                .pairs
                .iter()
                .flat_map(|&(x, y)| [(x, y), (y, x)])
                .collect();
            let before: HashMap<Pair, _> = directions
                .iter()
                .map(|pair| (*pair, self.remembered.get(pair).copied()))
                .collect();
            let book = Arc::new(self.book.snapshot());
            remember_prices(
                &mut self.remembered,
                &self.published,
                &book,
                &self.prices,
                fee_ppm,
                &touched.pairs,
                now,
            );
            touched.remembered.extend(
                before
                    .into_iter()
                    .filter(|(pair, old)| self.remembered.get(pair) != old.as_ref())
                    .map(|(pair, _)| pair),
            );
            self.published = Arc::clone(&book);
            published = Some((Arc::new(self.remembered.clone()), book));
        }
        let advanced = !touched.is_empty();
        if advanced {
            self.seq += 1;
            for pending in self.pending.values_mut() {
                // Once over the cap only the flag is kept: the connection is
                // dropped and comes back with a snapshot, so what it missed
                // needs no memory, even while one of its writes takes long.
                if pending.overflowed {
                    continue;
                }
                pending.merge(&touched);
                if pending.orders.len() > PENDING_CAP {
                    *pending = Touched {
                        overflowed: true,
                        ..Touched::default()
                    };
                }
            }
        }
        Round {
            published,
            advanced,
        }
    }

    /// Count the applied order states as seen by quotes (the backlog gauge).
    pub(crate) fn publish_applied(&self) {
        self.book.publish_applied();
    }

    /// A new connection; it has been sent nothing.
    pub(crate) fn register(&mut self) -> u64 {
        self.next_connection += 1;
        self.pending
            .insert(self.next_connection, Touched::default());
        self.next_connection
    }

    pub(crate) fn unregister(&mut self, connection: u64) {
        self.pending.remove(&connection);
    }

    fn sent_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// The non-order state: all of it, or only `keys`.
    fn state(&self, keys: Option<&Touched>) -> proto::State {
        let now = Instant::now();
        let tokio_now = tokio::time::Instant::now();
        let quotes = self.prices.symbol_quotes();
        let mut state = proto::State::default();
        if keys.is_none_or(|keys| keys.markets) {
            state.markets = Some(wire::markets_to_wire(
                self.prices.markets(),
                self.prices.ttl(),
            ));
        }
        let indices: Vec<usize> = match keys {
            None => (0..quotes.len()).collect(),
            Some(keys) => keys.quotes.iter().copied().collect(),
        };
        state.quotes = indices
            .into_iter()
            .filter_map(|index| Some(wire::quote_to_wire(index, quotes.get(index)?, now)))
            .collect();
        let remembered: Vec<Pair> = match keys {
            None => self.remembered.keys().copied().collect(),
            Some(keys) => keys.remembered.iter().copied().collect(),
        };
        for pair in remembered {
            match self.remembered.get(&pair) {
                Some(memory) => state
                    .remembered
                    .push(wire::remembered_to_wire(pair, memory, tokio_now)),
                None => state.forgotten.push(wire::pair_to_wire(pair)),
            }
        }
        state.settlements = self
            .stats
            .pairs()
            .filter(|(pair, _)| keys.is_none_or(|keys| keys.settlements.contains(*pair)))
            .map(|(pair, samples)| wire::samples_to_wire(*pair, samples))
            .collect();
        if keys.is_none_or(|keys| keys.accepting) {
            state.executor_accepting = Some(self.stats.executor_accepting);
        }
        state
    }

    /// Live orders grouped by pair.
    fn grouped<'a>(
        &self,
        entries: impl Iterator<Item = &'a crate::book_feed::BookEntry<u64>>,
    ) -> Vec<proto::PairOrders> {
        let mut by_pair: BTreeMap<Pair, Vec<proto::Order>> = BTreeMap::new();
        for entry in entries {
            by_pair
                .entry(entry.pair)
                .or_default()
                .push(wire::order_to_wire(entry));
        }
        by_pair
            .into_iter()
            .map(|(pair, orders)| proto::PairOrders {
                pair: Some(wire::pair_to_wire(pair)),
                orders,
            })
            .collect()
    }

    /// `hello` and a full snapshot for `connection`, appended to `out`; what
    /// it had pending is dropped (the snapshot holds it). The snapshot's seq.
    pub(crate) fn snapshot(
        &mut self,
        connection: u64,
        hello: &proto::Frame,
        out: &mut Vec<u8>,
    ) -> u64 {
        if let Some(pending) = self.pending.get_mut(&connection) {
            *pending = Touched::default();
        }
        wire::encode(hello, out);
        // A large pair goes in several frames, each well under the frame
        // limit (the receiver adds them up).
        let chunks: Vec<proto::PairOrders> = self
            .grouped(self.book.entries())
            .into_iter()
            .flat_map(|pair_orders| {
                let pair = pair_orders.pair;
                pair_orders
                    .orders
                    .chunks(SNAPSHOT_CHUNK)
                    .map(|orders| proto::PairOrders {
                        pair: pair.clone(),
                        orders: orders.to_vec(),
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let begin = proto::SnapshotBegin {
            seq: self.seq,
            sent_ms: self.sent_ms(),
            state: Some(self.state(None)),
            pairs: u32::try_from(chunks.len()).unwrap_or(u32::MAX),
        };
        wire::encode(&frame(Kind::SnapshotBegin(begin)), out);
        for orders in chunks {
            let pair = proto::SnapshotPair {
                orders: Some(orders),
            };
            wire::encode(&frame(Kind::SnapshotPair(pair)), out);
        }
        let mut digests: Vec<_> = self
            .book
            .digests()
            .map(|(pair, _)| pair)
            .chain(self.out_of_step.keys().copied())
            .collect::<HashSet<_>>()
            .into_iter()
            .map(|pair| (pair, self.digest(pair)))
            .filter(|&(_, digest)| digest != 0)
            .collect();
        digests.sort_unstable_by_key(|&(pair, _)| pair);
        let end = proto::SnapshotEnd {
            seq: self.seq,
            digests: digests
                .into_iter()
                .map(|(pair, digest)| wire::digest_to_wire(pair, digest))
                .collect(),
        };
        wire::encode(&frame(Kind::SnapshotEnd(end)), out);
        self.seq
    }

    /// The next frame for `connection`, whose copy is at seq `last`: a batch
    /// of everything changed since, or a heartbeat when nothing did.
    pub(crate) fn next_frame(
        &mut self,
        connection: u64,
        last: &mut u64,
        out: &mut Vec<u8>,
    ) -> Result<(), Disconnect> {
        let keys = self
            .pending
            .get_mut(&connection)
            .map(std::mem::take)
            .unwrap_or_default();
        if keys.overflowed {
            return Err(Disconnect::Overflowed);
        }
        if keys.is_empty() {
            let beat = proto::Heartbeat {
                seq: *last,
                sent_ms: self.sent_ms(),
            };
            wire::encode(&frame(Kind::Heartbeat(beat)), out);
            return Ok(());
        }
        let live = self.grouped(keys.orders.iter().filter_map(|id| self.book.get(id)));
        let mut gone: Vec<u64> = keys
            .orders
            .iter()
            .copied()
            .filter(|id| self.book.get(id).is_none())
            .collect();
        gone.sort_unstable();
        let mut pairs: Vec<Pair> = keys.pairs.iter().copied().collect();
        pairs.sort_unstable();
        let batch = proto::Batch {
            from_seq: *last + 1,
            to_seq: self.seq,
            sent_ms: self.sent_ms(),
            live,
            gone,
            digests: pairs
                .into_iter()
                .map(|pair| wire::digest_to_wire(pair, self.digest(pair)))
                .collect(),
            state: Some(self.state(Some(&keys))),
        };
        *last = self.seq;
        let before = out.len();
        wire::encode(&frame(Kind::Batch(batch)), out);
        // A batch the receiver would refuse (a step of millions of orders):
        // start the connection over; its snapshot comes in chunks.
        if out.len() - before > wire::MAX_FRAME_BYTES {
            return Err(Disconnect::Overflowed);
        }
        Ok(())
    }
}

fn frame(kind: Kind) -> proto::Frame {
    proto::Frame { kind: Some(kind) }
}

/// The state, even after a writer panicked while holding it: a panic leaves
/// only that connection's pending set half-built, and it is dropped with it.
fn lock(state: &Mutex<FeedState>) -> MutexGuard<'_, FeedState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

// ── Round loop ───────────────────────────────────────────────────────────────

/// What the feed thread reads.
pub struct Inputs {
    pub batches: mpsc::UnboundedReceiver<BookBatch>,
    pub prices: watch::Receiver<Arc<PriceSnapshot>>,
    pub stats: watch::Receiver<Arc<SettlementStats>>,
    /// The matcher's clearing fee, for the remembered prices' walk.
    pub fee_ppm: u32,
}

/// Where a round's book levels and remembered prices are published, for a
/// price API answering from the solver's own state (tests).
pub struct Outputs {
    pub book: watch::Sender<Arc<SwapBookSnapshot>>,
    pub remembered: watch::Sender<Arc<RememberedPrices>>,
}

/// Run rounds until the matcher stops or `cancel` fires. Each round's new
/// seq goes to `seq_tx`, which wakes the writers.
pub(crate) async fn run_rounds(
    mut inputs: Inputs,
    state: Arc<Mutex<FeedState>>,
    outputs: Option<Outputs>,
    seq_tx: watch::Sender<u64>,
    cancel: CancellationToken,
) {
    let _up = metrics::Up::new();
    let (mut prices_open, mut stats_open) = (true, true);
    let mut queued = Vec::new();
    // When the next round may apply book changes: the old mirror's pace.
    let mut book_ready_at = tokio::time::Instant::now();
    loop {
        if queued.is_empty() {
            tokio::select! {
                batch = inputs.batches.recv() => match batch {
                    Some(batch) => queued.push(batch),
                    None => return,
                },
                changed = inputs.prices.changed(), if prices_open => prices_open = changed.is_ok(),
                changed = inputs.stats.changed(), if stats_open => stats_open = changed.is_ok(),
                () = cancel.cancelled() => return,
            }
        }
        while let Ok(batch) = inputs.batches.try_recv() {
            queued.push(batch);
        }
        // Book changes at most once per round interval, at once when the
        // last book round is that old: price and settlement rounds in
        // between do not delay them.
        if !queued.is_empty() && tokio::time::Instant::now() < book_ready_at {
            tokio::select! {
                () = tokio::time::sleep_until(book_ready_at) => {}
                () = cancel.cancelled() => return,
            }
            while let Ok(batch) = inputs.batches.try_recv() {
                queued.push(batch);
            }
        }
        let book_round = !queued.is_empty();
        let prices = inputs.prices.borrow_and_update().clone();
        let stats = inputs.stats.borrow_and_update().clone();
        let (round, seq) = {
            let mut state = lock(&state);
            let round = state.round(
                std::mem::take(&mut queued),
                prices,
                stats,
                inputs.fee_ppm,
                tokio::time::Instant::now(),
            );
            (round, state.seq())
        };
        if let Some((remembered, book)) = round.published {
            if let Some(outputs) = &outputs {
                // The remembered prices first: a handler reading the book
                // first never sees older ones.
                outputs.remembered.send_replace(remembered);
                outputs.book.send_replace(book);
            }
            // Counted once frames can carry them: the backlog is what the
            // copy still misses.
            lock(&state).publish_applied();
        }
        if round.advanced {
            seq_tx.send_replace(seq);
        }
        if book_round {
            book_ready_at = tokio::time::Instant::now() + ROUND_INTERVAL;
        }
        // At most one price or settlement round per PRICE_ROUND; a book
        // batch ends the pause.
        tokio::select! {
            () = tokio::time::sleep(PRICE_ROUND) => {}
            batch = inputs.batches.recv() => match batch {
                Some(batch) => queued.push(batch),
                None => return,
            },
            () = cancel.cancelled() => return,
        }
    }
}

// ── Writers ──────────────────────────────────────────────────────────────────

/// Why a connection ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum Disconnect {
    ConnectFailed,
    WriteStalled,
    WriteFailed,
    /// Too many order states pending: the connection cannot keep up.
    Overflowed,
    Panicked,
}

/// Write all of `bytes`, failing when a write makes no progress for
/// [`WRITE_STALL`].
async fn write_frames(stream: &mut TcpStream, bytes: &[u8]) -> Result<(), Disconnect> {
    let mut at = 0;
    while at < bytes.len() {
        match tokio::time::timeout(WRITE_STALL, stream.write(&bytes[at..])).await {
            Err(_) => return Err(Disconnect::WriteStalled),
            Ok(Err(_) | Ok(0)) => return Err(Disconnect::WriteFailed),
            Ok(Ok(written)) => at += written,
        }
    }
    metrics::sent(bytes.len());
    Ok(())
}

/// Resolve `endpoint` again and connect to its first address that answers,
/// each address within [`CONNECT_TIMEOUT`].
async fn connect(endpoint: &str) -> io::Result<TcpStream> {
    let timed_out = |what| io::Error::new(io::ErrorKind::TimedOut, what);
    let addresses = tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::lookup_host(endpoint))
        .await
        .map_err(|_| timed_out("name lookup timed out"))??;
    let mut last = io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    let mut stream = None;
    for address in addresses {
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        let _ = socket.set_recv_buffer_size(RECEIVE_BUFFER);
        match tokio::time::timeout(CONNECT_TIMEOUT, socket.connect(address)).await {
            Ok(Ok(connected)) => {
                stream = Some(connected);
                break;
            }
            Ok(Err(error)) => last = error,
            Err(_) => last = timed_out("connect timed out"),
        }
    }
    let stream = stream.ok_or(last)?;
    let _ = stream.set_nodelay(true);
    set_user_timeout(&stream);
    Ok(stream)
}

#[cfg(target_os = "linux")]
fn set_user_timeout(stream: &TcpStream) {
    use std::os::fd::AsRawFd;
    let millis = USER_TIMEOUT.as_millis() as libc::c_uint;
    // SAFETY: a valid socket and a pointer to a c_uint of the given size.
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&millis as *const libc::c_uint).cast(),
            std::mem::size_of::<libc::c_uint>() as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn set_user_timeout(_: &TcpStream) {
    let _ = USER_TIMEOUT;
}

/// Removes a connection's pending set however the connection ends.
struct Registered<'a> {
    state: &'a Mutex<FeedState>,
    connection: u64,
}

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        lock(self.state).unregister(self.connection);
    }
}

/// One connection: a snapshot, then a frame per change or heartbeat.
async fn serve(
    stream: &mut TcpStream,
    state: &Mutex<FeedState>,
    hello: &proto::Frame,
    seq: &mut watch::Receiver<u64>,
    cancel: &CancellationToken,
) -> Result<(), Disconnect> {
    let mut out = Vec::new();
    // Registered first, so a panic while building the snapshot still
    // removes the connection's pending set.
    let registered = Registered {
        state,
        connection: lock(state).register(),
    };
    let mut last = {
        let mut guard = lock(state);
        // Rounds before the snapshot are in it.
        seq.borrow_and_update();
        guard.snapshot(registered.connection, hello, &mut out)
    };
    metrics::snapshot();
    write_frames(stream, &out).await?;
    loop {
        tokio::select! {
            changed = seq.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
            () = tokio::time::sleep(HEARTBEAT) => {}
            () = cancel.cancelled() => return Ok(()),
        }
        if out.capacity() > 4 << 20 {
            // Do not keep a snapshot-sized buffer for good.
            out = Vec::new();
        }
        out.clear();
        lock(state).next_frame(registered.connection, &mut last, &mut out)?;
        #[cfg(test)]
        if take_injected_panic(hello) {
            panic!("a writer panic, injected by a test");
        }
        write_frames(stream, &out).await?;
    }
}

/// Session nonces whose writers a test wants to panic: the next frame such
/// a writer would write panics it instead. Keyed by the session, so a test
/// never panics another test's writer.
#[cfg(test)]
pub(crate) static PANIC_NEXT_WRITE: Mutex<Vec<u64>> = Mutex::new(Vec::new());

/// Panic the writers of the session with `nonce` once, at their next frame.
#[cfg(test)]
pub(crate) fn inject_writer_panic(nonce: u64) {
    PANIC_NEXT_WRITE.lock().unwrap().push(nonce);
}

#[cfg(test)]
fn take_injected_panic(hello: &proto::Frame) -> bool {
    let Some(proto::frame::Kind::Hello(hello)) = &hello.kind else {
        return false;
    };
    let Some(nonce) = hello.session.as_ref().map(|session| session.nonce) else {
        return false;
    };
    let mut nonces = PANIC_NEXT_WRITE.lock().unwrap_or_else(|e| e.into_inner());
    match nonces.iter().position(|&wanted| wanted == nonce) {
        Some(at) => {
            nonces.swap_remove(at);
            true
        }
        None => false,
    }
}

/// Keep a connection to `endpoint` open until `cancel` fires.
async fn run_endpoint(
    endpoint: String,
    state: Arc<Mutex<FeedState>>,
    hello: proto::Frame,
    mut seq: watch::Receiver<u64>,
    cancel: CancellationToken,
) {
    let mut backoff = BACKOFF_MIN;
    while !cancel.is_cancelled() {
        match connect(&endpoint).await {
            Ok(mut stream) => {
                let opened = Instant::now();
                metrics::connected(&endpoint, true);
                tracing::info!(%endpoint, "quote feed connected");
                let ended = serve(&mut stream, &state, &hello, &mut seq, &cancel).await;
                metrics::connected(&endpoint, false);
                if let Err(reason) = ended {
                    metrics::disconnected(&endpoint, reason);
                    tracing::warn!(%endpoint, ?reason, "quote feed connection dropped");
                }
                if opened.elapsed() >= STABLE {
                    backoff = BACKOFF_MIN;
                }
            }
            Err(error) => {
                metrics::disconnected(&endpoint, Disconnect::ConnectFailed);
                tracing::debug!(%endpoint, %error, "quote feed cannot connect");
            }
        }
        // Up to a quarter less, so two solvers do not retry in step.
        let jitter = rand::random_range(0.75..=1.0);
        tokio::select! {
            () = tokio::time::sleep(backoff.mul_f64(jitter)) => {}
            () = cancel.cancelled() => return,
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// Run `endpoint`'s writer, restarting it after a panic.
async fn supervise(
    endpoint: String,
    state: Arc<Mutex<FeedState>>,
    hello: proto::Frame,
    seq: watch::Receiver<u64>,
    cancel: CancellationToken,
) {
    loop {
        let writer = tokio::spawn(run_endpoint(
            endpoint.clone(),
            Arc::clone(&state),
            hello.clone(),
            seq.clone(),
            cancel.clone(),
        ));
        match writer.await {
            Err(error) if error.is_panic() => {
                metrics::connected(&endpoint, false);
                metrics::disconnected(&endpoint, Disconnect::Panicked);
                tracing::error!(%endpoint, "quote feed writer panicked; restarting it");
                tokio::select! {
                    () = tokio::time::sleep(BACKOFF_MIN) => {}
                    () = cancel.cancelled() => return,
                }
            }
            _ => return,
        }
    }
}

// ── Thread ───────────────────────────────────────────────────────────────────

/// Where the feed goes and what its `Hello` says: given only when
/// `[quote_feed]` is on.
#[derive(Clone, Debug)]
pub struct Sending {
    pub endpoints: Vec<String>,
    pub session: Session,
}

/// Start the feed thread. It runs until the matcher stops or `cancel`
/// fires, outside the solver's shutdown join: nothing waits for it. Without
/// `sending` it sends nothing and only keeps its copy (and the backlog gauge).
pub fn spawn_feed_thread(
    sending: Option<Sending>,
    inputs: Inputs,
    cancel: CancellationToken,
) -> io::Result<()> {
    spawn(sending, inputs, None, cancel)
}

/// [`spawn_feed_thread`], also publishing the copy's book and remembered
/// prices to `outputs` (tests that read them).
#[cfg(test)]
pub(crate) fn spawn_feed_thread_with(
    sending: Option<Sending>,
    inputs: Inputs,
    outputs: Outputs,
    cancel: CancellationToken,
) -> io::Result<()> {
    spawn(sending, inputs, Some(outputs), cancel)
}

fn spawn(
    sending: Option<Sending>,
    inputs: Inputs,
    outputs: Option<Outputs>,
    cancel: CancellationToken,
) -> io::Result<()> {
    let sending = sending.map(|sending| (sending.endpoints, sending.session.hello()));
    let state = Arc::new(Mutex::new(FeedState::new(
        inputs.prices.borrow().clone(),
        inputs.stats.borrow().clone(),
    )));
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("quote-feed".into())
        .spawn(move || {
            if sending.is_some() {
                lower_priority();
            }
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                    return;
                }
            };
            let _ = ready_tx.send(Ok(()));
            runtime.block_on(async move {
                let (seq_tx, seq_rx) = watch::channel(0);
                let mut writers = Vec::new();
                if let Some((endpoints, hello)) = sending {
                    for endpoint in endpoints {
                        tracing::info!(%endpoint, "quote feed sending");
                        writers.push(tokio::spawn(supervise(
                            endpoint,
                            Arc::clone(&state),
                            hello.clone(),
                            seq_rx.clone(),
                            cancel.clone(),
                        )));
                    }
                }
                run_rounds(inputs, state, outputs, seq_tx, cancel).await;
                for writer in writers {
                    writer.abort();
                }
            });
        })?;
    // Its runtime is built before startup goes on.
    ready_rx
        .recv()
        .map_err(|_| io::Error::other("the quote feed thread stopped at start"))?
}

/// The feed thread gives way to the matcher and the executor when the host
/// is busy.
#[cfg(target_os = "linux")]
fn lower_priority() {
    // SAFETY: plain system calls on the calling thread.
    unsafe {
        let thread = libc::gettid();
        libc::setpriority(libc::PRIO_PROCESS as _, thread as libc::id_t, 10);
    }
}

#[cfg(not(target_os = "linux"))]
fn lower_priority() {}

// ── Metrics ──────────────────────────────────────────────────────────────────

pub(crate) mod metrics {
    use std::collections::BTreeMap;
    use std::fmt::Write;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;

    use strum::IntoEnumIterator;

    use super::Disconnect;

    #[derive(Default)]
    struct Endpoint {
        connected: bool,
        connects: u64,
        disconnects: BTreeMap<&'static str, u64>,
    }

    static ENDPOINTS: Mutex<BTreeMap<String, Endpoint>> = Mutex::new(BTreeMap::new());
    /// The feed thread's round loop runs.
    static UP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    /// Marks the round loop up while it lives; a panic or exit marks it down
    /// (the book copy then stops moving, and quote hosts go stale).
    pub(super) struct Up;

    impl Up {
        pub(super) fn new() -> Self {
            UP.store(true, Ordering::Relaxed);
            Self
        }
    }

    impl Drop for Up {
        fn drop(&mut self) {
            UP.store(false, Ordering::Relaxed);
            if std::thread::panicking() {
                tracing::error!("quote feed round loop panicked; the book copy no longer moves");
            }
        }
    }
    static BYTES: AtomicU64 = AtomicU64::new(0);
    static FRAMES_WRITTEN: AtomicU64 = AtomicU64::new(0);
    static SNAPSHOTS: AtomicU64 = AtomicU64::new(0);

    fn with(endpoint: &str, change: impl FnOnce(&mut Endpoint)) {
        let mut endpoints = ENDPOINTS.lock().unwrap_or_else(|e| e.into_inner());
        change(endpoints.entry(endpoint.to_owned()).or_default());
    }

    pub(super) fn connected(endpoint: &str, up: bool) {
        with(endpoint, |stats| {
            if up {
                stats.connects += 1;
            }
            stats.connected = up;
        });
    }

    pub(super) fn disconnected(endpoint: &str, reason: Disconnect) {
        with(endpoint, |stats| {
            *stats.disconnects.entry(reason.into()).or_default() += 1;
        });
    }

    pub(super) fn sent(bytes: usize) {
        BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
        FRAMES_WRITTEN.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn snapshot() {
        SNAPSHOTS.fetch_add(1, Ordering::Relaxed);
    }

    /// Append the feed's metrics to a Prometheus text page.
    pub(crate) fn render(body: &mut String) {
        let endpoints = ENDPOINTS.lock().unwrap_or_else(|e| e.into_inner());
        for (name, stats) in endpoints.iter() {
            let _ = writeln!(
                body,
                "solver_quote_feed_connected{{endpoint=\"{name}\"}} {}",
                u8::from(stats.connected)
            );
        }
        for (name, stats) in endpoints.iter() {
            let _ = writeln!(
                body,
                "solver_quote_feed_connects_total{{endpoint=\"{name}\"}} {}",
                stats.connects
            );
        }
        for (name, stats) in endpoints.iter() {
            for reason in Disconnect::iter() {
                let reason: &'static str = reason.into();
                let _ = writeln!(
                    body,
                    "solver_quote_feed_disconnects_total{{endpoint=\"{name}\",reason=\"{reason}\"}} {}",
                    stats.disconnects.get(reason).copied().unwrap_or(0)
                );
            }
        }
        let _ = writeln!(
            body,
            "solver_quote_feed_up {}\n\
             solver_quote_feed_sent_bytes_total {}\n\
             solver_quote_feed_writes_total {}\n\
             solver_quote_feed_snapshots_total {}",
            u8::from(UP.load(Ordering::Relaxed)),
            BYTES.load(Ordering::Relaxed),
            FRAMES_WRITTEN.load(Ordering::Relaxed),
            SNAPSHOTS.load(Ordering::Relaxed),
        );
    }
}

#[cfg(test)]
mod tests;
