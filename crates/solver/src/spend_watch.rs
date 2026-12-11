//! Spend watch: one watcher of the order notes' nullifiers.
//!
//! Every order the solver writes passes one door: [`PgPool::write_book_with`],
//! the maker intake round, and the boot load of every open order. Each sends
//! the order's note here as a watch, live or not, so a stopped or waiting
//! order is watched too. The watcher never reads the database.
//!
//! Each round it reads the chain tip once. When a new block is there, it asks
//! the node which watched nullifiers were spent: notes it watched before from
//! the block after the last one it checked, less 100 blocks of overlap
//! (1,000 every 300th scan), new
//! notes from the block they landed in (asked from the node by note ID), both
//! up to that tip. A spent note's order is marked
//! spent through `write_book`, the same write and maker report as every other
//! spend path, only when the order is active, stopped or waiting: an order in
//! a settlement belongs to the executor, which confirms it by our transaction
//! or releases it after checking its note. Either way the note stops being
//! watched: a closed order is always a spent note, so no "unwatch" is needed.
//!
//! A database write that fails for a moment is retried first next round. A
//! node that fails only delays the next round. A fatal write error stops the
//! solver, like every other writer. A round counts for readiness only when
//! every check in it worked: while new notes keep failing their first check,
//! `/readyz` turns unready like for any other failure.
//!
//! [`PgPool::write_book_with`]: crate::db::postgres_pool::PgPool::write_book_with

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use miden_client::rpc::domain::nullifier::NullifierUpdate;
use miden_client::rpc::{NodeRpcClient, RpcError};
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteId, Nullifier};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::db::{self, DbPool};
use crate::types::{now_unix, BookOrder, BookUpdate};

/// Blocks the scan of watched notes re-reads before the last block checked.
/// A node behind a load balancer can answer a sync from a replica behind the
/// tip it reported; the client's pager stops at the replica's own tip without
/// saying so. Re-reading costs a few index probes per watched prefix and
/// finds nothing new when nothing was missed.
const OVERLAP_BLOCKS: u32 = 100;
/// Every `DEEP_EVERY_SCANS` scans of watched notes, the overlap is
/// `DEEP_OVERLAP_BLOCKS` instead: a slow safety net for a replica further
/// behind, or a page the node got wrong.
const DEEP_OVERLAP_BLOCKS: u32 = 1_000;
const DEEP_EVERY_SCANS: u32 = 300;
/// New notes one round checks, at most. Bounds one scan's pages (the client
/// gives up after 1,000 pages per prefix chunk) when boot or a burst sends
/// many at once; the rest wait for the next rounds.
const FRESH_PER_ROUND: usize = 1_000;

/// Notes to watch: each order's note ID and nullifier, computed from the same
/// note bytes as the order ID.
pub(crate) type Watches = Vec<(NoteId, Nullifier)>;

/// The watches of `orders`.
pub(crate) fn watches_of<'a>(orders: impl IntoIterator<Item = &'a BookOrder>) -> Watches {
    orders
        .into_iter()
        .map(|order| (order.id(), order.note.nullifier()))
        .collect()
}

/// The watches of `notes`.
pub(crate) fn watches_of_notes<'a>(notes: impl IntoIterator<Item = &'a Note>) -> Watches {
    notes
        .into_iter()
        .map(|note| (note.id(), note.nullifier()))
        .collect()
}

/// Where watches enter: one per solver, shared by the pool and its intake
/// session. Closed (every send a no-op) until the watcher opens it, so tests
/// and tools that run no watcher pay nothing.
#[derive(Clone, Default)]
pub(crate) struct Door(Arc<OnceLock<mpsc::UnboundedSender<Watches>>>);

impl Door {
    /// Opens the door and returns the watcher's inbox. Unbounded: a writer
    /// holds the publication lock while it sends, so a full inbox would stop
    /// every book write behind a slow watcher. Its depth is a gauge.
    pub(crate) fn open(&self) -> Option<mpsc::UnboundedReceiver<Watches>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.0.set(tx).ok().map(|()| rx)
    }

    /// Sends `watches` to the watcher, if one runs.
    pub(crate) fn send(&self, watches: Watches) {
        if watches.is_empty() {
            return;
        }
        if let Some(tx) = self.0.get() {
            // Counted before the send, so the watcher never subtracts first.
            let count = watches.len() as u64;
            INBOX.fetch_add(count, Ordering::Relaxed);
            if tx.send(watches).is_err() {
                INBOX.fetch_sub(count, Ordering::Relaxed);
            }
        }
    }
}

/// What the watcher asks the node. Production uses the node RPC client;
/// unit tests use a scripted chain.
#[async_trait]
pub(crate) trait SpendChain: Send + Sync {
    /// The latest block.
    async fn tip(&self) -> Result<BlockNumber, RpcError>;

    /// Spends in `from..=to` whose nullifier has one of `prefixes` (16 bits).
    /// The answer can hold other nullifiers with the same prefix.
    async fn spends(
        &self,
        prefixes: &[u16],
        from: BlockNumber,
        to: BlockNumber,
    ) -> Result<Vec<NullifierUpdate>, RpcError>;

    /// The block each of `notes` landed in; a note not in a block yet is
    /// left out.
    async fn landed(&self, notes: &[NoteId]) -> Result<HashMap<NoteId, BlockNumber>, RpcError>;
}

#[async_trait]
impl SpendChain for Arc<dyn NodeRpcClient> {
    async fn tip(&self) -> Result<BlockNumber, RpcError> {
        let (header, _) = self.get_block_header_by_number(None, false).await?;
        Ok(header.block_num())
    }

    async fn spends(
        &self,
        prefixes: &[u16],
        from: BlockNumber,
        to: BlockNumber,
    ) -> Result<Vec<NullifierUpdate>, RpcError> {
        // The client splits the prefixes by the node's limit and pages
        // through the block range.
        self.sync_nullifiers(prefixes, from, to).await
    }

    async fn landed(&self, notes: &[NoteId]) -> Result<HashMap<NoteId, BlockNumber>, RpcError> {
        // Private notes come back too, without their details: the inclusion
        // proof is all this needs. The client splits the IDs by the node's
        // limit.
        Ok(self
            .get_notes_by_id(notes)
            .await?
            .into_iter()
            .map(|note| (note.id(), note.inclusion_proof().location().block_num()))
            .collect())
    }
}

/// The watcher's memory: what it watches and how far it has checked.
#[derive(Default)]
pub(crate) struct Watcher {
    /// Notes checked at least once, up to `checked_to`.
    watched: HashMap<Nullifier, NoteId>,
    /// Notes not checked yet: their first check reads from the block they
    /// landed in.
    fresh: HashMap<Nullifier, NoteId>,
    /// The last block every note in `watched` was checked to.
    checked_to: Option<BlockNumber>,
    /// Scans of watched notes so far, for the deep overlap.
    watched_scans: u32,
}

/// What one round of checks found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Round {
    /// The tip checked to; `None` when the node had no new block.
    pub tip: Option<BlockNumber>,
    /// Watched notes found spent, in no particular order.
    pub spent: Vec<NoteId>,
    /// The scan of new notes failed; they wait for the next round. The scan
    /// of watched notes still counts.
    pub fresh_failed: Option<String>,
}

impl Watcher {
    /// Adds watches. A note watched already keeps its place.
    pub(crate) fn add(&mut self, watches: Watches) {
        for (note_id, nullifier) in watches {
            if !self.watched.contains_key(&nullifier) {
                self.fresh.insert(nullifier, note_id);
            }
        }
    }

    pub(crate) fn watched(&self) -> usize {
        self.watched.len() + self.fresh.len()
    }

    /// One round: read the tip once, then check watched notes from the last
    /// block checked (less the overlap), then up to [`FRESH_PER_ROUND`] new
    /// notes from the block each landed in, both up to that tip. Each scan is committed on its
    /// own: a failing scan of new notes never stops the checks of watched
    /// ones. A failure of the tip read or of the watched scan leaves
    /// everything as it was, so the next round repeats the checks. A tip below
    /// the last block checked (a node behind) skips the round: checking up to
    /// it could not move the cursor forward.
    pub(crate) async fn check(&mut self, chain: &dyn SpendChain) -> Result<Round, RpcError> {
        let tip = chain.tip().await?;
        if let Some(checked_to) = self.checked_to {
            if tip < checked_to || (tip == checked_to && self.fresh.is_empty()) {
                return Ok(Round::default());
            }
        }
        let mut spent = Vec::new();
        if let Some(checked_to) = self.checked_to.filter(|checked_to| tip > *checked_to) {
            if !self.watched.is_empty() {
                let scans = self.watched_scans.wrapping_add(1);
                let overlap = if scans.is_multiple_of(DEEP_EVERY_SCANS) {
                    DEEP_OVERLAP_BLOCKS
                } else {
                    OVERLAP_BLOCKS
                };
                let from = BlockNumber::from(
                    checked_to
                        .as_u32()
                        .saturating_add(1)
                        .saturating_sub(overlap)
                        .max(BlockNumber::GENESIS.as_u32()),
                );
                let found = chain.spends(&prefixes(&self.watched), from, tip).await?;
                self.watched_scans = scans;
                for nullifier in matching(&found, &self.watched) {
                    spent.extend(self.watched.remove(&nullifier));
                }
            }
            self.checked_to = Some(tip);
        }
        let mut fresh_failed = None;
        if !self.fresh.is_empty() {
            let batch: HashMap<Nullifier, NoteId> = {
                let keys: Vec<Nullifier> =
                    self.fresh.keys().take(FRESH_PER_ROUND).copied().collect();
                keys.into_iter()
                    .filter_map(|key| self.fresh.remove_entry(&key))
                    .collect()
            };
            match self.check_fresh(chain, &batch, tip).await {
                Ok(hits) => {
                    for (nullifier, note_id) in batch {
                        if hits.contains(&nullifier) {
                            spent.push(note_id);
                        } else {
                            self.watched.insert(nullifier, note_id);
                        }
                    }
                    // The batch is now checked to the tip, like the rest.
                    self.checked_to = Some(self.checked_to.map_or(tip, |checked| checked.max(tip)));
                }
                Err(error) => {
                    self.fresh.extend(batch);
                    fresh_failed = Some(error.to_string());
                }
            }
        }
        Ok(Round {
            tip: Some(tip),
            spent,
            fresh_failed,
        })
    }

    /// The first check of a batch of new notes: where each landed, then one
    /// scan from the earliest of those blocks to `tip`. A note cannot be
    /// spent before it lands, so nothing earlier needs reading. A note the
    /// node does not know is not in a block up to `tip` (or a little before,
    /// on a replica behind): it starts at `tip` less the overlap. No start is
    /// later than that, whatever the node says. Returns the nullifiers spent.
    async fn check_fresh(
        &self,
        chain: &dyn SpendChain,
        batch: &HashMap<Nullifier, NoteId>,
        tip: BlockNumber,
    ) -> Result<HashSet<Nullifier>, RpcError> {
        let ids: Vec<NoteId> = batch.values().copied().collect();
        let landed = chain.landed(&ids).await?;
        let latest = tip.as_u32().saturating_sub(OVERLAP_BLOCKS);
        let from = ids
            .iter()
            .map(|id| {
                landed
                    .get(id)
                    .map_or(latest, |block| block.as_u32().min(latest))
            })
            .min()
            .unwrap_or(latest);
        let found = chain
            .spends(&prefixes(batch), BlockNumber::from(from), tip)
            .await?;
        Ok(matching(&found, batch).into_iter().collect())
    }
}

fn prefixes(notes: &HashMap<Nullifier, NoteId>) -> Vec<u16> {
    notes
        .keys()
        .map(Nullifier::prefix)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// The watched nullifiers among `found`: a prefix also matches other notes'
/// nullifiers, so only exact matches count.
fn matching(found: &[NullifierUpdate], notes: &HashMap<Nullifier, NoteId>) -> Vec<Nullifier> {
    found
        .iter()
        .map(|update| update.nullifier)
        .filter(|nullifier| notes.contains_key(nullifier))
        .collect()
}

/// Run the watcher until `cancel`.
pub(crate) async fn run(
    chain: Arc<dyn SpendChain>,
    mut inbox: mpsc::UnboundedReceiver<Watches>,
    pool: DbPool,
    book_tx: mpsc::Sender<BookUpdate>,
    interval: Duration,
    cancel: CancellationToken,
    last_round_unix_seconds: Arc<AtomicU64>,
) {
    let mut watcher = Watcher::default();
    // Spends found but not yet written; retried before any new check.
    let mut unwritten: Vec<NoteId> = Vec::new();
    // The last check of new notes failed: rounds do not count for readiness
    // until one works, so notes that never get their first check show.
    let mut new_notes_failing = false;
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = ticks.tick() => {}
        }
        while let Ok(watches) = inbox.try_recv() {
            INBOX.fetch_sub(watches.len() as u64, Ordering::Relaxed);
            watcher.add(watches);
        }
        if unwritten.is_empty() {
            match watcher.check(chain.as_ref()).await {
                Ok(round) => {
                    new_notes_failing = round.fresh_failed.is_some();
                    if let Some(error) = &round.fresh_failed {
                        NODE_ERRORS.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(%error, "spend watch: check of new notes failed; retrying next round");
                    }
                    if let Some(tip) = round.tip {
                        CHECKED_TO.store(u64::from(tip.as_u32()), Ordering::Relaxed);
                    }
                    SPENDS_FOUND.fetch_add(round.spent.len() as u64, Ordering::Relaxed);
                    unwritten = round.spent;
                }
                Err(error) => {
                    NODE_ERRORS.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(%error, "spend watch: node check failed; retrying next round");
                    WATCHED.store(watcher.watched() as u64, Ordering::Relaxed);
                    continue;
                }
            }
        }
        WATCHED.store(watcher.watched() as u64, Ordering::Relaxed);
        if !unwritten.is_empty() {
            let spends = unwritten.clone();
            let written = pool
                .write_book(&book_tx, move |conn| {
                    let ids: Vec<Vec<u8>> = spends.iter().map(|id| id.to_bytes()).collect();
                    let changed: std::collections::HashSet<Vec<u8>> =
                        db::postgres_db::retire_watched_spends_tx(conn, &ids)?
                            .into_iter()
                            .collect();
                    // Only orders this write closed leave the book here; an
                    // order already closed was removed by whoever closed it.
                    let removed = spends
                        .into_iter()
                        .filter(|id| changed.contains(&id.to_bytes()))
                        .collect();
                    Ok(BookUpdate {
                        removed,
                        active: Vec::new(),
                        maker_updates: Vec::new(),
                    })
                })
                .await;
            match written {
                Ok(()) => unwritten.clear(),
                Err(error) if error.is_transient() && !error.is_fatal() => {
                    tracing::warn!(%error, spends = unwritten.len(), "spend watch: write failed; retrying next round");
                    continue;
                }
                Err(error) => {
                    tracing::error!(%error, "spend watch: write failed; stopping the solver");
                    cancel.cancel();
                    return;
                }
            }
        }
        if !new_notes_failing {
            last_round_unix_seconds.store(now_unix(), Ordering::Relaxed);
        }
    }
    tracing::info!("spend watch cancelled, shutting down");
}

/// Spawn the watcher on its own thread. Its end, a panic included, stops the
/// solver ([`crate::start::spawn_client_thread`]).
pub(crate) fn spawn_spend_watch_thread(
    factory: Arc<dyn crate::client_factory::ClientFactory>,
    inbox: mpsc::UnboundedReceiver<Watches>,
    pool: DbPool,
    book_tx: mpsc::Sender<BookUpdate>,
    interval: Duration,
    cancel: CancellationToken,
    last_round_unix_seconds: Arc<AtomicU64>,
) -> anyhow::Result<(std::thread::JoinHandle<()>, crate::start::ClientReady)> {
    use anyhow::Context;
    let task_cancel = cancel.clone();
    crate::start::spawn_client_thread("spend-watch", cancel, move || async move {
        let rpc = factory.rpc().context("build spend watch rpc")?;
        let chain: Arc<dyn SpendChain> = Arc::new(rpc);
        let task = tokio::task::spawn_local(run(
            chain,
            inbox,
            pool,
            book_tx,
            interval,
            task_cancel,
            last_round_unix_seconds,
        ));
        Ok(vec![("spend-watch", task)])
    })
}

/// Watches waiting in the inbox.
static INBOX: AtomicU64 = AtomicU64::new(0);
/// Notes watched (checked or not yet).
static WATCHED: AtomicU64 = AtomicU64::new(0);
/// The last block checked to.
static CHECKED_TO: AtomicU64 = AtomicU64::new(0);
/// Spends found (each note once).
static SPENDS_FOUND: AtomicU64 = AtomicU64::new(0);
/// Rounds the node failed.
static NODE_ERRORS: AtomicU64 = AtomicU64::new(0);

/// The watcher's lines for `/metrics`.
pub(crate) fn render(body: &mut String, last_round_unix_seconds: u64) {
    use std::fmt::Write;
    let load = Ordering::Relaxed;
    let _ = writeln!(
        body,
        "solver_spend_watch_last_round_timestamp_seconds {last_round_unix_seconds}\n\
         solver_spend_watch_checked_block {}\n\
         solver_spend_watch_watched {}\n\
         solver_spend_watch_inbox {}\n\
         solver_spend_watch_spends_found_total {}\n\
         solver_spend_watch_node_errors_total {}",
        CHECKED_TO.load(load),
        WATCHED.load(load),
        INBOX.load(load),
        SPENDS_FOUND.load(load),
        NODE_ERRORS.load(load),
    );
    for source in SpendSource::ALL {
        let _ = writeln!(
            body,
            "solver_orders_spent_total{{source=\"{}\"}} {}",
            source.label(),
            ORDERS_SPENT[source as usize].load(load),
        );
    }
}

/// Spends of watched notes the watcher has found since the process started,
/// whoever wrote them first.
pub fn spends_found() -> u64 {
    SPENDS_FOUND.load(Ordering::Relaxed)
}

/// Orders `source` changed to spent since the process started.
pub fn orders_spent(source: SpendSource) -> u64 {
    ORDERS_SPENT[source as usize].load(Ordering::Relaxed)
}

/// Who changed an order row to spent: the first path to see the spend. The
/// others find the row closed already and change nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpendSource {
    /// This watcher.
    Watcher,
    /// Ingest's chain sync.
    Ingest,
    /// The maker gateway's note watcher.
    MakerWatcher,
    /// The executor: its own sync, or its checks while confirming or
    /// releasing a settlement.
    Executor,
    /// The check against the chain at startup.
    Startup,
}

/// How many sources there are: the length of every per-source array.
const SOURCES: usize = SpendSource::ALL.len();

impl SpendSource {
    const ALL: [SpendSource; 5] = [
        SpendSource::Watcher,
        SpendSource::Ingest,
        SpendSource::MakerWatcher,
        SpendSource::Executor,
        SpendSource::Startup,
    ];

    fn label(self) -> &'static str {
        match self {
            SpendSource::Watcher => "watcher",
            SpendSource::Ingest => "ingest",
            SpendSource::MakerWatcher => "maker_watcher",
            SpendSource::Executor => "executor",
            SpendSource::Startup => "startup",
        }
    }
}

static ORDERS_SPENT: [AtomicU64; SOURCES] = [const { AtomicU64::new(0) }; SOURCES];

/// Counts `rows` orders `source` changed to spent. Called inside the write's
/// transaction; the count joins `solver_orders_spent_total` only when that
/// transaction commits ([`spends_committed`]), so a write that rolls back
/// and is retried counts once.
pub(crate) fn count_spent(source: SpendSource, rows: usize) {
    if rows > 0 {
        UNCOMMITTED_SPENT.with(|pending| {
            let mut counts = pending.get();
            counts[source as usize] += rows as u64;
            pending.set(counts);
        });
    }
}

thread_local! {
    /// Spends written by the transaction running on this thread, counted
    /// only once it commits: a write that rolls back changed nothing.
    static UNCOMMITTED_SPENT: std::cell::Cell<[u64; SOURCES]> = const { std::cell::Cell::new([0; SOURCES]) };
}

/// The database writer calls this when a transaction commits: its spends
/// join `solver_orders_spent_total`.
pub(crate) fn spends_committed() {
    let counts = UNCOMMITTED_SPENT.with(|pending| pending.replace([0; SOURCES]));
    for (total, count) in ORDERS_SPENT.iter().zip(counts) {
        if count > 0 {
            total.fetch_add(count, Ordering::Relaxed);
        }
    }
}

/// The database writer calls this when a transaction starts or does not
/// commit: its spends are dropped.
pub(crate) fn spends_dropped() {
    UNCOMMITTED_SPENT.with(|pending| pending.set([0; SOURCES]));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A chain whose spends and tip the test sets; it records every query.
    #[derive(Default)]
    struct Chain {
        tip: Mutex<u32>,
        spends: Mutex<Vec<(Nullifier, u32)>>,
        queries: Mutex<Vec<(Vec<u16>, u32, u32)>>,
        fail: Mutex<bool>,
        /// Blocks notes landed in; a note not here is not in a block.
        landed: Mutex<HashMap<NoteId, u32>>,
        lookups: Mutex<Vec<usize>>,
        fail_lookup: Mutex<bool>,
    }

    impl Chain {
        fn at(&self, tip: u32) {
            *self.tip.lock().unwrap() = tip;
        }
        fn spend(&self, nullifier: Nullifier, block: u32) {
            self.spends.lock().unwrap().push((nullifier, block));
        }
        fn queries(&self) -> Vec<(Vec<u16>, u32, u32)> {
            std::mem::take(&mut *self.queries.lock().unwrap())
        }
        fn land(&self, note: NoteId, block: u32) {
            self.landed.lock().unwrap().insert(note, block);
        }
    }

    #[async_trait]
    impl SpendChain for Chain {
        async fn tip(&self) -> Result<BlockNumber, RpcError> {
            if *self.fail.lock().unwrap() {
                return Err(RpcError::ExpectedDataMissing("scripted".into()));
            }
            Ok(BlockNumber::from(*self.tip.lock().unwrap()))
        }
        async fn spends(
            &self,
            prefixes: &[u16],
            from: BlockNumber,
            to: BlockNumber,
        ) -> Result<Vec<NullifierUpdate>, RpcError> {
            self.queries
                .lock()
                .unwrap()
                .push((prefixes.to_vec(), from.as_u32(), to.as_u32()));
            Ok(self
                .spends
                .lock()
                .unwrap()
                .iter()
                .filter(|(nullifier, block)| {
                    prefixes.contains(&nullifier.prefix())
                        && (from.as_u32()..=to.as_u32()).contains(block)
                })
                .map(|(nullifier, block)| NullifierUpdate {
                    nullifier: *nullifier,
                    block_num: BlockNumber::from(*block),
                })
                .collect())
        }
        async fn landed(&self, notes: &[NoteId]) -> Result<HashMap<NoteId, BlockNumber>, RpcError> {
            self.lookups.lock().unwrap().push(notes.len());
            if *self.fail_lookup.lock().unwrap() {
                return Err(RpcError::ExpectedDataMissing("scripted".into()));
            }
            let landed = self.landed.lock().unwrap();
            Ok(notes
                .iter()
                .filter_map(|id| landed.get(id).map(|block| (*id, BlockNumber::from(*block))))
                .collect())
        }
    }

    /// A watch with a nullifier made from `seed` (its prefix is the top 16
    /// bits of the last element) and a note ID from the same seed.
    fn watch(seed: u64) -> (NoteId, Nullifier) {
        raw(seed, seed)
    }

    /// A note ID and nullifier from `seed`, with nullifier prefix `prefix`.
    fn raw(seed: u64, prefix: u64) -> (NoteId, Nullifier) {
        use miden_protocol::crypto::utils::Deserializable;
        use miden_protocol::{Felt, Word};
        let word = Word::from([
            Felt::new(seed).unwrap(),
            Felt::new(1).unwrap(),
            Felt::new(2).unwrap(),
            Felt::new(prefix << 48).unwrap(),
        ]);
        let bytes = word.to_bytes();
        (
            NoteId::read_from_bytes(&bytes).unwrap(),
            Nullifier::read_from_bytes(&bytes).unwrap(),
        )
    }

    #[tokio::test]
    async fn new_notes_are_checked_from_where_they_landed_and_old_ones_from_the_last_block() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.land(a_id, 120);
        chain.at(500);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(
            round,
            Round {
                tip: Some(BlockNumber::from(500)),
                ..Round::default()
            }
        );
        assert_eq!(chain.queries(), vec![(vec![a.prefix()], 120, 500)]);

        // A new block: the old note from the block after 500 (less the
        // overlap), a new one from where it landed.
        let (b_id, b) = watch(2);
        watcher.add(vec![(b_id, b)]);
        chain.land(b_id, 20);
        chain.at(503);
        chain.spend(b, 20);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(round.spent, vec![b_id]);
        assert_eq!(
            chain.queries(),
            vec![(vec![a.prefix()], 401, 503), (vec![b.prefix()], 20, 503)]
        );
        assert_eq!(watcher.watched(), 1);

        chain.at(504);
        chain.spend(a, 504);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(round.spent, vec![a_id]);
        assert_eq!(watcher.watched(), 0, "a spent note is no longer watched");
    }

    #[tokio::test]
    async fn a_spend_found_while_a_watch_arrives_is_reported_once() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        chain.at(10);
        chain.spend(a, 8);
        watcher.add(vec![(a_id, a)]);
        watcher.add(vec![(a_id, a)]);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
        chain.at(11);
        assert!(watcher.check(&chain).await.unwrap().spent.is_empty());
        // Watching it again after it was spent finds it again; the write
        // then changes nothing, the row being closed already.
        watcher.add(vec![(a_id, a)]);
        chain.at(12);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
    }

    #[tokio::test]
    async fn no_new_block_and_no_new_note_asks_nothing() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(5);
        watcher.check(&chain).await.unwrap();
        chain.queries();
        assert_eq!(watcher.check(&chain).await.unwrap(), Round::default());
        assert!(chain.queries().is_empty());
    }

    #[tokio::test]
    async fn a_tip_behind_the_last_check_skips_the_round() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(300);
        watcher.check(&chain).await.unwrap();
        chain.queries();
        let (b_id, b) = watch(2);
        watcher.add(vec![(b_id, b)]);
        chain.at(250);
        assert_eq!(watcher.check(&chain).await.unwrap(), Round::default());
        assert!(chain.queries().is_empty());
        // Back at the tip: both checked, the cursor never went back.
        chain.at(301);
        chain.spend(a, 301);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
        assert_eq!(
            chain.queries(),
            vec![(vec![a.prefix()], 201, 301), (vec![b.prefix()], 201, 301)]
        );
    }

    #[tokio::test]
    async fn a_node_error_keeps_everything_for_the_next_round() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(7);
        chain.spend(a, 3);
        *chain.fail.lock().unwrap() = true;
        assert!(watcher.check(&chain).await.is_err());
        assert_eq!(watcher.watched(), 1);
        *chain.fail.lock().unwrap() = false;
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
    }

    #[tokio::test]
    async fn a_shared_prefix_never_marks_another_note() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(7);
        // Same top 16 bits, another nullifier: spent, but not ours.
        let (_, other) = raw(99, 7);
        assert_eq!(a.prefix(), other.prefix());
        assert_ne!(a, other);
        watcher.add(vec![(a_id, a)]);
        chain.at(9);
        chain.spend(other, 4);
        assert!(watcher.check(&chain).await.unwrap().spent.is_empty());
        assert_eq!(watcher.watched(), 1);
    }

    #[tokio::test]
    async fn failing_new_notes_never_stop_the_checks_of_watched_ones() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(500);
        watcher.check(&chain).await.unwrap();
        // A new note whose first check keeps failing, and a watched note
        // spent meanwhile.
        let (b_id, b) = watch(2);
        watcher.add(vec![(b_id, b)]);
        chain.land(b_id, 5);
        *chain.fail_lookup.lock().unwrap() = true;
        chain.at(502);
        chain.spend(a, 502);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(round.spent, vec![a_id]);
        assert!(round.fresh_failed.is_some());
        assert_eq!(watcher.watched(), 1, "the new note still waits");
        // The watched scan moved on: the next one starts after 502.
        chain.queries();
        chain.at(503);
        assert!(watcher.check(&chain).await.unwrap().fresh_failed.is_some());
        // Healthy again: the new note is checked from where it landed.
        *chain.fail_lookup.lock().unwrap() = false;
        chain.spend(b, 5);
        chain.at(504);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![b_id]);
        assert_eq!(watcher.watched(), 0);
    }

    #[tokio::test]
    async fn a_batch_of_new_notes_is_read_from_the_earliest_landing_with_one_lookup() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        let (b_id, b) = watch(2);
        let (c_id, c) = watch(3);
        chain.land(a_id, 400);
        chain.land(b_id, 50);
        // c is not in a block yet.
        watcher.add(vec![(a_id, a), (b_id, b), (c_id, c)]);
        chain.at(500);
        chain.spend(b, 60);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![b_id]);
        assert_eq!(*chain.lookups.lock().unwrap(), vec![3]);
        let queries = chain.queries();
        assert_eq!(queries.len(), 1);
        assert_eq!((queries[0].1, queries[0].2), (50, 500));
    }

    #[tokio::test]
    async fn a_note_the_node_does_not_know_starts_a_little_before_the_tip() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        // The note landed at 995 and was spent at 997, but the lookup was
        // answered by a replica that has not seen it: the overlap still
        // covers both.
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(1_000);
        chain.spend(a, 997);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
        assert_eq!(chain.queries(), vec![(vec![a.prefix()], 900, 1_000)]);
    }

    #[tokio::test]
    async fn no_start_is_later_than_the_tip_less_the_overlap() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        // The node read for the lookup is ahead of the tip read this round.
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.land(a_id, 1_010);
        chain.at(1_000);
        watcher.check(&chain).await.unwrap();
        assert_eq!(chain.queries(), vec![(vec![a.prefix()], 900, 1_000)]);
    }

    #[tokio::test]
    async fn one_round_checks_at_most_a_batch_of_new_notes() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let notes: Vec<_> = (1..=FRESH_PER_ROUND as u64 + 5).map(watch).collect();
        watcher.add(notes.clone());
        chain.at(20);
        watcher.check(&chain).await.unwrap();
        assert_eq!(watcher.fresh.len(), 5, "the rest wait");
        assert_eq!(watcher.watched.len(), FRESH_PER_ROUND);
        // Same tip, new notes left: they are checked without a new block.
        watcher.check(&chain).await.unwrap();
        assert!(watcher.fresh.is_empty());
        assert_eq!(watcher.watched(), notes.len());
    }

    #[tokio::test]
    async fn every_few_hundred_scans_the_overlap_is_deep() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(5_000);
        watcher.check(&chain).await.unwrap();
        let mut froms = Vec::new();
        for tip in 5_001..=5_000 + DEEP_EVERY_SCANS {
            chain.queries();
            chain.at(tip);
            watcher.check(&chain).await.unwrap();
            froms.push(chain.queries()[0].1);
        }
        assert_eq!(froms[0], 5_001 - OVERLAP_BLOCKS);
        assert_eq!(
            *froms.last().unwrap(),
            5_000 + DEEP_EVERY_SCANS - DEEP_OVERLAP_BLOCKS,
            "the {DEEP_EVERY_SCANS}th scan re-reads further back"
        );
    }

    /// Waits up to five seconds for `done`.
    async fn eventually(what: &str, done: impl Fn() -> bool) {
        for _ in 0..500 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {what}");
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn rounds_whose_new_notes_fail_do_not_count_for_readiness() {
        let db = crate::db::postgres_test::TestDb::new().await.unwrap();
        let chain = Arc::new(Chain::default());
        chain.at(500);
        *chain.fail_lookup.lock().unwrap() = true;
        let door = Door::default();
        let inbox = door.open().expect("opens once");
        door.send(vec![watch(1)]);
        let (book_tx, _book_rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let last_round = Arc::new(AtomicU64::new(0));
        let watcher = tokio::spawn(run(
            chain.clone(),
            inbox,
            db.pool.clone(),
            book_tx,
            Duration::from_millis(10),
            cancel.clone(),
            last_round.clone(),
        ));

        // Rounds run, the new note's first check fails each time: readiness
        // never moves.
        eventually("three failed lookups", || {
            chain.lookups.lock().unwrap().len() >= 3
        })
        .await;
        assert_eq!(last_round.load(Ordering::Relaxed), 0);

        // The node answers again: the next round counts.
        *chain.fail_lookup.lock().unwrap() = false;
        eventually("a round that counts", || {
            last_round.load(Ordering::Relaxed) > 0
        })
        .await;

        cancel.cancel();
        watcher.await.unwrap();
    }

    #[test]
    fn only_committed_spends_are_counted() {
        let before = orders_spent(SpendSource::Startup);
        count_spent(SpendSource::Startup, 3);
        spends_dropped();
        assert_eq!(orders_spent(SpendSource::Startup), before);
        count_spent(SpendSource::Startup, 2);
        spends_committed();
        assert_eq!(orders_spent(SpendSource::Startup), before + 2);
    }

    #[test]
    fn a_closed_door_drops_watches() {
        let door = Door::default();
        door.send(vec![watch(1)]);
        let mut inbox = door.open().expect("opens once");
        assert!(door.open().is_none(), "a door opens only once");
        door.send(vec![watch(2)]);
        assert_eq!(inbox.try_recv().unwrap(), vec![watch(2)]);
        assert!(inbox.try_recv().is_err());
    }
}
