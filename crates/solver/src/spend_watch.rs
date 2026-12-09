//! Spend watch: one watcher of the order notes' nullifiers.
//!
//! Every order the solver writes passes one door: [`PgPool::write_book_with`],
//! the maker intake round, and the boot load of every open order. Each sends
//! the order's note here as a watch, live or not, so a stopped or waiting
//! order is watched too. The watcher never reads the database.
//!
//! Each round it reads the chain tip once. When a new block is there, it asks
//! the node which watched nullifiers were spent: notes it watched before from
//! the block after the last one it checked (a few blocks of overlap), new
//! notes from genesis, both up to that tip. A spent note's order is marked
//! spent through `write_book`, the same write and maker report as every other
//! spend path, only when the order is active, stopped or waiting: an order in
//! a settlement belongs to the executor, which confirms it by our transaction
//! or releases it after checking its note. Either way the note stops being
//! watched: a closed order is always a spent note, so no "unwatch" is needed.
//!
//! A database write that fails for a moment is retried first next round. A
//! node that fails only delays the next round. A fatal write error stops the
//! solver, like every other writer.
//!
//! [`PgPool::write_book_with`]: crate::db::postgres_pool::PgPool::write_book_with

use std::collections::{BTreeSet, HashMap};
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
/// A node behind a load balancer can answer a sync from a replica a few
/// blocks behind the tip it reported; the replica stops at its own tip
/// without saying so. Re-reading a few blocks costs a handful of index
/// probes and finds nothing new when nothing was missed.
const OVERLAP_BLOCKS: u32 = 10;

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
}

/// The watcher's memory: what it watches and how far it has checked.
#[derive(Default)]
pub(crate) struct Watcher {
    /// Notes checked at least once, up to `checked_to`.
    watched: HashMap<Nullifier, NoteId>,
    /// Notes not checked yet: their first check reads from genesis.
    fresh: HashMap<Nullifier, NoteId>,
    /// The last block every note in `watched` was checked to.
    checked_to: Option<BlockNumber>,
}

/// What one round of checks found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Round {
    /// The tip checked to; `None` when the node had no new block.
    pub tip: Option<BlockNumber>,
    /// Watched notes found spent, in no particular order.
    pub spent: Vec<NoteId>,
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
    /// block checked and new notes from genesis, both up to that tip. A node
    /// error leaves everything as it was, so the next round repeats the
    /// checks. A tip below the last block checked (a node behind) skips the
    /// round: checking up to it could not move the cursor forward.
    pub(crate) async fn check(&mut self, chain: &dyn SpendChain) -> Result<Round, RpcError> {
        let tip = chain.tip().await?;
        if let Some(checked_to) = self.checked_to {
            if tip < checked_to || (tip == checked_to && self.fresh.is_empty()) {
                return Ok(Round::default());
            }
        }
        let mut spent = Vec::new();
        if let Some(checked_to) = self.checked_to {
            if !self.watched.is_empty() && tip > checked_to {
                let from = BlockNumber::from(
                    checked_to
                        .as_u32()
                        .saturating_add(1)
                        .saturating_sub(OVERLAP_BLOCKS)
                        .max(BlockNumber::GENESIS.as_u32()),
                );
                let found = chain.spends(&prefixes(&self.watched), from, tip).await?;
                spent.extend(matching(&found, &self.watched));
            }
        }
        if !self.fresh.is_empty() {
            let found = chain
                .spends(&prefixes(&self.fresh), BlockNumber::GENESIS, tip)
                .await?;
            spent.extend(matching(&found, &self.fresh));
        }
        // Both checks answered: commit the round.
        self.watched.extend(self.fresh.drain());
        let spent_ids: Vec<NoteId> = spent
            .into_iter()
            .filter_map(|nullifier| self.watched.remove(&nullifier))
            .collect();
        self.checked_to = Some(self.checked_to.map_or(tip, |checked| checked.max(tip)));
        Ok(Round {
            tip: Some(tip),
            spent: spent_ids,
        })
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
        last_round_unix_seconds.store(now_unix(), Ordering::Relaxed);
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

static ORDERS_SPENT: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

/// Counts `rows` orders `source` changed to spent. Called inside the write's
/// transaction: a write that rolls back and is retried counts again, which
/// is rare (a lost connection) and only inflates that source.
pub(crate) fn count_spent(source: SpendSource, rows: usize) {
    if rows > 0 {
        ORDERS_SPENT[source as usize].fetch_add(rows as u64, Ordering::Relaxed);
    }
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
    async fn new_notes_are_checked_from_genesis_and_old_ones_from_the_last_block() {
        let chain = Chain::default();
        let mut watcher = Watcher::default();
        let (a_id, a) = watch(1);
        watcher.add(vec![(a_id, a)]);
        chain.at(50);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(
            round,
            Round {
                tip: Some(BlockNumber::from(50)),
                spent: vec![]
            }
        );
        assert_eq!(chain.queries(), vec![(vec![a.prefix()], 0, 50)]);

        // A new block: the old note from the block after 50 (less the
        // overlap), a new one from genesis.
        let (b_id, b) = watch(2);
        watcher.add(vec![(b_id, b)]);
        chain.at(53);
        chain.spend(b, 20);
        let round = watcher.check(&chain).await.unwrap();
        assert_eq!(round.spent, vec![b_id]);
        assert_eq!(
            chain.queries(),
            vec![(vec![a.prefix()], 41, 53), (vec![b.prefix()], 0, 53)]
        );
        assert_eq!(watcher.watched(), 1);

        chain.at(54);
        chain.spend(a, 54);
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
        chain.at(30);
        watcher.check(&chain).await.unwrap();
        chain.queries();
        let (b_id, b) = watch(2);
        watcher.add(vec![(b_id, b)]);
        chain.at(25);
        assert_eq!(watcher.check(&chain).await.unwrap(), Round::default());
        assert!(chain.queries().is_empty());
        // Back at the tip: both checked, the cursor never went back.
        chain.at(31);
        chain.spend(a, 31);
        assert_eq!(watcher.check(&chain).await.unwrap().spent, vec![a_id]);
        assert_eq!(
            chain.queries(),
            vec![(vec![a.prefix()], 21, 31), (vec![b.prefix()], 0, 31)]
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
