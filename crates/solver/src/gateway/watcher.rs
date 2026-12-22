//! Tracks maker notes by asking the node about each pending note every
//! round (`DirectTracker`); PostgreSQL owns whether an order is live and
//! which maker events have been committed.
//!
//! A round can be repeated after any failure: nothing is kept between rounds
//! but the last block read, and pending rows are decided again on every
//! round, so a restart or failed write does not lose a transition. Spends of
//! orders that have a row are the spend watch's (`crate::spend_watch`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use miden_client::rpc::domain::note::FetchedNote;
use miden_client::rpc::{NodeRpcClient, RpcError};
use miden_protocol::block::BlockNumber;
use miden_protocol::note::{Note, NoteId};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::db::maker_db;
use crate::db::DbPool;
use crate::ingest::{ChainError, ChainResult};
use crate::types::{now_millis, now_unix, BookUpdate};

// Published after each successful round, for `/metrics`. `READ_UNIX_MS` is
// set when the watcher starts, so a watcher that never completes a round
// still reports a growing age.
static SYNCED_BLOCK: AtomicU64 = AtomicU64::new(0);
static READ_UNIX_MS: AtomicU64 = AtomicU64::new(0);
static PENDING_LINEAGES: AtomicU64 = AtomicU64::new(0);
// When the oldest pending lineage was submitted (0: none), not its age: the
// age is computed at scrape, so it keeps growing while rounds fail. The same
// for the oldest unconfirmed order.
static OLDEST_PENDING_SINCE_MS: AtomicU64 = AtomicU64::new(0);
static UNCONFIRMED: AtomicU64 = AtomicU64::new(0);
static OLDEST_UNCONFIRMED_SINCE_MS: AtomicU64 = AtomicU64::new(0);
static WAITING: AtomicU64 = AtomicU64::new(0);
static UNOBSERVED: AtomicU64 = AtomicU64::new(0);
// How long the last successful round took, in microseconds.
static ROUND_MICROS: AtomicU64 = AtomicU64::new(0);

/// The host-clock time of something `age_secs` old by the database clock; 0
/// for `None`.
fn since_ms(age_secs: Option<f64>, now_ms: u64) -> u64 {
    age_secs.map_or(0, |secs| {
        now_ms
            .saturating_sub((secs.max(0.0) * 1000.0) as u64)
            .max(1)
    })
}

/// Seconds from `since_ms` to `now_ms`; 0 when there is nothing to age.
fn age_secs(since_ms: u64, now_ms: u64) -> f64 {
    if since_ms == 0 {
        return 0.0;
    }
    now_ms.saturating_sub(since_ms) as f64 / 1000.0
}

/// What the maker-note watcher last saw, for `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct WatcherGauges {
    /// The block the last successful round read; 0 before the first.
    pub synced_block: u64,
    /// Seconds since that round started reading the chain, or since the
    /// watcher started.
    pub read_age_secs: f64,
    /// Submitted orders whose note is not resolved yet.
    pub pending_lineages: u64,
    /// Age of the oldest of them: its age by the database clock at the last
    /// successful round, plus the time since.
    pub oldest_pending_age_secs: f64,
    /// Of those, orders that went live at accept (ADR 0008).
    pub unconfirmed: u64,
    pub oldest_unconfirmed_age_secs: f64,
    /// Of those, orders out of the book until their note lands.
    pub waiting: u64,
    /// Watched notes the last round could not read.
    pub unobserved: u64,
    /// Seconds the last successful round took, from reading the pending
    /// notes to committing its decisions.
    pub round_secs: f64,
}

/// `None` when no watcher runs in this process (gateway disabled).
pub(crate) fn watcher_gauges() -> Option<WatcherGauges> {
    let read_ms = READ_UNIX_MS.load(Ordering::Relaxed);
    if read_ms == 0 {
        return None;
    }
    let now_ms = now_millis();
    Some(WatcherGauges {
        synced_block: SYNCED_BLOCK.load(Ordering::Relaxed),
        read_age_secs: age_secs(read_ms, now_ms),
        pending_lineages: PENDING_LINEAGES.load(Ordering::Relaxed),
        oldest_pending_age_secs: age_secs(OLDEST_PENDING_SINCE_MS.load(Ordering::Relaxed), now_ms),
        unconfirmed: UNCONFIRMED.load(Ordering::Relaxed),
        oldest_unconfirmed_age_secs: age_secs(
            OLDEST_UNCONFIRMED_SINCE_MS.load(Ordering::Relaxed),
            now_ms,
        ),
        waiting: WAITING.load(Ordering::Relaxed),
        unobserved: UNOBSERVED.load(Ordering::Relaxed),
        round_secs: ROUND_MICROS.load(Ordering::Relaxed) as f64 / 1_000_000.0,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoteObservation {
    Pending,
    Committed,
    Consumed,
}

/// Check a set of exact notes without deciding whether their orders may trade.
#[async_trait(?Send)]
pub trait MakerTracker {
    /// Observe `notes` exactly, by ID. A note the tracker could not read this
    /// round is left out of the result; a node that does not answer fails
    /// the call.
    async fn observe(&mut self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteObservation>>;

    /// The block the last successful `observe` read, and when it started
    /// reading the chain.
    fn last_sync(&self) -> Option<SyncRead> {
        None
    }
}

/// A tracker's chain read: the block it read, and when it started
/// reading, by the wall clock (for `/metrics`) and by a monotonic clock (for
/// freshness, which a wall-clock step must not fake).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncRead {
    pub block: BlockNumber,
    pub read_unix_ms: u64,
    pub read_at: std::time::Instant,
}

/// The watcher's latest block read and when it was read from the chain,
/// shared with intake: an order goes live at accept only while this is fresh
/// (ADR 0008, D7).
#[derive(Clone, Default)]
pub struct SyncedHeight(Arc<Mutex<Option<(BlockNumber, std::time::Instant)>>>);

impl SyncedHeight {
    /// The longest a block read may be old for an order to go live at accept.
    pub const MAX_AGE: Duration = Duration::from_secs(10);

    fn publish(&self, read: SyncRead) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some((read.block, read.read_at));
    }

    /// The block, if it was read from the chain less than `max_age` ago.
    pub fn fresh(&self, max_age: Duration) -> Option<BlockNumber> {
        let (block, read_at) = (*self.0.lock().unwrap_or_else(|e| e.into_inner()))?;
        (read_at.elapsed() < max_age).then_some(block)
    }
}

/// When the watcher cancels an order that went live at accept whose note
/// never arrived (ADR 0008, D6): both must have passed since accept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnconfirmedCap {
    pub secs: u64,
    pub blocks: u32,
}

/// The first round that could not read a note.
#[derive(Clone, Copy, Debug)]
struct FirstFailure {
    /// Monotonic, so a wall-clock change can't end the window early.
    at: std::time::Instant,
    /// The tip that round read.
    block: BlockNumber,
}

impl Default for UnconfirmedCap {
    fn default() -> Self {
        Self {
            secs: 60,
            blocks: 20,
        }
    }
}

impl UnconfirmedCap {
    /// Whether the time and block parts of the cap have passed for
    /// `submission`, with the watcher's last block read at `synced`.
    fn due(&self, submission: &maker_db::PendingSubmission, synced: Option<BlockNumber>) -> bool {
        let (Some(accept_block), Some(synced)) = (submission.accept_block, synced) else {
            return false;
        };
        submission.age_secs >= self.secs as f64
            && u64::from(synced.as_u32())
                >= u64::from(accept_block.as_u32()) + u64::from(self.blocks)
    }

    /// Whether a note has failed to read for the cap's whole window: its time
    /// and its blocks, counted from the first round that could not read it.
    fn due_unread(&self, first: FirstFailure, synced: Option<BlockNumber>) -> bool {
        let Some(synced) = synced else {
            return false;
        };
        first.at.elapsed().as_secs_f64() >= self.secs as f64
            && u64::from(synced.as_u32())
                >= u64::from(first.block.as_u32()) + u64::from(self.blocks)
    }
}

/// The calls one round makes: the notes in batches of `limit`, and each note
/// that did not decode last round alone, so it can't send the other notes of
/// a batch one by one again.
fn lookup_plan(ids: Vec<NoteId>, unreadable: &HashSet<NoteId>, limit: usize) -> Vec<Vec<NoteId>> {
    let (alone, batched): (Vec<NoteId>, Vec<NoteId>) =
        ids.into_iter().partition(|id| unreadable.contains(id));
    batched
        .chunks(limit.max(1))
        .map(<[NoteId]>::to_vec)
        .chain(alone.into_iter().map(|id| vec![id]))
        .collect()
}

/// Whether the node answered a lookup with something that did not decode.
/// One note's content can do that to a whole batch, so its notes are then
/// looked up one by one. Any other failure (the node is down, or refuses the
/// call) would fail each of those lookups the same way.
fn is_decode_error(error: &RpcError) -> bool {
    matches!(
        error,
        RpcError::DeserializationError(_)
            | RpcError::ExpectedDataMissing(_)
            | RpcError::InvalidResponse(_)
    )
}

/// Asks the node directly, every round, about exactly the notes it is given:
/// no client store, so a round costs the same after any uptime (#139).
///
/// A round reads the chain tip first, then looks the notes up by ID, then
/// checks the spends of the notes it found. This assumes one node, which
/// only moves forward: every answer is then at least as new as the block
/// published for intake. Behind a load balancer a replica can lag the tip
/// read first. A lagging lookup only delays an activation, a lagging spend
/// check leaves a spent order to the spend watch, and the cap's block margin
/// (20 by default) keeps a lagging replica from capping a note that landed.
///
/// A note whose answer does not decode fails its whole batch, which is then
/// asked note by note. Such a note is remembered and asked alone from the
/// next round on, so it costs one extra call a round instead of one call for
/// every note in its batch. It is forgotten once it reads or is no longer
/// asked about.
pub struct DirectTracker {
    rpc: Arc<dyn NodeRpcClient>,
    last_sync: Option<SyncRead>,
    unreadable: HashSet<NoteId>,
}

impl DirectTracker {
    pub fn new(rpc: Arc<dyn NodeRpcClient>) -> Self {
        Self {
            rpc,
            last_sync: None,
            unreadable: HashSet::new(),
        }
    }

    /// Look `ids` up on the node in one call. One note the node answers with
    /// something that does not decode fails the whole call, so then each is
    /// looked up alone, and the ones that still fail are returned as
    /// unreadable. Any other failure (the node is down, or refuses the call)
    /// would fail each lookup the same way, so it fails this one.
    async fn lookup_batch(
        &self,
        ids: &[NoteId],
    ) -> ChainResult<(HashMap<NoteId, FetchedNote>, HashSet<NoteId>)> {
        let mut unreadable = HashSet::new();
        let found = match self.rpc.get_notes_by_id(ids).await {
            Ok(found) => found,
            Err(error) if !is_decode_error(&error) => return Err(error.into()),
            Err(error) => {
                tracing::warn!(error = %ChainError::from(error).detail(), notes = ids.len(), "maker note lookup failed; looking notes up one by one");
                let mut found = Vec::with_capacity(ids.len());
                for id in ids {
                    match self.rpc.get_notes_by_id(&[*id]).await {
                        Ok(note) => found.extend(note),
                        Err(error) if !is_decode_error(&error) => return Err(error.into()),
                        Err(error) => {
                            tracing::warn!(note_id = %id, error = %ChainError::from(error).detail(), "maker note lookup failed; skipped this round");
                            unreadable.insert(*id);
                        }
                    }
                }
                found
            }
        };
        // A note ID commits to the metadata, so the note under our ID is
        // ours, however the node renders its metadata (a withheld
        // attachment, for one).
        let found = found
            .into_iter()
            .filter(|note| ids.contains(&note.id()))
            .map(|note| (note.id(), note))
            .collect();
        Ok((found, unreadable))
    }
}

#[async_trait(?Send)]
impl MakerTracker for DirectTracker {
    fn last_sync(&self) -> Option<SyncRead> {
        self.last_sync
    }

    async fn observe(&mut self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteObservation>> {
        // Capture before lookup: the block published for intake is never
        // newer than the note answers.
        let (started_ms, started_at) = (now_millis(), std::time::Instant::now());
        let (tip, _) = self.rpc.get_block_header_by_number(None, false).await?;
        let read = SyncRead {
            block: tip.block_num(),
            read_unix_ms: started_ms,
            read_at: started_at,
        };
        if notes.is_empty() {
            self.last_sync = Some(read);
            self.unreadable.clear();
            return Ok(HashMap::new());
        }

        let limit = self.rpc.get_rpc_limits().await?.note_ids_limit.max(1) as usize;
        let ids: Vec<NoteId> = notes
            .iter()
            .map(Note::id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (mut found, mut unreadable) = (HashMap::new(), HashSet::new());
        for batch in lookup_plan(ids, &self.unreadable, limit) {
            let (batch_found, batch_unreadable) = self.lookup_batch(&batch).await?;
            found.extend(batch_found);
            unreadable.extend(batch_unreadable);
        }

        // Spends only for the notes found this round, read from the first
        // block one of them landed in: a note can't be spent before it lands.
        // Found notes are decided this round, so this is usually a handful.
        let nullifiers: BTreeSet<_> = notes
            .iter()
            .filter(|note| found.contains_key(&note.id()))
            .map(Note::nullifier)
            .collect();
        let spent = match found
            .values()
            .map(|note| note.inclusion_proof().location().block_num())
            .min()
        {
            Some(from) if !nullifiers.is_empty() => {
                self.rpc
                    .get_nullifier_commit_heights(nullifiers, from)
                    .await?
            }
            _ => BTreeMap::new(),
        };

        let mut observed = HashMap::with_capacity(notes.len());
        for note in notes {
            if unreadable.contains(&note.id()) {
                continue;
            }
            let state = if !found.contains_key(&note.id()) {
                NoteObservation::Pending
            } else if spent.get(&note.nullifier()).copied().flatten().is_some() {
                NoteObservation::Consumed
            } else {
                NoteObservation::Committed
            };
            observed.insert(note.id(), state);
        }
        self.last_sync = Some(read);
        // Only this round's: a note that read, or is no longer asked about,
        // goes back to the batches.
        self.unreadable = unreadable;
        Ok(observed)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WatchError {
    #[error(transparent)]
    Chain(#[from] ChainError),
    #[error(transparent)]
    Db(#[from] crate::db::DbError),
}

impl WatchError {
    /// For logs: a chain error's inner RPC error and the node's message.
    pub fn detail(&self) -> String {
        match self {
            Self::Chain(error) => error.detail(),
            Self::Db(error) => error.to_string(),
        }
    }
}

pub struct Watcher<T> {
    pool: DbPool,
    tracker: T,
    book_tx: mpsc::Sender<BookUpdate>,
    height: SyncedHeight,
    cap: UnconfirmedCap,
    /// Pending notes the last round could not read; `/metrics` shows it.
    unobserved: usize,
    /// The first failure of each note that has not read since. A note that
    /// reads, or is no longer pending, is dropped; the map is rebuilt every
    /// successful round.
    unread_since: HashMap<NoteId, FirstFailure>,
}

impl<T: MakerTracker> Watcher<T> {
    pub fn new(pool: DbPool, tracker: T, book_tx: mpsc::Sender<BookUpdate>) -> Self {
        Self {
            pool,
            tracker,
            book_tx,
            height: SyncedHeight::default(),
            cap: UnconfirmedCap::default(),
            unobserved: 0,
            unread_since: HashMap::new(),
        }
    }

    pub fn with_cap(mut self, cap: UnconfirmedCap) -> Self {
        self.cap = cap;
        self
    }

    /// Where this watcher publishes its latest block read, for intake.
    pub fn synced_height(&self) -> SyncedHeight {
        self.height.clone()
    }

    /// Decide pending submissions from the node's answers, then commit every
    /// resulting order and event change together.
    ///
    /// An order that went live at accept (ADR 0008) whose note is still not
    /// found once the cap's time and blocks have passed is cancelled. The
    /// round's answer is an exact lookup by ID, so it decides the cap too.
    pub async fn round(&mut self) -> Result<(), WatchError> {
        let started = std::time::Instant::now();
        // Oldest first: activations take their FIFO slots in this order.
        let pending = self.pool.read(maker_db::pending_submissions_tx).await?;
        // Spends of orders with a row are the spend watch's
        // (`crate::spend_watch`); this round decides pending notes only.
        let notes: BTreeMap<NoteId, Note> = pending
            .iter()
            .map(|submission| (submission.note.id(), submission.note.clone()))
            .collect();
        let observations = self
            .tracker
            .observe(&notes.into_values().collect::<Vec<_>>())
            .await?;
        let unobserved = pending
            .iter()
            .map(|submission| &submission.note)
            .filter(|note| !observations.contains_key(&note.id()))
            .count();
        self.unobserved = unobserved;
        UNOBSERVED.store(unobserved as u64, Ordering::Relaxed);
        if unobserved > 0 {
            tracing::warn!(unobserved, "maker notes without an observation this round");
        }
        let read = self.tracker.last_sync();
        // Publish the block now: the write below must not age it for intake.
        if let Some(read) = read {
            self.height.publish(read);
        }
        let synced = read.map(|read| read.block);

        // A note keeps the time and block of the first round that could not
        // read it, for as long as no round reads it.
        let now = std::time::Instant::now();
        let mut unread_since = HashMap::new();
        if let Some(synced) = synced {
            for submission in pending
                .iter()
                .filter(|s| !observations.contains_key(&s.note.id()))
            {
                let id = submission.note.id();
                let first = self.unread_since.get(&id).copied().unwrap_or(FirstFailure {
                    at: now,
                    block: synced,
                });
                unread_since.insert(id, first);
            }
        }
        self.unread_since = unread_since;
        // Other notes read this round, so the node answers in a form we can
        // read: a note that still fails is that note's own record, not a
        // node upgrade (which fails every note).
        let others_read = !observations.is_empty();

        let mut activations = Vec::new();
        let mut rejections = Vec::new();
        let mut capped = Vec::new();
        let mut unreadable = Vec::new();
        for submission in pending {
            let Some(&observation) = observations.get(&submission.note.id()) else {
                // Unread for the cap's whole window, while other notes read:
                // closed as the cap closes a missing note. Until then it gets
                // no decision.
                let first = self.unread_since.get(&submission.note.id()).copied();
                if others_read
                    && !submission.root_settling
                    && first.is_some_and(|first| self.cap.due_unread(first, synced))
                {
                    tracing::warn!(
                        maker_id = submission.maker_id,
                        note_id = %submission.note.id(),
                        "maker note unreadable for the cap's window; closing its lineage"
                    );
                    unreadable.push(submission);
                }
                continue;
            };
            // Still not on chain once the cap is due: cancelled. A root a
            // settlement holds is decided by that settlement.
            if observation == NoteObservation::Pending
                && !submission.root_settling
                && self.cap.due(&submission, synced)
            {
                capped.push(submission);
                continue;
            }
            match observation {
                NoteObservation::Committed => activations.push(submission),
                // Spent before it was confirmed.
                NoteObservation::Consumed => rejections.push(submission),
                NoteObservation::Pending => {}
            }
        }
        if !activations.is_empty()
            || !rejections.is_empty()
            || !capped.is_empty()
            || !unreadable.is_empty()
        {
            let writes = (
                activations.clone(),
                rejections.clone(),
                capped.clone(),
                unreadable.clone(),
            );
            let (done, unreadable_cancels) = self
                .pool
                .write_book_with(&self.book_tx, move |conn| {
                    let (activations, rejections, capped, unreadable) = writes;
                    let closing: Vec<_> = capped.iter().chain(&unreadable).cloned().collect();
                    maker_db::prelock_watcher_tx(conn, &activations, &rejections, &closing)?;
                    let rejected = maker_db::reject_tx(conn, &rejections)?;
                    let (stopped, cap_cancels) = maker_db::close_unconfirmed_tx(
                        conn,
                        &capped,
                        maker_db::Close::NoteNotReceived,
                    )?;
                    let (unreadable_stopped, unreadable_cancels) = maker_db::close_unconfirmed_tx(
                        conn,
                        &unreadable,
                        maker_db::Close::NoteNotReceived,
                    )?;
                    let mut activated = maker_db::activate_tx(conn, &activations, now_unix())?;
                    let mut update = std::mem::take(&mut activated.update);
                    update.removed.extend(rejected);
                    update.removed.extend(stopped);
                    update.removed.extend(unreadable_stopped);
                    let done = maker_db::WatcherWrites {
                        activated,
                        cap_cancels,
                    };
                    Ok((update, (done, unreadable_cancels)))
                })
                .await?;
            for submission in activations
                .iter()
                .filter(|s| done.activated.unconfirmed.contains(&s.lineage_id))
            {
                super::metrics::count_activation(submission.maker_id, "watcher");
            }
            for maker_id in done.activated.returned_makers {
                super::metrics::count(super::metrics::WAITING_RETURNED, maker_id);
            }
            for maker_id in &done.cap_cancels {
                super::metrics::count(super::metrics::CAP_CANCELS, *maker_id);
            }
            for maker_id in &unreadable_cancels {
                super::metrics::count(super::metrics::UNREADABLE_CANCELS, *maker_id);
            }
            tracing::info!(
                activated = activations.len(),
                rejected = rejections.len(),
                capped = done.cap_cancels.len(),
                unreadable = unreadable.len(),
                "maker notes verified"
            );
        }
        self.publish_gauges(started.elapsed()).await;
        Ok(())
    }

    /// Publish what this successful round saw for `/metrics`. A failed count
    /// leaves the previous values; it never fails the round.
    async fn publish_gauges(&self, round: Duration) {
        ROUND_MICROS.store(
            u64::try_from(round.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        if let Some(read) = self.tracker.last_sync() {
            SYNCED_BLOCK.store(u64::from(read.block.as_u32()), Ordering::Relaxed);
            READ_UNIX_MS.store(read.read_unix_ms, Ordering::Relaxed);
        }
        match self.pool.read(maker_db::pending_lineage_stats_tx).await {
            Ok(stats) => {
                PENDING_LINEAGES.store(u64::try_from(stats.count).unwrap_or(0), Ordering::Relaxed);
                let now_ms = now_millis();
                OLDEST_PENDING_SINCE_MS
                    .store(since_ms(stats.oldest_age_secs, now_ms), Ordering::Relaxed);
                UNCONFIRMED.store(
                    u64::try_from(stats.unconfirmed).unwrap_or(0),
                    Ordering::Relaxed,
                );
                OLDEST_UNCONFIRMED_SINCE_MS.store(
                    since_ms(stats.oldest_unconfirmed_age_secs, now_ms),
                    Ordering::Relaxed,
                );
                WAITING.store(u64::try_from(stats.waiting).unwrap_or(0), Ordering::Relaxed);
            }
            Err(error) => tracing::debug!(%error, "pending lineage count failed"),
        }
    }
}

pub async fn run_watcher<T: MakerTracker>(
    mut watcher: Watcher<T>,
    interval: Duration,
    cancel: CancellationToken,
) {
    // Until a round succeeds, the read age counts from now, and no block is
    // reported.
    READ_UNIX_MS.store(now_millis(), Ordering::Relaxed);
    SYNCED_BLOCK.store(0, Ordering::Relaxed);
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tick.tick() => {
                if let Err(error) = watcher.round().await {
                    tracing::warn!(error = %error.detail(), "maker-note watcher round failed; retrying");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::maker_db::read_events_tx;
    use crate::db::postgres_db;
    use crate::db::postgres_models::NewOrderRow;
    use crate::db::postgres_test::TestDb;
    use crate::gateway::proto;
    use crate::maker::{CommandHeader, CutoffScope, MakerCommand, MakerId};
    use miden_client::testing::mock::MockRpcApi;
    use miden_protocol::asset::{AssetAmount, FungibleAsset};
    use miden_protocol::crypto::utils::Serializable;
    use miden_protocol::note::{Note, NoteType, Nullifier};
    use miden_protocol::testing::account_id::{
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
        ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE,
    };
    use miden_protocol::Word;
    use miden_standards::note::{PswapNote, PswapNoteStorage};
    use miden_testing::MockChain;
    use prost::Message;
    use std::sync::Mutex;

    /// Only an answer that did not decode sends a batch to one-by-one
    /// lookups; a node that is down fails the round after one call.
    #[test]
    fn only_a_decode_failure_falls_back_to_single_lookups() {
        use miden_client::rpc::{GrpcError, RpcEndpoint};
        for error in [
            RpcError::DeserializationError("bad note".into()),
            RpcError::ExpectedDataMissing("metadata".into()),
            RpcError::InvalidResponse("two notes for one ID".into()),
        ] {
            assert!(is_decode_error(&error), "{error}");
        }
        for error in [
            RpcError::ConnectionError("connection refused".into()),
            RpcError::RequestError {
                endpoint: RpcEndpoint::GetNotesById,
                error_kind: GrpcError::Unavailable,
                endpoint_error: None,
                source: None,
            },
            RpcError::RequestError {
                endpoint: RpcEndpoint::GetNotesById,
                error_kind: GrpcError::DeadlineExceeded,
                endpoint_error: None,
                source: None,
            },
        ] {
            assert!(!is_decode_error(&error), "{error}");
        }
    }

    /// A note that did not decode last round is asked alone; the rest keep
    /// their batches.
    #[test]
    fn a_note_that_did_not_decode_is_asked_alone() {
        let ids: Vec<NoteId> = (1..=250)
            .map(|serial| note(serial, NoteType::Private).id())
            .collect();
        let sizes = |plan: Vec<Vec<NoteId>>| plan.iter().map(Vec::len).collect::<Vec<_>>();
        assert_eq!(
            sizes(lookup_plan(ids.clone(), &HashSet::new(), 100)),
            [100, 100, 50]
        );

        let bad = ids[7];
        let plan = lookup_plan(ids.clone(), &HashSet::from([bad]), 100);
        assert_eq!(plan.last(), Some(&vec![bad]));
        assert_eq!(sizes(plan.clone()), [100, 100, 49, 1]);
        assert_eq!(plan.concat().len(), 250, "every note is still asked once");
        // A note that is no longer asked about costs nothing.
        assert_eq!(
            sizes(lookup_plan(
                ids[..5].to_vec(),
                &HashSet::from([ids[200]]),
                100
            )),
            [5]
        );
        assert!(lookup_plan(Vec::new(), &HashSet::from([bad]), 100).is_empty());
    }

    /// The oldest-pending gauge keeps ageing between rounds: it is stored as
    /// a time, and the age is taken when it is read.
    #[test]
    fn an_age_gauge_grows_between_rounds() {
        let stored = since_ms(Some(12.5), 100_000);
        assert_eq!(stored, 87_500);
        assert_eq!(age_secs(stored, 100_000), 12.5);
        // No round since: thirty seconds later it reads thirty seconds older.
        assert_eq!(age_secs(stored, 130_000), 42.5);
        // Nothing pending reads 0, however much time passes.
        assert_eq!(age_secs(since_ms(None, 100_000), 130_000), 0.0);
        // An age longer than the clock still counts as something pending.
        assert_eq!(since_ms(Some(500.0), 100_000), 1);
    }

    #[derive(Default)]
    struct ChainState {
        tip: u32,
        /// The block each landed note is in.
        notes: HashMap<NoteId, u32>,
        spent: HashMap<Nullifier, u32>,
        down: bool,
        /// Notes the tracker cannot read: no observation.
        unreadable: HashSet<NoteId>,
        synced: Option<SyncRead>,
        /// Calls to `observe`: one per round.
        observes: usize,
    }

    #[derive(Default, Clone)]
    struct FakeChain(Arc<Mutex<ChainState>>);

    impl FakeChain {
        fn state(&self) -> std::sync::MutexGuard<'_, ChainState> {
            self.0.lock().unwrap()
        }

        fn commit(&self, note: &Note, block: u32) {
            let mut state = self.state();
            state.tip = state.tip.max(block);
            state.notes.insert(note.id(), block);
        }

        fn spend(&self, note: &Note, block: u32) {
            let mut state = self.state();
            state.tip = state.tip.max(block);
            state.spent.insert(note.nullifier(), block);
        }
    }

    fn up(state: &ChainState) -> ChainResult<()> {
        if state.down {
            return Err(ChainError::Test("node down"));
        }
        Ok(())
    }

    fn observed(state: &ChainState, note: &Note) -> NoteObservation {
        match state.notes.get(&note.id()) {
            None => NoteObservation::Pending,
            Some(_) if state.spent.contains_key(&note.nullifier()) => NoteObservation::Consumed,
            Some(_) => NoteObservation::Committed,
        }
    }

    #[async_trait(?Send)]
    impl MakerTracker for FakeChain {
        async fn observe(
            &mut self,
            notes: &[Note],
        ) -> ChainResult<HashMap<NoteId, NoteObservation>> {
            let mut state = self.state();
            up(&state)?;
            state.observes += 1;
            let observations = notes
                .iter()
                .filter(|note| !state.unreadable.contains(&note.id()))
                .map(|note| (note.id(), observed(&state, note)))
                .collect();
            state.synced = Some(SyncRead {
                block: BlockNumber::from(state.tip),
                read_unix_ms: now_millis(),
                read_at: std::time::Instant::now(),
            });
            Ok(observations)
        }

        fn last_sync(&self) -> Option<SyncRead> {
            self.state().synced
        }
    }

    fn note(serial: u32, note_type: NoteType) -> Note {
        let creator = ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE
            .try_into()
            .unwrap();
        note_for_creator(serial, note_type, creator)
    }

    fn note_for_creator(
        serial: u32,
        note_type: NoteType,
        creator: miden_protocol::account::AccountId,
    ) -> Note {
        let offered = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap();
        let requested = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap();
        PswapNote::builder()
            .sender(creator)
            .storage(
                PswapNoteStorage::builder()
                    .min_requested_asset(FungibleAsset::new(requested, 100).unwrap())
                    .min_fill_step(AssetAmount::new(1).unwrap())
                    .creator_account_id(creator)
                    .build(),
            )
            .serial_number(Word::from([serial, 0, 0, 0]))
            .note_type(note_type)
            .offered_asset(FungibleAsset::new(offered, 50).unwrap())
            .build()
            .unwrap()
            .into()
    }

    /// The latest block on the mock node.
    fn tip(rpc: &MockRpcApi) -> BlockNumber {
        rpc.mock_chain.read().latest_block_header().block_num()
    }

    /// A note already on chain when it is submitted is found on the first
    /// round, and again after a restart: nothing is kept between rounds.
    #[tokio::test]
    async fn direct_tracker_finds_a_note_committed_before_submission() {
        let committed = note(700, NoteType::Private);
        let mut builder = MockChain::builder();
        builder.add_output_note(miden_protocol::transaction::RawOutputNote::Full(
            committed.clone(),
        ));
        let rpc = Arc::new(MockRpcApi::new(builder.build().unwrap()));
        let mut tracker = DirectTracker::new(rpc.clone());
        assert_eq!(tracker.last_sync(), None);

        let first = tracker
            .observe(std::slice::from_ref(&committed))
            .await
            .unwrap();
        assert_eq!(first[&committed.id()], NoteObservation::Committed);
        // The block it read is what intake and `/metrics` get.
        let read = tracker.last_sync().unwrap();
        assert_eq!(read.block, tip(&rpc));
        assert!(read.read_unix_ms > 0);

        let mut restarted = DirectTracker::new(rpc);
        let after_restart = restarted
            .observe(std::slice::from_ref(&committed))
            .await
            .unwrap();
        assert_eq!(after_restart[&committed.id()], NoteObservation::Committed);
    }

    /// A note is pending until it lands, committed once it does, and
    /// consumed once spent; a note on chain that was not asked about (same
    /// tag, same creator) is never reported.
    #[tokio::test]
    async fn direct_tracker_sees_a_note_land_then_get_spent() {
        use miden_protocol::transaction::RawOutputNote;
        use miden_testing::Auth;
        let mut builder = MockChain::builder();
        let asset =
            FungibleAsset::new(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(), 100).unwrap();
        let sender = builder
            .add_existing_wallet_with_assets(Auth::IncrNonce, [asset.into()])
            .unwrap();
        let wanted = note_for_creator(701, NoteType::Public, sender.id());
        let unrelated = note_for_creator(702, NoteType::Public, sender.id());
        assert_eq!(wanted.metadata().tag(), unrelated.metadata().tag());
        let spawn = builder.add_spawn_note([&wanted, &unrelated]).unwrap();
        let chain = builder.build().unwrap();
        let executed = chain
            .build_transaction(sender)
            .authenticated_input_note(spawn.id())
            .expected_output_note(RawOutputNote::Full(wanted.clone()))
            .expected_output_note(RawOutputNote::Full(unrelated.clone()))
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        let rpc = Arc::new(MockRpcApi::new(chain));
        let mut tracker = DirectTracker::new(rpc.clone());
        let watched = [spawn.clone(), wanted.clone()];
        let before = tracker.observe(&watched).await.unwrap();
        assert_eq!(before[&spawn.id()], NoteObservation::Committed);
        assert_eq!(before[&wanted.id()], NoteObservation::Pending);

        rpc.mock_chain
            .write()
            .add_pending_executed_transaction(&executed)
            .unwrap();
        rpc.prove_block();
        let after = tracker.observe(&watched).await.unwrap();
        assert_eq!(after[&spawn.id()], NoteObservation::Consumed);
        assert_eq!(after[&wanted.id()], NoteObservation::Committed);
        assert_eq!(after.len(), 2, "only the notes asked about");
        assert_eq!(tracker.last_sync().unwrap().block, tip(&rpc));
    }

    /// Note lookups one `observe` makes; every note is still pending.
    async fn lookups_in_round(
        rpc: &MockRpcApi,
        tracker: &mut DirectTracker,
        notes: Vec<Note>,
    ) -> usize {
        let calls = rpc.get_notes_by_id_call_count();
        let seen = tracker.observe(&notes).await.unwrap();
        assert!(seen
            .values()
            .all(|state| *state == NoteObservation::Pending));
        rpc.get_notes_by_id_call_count() - calls
    }

    /// A round costs one lookup per `note_ids_limit` pending notes, however
    /// many notes were decided before: the tracker keeps nothing that grows.
    #[tokio::test]
    async fn direct_tracker_round_cost_does_not_grow_with_decided_notes() {
        let rpc = Arc::new(MockRpcApi::new(MockChain::new()));
        rpc.prove_block();
        let limit = rpc.get_rpc_limits().await.unwrap().note_ids_limit as usize;
        let mut tracker = DirectTracker::new(rpc.clone());
        let pending: Vec<_> = (0..69)
            .map(|serial| note(10_000 + serial, NoteType::Private))
            .collect();
        assert_eq!(
            lookups_in_round(&rpc, &mut tracker, pending.clone()).await,
            1
        );
        // Ten thousand notes decided in earlier rounds (one lookup per limit).
        let decided: Vec<_> = (0..10_000)
            .map(|serial| note(serial, NoteType::Private))
            .collect();
        assert_eq!(
            lookups_in_round(&rpc, &mut tracker, decided).await,
            10_000_usize.div_ceil(limit)
        );
        // The same pending set costs the same afterwards.
        assert_eq!(
            lookups_in_round(&rpc, &mut tracker, pending.clone()).await,
            1
        );
        // More pending notes than one call holds take one call per limit.
        let many: Vec<_> = (0..250)
            .map(|serial| note(20_000 + serial, NoteType::Private))
            .collect();
        assert_eq!(
            lookups_in_round(&rpc, &mut tracker, many).await,
            250_usize.div_ceil(limit)
        );
        // Nothing pending: no lookup, only the block read.
        assert_eq!(lookups_in_round(&rpc, &mut tracker, Vec::new()).await, 0);
        assert_eq!(tracker.last_sync().unwrap().block, tip(&rpc));
    }

    struct Fixture {
        db: TestDb,
        chain: FakeChain,
        watcher: Watcher<FakeChain>,
        book: mpsc::Receiver<BookUpdate>,
        maker_id: MakerId,
    }

    async fn fixture() -> Fixture {
        let db = TestDb::new().await.unwrap();
        let maker_id = db
            .pool
            .write(|conn| Ok(maker_db::create_maker_tx(conn, "alpha")?.unwrap()))
            .await
            .unwrap();
        let chain = FakeChain::default();
        let (book_tx, book) = mpsc::channel(8);
        let watcher = Watcher::new(db.pool.clone(), chain.clone(), book_tx);
        Fixture {
            db,
            chain,
            watcher,
            book,
            maker_id,
        }
    }

    impl Fixture {
        async fn command(&self, request_id: &str, seq: u64, command: MakerCommand) {
            let header = CommandHeader::new(self.maker_id, request_id.into(), seq).unwrap();
            self.db
                .pool
                .write(move |conn| maker_db::claim_command_tx(conn, &header, &command))
                .await
                .unwrap();
        }

        async fn submit(&self, seq: u64, note: &Note) {
            let command = MakerCommand::submit(note.clone()).unwrap();
            self.command(&format!("s{seq}"), seq, command).await;
        }

        /// A public note's claim, as maker intake stored it before it became
        /// private-only: such lineages remain until they end.
        async fn legacy_public_submit(&self, seq: u64, note: &Note) {
            let order = crate::types::Order::from_note(note).unwrap();
            let command = MakerCommand::Submit {
                note: Box::new(note.clone()),
                keys: crate::types::OrderKeys::from_note(note).unwrap(),
                amounts: (order.offered_amount, order.requested_amount),
                expires_at_unix_ms: None,
            };
            self.command(&format!("s{seq}"), seq, command).await;
        }

        /// The OrderStatus events so far: (note ID, state, reason).
        async fn statuses(&self) -> Vec<(Vec<u8>, proto::OrderState, String)> {
            let maker_id = self.maker_id;
            self.db
                .pool
                .read(move |conn| read_events_tx(conn, maker_id, 0, 100))
                .await
                .unwrap()
                .into_iter()
                .map(|event| {
                    let body = proto::EventBody::decode(event.payload.as_slice()).unwrap();
                    match body.kind.unwrap() {
                        proto::event_body::Kind::OrderStatus(status) => {
                            let state = status.state();
                            (status.note_id, state, status.reason)
                        }
                        other => panic!("unexpected event {other:?}"),
                    }
                })
                .collect()
        }

        async fn status(&self, note: &Note) -> String {
            let id = note.id().to_bytes().to_vec();
            self.db
                .pool
                .read(move |conn| {
                    use crate::db::postgres_schema::orders;
                    use diesel::prelude::*;
                    Ok(orders::table
                        .find(id)
                        .select(orders::status)
                        .first::<String>(conn)?)
                })
                .await
                .unwrap()
        }
    }

    fn id(note: &Note) -> Vec<u8> {
        note.id().to_bytes().to_vec()
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_note_committed_before_its_submit_goes_live_once() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.chain.commit(&order, 5);
        f.submit(1, &order).await;
        f.watcher.round().await.unwrap();

        let update = f.book.try_recv().unwrap();
        assert_eq!(update.active.len(), 1);
        assert_eq!(update.active[0].id(), order.id());
        assert_eq!(
            update.active[0]
                .maker
                .map(|tag| (tag.maker_id, tag.root_seq)),
            Some((f.maker_id, 1)),
            "the book entry carries its maker"
        );
        assert_eq!(
            f.statuses().await,
            [(id(&order), proto::OrderState::Live, String::new())]
        );
        assert_eq!(f.status(&order).await, "active");

        f.watcher.round().await.unwrap();
        assert!(f.book.try_recv().is_err());
        assert_eq!(f.statuses().await.len(), 1, "Live is reported once");
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_note_committed_later_is_found() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.chain.state().tip = 5;
        f.submit(1, &order).await;
        f.watcher.round().await.unwrap();
        assert!(f.book.try_recv().is_err());

        // Another note with the same tag commits too; only ours counts.
        f.chain.commit(&note(2, NoteType::Private), 7);
        f.chain.commit(&order, 7);
        f.watcher.round().await.unwrap();
        assert_eq!(f.book.try_recv().unwrap().active[0].id(), order.id());
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_note_spent_before_it_was_confirmed_is_unavailable() {
        let mut f = fixture().await;
        let spent = note(2, NoteType::Private);
        f.submit(2, &spent).await;
        f.chain.commit(&spent, 4);
        f.chain.spend(&spent, 5);
        f.watcher.round().await.unwrap();

        assert!(f.book.try_recv().is_err(), "nothing goes live");
        assert_eq!(
            f.statuses().await,
            [(
                id(&spent),
                proto::OrderState::Unavailable,
                "note spent before it became live".to_string(),
            )]
        );
        let pending =
            f.db.pool
                .read(maker_db::pending_submissions_tx)
                .await
                .unwrap();
        assert!(pending.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_cancel_before_activation_keeps_the_order_out_of_the_book() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.submit(1, &order).await;
        f.command(
            "c2",
            2,
            MakerCommand::CancelAll {
                scope: CutoffScope::all(),
            },
        )
        .await;
        f.chain.commit(&order, 3);
        f.watcher.round().await.unwrap();

        assert!(f.book.try_recv().is_err());
        assert!(f.statuses().await.is_empty(), "a cancel has no event");
        assert_eq!(f.status(&order).await, "stopped");
    }

    /// A public maker note claimed before maker intake became private-only
    /// can trade before the watcher activates its claim: ingest stores it and
    /// `live_orders` admits it. When our own settlement consumes it in that
    /// window, the settlement events report the fill, so the watcher waits
    /// while the settlement is in flight, then activates the claim without
    /// reporting the note spent.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_pending_note_filled_by_our_settlement_is_not_reported_spent() {
        use crate::db::postgres_models::{SettlementAttemptRow, SettlementInputRow};
        use crate::db::postgres_schema::maker_lineages;
        use diesel::prelude::*;

        let mut f = fixture().await;
        let order = note(1, NoteType::Public);
        f.legacy_public_submit(1, &order).await;
        let row = NewOrderRow::ingested(&order, 1).unwrap();
        let tx_id = vec![7; 32];
        let attempt = SettlementAttemptRow {
            tx_id: tx_id.clone(),
            tx_result: vec![7],
            status: "prepared".into(),
        };
        let input = SettlementInputRow {
            tx_id: tx_id.clone(),
            parent_note_id: id(&order),
            child_note_id: None,
            child_note_data: None,
            fill_amount: Some(100),
        };
        f.db.pool
            .write(move |conn| {
                postgres_db::insert_orders_batch_tx(conn, &[row], 1)?;
                postgres_db::prepare_settlement_tx(conn, &attempt, &[input], None)?;
                Ok(())
            })
            .await
            .unwrap();
        // Our transaction lands before the watcher's next round.
        f.chain.commit(&order, 2);
        f.chain.spend(&order, 3);

        let maker_id = f.maker_id;
        let pool = f.db.pool.clone();
        let state = || {
            pool.read(|conn| {
                Ok(maker_lineages::table
                    .select(maker_lineages::state)
                    .first::<String>(conn)?)
            })
        };
        let events = || {
            pool.read(move |conn| {
                Ok(read_events_tx(conn, maker_id, 0, 100)?
                    .into_iter()
                    .map(|event| {
                        proto::EventBody::decode(event.payload.as_slice())
                            .unwrap()
                            .kind
                            .unwrap()
                    })
                    .collect::<Vec<_>>())
            })
        };
        let statuses = |events: &[proto::event_body::Kind]| {
            events
                .iter()
                .filter(|kind| matches!(kind, proto::event_body::Kind::OrderStatus(_)))
                .count()
        };

        // While the settlement is in flight the claim waits.
        f.watcher.round().await.unwrap();
        assert_eq!(state().await.unwrap(), "pending");
        assert_eq!(statuses(&events().await.unwrap()), 0);

        f.db.pool
            .write(move |conn| {
                postgres_db::confirm_settlement_update_tx(
                    conn,
                    &tx_id,
                    &HashSet::new(),
                    BlockNumber::from(3),
                    postgres_db::test_consumer(),
                    None,
                )?;
                Ok(())
            })
            .await
            .unwrap();
        f.watcher.round().await.unwrap();
        assert_eq!(state().await.unwrap(), "activated");
        let events = events().await.unwrap();
        assert!(
            events.iter().any(|kind| matches!(
                kind,
                proto::event_body::Kind::SettlementResolved(resolved) if resolved.committed
            )),
            "the fill is reported: {events:?}"
        );
        assert_eq!(
            statuses(&events),
            0,
            "a note our settlement filled is not reported unavailable: {events:?}"
        );
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_live_order_spent_elsewhere_is_left_to_the_spend_watch() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.submit(1, &order).await;
        f.chain.commit(&order, 2);
        f.watcher.round().await.unwrap();
        f.book.try_recv().unwrap();
        // The maker reclaims it once it is live: that spend is the spend
        // watch's (`crate::spend_watch`), so this watcher writes nothing.
        let events = f.statuses().await.len();
        f.chain.spend(&order, 6);
        f.watcher.round().await.unwrap();
        f.watcher.round().await.unwrap();

        assert!(f.book.try_recv().is_err());
        assert_eq!(f.status(&order).await, "active");
        assert_eq!(f.statuses().await.len(), events);
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_failed_round_changes_nothing_and_is_repeated_whole() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.submit(1, &order).await;
        f.chain.commit(&order, 2);
        f.chain.state().down = true;
        assert!(f.watcher.round().await.is_err());
        assert!(f.book.try_recv().is_err());

        f.chain.state().down = false;
        f.watcher.round().await.unwrap();
        assert_eq!(f.book.try_recv().unwrap().active[0].id(), order.id());
    }

    impl Fixture {
        /// Submit with live at accept on, the watcher's block at `block`.
        async fn accept(&self, seq: u64, note: &Note, block: u32) {
            let header = CommandHeader::new(self.maker_id, format!("a{seq}"), seq).unwrap();
            let command = MakerCommand::submit(note.clone()).unwrap();
            let outcome = self
                .db
                .pool
                .write(move |conn| {
                    let epoch = crate::db::postgres_test::epoch(conn)
                        .map_err(|_| crate::db::DbError::Corrupt("no owner epoch"))?;
                    let gate =
                        maker_db::AcceptGate::new(epoch, move || Some(BlockNumber::from(block)));
                    let mut round =
                        crate::gateway::intake::intake_round_tx(conn, &[(header, command)], &gate)?;
                    Ok(round.outcomes.remove(0).1)
                })
                .await
                .unwrap();
            assert!(outcome.live.is_some(), "live at accept");
        }

        /// Make every pending submission `secs` older.
        async fn age(&self, secs: u32) {
            self.db
                .pool
                .write(move |conn| {
                    use diesel::connection::SimpleConnection;
                    conn.batch_execute(&format!(
                        "UPDATE maker_lineages SET created_at = created_at - interval '{secs} seconds'"
                    ))?;
                    Ok(())
                })
                .await
                .unwrap();
        }

        async fn set_status(&self, note: &Note, status: &'static str) {
            let id = note.id().to_bytes().to_vec();
            self.db
                .pool
                .write(move |conn| {
                    use crate::db::postgres_schema::orders;
                    use diesel::prelude::*;
                    diesel::update(orders::table.find(id))
                        .set(orders::status.eq(status))
                        .execute(conn)?;
                    Ok(())
                })
                .await
                .unwrap();
        }
    }

    /// The cap needs its time AND its blocks since accept, and the round's
    /// lookup still missing the note.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn the_cap_waits_for_time_and_blocks_then_cancels() {
        let mut f = fixture().await;
        f.watcher = Watcher::new(
            f.db.pool.clone(),
            f.chain.clone(),
            f.watcher.book_tx.clone(),
        )
        .with_cap(UnconfirmedCap {
            secs: 60,
            blocks: 20,
        });
        let order = note(1, NoteType::Private);
        f.chain.state().tip = 10;
        f.accept(1, &order, 10).await;

        // Blocks passed, time not.
        f.chain.state().tip = 40;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&order).await, "active");
        // Time passed, blocks not.
        f.chain.state().tip = 29;
        f.age(61).await;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&order).await, "active");
        // Both, and still missing: the order is cancelled, with no extra call.
        f.chain.state().tip = 30;
        let observes = f.chain.state().observes;
        f.watcher.round().await.unwrap();
        assert_eq!(f.chain.state().observes, observes + 1);
        assert_eq!(f.status(&order).await, "stopped");
        let update = f.book.try_recv().unwrap();
        assert_eq!(update.removed, [order.id()]);
        assert_eq!(
            f.statuses().await,
            [
                (id(&order), proto::OrderState::Live, String::new()),
                (
                    id(&order),
                    proto::OrderState::Cancelled,
                    maker_db::NOTE_NOT_RECEIVED.to_owned()
                ),
            ]
        );
        // Closed: neither pending nor watched any more.
        f.watcher.round().await.unwrap();
        assert_eq!(f.statuses().await.len(), 2);
    }

    /// A due root that a settlement holds is not capped: the settlement
    /// decides it. Once it is back, the cap applies.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_settling_root_is_not_capped() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.accept(1, &order, 0).await;
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.set_status(&order, "settling").await;
        f.watcher.round().await.unwrap();
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&order).await, "settling");

        f.set_status(&order, "active").await;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&order).await, "stopped");
    }

    /// A note that landed is never capped, however late the round that
    /// finds it: the round's lookup is exact.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn the_cap_never_cancels_a_note_that_landed() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.accept(1, &order, 0).await;
        f.set_status(&order, "waiting").await;
        f.chain.commit(&order, 5);
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.watcher.round().await.unwrap();

        assert_eq!(f.status(&order).await, "active");
        let update = f.book.try_recv().unwrap();
        assert_eq!(update.active[0].id(), order.id(), "back from waiting");
        assert!(update.active[0].maker.is_some());
        assert_eq!(f.statuses().await.len(), 1, "LIVE only at accept");
    }

    /// One note the tracker cannot read gets no decision; the others do.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn one_unreadable_note_does_not_stop_the_round() {
        let mut f = fixture().await;
        let (bad, good) = (note(1, NoteType::Private), note(2, NoteType::Private));
        f.accept(1, &bad, 0).await;
        f.accept(2, &good, 0).await;
        f.set_status(&good, "waiting").await;
        f.chain.commit(&good, 3);
        f.chain.state().unreadable.insert(bad.id());
        f.chain.state().tip = 100;
        f.watcher.round().await.unwrap();

        assert_eq!(f.status(&good).await, "active");
        // Unread, and the cap not due yet: no decision.
        assert_eq!(f.status(&bad).await, "active");
    }

    /// A waiting order comes back once its note lands; an active one is
    /// activated in place and not sent again.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn landed_notes_activate_unconfirmed_orders_quietly() {
        let mut f = fixture().await;
        let (waiting, active) = (note(1, NoteType::Private), note(2, NoteType::Private));
        f.accept(1, &waiting, 0).await;
        f.accept(2, &active, 0).await;
        f.set_status(&waiting, "waiting").await;
        f.chain.commit(&waiting, 2);
        f.chain.commit(&active, 2);
        f.watcher.round().await.unwrap();

        let update = f.book.try_recv().unwrap();
        let sent: Vec<_> = update.active.iter().map(|order| order.id()).collect();
        assert_eq!(sent, [waiting.id()]);
        assert_eq!(f.status(&waiting).await, "active");
        assert_eq!(f.statuses().await.len(), 2, "LIVE only at accept");
    }

    /// The watcher publishes its block for intake, fresh only while recent.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn the_synced_height_is_fresh_only_after_a_recent_round() {
        let mut f = fixture().await;
        let height = f.watcher.synced_height();
        assert_eq!(height.fresh(SyncedHeight::MAX_AGE), None);
        f.chain.state().tip = 12;
        f.watcher.round().await.unwrap();
        assert_eq!(
            height.fresh(SyncedHeight::MAX_AGE),
            Some(BlockNumber::from(12))
        );
        assert_eq!(height.fresh(Duration::ZERO), None);
        // A failed round publishes nothing new.
        f.chain.state().down = true;
        f.chain.state().tip = 13;
        assert!(f.watcher.round().await.is_err());
        assert_eq!(
            height.fresh(SyncedHeight::MAX_AGE),
            Some(BlockNumber::from(12))
        );
    }

    /// Two notes with the same details but different metadata are told
    /// apart by ID: one on chain, one not.
    #[tokio::test]
    async fn direct_tracker_tells_apart_notes_sharing_details() {
        use miden_protocol::transaction::RawOutputNote;
        let landed = note(730, NoteType::Public);
        let other = note(730, NoteType::Private);
        assert_eq!(landed.details_commitment(), other.details_commitment());
        assert_ne!(landed.id(), other.id());
        let mut builder = MockChain::builder();
        builder.add_output_note(RawOutputNote::Full(landed.clone()));
        let rpc = Arc::new(MockRpcApi::new(builder.build().unwrap()));
        let mut tracker = DirectTracker::new(rpc);
        for _ in 0..2 {
            let seen = tracker
                .observe(&[landed.clone(), other.clone()])
                .await
                .unwrap();
            assert_eq!(seen[&landed.id()], NoteObservation::Committed);
            assert_eq!(seen[&other.id()], NoteObservation::Pending);
        }
    }

    /// A node that does not answer cancels nothing, even with the cap due;
    /// the next round decides.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_failed_round_caps_nothing() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.accept(1, &order, 0).await;
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.chain.state().down = true;
        assert!(f.watcher.round().await.is_err());
        assert_eq!(f.status(&order).await, "active");
        assert_eq!(f.statuses().await.len(), 1, "LIVE only");

        f.chain.state().down = false;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&order).await, "stopped");
    }

    /// A note the node's answer can't be read for is not capped: no answer
    /// is not "not on chain". It is counted as unobserved instead, and only
    /// its own window can close it (next test).
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn an_unreadable_note_is_not_capped() {
        let mut f = fixture().await;
        let (unreadable, missing) = (note(1, NoteType::Private), note(2, NoteType::Private));
        f.accept(1, &unreadable, 0).await;
        f.accept(2, &missing, 0).await;
        f.chain.state().unreadable.insert(unreadable.id());
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.watcher.round().await.unwrap();
        // The process-wide gauge is shared with other tests' rounds: read the
        // watcher's own count.
        assert_eq!(f.watcher.unobserved, 1);
        assert_eq!(f.status(&unreadable).await, "active");
        assert_eq!(f.status(&missing).await, "stopped");
    }

    /// A note that has not read for the cap's whole window, while other notes
    /// read, is closed the way the cap closes a missing note. The window
    /// starts at the first round that could not read it.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn a_note_unreadable_for_the_caps_window_is_closed() {
        let mut f = fixture().await;
        f.watcher = Watcher::new(
            f.db.pool.clone(),
            f.chain.clone(),
            f.watcher.book_tx.clone(),
        )
        .with_cap(UnconfirmedCap {
            secs: 0,
            blocks: 20,
        });
        let (bad, good) = (note(1, NoteType::Private), note(2, NoteType::Private));
        // Accepted far ahead, so the cap itself never comes due here.
        f.accept(1, &bad, 1_000).await;
        f.accept(2, &good, 1_000).await;
        f.chain.state().unreadable.insert(bad.id());

        f.chain.state().tip = 10;
        f.watcher.round().await.unwrap();
        f.chain.state().tip = 29;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&bad).await, "active", "19 blocks: not yet");
        let before = f.statuses().await.len();

        f.chain.state().tip = 30;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&bad).await, "stopped");
        assert_eq!(f.status(&good).await, "active");
        let statuses = f.statuses().await;
        assert_eq!(statuses.len(), before + 1);
        let (_, state, reason) = statuses.last().unwrap();
        assert_eq!(*state, proto::OrderState::Cancelled);
        assert_eq!(reason, maker_db::NOTE_NOT_RECEIVED);
        // Not asked about again: it is no longer pending.
        f.chain.state().tip = 60;
        f.watcher.round().await.unwrap();
        assert_eq!(f.watcher.unobserved, 0);
    }

    /// The window needs its time as well as its blocks, restarts when the
    /// note reads once, and never closes a note while no other note reads
    /// (that is what a node upgrade looks like), nor one a settlement holds.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn an_unreadable_note_needs_the_whole_window_and_other_notes_reading() {
        let mut f = fixture().await;
        let cap = |secs| UnconfirmedCap { secs, blocks: 20 };
        let rewatch = |f: &mut Fixture, secs| {
            f.watcher = Watcher::new(
                f.db.pool.clone(),
                f.chain.clone(),
                f.watcher.book_tx.clone(),
            )
            .with_cap(cap(secs));
        };
        let (bad, good) = (note(1, NoteType::Private), note(2, NoteType::Private));
        f.accept(1, &bad, 1_000).await;
        f.accept(2, &good, 1_000).await;
        f.chain.state().unreadable.insert(bad.id());

        // Blocks pass, time does not.
        rewatch(&mut f, 3_600);
        f.chain.state().tip = 10;
        f.watcher.round().await.unwrap();
        f.chain.state().tip = 100;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&bad).await, "active");

        // It reads once: the window starts again from the next failure.
        rewatch(&mut f, 0);
        f.chain.state().tip = 110;
        f.watcher.round().await.unwrap();
        f.chain.state().unreadable.remove(&bad.id());
        f.chain.state().tip = 125;
        f.watcher.round().await.unwrap();
        f.chain.state().unreadable.insert(bad.id());
        f.chain.state().tip = 126;
        f.watcher.round().await.unwrap();
        f.chain.state().tip = 145;
        f.watcher.round().await.unwrap();
        assert_eq!(
            f.status(&bad).await,
            "active",
            "19 blocks since it failed again"
        );

        // A settlement holds it: that settlement decides it.
        f.set_status(&bad, "settling").await;
        f.chain.state().tip = 146;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&bad).await, "settling");

        // Nothing else reads (here: the only other note is unreadable too).
        f.set_status(&bad, "active").await;
        f.chain.state().unreadable.insert(good.id());
        f.chain.state().tip = 300;
        f.watcher.round().await.unwrap();
        assert_eq!(f.watcher.unobserved, 2);
        assert_eq!(f.status(&bad).await, "active");
        assert_eq!(f.status(&good).await, "active");

        // The other note reads again: the bad one's window has long passed.
        f.chain.state().unreadable.remove(&good.id());
        f.chain.state().tip = 301;
        f.watcher.round().await.unwrap();
        assert_eq!(f.status(&bad).await, "stopped");
        assert_eq!(f.status(&good).await, "active");
    }

    /// The cap tells a maker nothing about an order it cancelled itself.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn the_cap_sends_nothing_after_a_cancel_all() {
        let mut f = fixture().await;
        let order = note(1, NoteType::Private);
        f.accept(1, &order, 0).await;
        f.command(
            "c2",
            2,
            MakerCommand::CancelAll {
                scope: CutoffScope::all(),
            },
        )
        .await;
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.watcher.round().await.unwrap();
        assert_eq!(f.statuses().await.len(), 1, "LIVE only, no CANCELLED");
    }

    /// Every due note is decided by the round's one observation, however
    /// many there are, and a note the answer can't be read for waits without
    /// holding up the others.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn every_due_note_is_decided_in_one_round() {
        let mut f = fixture().await;
        let orders: Vec<_> = (1..=20)
            .map(|serial| note(serial, NoteType::Private))
            .collect();
        for (seq, order) in orders.iter().enumerate() {
            f.accept(seq as u64 + 1, order, 0).await;
        }
        let (unreadable, missing) = orders.split_at(19);
        f.chain
            .state()
            .unreadable
            .extend(unreadable.iter().map(Note::id));
        f.chain.state().tip = 100;
        f.age(3600).await;
        f.watcher.round().await.unwrap();
        assert_eq!(f.chain.state().observes, 1);
        assert_eq!(f.status(&missing[0]).await, "stopped");
        for order in unreadable {
            assert_eq!(f.status(order).await, "active");
        }
    }

    /// Orders whose notes land in the same round take their FIFO slots in
    /// the order they were submitted, in every round, not only the first.
    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn notes_landing_together_keep_their_submit_order() {
        let mut f = fixture().await;
        let orders: Vec<_> = (1..=3)
            .map(|serial| note(serial, NoteType::Private))
            .collect();
        for (seq, order) in orders.iter().enumerate() {
            f.submit(seq as u64 + 1, order).await;
        }
        // A round with nothing on chain yet, then all three land at once.
        f.watcher.round().await.unwrap();
        for order in &orders {
            f.chain.commit(order, 5);
        }
        f.watcher.round().await.unwrap();
        let ids: Vec<Vec<u8>> = orders
            .iter()
            .map(|order| order.id().to_bytes().to_vec())
            .collect();
        let seqs =
            f.db.pool
                .read(move |conn| {
                    use crate::db::postgres_schema::orders;
                    use diesel::prelude::*;
                    ids.iter()
                        .map(|id| {
                            Ok(orders::table
                                .find(id)
                                .select(orders::priority_seq)
                                .first::<i64>(conn)?)
                        })
                        .collect::<crate::db::DbResult<Vec<_>>>()
                })
                .await
                .unwrap();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{seqs:?}");
    }
}
