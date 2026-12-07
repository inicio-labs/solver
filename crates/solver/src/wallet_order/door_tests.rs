//! The door on ingest's side, against a fake chain and a real database.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use diesel::prelude::*;
use miden_protocol::account::AccountId;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteId, NoteType};
use miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE;
use miden_protocol::transaction::TransactionId;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_util::sync::CancellationToken;

use super::door::{self, Door, DoorAnswer, DoorRequest, Retry};
use crate::db::postgres_schema::sync_state;
use crate::db::postgres_test::{order_of, Side, TestDb};
use crate::ingest::{run_ingest, Admission, ChainResult, MidenClient, SyncResult};
use crate::types::{BookUpdate, TokenId};

fn solver() -> AccountId {
    ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
        .try_into()
        .unwrap()
}

fn traded(note: &Note) -> HashSet<(TokenId, TokenId)> {
    let pswap = miden_standards::note::PswapNote::try_from(note).unwrap();
    HashSet::from([(
        pswap.offered_asset().faucet_id(),
        pswap.storage().min_requested_asset().faucet_id(),
    )])
}

/// A chain whose node answers each note as told (unspent by default).
#[derive(Default)]
struct FakeChain {
    answers: HashMap<NoteId, Admission>,
    /// Notes in a block the client has not synced yet: `Behind` when the
    /// caller asks for synced blocks only, imported otherwise.
    unsynced: HashSet<NoteId>,
    /// How long each lookup and import takes.
    delay: Duration,
    admitted: Arc<AtomicUsize>,
    syncs: Arc<AtomicUsize>,
    /// When each sync started.
    sync_times: Arc<std::sync::Mutex<Vec<tokio::time::Instant>>>,
}

#[async_trait(?Send)]
impl MidenClient for FakeChain {
    async fn subscribe_pair(&mut self, _: TokenId, _: TokenId) -> ChainResult<()> {
        Ok(())
    }
    async fn sync_state(&mut self) -> ChainResult<SyncResult> {
        self.syncs.fetch_add(1, Ordering::Relaxed);
        self.sync_times
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        Ok(SyncResult {
            block_num: 5,
            new_notes: Vec::new(),
            consumed_notes: Vec::new(),
        })
    }
    async fn stored_notes(&mut self) -> ChainResult<Vec<Note>> {
        Ok(Vec::new())
    }
    async fn check_consumed_notes(&mut self, _: &[Note]) -> ChainResult<HashSet<NoteId>> {
        Ok(HashSet::new())
    }
    async fn transaction_committed(
        &mut self,
        _: AccountId,
        _: TransactionId,
        _: BlockNumber,
        _: BlockNumber,
    ) -> ChainResult<Option<BlockNumber>> {
        Ok(None)
    }
    async fn fetch_token_metadata(&mut self, _: TokenId) -> ChainResult<Option<(u8, String)>> {
        Ok(None)
    }
    async fn chain_tip(&mut self) -> ChainResult<BlockNumber> {
        Ok(BlockNumber::from(5))
    }
    async fn admit_committed(
        &mut self,
        notes: &[Note],
        only_synced: bool,
    ) -> ChainResult<HashMap<NoteId, Admission>> {
        self.admitted.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(self.delay).await;
        Ok(notes
            .iter()
            .map(|note| {
                let answer = if only_synced && self.unsynced.contains(&note.id()) {
                    Admission::Behind
                } else {
                    let answer = self.answers.get(&note.id()).copied();
                    answer.unwrap_or(Admission::Unspent)
                };
                (note.id(), answer)
            })
            .collect())
    }
}

async fn cursor(db: &TestDb) -> i64 {
    db.pool
        .read(|conn| {
            Ok(sync_state::table
                .find(1_i16)
                .select(sync_state::last_fetched_block)
                .first::<i64>(conn)?)
        })
        .await
        .unwrap()
}

async fn set_cursor(db: &TestDb, block: i64) {
    db.pool
        .write(move |conn| {
            diesel::update(sync_state::table.find(1_i16))
                .set(sync_state::last_fetched_block.eq(block))
                .execute(conn)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn handle(
    db: &TestDb,
    chain: &mut FakeChain,
    book_tx: &mpsc::Sender<BookUpdate>,
    note_bytes: &[u8],
    traded: &HashSet<(TokenId, TokenId)>,
) -> DoorAnswer {
    door::handle(
        chain,
        &db.pool,
        book_tx,
        solver(),
        traded,
        note_bytes,
        Duration::from_secs(3),
    )
    .await
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_new_private_order_is_taken_once_without_moving_the_sync_cursor() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(16);
    let mut chain = FakeChain::default();
    let note = order_of(1, Side::Sell, 100, 50, NoteType::Private);
    let pairs = traded(&note);
    // A cursor away from the default, so a door that wrote any value shows.
    set_cursor(&db, 41).await;
    let before = cursor(&db).await;

    let answer = handle(&db, &mut chain, &book_tx, &note.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Live(note.id()));
    let update = book_rx.try_recv().unwrap();
    assert_eq!(update.active.len(), 1);
    assert_eq!(update.active[0].id(), note.id());
    assert_eq!(cursor(&db).await, before);

    // Sent again: answered from its row, no node call, no second row.
    let answer = handle(&db, &mut chain, &book_tx, &note.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Live(note.id()));
    assert_eq!(chain.admitted.load(Ordering::Relaxed), 1);
    assert!(book_rx.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn spent_unknown_and_behind_notes_are_not_stored() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(16);
    let spent = order_of(2, Side::Sell, 100, 50, NoteType::Private);
    let unknown = order_of(3, Side::Sell, 100, 50, NoteType::Private);
    let behind = order_of(4, Side::Sell, 100, 50, NoteType::Public);
    let mut chain = FakeChain {
        answers: HashMap::from([
            (spent.id(), Admission::Spent),
            (unknown.id(), Admission::NotInBlock),
        ]),
        // The door asks for synced blocks only: a note above ingest's sync
        // waits for that sync instead of subscribing ingest to its tag.
        unsynced: HashSet::from([behind.id()]),
        ..FakeChain::default()
    };
    let pairs = traded(&spent);

    let answer = handle(&db, &mut chain, &book_tx, &spent.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Done(spent.id()));
    let answer = handle(&db, &mut chain, &book_tx, &unknown.to_bytes(), &pairs).await;
    assert!(matches!(
        answer,
        DoorAnswer::Retry {
            reason: Retry::NotInBlock,
            ..
        }
    ));
    let answer = handle(&db, &mut chain, &book_tx, &behind.to_bytes(), &pairs).await;
    assert!(
        matches!(answer, DoorAnswer::Retry { reason: Retry::Behind, after } if after >= Duration::from_secs(1))
    );
    assert!(book_rx.try_recv().is_err(), "nothing entered the book");
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn junk_and_untraded_pairs_never_reach_the_node() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, _book_rx) = mpsc::channel(16);
    let mut chain = FakeChain::default();
    let note = order_of(5, Side::Sell, 100, 50, NoteType::Private);

    let answer = handle(&db, &mut chain, &book_tx, &[7, 7, 7], &traded(&note)).await;
    assert_eq!(answer, DoorAnswer::Invalid("not_a_note"));
    let answer = handle(&db, &mut chain, &book_tx, &note.to_bytes(), &HashSet::new()).await;
    assert!(matches!(
        answer,
        DoorAnswer::Retry {
            reason: Retry::PairNotTraded,
            ..
        }
    ));
    assert_eq!(chain.admitted.load(Ordering::Relaxed), 0);
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn wallet_orders_never_hold_back_ingest_syncs() {
    syncs_keep_their_rhythm(Duration::ZERO, 300).await;
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn slow_wallet_orders_never_hold_back_ingest_syncs() {
    // Each lookup takes a third of the gap: without the due sync first,
    // up to eight of them would run back to back past it.
    syncs_keep_their_rhythm(Duration::from_millis(100), 400).await;
}

async fn syncs_keep_their_rhythm(delay: Duration, first_serial: u32) {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(256);
    tokio::spawn(async move { while book_rx.recv().await.is_some() {} });
    let syncs = Arc::new(AtomicUsize::new(0));
    let sync_times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let chain = FakeChain {
        syncs: syncs.clone(),
        sync_times: sync_times.clone(),
        delay,
        ..FakeChain::default()
    };
    let first = order_of(first_serial, Side::Sell, 100, 50, NoteType::Private);
    let (door_tx, door_rx) = mpsc::channel(64);
    let cancel = CancellationToken::new();
    let interval = Duration::from_millis(300);
    let local = tokio::task::LocalSet::new();
    let pool = db.pool.clone();
    let task_cancel = cancel.clone();
    let door = Door {
        requests: door_rx,
        traded: traded(&first),
    };
    local.spawn_local(run_ingest(
        Arc::new(Mutex::new(chain)),
        pool,
        book_tx,
        interval,
        task_cancel,
        Arc::new(AtomicU64::new(0)),
        solver(),
        Some(door),
    ));
    local
        .run_until(async {
            // One request already late: dropped unanswered.
            let (late_tx, late_rx) = oneshot::channel();
            door_tx
                .send(DoorRequest {
                    note: first.to_bytes(),
                    deadline: tokio::time::Instant::now(),
                    reply: late_tx,
                })
                .await
                .unwrap();
            let mut replies = Vec::new();
            for serial in 0..20 {
                let note = order_of(
                    first_serial + 1 + serial,
                    Side::Sell,
                    100,
                    50,
                    NoteType::Private,
                );
                let (tx, rx) = oneshot::channel();
                door_tx
                    .send(DoorRequest {
                        note: note.to_bytes(),
                        deadline: tokio::time::Instant::now() + Duration::from_secs(30),
                        reply: tx,
                    })
                    .await
                    .unwrap();
                replies.push((note.id(), rx));
            }
            let started = tokio::time::Instant::now();
            for (id, rx) in replies {
                assert_eq!(rx.await.unwrap(), DoorAnswer::Live(id));
            }
            let took = started.elapsed();
            // 20 requests at most 8 per gap: at least three gaps, and the
            // syncs kept their rhythm meanwhile. A slow order may make one
            // sync late, never the ones after it.
            assert!(took >= interval * 2, "served too fast: {took:?}");
            let expected = (took.as_millis() / interval.as_millis()) as usize;
            let syncs = syncs.load(Ordering::Relaxed);
            assert!(syncs >= expected, "syncs fell behind: {syncs} in {took:?}");
            // No order starts once a sync is due: a sync is late by at most
            // the one order already running when it fell due.
            let times = sync_times.lock().unwrap().clone();
            let start = times[0];
            for (k, at) in times.iter().enumerate() {
                let late = at.saturating_duration_since(start + interval * k as u32);
                assert!(
                    late <= delay + Duration::from_millis(60),
                    "sync {k} started {late:?} late"
                );
            }
            assert!(
                late_rx.await.is_err(),
                "a late request is dropped unanswered"
            );
            cancel.cancel();
        })
        .await;
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_closed_door_never_stops_ingest() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(16);
    tokio::spawn(async move { while book_rx.recv().await.is_some() {} });
    let syncs = Arc::new(AtomicUsize::new(0));
    let chain = FakeChain {
        syncs: syncs.clone(),
        ..FakeChain::default()
    };
    let (door_tx, door_rx) = mpsc::channel(1);
    drop(door_tx);
    let note = order_of(500, Side::Sell, 100, 50, NoteType::Private);
    let door = Door {
        requests: door_rx,
        traded: traded(&note),
    };
    let cancel = CancellationToken::new();
    let interval = Duration::from_millis(100);
    let local = tokio::task::LocalSet::new();
    let ingest = local.spawn_local(run_ingest(
        Arc::new(Mutex::new(chain)),
        db.pool.clone(),
        book_tx,
        interval,
        cancel.clone(),
        Arc::new(AtomicU64::new(0)),
        solver(),
        Some(door),
    ));
    local
        .run_until(async {
            tokio::time::sleep(interval * 5).await;
            assert!(!ingest.is_finished(), "ingest stopped with the door");
            assert!(
                syncs.load(Ordering::Relaxed) >= 4,
                "ingest kept syncing after the door closed"
            );
            cancel.cancel();
            ingest.await.unwrap();
        })
        .await;
}
