//! The door against a fake chain and a real database.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use diesel::prelude::*;
use miden_protocol::account::AccountId;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteId, NoteType};
use miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::door::{self, Door, DoorAnswer, DoorChain, DoorRequest, NoteState, Retry};
use crate::db::postgres_schema::sync_state;
use crate::db::postgres_test::{order_of, Side, TestDb};
use crate::ingest::ChainResult;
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
    answers: HashMap<NoteId, NoteState>,
    lookups: Arc<AtomicUsize>,
}

#[async_trait]
impl DoorChain for FakeChain {
    async fn note_states(&self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteState>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        Ok(notes
            .iter()
            .map(|note| {
                let answer = self.answers.get(&note.id()).copied();
                (note.id(), answer.unwrap_or(NoteState::Unspent))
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
    chain: &FakeChain,
    book_tx: &mpsc::Sender<BookUpdate>,
    note_bytes: &[u8],
    traded: &HashSet<(TokenId, TokenId)>,
) -> DoorAnswer {
    door::handle(chain, &db.pool, book_tx, solver(), traded, note_bytes).await
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_new_private_order_is_taken_once_without_moving_the_sync_cursor() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(16);
    let chain = FakeChain::default();
    let note = order_of(1, Side::Sell, 100, 50, NoteType::Private);
    let pairs = traded(&note);
    // A cursor away from the default, so a door that wrote any value shows.
    set_cursor(&db, 41).await;
    let before = cursor(&db).await;

    let answer = handle(&db, &chain, &book_tx, &note.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Live(note.id()));
    let update = book_rx.try_recv().unwrap();
    assert_eq!(update.active.len(), 1);
    assert_eq!(update.active[0].id(), note.id());
    assert_eq!(cursor(&db).await, before);

    // Sent again: answered from its row, no node call, no second row.
    let answer = handle(&db, &chain, &book_tx, &note.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Live(note.id()));
    assert_eq!(chain.lookups.load(Ordering::Relaxed), 1);
    assert!(book_rx.try_recv().is_err());
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn spent_and_unknown_notes_are_not_stored() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(16);
    let spent = order_of(2, Side::Sell, 100, 50, NoteType::Private);
    let unknown = order_of(3, Side::Sell, 100, 50, NoteType::Private);
    let chain = FakeChain {
        answers: HashMap::from([
            (spent.id(), NoteState::Spent),
            (unknown.id(), NoteState::NotInBlock),
        ]),
        ..FakeChain::default()
    };
    let pairs = traded(&spent);

    let answer = handle(&db, &chain, &book_tx, &spent.to_bytes(), &pairs).await;
    assert_eq!(answer, DoorAnswer::Done(spent.id()));
    let answer = handle(&db, &chain, &book_tx, &unknown.to_bytes(), &pairs).await;
    assert!(matches!(
        answer,
        DoorAnswer::Retry {
            reason: Retry::NotInBlock,
            ..
        }
    ));
    assert!(book_rx.try_recv().is_err(), "nothing entered the book");
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn junk_and_untraded_pairs_never_reach_the_node() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, _book_rx) = mpsc::channel(16);
    let chain = FakeChain::default();
    let note = order_of(5, Side::Sell, 100, 50, NoteType::Private);

    let answer = handle(&db, &chain, &book_tx, &[7, 7, 7], &traded(&note)).await;
    assert_eq!(answer, DoorAnswer::Invalid("not_a_note"));
    let answer = handle(&db, &chain, &book_tx, &note.to_bytes(), &HashSet::new()).await;
    assert!(matches!(
        answer,
        DoorAnswer::Retry {
            reason: Retry::PairNotTraded,
            ..
        }
    ));
    assert_eq!(chain.lookups.load(Ordering::Relaxed), 0);
}

fn request(
    note: &Note,
    deadline: tokio::time::Instant,
) -> (DoorRequest, oneshot::Receiver<DoorAnswer>) {
    let (reply, rx) = oneshot::channel();
    let request = DoorRequest {
        note: note.to_bytes(),
        deadline,
        reply,
    };
    (request, rx)
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn the_door_answers_every_waiting_order_and_skips_late_ones() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, mut book_rx) = mpsc::channel(256);
    tokio::spawn(async move { while book_rx.recv().await.is_some() {} });
    let first = order_of(300, Side::Sell, 100, 50, NoteType::Private);
    let (door_tx, requests) = mpsc::channel(64);
    let door = Door {
        requests,
        traded: traded(&first),
    };
    let chain = FakeChain::default();
    let lookups = chain.lookups.clone();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(door::run(
        Arc::new(chain),
        door,
        db.pool.clone(),
        book_tx,
        solver(),
        cancel.clone(),
    ));

    // One request already late, one whose sender gave up: both skipped.
    let (late, late_rx) = request(&first, tokio::time::Instant::now());
    door_tx.send(late).await.unwrap();
    let later = tokio::time::Instant::now() + Duration::from_secs(30);
    let second = order_of(301, Side::Sell, 100, 50, NoteType::Private);
    let (abandoned, abandoned_rx) = request(&second, later);
    drop(abandoned_rx);
    door_tx.send(abandoned).await.unwrap();
    let mut replies = Vec::new();
    for serial in 0..20 {
        let note = order_of(302 + serial, Side::Sell, 100, 50, NoteType::Private);
        let (waiting, rx) = request(&note, later);
        door_tx.send(waiting).await.unwrap();
        replies.push((note.id(), rx));
    }
    for (id, rx) in replies {
        assert_eq!(rx.await.unwrap(), DoorAnswer::Live(id));
    }
    assert!(
        late_rx.await.is_err(),
        "a late request is dropped unanswered"
    );
    assert_eq!(
        lookups.load(Ordering::Relaxed),
        20,
        "skipped requests reach no node"
    );
    cancel.cancel();
    task.await.unwrap();
}

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_closed_door_waits_for_the_shutdown() {
    let db = TestDb::new().await.unwrap();
    let (book_tx, _book_rx) = mpsc::channel(16);
    let (door_tx, requests) = mpsc::channel(1);
    drop(door_tx);
    let note = order_of(500, Side::Sell, 100, 50, NoteType::Private);
    let door = Door {
        requests,
        traded: traded(&note),
    };
    let cancel = CancellationToken::new();
    let task = tokio::spawn(door::run(
        Arc::new(FakeChain::default()),
        door,
        db.pool.clone(),
        book_tx,
        solver(),
        cancel.clone(),
    ));
    // Its end would stop the solver: a closed door keeps running.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !task.is_finished(),
        "the door stopped when its senders went"
    );
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stops on shutdown")
        .unwrap();
}
