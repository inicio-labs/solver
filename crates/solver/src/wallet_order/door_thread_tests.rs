//! The wallet order door on its own thread: the real node lookup, isolation
//! from ingest (each on its own thread, as in production), a race with
//! ingest over the same note, a node failure, a panic and a shutdown during
//! a stuck lookup.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use miden_client::rpc::NodeRpcClient;
use miden_client::testing::mock::MockRpcApi;
use miden_protocol::account::AccountId;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteId, NoteType};
use miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE;
use miden_protocol::transaction::TransactionId;
use miden_testing::MockChain;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_util::sync::CancellationToken;

use super::door::{self, Door, DoorAnswer, DoorChain, DoorRequest, NoteState, Retry};
use crate::db::postgres_test::{order_of, Side, TestDb};
use crate::db::DbPool;
use crate::ingest::{run_ingest, ChainError, ChainResult, MidenClient, SyncResult};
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

fn request(note: &Note, wait: Duration) -> (DoorRequest, oneshot::Receiver<DoorAnswer>) {
    let (reply, rx) = oneshot::channel();
    (
        DoorRequest {
            note: note.to_bytes(),
            deadline: tokio::time::Instant::now() + wait,
            reply,
        },
        rx,
    )
}

fn drain(mut rx: mpsc::Receiver<BookUpdate>) -> Arc<StdMutex<Vec<NoteId>>> {
    let seen = Arc::new(StdMutex::new(Vec::new()));
    let out = seen.clone();
    tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            out.lock()
                .unwrap()
                .extend(update.active.iter().map(|order| order.id()));
        }
    });
    seen
}

async fn rows_of(pool: &DbPool, id: NoteId) -> i64 {
    let key = id.to_bytes().to_vec();
    pool.read(move |conn| {
        use crate::db::postgres_schema::orders;
        use diesel::prelude::*;
        Ok(orders::table
            .filter(orders::note_id.eq(key))
            .count()
            .get_result::<i64>(conn)?)
    })
    .await
    .unwrap()
}

/// A door chain the test scripts: a delay, a failure switch, a panic switch
/// and a hook run inside each lookup.
#[derive(Default)]
struct Scripted {
    delay: Duration,
    fail: AtomicBool,
    panic: AtomicBool,
    lookups: AtomicUsize,
    #[allow(clippy::type_complexity)]
    hook: StdMutex<
        Option<
            Box<
                dyn FnMut(&Note) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
                    + Send,
            >,
        >,
    >,
}

#[async_trait]
impl DoorChain for Scripted {
    async fn note_states(&self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteState>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        if self.panic.load(Ordering::Relaxed) {
            panic!("scripted panic in the door's lookup");
        }
        tokio::time::sleep(self.delay).await;
        let hooked = self
            .hook
            .lock()
            .unwrap()
            .as_mut()
            .map(|hook| hook(&notes[0]));
        if let Some(hooked) = hooked {
            hooked.await;
        }
        if self.fail.load(Ordering::Relaxed) {
            return Err(ChainError::Test("scripted node failure"));
        }
        Ok(notes
            .iter()
            .map(|note| (note.id(), NoteState::Unspent))
            .collect())
    }
}

fn start_door(
    chain: Arc<dyn DoorChain>,
    pool: DbPool,
    traded: HashSet<(TokenId, TokenId)>,
    queue: usize,
) -> (
    mpsc::Sender<DoorRequest>,
    Arc<StdMutex<Vec<NoteId>>>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let (book_tx, book_rx) = mpsc::channel(4096);
    let seen = drain(book_rx);
    let (door_tx, requests) = mpsc::channel(queue);
    let cancel = CancellationToken::new();
    let task = tokio::spawn(door::run(
        chain,
        Door { requests, traded },
        pool,
        book_tx,
        solver(),
        cancel.clone(),
    ));
    (door_tx, seen, cancel, task)
}

// The real node lookup, against the mock node.

/// A spawn note committed on a mock chain, and a wallet transaction that
/// spends it.
async fn spendable() -> (
    Note,
    miden_protocol::transaction::ExecutedTransaction,
    Arc<MockRpcApi>,
) {
    use miden_protocol::asset::FungibleAsset;
    use miden_protocol::testing::account_id::ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET;
    use miden_protocol::transaction::RawOutputNote;
    use miden_testing::Auth;
    let mut builder = MockChain::builder();
    let asset =
        FungibleAsset::new(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(), 100).unwrap();
    let sender = builder
        .add_existing_wallet_with_assets(Auth::IncrNonce, [asset.into()])
        .unwrap();
    let out: Note = {
        use miden_protocol::asset::AssetAmount;
        use miden_protocol::testing::account_id::ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1;
        use miden_protocol::Word;
        use miden_standards::note::{PswapNote, PswapNoteStorage};
        let creator = sender.id();
        PswapNote::builder()
            .sender(creator)
            .storage(
                PswapNoteStorage::builder()
                    .min_requested_asset(
                        FungibleAsset::new(
                            ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
                            100,
                        )
                        .unwrap(),
                    )
                    .min_fill_step(AssetAmount::new(1).unwrap())
                    .creator_account_id(creator)
                    .build(),
            )
            .serial_number(Word::from([9_001u32, 0, 0, 0]))
            .note_type(NoteType::Public)
            .offered_asset(
                FungibleAsset::new(ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(), 50)
                    .unwrap(),
            )
            .build()
            .unwrap()
            .into()
    };
    let spawn = builder.add_spawn_note([&out]).unwrap();
    let chain = builder.build().unwrap();
    let spend = chain
        .build_transaction(sender)
        .authenticated_input_note(spawn.id())
        .expected_output_note(RawOutputNote::Full(out))
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap();
    let rpc = Arc::new(MockRpcApi::new(chain));
    rpc.prove_block();
    (spawn, spend, rpc)
}

#[tokio::test]
async fn real_lookup_says_unspent_then_spent_and_unknown_is_not_in_block() {
    let (spawn, spend, rpc) = spendable().await;
    let chain: Arc<dyn NodeRpcClient> = rpc.clone();
    let unknown = order_of(9_002, Side::Sell, 100, 50, NoteType::Private);

    let states = chain
        .note_states(&[spawn.clone(), unknown.clone()])
        .await
        .unwrap();
    assert_eq!(states[&spawn.id()], NoteState::Unspent);
    assert_eq!(states[&unknown.id()], NoteState::NotInBlock);

    rpc.mock_chain
        .write()
        .add_pending_executed_transaction(&spend)
        .unwrap();
    rpc.prove_block();
    let states = chain
        .note_states(std::slice::from_ref(&spawn))
        .await
        .unwrap();
    assert_eq!(states[&spawn.id()], NoteState::Spent);
    // An empty ask makes no node call fail.
    assert!(chain.note_states(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn real_lookup_of_a_committed_private_order_is_unspent() {
    // The path the integration test and the wallet flow take: an order note
    // in a block.
    let note = order_of(9_003, Side::Sell, 100, 50, NoteType::Private);
    let mut builder = MockChain::builder();
    builder.add_output_note(miden_protocol::transaction::RawOutputNote::Full(
        note.clone(),
    ));
    let rpc = Arc::new(MockRpcApi::new(builder.build().unwrap()));
    let chain: Arc<dyn NodeRpcClient> = rpc;
    let states = chain
        .note_states(std::slice::from_ref(&note))
        .await
        .unwrap();
    assert_eq!(states[&note.id()], NoteState::Unspent);
}

// Isolation from ingest: each on its own thread, as in production.

/// An ingest client whose syncs take `delay`, report the notes staged in
/// `pending` once, and record when they start.
struct IngestFake {
    delay: Duration,
    pending: Arc<StdMutex<Vec<Note>>>,
    starts: Arc<StdMutex<Vec<Instant>>>,
    block: u64,
}

#[async_trait(?Send)]
impl MidenClient for IngestFake {
    async fn subscribe_pair(&mut self, _: TokenId, _: TokenId) -> ChainResult<()> {
        Ok(())
    }
    async fn sync_state(&mut self) -> ChainResult<SyncResult> {
        self.starts.lock().unwrap().push(Instant::now());
        tokio::time::sleep(self.delay).await;
        self.block += 1;
        let new_notes = std::mem::take(&mut *self.pending.lock().unwrap());
        Ok(SyncResult {
            block_num: self.block,
            new_notes,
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
        Ok(BlockNumber::from(self.block as u32))
    }
}

/// Run ingest on its own OS thread (current-thread runtime + LocalSet, like
/// production) until `cancel`.
fn spawn_ingest(
    pool: DbPool,
    fake: IngestFake,
    interval: Duration,
    cancel: CancellationToken,
) -> std::thread::JoinHandle<()> {
    let (book_tx, mut book_rx) = mpsc::channel::<BookUpdate>(4096);
    std::thread::spawn(move || {
        crate::start::run_on_local_runtime("qa-ingest", async move {
            tokio::task::spawn_local(async move { while book_rx.recv().await.is_some() {} });
            run_ingest(
                Arc::new(Mutex::new(fake)),
                pool,
                book_tx,
                interval,
                cancel,
                Arc::new(AtomicU64::new(0)),
                solver(),
            )
            .await;
        })
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn slow_wallet_lookups_never_move_ingest_syncs() {
    let db = TestDb::new().await.unwrap();
    let starts = Arc::new(StdMutex::new(Vec::new()));
    let interval = Duration::from_millis(100);
    let cancel = CancellationToken::new();
    let ingest = spawn_ingest(
        db.pool.clone(),
        IngestFake {
            delay: Duration::ZERO,
            pending: Arc::default(),
            starts: starts.clone(),
            block: 1,
        },
        interval,
        cancel.clone(),
    );
    // Each lookup takes a second: ten whole ingest intervals.
    let first = order_of(9_100, Side::Sell, 100, 50, NoteType::Private);
    let chain = Arc::new(Scripted {
        delay: Duration::from_secs(1),
        ..Scripted::default()
    });
    let (door_tx, _seen, door_cancel, door_task) =
        start_door(chain, db.pool.clone(), traded(&first), 16);
    let began = Instant::now();
    let mut replies = Vec::new();
    for serial in 0..3 {
        let note = order_of(9_100 + serial, Side::Sell, 100, 50, NoteType::Private);
        let (req, rx) = request(&note, Duration::from_secs(30));
        door_tx.send(req).await.unwrap();
        replies.push((note.id(), rx));
    }
    for (id, rx) in replies {
        assert_eq!(rx.await.unwrap(), DoorAnswer::Live(id));
    }
    let took = began.elapsed();
    cancel.cancel();
    door_cancel.cancel();
    ingest.join().unwrap();
    door_task.await.unwrap();

    let starts = starts.lock().unwrap().clone();
    let gaps: Vec<u128> = starts
        .windows(2)
        .map(|w| w[1].duration_since(w[0]).as_millis())
        .collect();
    let worst = *gaps.iter().max().unwrap();
    // Sync, persist, then sleep the interval: a gap is the interval plus one
    // empty persist, never a lookup's second (slow runners get room).
    assert!(worst < 600, "a sync waited for a wallet lookup: {gaps:?}");
    assert!(
        starts.len() as u128 >= took.as_millis() / 600,
        "ingest fell behind: {} syncs in {took:?}",
        starts.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn slow_ingest_syncs_never_hold_wallet_answers() {
    let db = TestDb::new().await.unwrap();
    let cancel = CancellationToken::new();
    // Each sync takes 5 s: before, a wallet order waited for it to end.
    let ingest = spawn_ingest(
        db.pool.clone(),
        IngestFake {
            delay: Duration::from_secs(5),
            pending: Arc::default(),
            starts: Arc::default(),
            block: 1,
        },
        Duration::from_millis(50),
        cancel.clone(),
    );
    tokio::time::sleep(Duration::from_millis(100)).await; // a sync is running
    let first = order_of(9_200, Side::Sell, 100, 50, NoteType::Private);
    let (door_tx, _seen, door_cancel, door_task) = start_door(
        Arc::new(Scripted::default()),
        db.pool.clone(),
        traded(&first),
        16,
    );
    let mut worst = Duration::ZERO;
    for serial in 0..10 {
        let note = order_of(9_200 + serial, Side::Sell, 100, 50, NoteType::Private);
        let began = Instant::now();
        let (req, rx) = request(&note, Duration::from_secs(30));
        door_tx.send(req).await.unwrap();
        assert_eq!(rx.await.unwrap(), DoorAnswer::Live(note.id()));
        worst = worst.max(began.elapsed());
    }
    assert!(
        worst < Duration::from_secs(2),
        "an answer waited for a sync: {worst:?}"
    );
    cancel.cancel();
    door_cancel.cancel();
    ingest.join().unwrap();
    door_task.await.unwrap();
}

// Races with ingest.

/// Ingest and the door run at the same time. Ingest
/// saves the same public note while the door is between its row read and
/// its save.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn ingest_saves_the_note_while_the_door_looks_it_up() {
    let db = TestDb::new().await.unwrap();
    let note = order_of(9_400, Side::Sell, 100, 50, NoteType::Public);
    let pending = Arc::new(StdMutex::new(Vec::new()));
    let cancel = CancellationToken::new();
    let (ingest_book_tx, mut ingest_book_rx) = mpsc::channel::<BookUpdate>(64);
    let ingest_seen = Arc::new(StdMutex::new(Vec::<NoteId>::new()));
    {
        let seen = ingest_seen.clone();
        tokio::spawn(async move {
            while let Some(update) = ingest_book_rx.recv().await {
                seen.lock()
                    .unwrap()
                    .extend(update.active.iter().map(|o| o.id()));
            }
        });
    }
    let ingest = {
        let (pool, pending, cancel) = (db.pool.clone(), pending.clone(), cancel.clone());
        std::thread::spawn(move || {
            crate::start::run_on_local_runtime("qa-ingest", async move {
                run_ingest(
                    Arc::new(Mutex::new(IngestFake {
                        delay: Duration::ZERO,
                        pending,
                        starts: Arc::default(),
                        block: 1,
                    })),
                    pool,
                    ingest_book_tx,
                    Duration::from_millis(20),
                    cancel,
                    Arc::new(AtomicU64::new(0)),
                    solver(),
                )
                .await;
            })
        })
    };
    // Inside the door's lookup: hand the note to ingest and wait until
    // ingest's row is there.
    let chain = Arc::new(Scripted::default());
    {
        let (pool, pending, staged) = (db.pool.clone(), pending.clone(), note.clone());
        *chain.hook.lock().unwrap() = Some(Box::new(move |_| {
            pending.lock().unwrap().push(staged.clone());
            let (pool, id) = (pool.clone(), staged.id());
            Box::pin(async move {
                for _ in 0..500 {
                    if rows_of(&pool, id).await == 1 {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                panic!("ingest never saved the note");
            })
        }));
    }
    let (door_tx, door_seen, door_cancel, door_task) =
        start_door(chain, db.pool.clone(), traded(&note), 4);
    let (req, rx) = request(&note, Duration::from_secs(30));
    door_tx.send(req).await.unwrap();
    assert_eq!(rx.await.unwrap(), DoorAnswer::Live(note.id()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rows_of(&db.pool, note.id()).await, 1, "one row");
    let from_door = door_seen
        .lock()
        .unwrap()
        .iter()
        .filter(|id| **id == note.id())
        .count();
    let from_ingest = ingest_seen
        .lock()
        .unwrap()
        .iter()
        .filter(|id| **id == note.id())
        .count();
    assert_eq!(from_door + from_ingest, 1, "the book got it exactly once");
    cancel.cancel();
    door_cancel.cancel();
    ingest.join().unwrap();
    door_task.await.unwrap();
}

// Failures and shutdown.

#[tokio::test]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_node_failure_is_retry_and_the_door_keeps_serving() {
    let db = TestDb::new().await.unwrap();
    let first = order_of(9_500, Side::Sell, 100, 50, NoteType::Private);
    let chain = Arc::new(Scripted::default());
    chain.fail.store(true, Ordering::Relaxed);
    let (door_tx, _seen, cancel, task) =
        start_door(chain.clone(), db.pool.clone(), traded(&first), 4);
    let (req, rx) = request(&first, Duration::from_secs(30));
    door_tx.send(req).await.unwrap();
    assert!(matches!(
        rx.await.unwrap(),
        DoorAnswer::Retry {
            reason: Retry::Unavailable,
            ..
        }
    ));
    assert_eq!(rows_of(&db.pool, first.id()).await, 0);
    chain.fail.store(false, Ordering::Relaxed);
    let (req, rx) = request(&first, Duration::from_secs(30));
    door_tx.send(req).await.unwrap();
    assert_eq!(rx.await.unwrap(), DoorAnswer::Live(first.id()));
    cancel.cancel();
    task.await.unwrap();
}

/// Start the door the way production does (spawn_client_thread), with a
/// scripted chain.
fn door_thread(
    chain: Arc<Scripted>,
    pool: DbPool,
    traded: HashSet<(TokenId, TokenId)>,
    cancel: CancellationToken,
) -> (mpsc::Sender<DoorRequest>, std::thread::JoinHandle<()>) {
    let (door_tx, requests) = mpsc::channel(16);
    let (book_tx, mut book_rx) = mpsc::channel::<BookUpdate>(64);
    tokio::spawn(async move { while book_rx.recv().await.is_some() {} });
    let task_cancel = cancel.clone();
    let (thread, _ready) =
        crate::start::spawn_client_thread("qa-door", cancel, move || async move {
            let chain: Arc<dyn DoorChain> = chain;
            let task = tokio::task::spawn_local(door::run(
                chain,
                Door { requests, traded },
                pool,
                book_tx,
                solver(),
                task_cancel,
            ));
            Ok(vec![("wallet-door", task)])
        })
        .unwrap();
    (door_tx, thread)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn a_panic_in_the_door_stops_the_solver() {
    let db = TestDb::new().await.unwrap();
    let note = order_of(9_600, Side::Sell, 100, 50, NoteType::Private);
    let chain = Arc::new(Scripted::default());
    chain.panic.store(true, Ordering::Relaxed);
    let cancel = CancellationToken::new();
    let (door_tx, thread) = door_thread(chain, db.pool.clone(), traded(&note), cancel.clone());
    let (req, rx) = request(&note, Duration::from_secs(30));
    door_tx.send(req).await.unwrap();
    assert!(rx.await.is_err(), "no answer from a panicked door");
    tokio::time::timeout(Duration::from_secs(5), cancel.cancelled())
        .await
        .expect("the solver's cancel fired");
    tokio::task::spawn_blocking(move || thread.join())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires SOLVER_TEST_DATABASE_URL"]
async fn shutdown_during_a_stuck_lookup_is_prompt() {
    let db = TestDb::new().await.unwrap();
    let note = order_of(9_700, Side::Sell, 100, 50, NoteType::Private);
    let chain = Arc::new(Scripted {
        delay: Duration::from_secs(120),
        ..Scripted::default()
    });
    let cancel = CancellationToken::new();
    let (door_tx, thread) = door_thread(
        chain.clone(),
        db.pool.clone(),
        traded(&note),
        cancel.clone(),
    );
    let (req, _rx) = request(&note, Duration::from_secs(300));
    door_tx.send(req).await.unwrap();
    while chain.lookups.load(Ordering::Relaxed) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let began = Instant::now();
    cancel.cancel();
    tokio::task::spawn_blocking(move || thread.join())
        .await
        .unwrap()
        .unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "shutdown waited for the lookup: {:?}",
        began.elapsed()
    );
    assert_eq!(rows_of(&db.pool, note.id()).await, 0);
}
