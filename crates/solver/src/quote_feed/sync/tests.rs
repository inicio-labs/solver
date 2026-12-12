use std::sync::Arc;
use std::time::Duration;

use miden_protocol::note::NoteId;
use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::book_feed::{BookEntry, BookFeed, Pair};
use crate::matching::types::RateKey;
use crate::price::{AssetCode, MarketPlan};
use crate::price_api::AnswerTerms;
use crate::quote_feed::source::{FeedState, Session};
use crate::quote_feed::wire::{self, Context};

fn pair() -> Pair {
    (
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
    )
}

fn prices() -> Arc<PriceSnapshot> {
    Arc::new(PriceSnapshot::for_tests(
        &[(pair().0, pair().1, "2", Instant::now())],
        &[],
        Duration::from_secs(30),
    ))
}

fn session(owner_epoch: u64, nonce: u64) -> Session {
    let (a, b) = pair();
    Session {
        network: "testnet".into(),
        owner_epoch,
        nonce,
        build: "test".into(),
        context: Context {
            tokens: Vec::new(),
            plan: MarketPlan::new(
                [
                    (a, AssetCode::parse("AAA").unwrap()),
                    (b, AssetCode::parse("BBB").unwrap()),
                ],
                Vec::new(),
                AssetCode::parse("BBB").unwrap(),
            )
            .unwrap(),
            terms: AnswerTerms {
                vs_currency: "usdt".into(),
                precision: "full".into(),
                swap_matching_trigger_ms: 1,
                swap_sync_ms: 1,
                swap_proving_ms: 1,
                swap_block_ms: 1,
                swap_offmarket_tolerance_bps: 0,
                clearing_fee_ppm: 0,
            },
        },
    }
}

fn config() -> SyncConfig {
    SyncConfig {
        network: "testnet".into(),
        silence: Duration::from_millis(500),
        stale: Duration::from_millis(400),
        ready_stale: Duration::from_millis(800),
        max_connections: 4,
    }
}

/// A quote host's sync loop on a local port, and what it publishes.
struct Host {
    address: std::net::SocketAddr,
    health: Arc<FeedHealth>,
    book: watch::Receiver<Arc<crate::matching::types::QuoteBook>>,
    context: watch::Receiver<Arc<QuoteContext>>,
    cancel: CancellationToken,
}

impl Drop for Host {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn host(config: SyncConfig) -> Host {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let health = Arc::new(FeedHealth::new(&config));
    let (prices, _) = watch::channel(Arc::new(PriceSnapshot::default()));
    let (book, book_rx) = watch::channel(Arc::new(crate::matching::types::QuoteBook::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let (stats, _) = watch::channel(Arc::new(SettlementStats::default()));
    let (context, context_rx) = watch::channel(Arc::new(QuoteContext::empty()));
    let cancel = CancellationToken::new();
    tokio::spawn(run_sync(
        listener,
        config,
        Arc::clone(&health),
        SyncOutputs {
            prices,
            book,
            remembered,
            stats,
            context,
        },
        cancel.clone(),
    ));
    Host {
        address,
        health,
        book: book_rx,
        context: context_rx,
        cancel,
    }
}

/// Wait until `check` holds, for up to five seconds.
async fn until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting: {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn note(seed: u64) -> NoteId {
    NoteId::try_from_hex(&format!("0x{seed:064x}")).unwrap()
}

/// A hand-driven solver: its feed state and the frames it would send.
struct Solver {
    state: FeedState,
    matcher: BookFeed,
    batches: mpsc::UnboundedReceiver<crate::book_feed::BookBatch>,
    connection: u64,
    last: u64,
    hello: proto::Frame,
}

impl Solver {
    fn new(owner_epoch: u64, nonce: u64) -> Self {
        let (tx, batches) = mpsc::unbounded_channel();
        let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
        let connection = state.register();
        Self {
            state,
            matcher: BookFeed::new(tx),
            batches,
            connection,
            last: 0,
            hello: session(owner_epoch, nonce).hello(),
        }
    }

    /// `Hello` and a snapshot.
    fn snapshot(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.last = self.state.snapshot(self.connection, &self.hello, &mut out);
        out
    }

    /// An order offering `offered` enters the book; the next frame.
    fn order(&mut self, seed: u64, offered: u64) -> Vec<u8> {
        self.matcher.live_entry(BookEntry {
            id: note(seed),
            pair: pair(),
            rate: RateKey::new(2 * offered, offered),
            priority: seed,
            min_fill_step: 0,
        });
        self.matcher.flush();
        let batches = vec![self.batches.try_recv().unwrap()];
        self.state.round(
            batches,
            prices(),
            Arc::new(SettlementStats::default()),
            0,
            tokio::time::Instant::now(),
        );
        self.next()
    }

    fn next(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.state
            .next_frame(self.connection, &mut self.last, &mut out)
            .unwrap();
        out
    }
}

async fn connect(host: &Host) -> TcpStream {
    TcpStream::connect(host.address).await.unwrap()
}

fn volume(book: &crate::matching::types::QuoteBook) -> u64 {
    book.levels
        .get(&pair())
        .map_or(0, |levels| levels.iter().map(|level| level.volume).sum())
}

#[tokio::test]
async fn a_snapshot_then_batches_make_a_fresh_copy() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    assert!(!host.health.fresh());
    stream.write_all(&solver.order(1, 10)).await.ok();
    // The batch before the snapshot on this connection is not applied: the
    // connection's first frame must be a Hello.
    until("refused", || host.health.refused(Refused::NoHello) == 1).await;

    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.phase() == Phase::Synced).await;
    assert!(host.health.fresh());
    assert_eq!(volume(&host.book.borrow()), 10);
    assert!(
        host.context.has_changed().is_ok(),
        "the session's context was published"
    );
    stream.write_all(&solver.order(2, 5)).await.unwrap();
    until("applied", || volume(&host.book.borrow()) == 15).await;
    assert_eq!(host.health.seq(), solver.state.seq());
    // Heartbeats keep it fresh; without them it ages out.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        stream.write_all(&solver.next()).await.unwrap();
    }
    assert!(host.health.fresh());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!host.health.fresh(), "stale after the limit");
    assert!(host.health.ready(), "still ready for the load balancer");
}

#[tokio::test]
async fn a_gap_keeps_the_copy_until_it_ages_and_a_mismatch_drops_it_at_once() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    stream.write_all(&solver.order(1, 10)).await.unwrap();
    until("applied", || volume(&host.book.borrow()) == 10).await;
    // A lost batch: the next one skips a seq.
    let _lost = solver.order(2, 5);
    stream.write_all(&solver.order(3, 5)).await.unwrap();
    until("gap", || host.health.resyncs(Resync::Gap) == 1).await;
    assert_eq!(host.health.phase(), Phase::Recovering);
    assert!(host.health.fresh(), "kept while young");
    assert_eq!(volume(&host.book.borrow()), 10);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!host.health.fresh());

    // A new snapshot brings it back; then a changed field drops it at once.
    let mut solver = Solver::new(1, 2);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    let mut decoder = wire::Decoder::default();
    decoder.push(&solver.order(1, 10));
    let mut frame = decoder.next_frame().unwrap().unwrap();
    let Some(Kind::Batch(batch)) = frame.kind.as_mut() else {
        panic!("a batch");
    };
    batch.live[0].orders[0].priority += 1;
    let mut changed = Vec::new();
    wire::encode(&frame, &mut changed);
    stream.write_all(&changed).await.unwrap();
    until("mismatch", || host.health.resyncs(Resync::Mismatch) == 1).await;
    assert!(!host.health.fresh(), "dropped at once");
    assert_eq!(host.health.phase(), Phase::Waiting);
}

#[tokio::test]
async fn an_older_session_is_refused_and_a_newer_one_takes_over() {
    let host = host(config()).await;
    let mut current = Solver::new(5, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&current.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;

    let mut older = Solver::new(4, 9);
    let mut stray = connect(&host).await;
    stray.write_all(&older.snapshot()).await.unwrap();
    until("refused", || {
        host.health.refused(Refused::OlderSession) == 1
    })
    .await;
    // The current session goes on.
    stream.write_all(&current.order(1, 10)).await.unwrap();
    until("applied", || volume(&host.book.borrow()) == 10).await;

    let mut newer = Solver::new(6, 2);
    let mut replacing = connect(&host).await;
    replacing.write_all(&newer.snapshot()).await.unwrap();
    until("replaced", || host.health.resyncs(Resync::Replaced) == 1).await;
    until("synced again", || volume(&host.book.borrow()) == 0).await;
    replacing.write_all(&newer.order(7, 3)).await.unwrap();
    until("new session's book", || volume(&host.book.borrow()) == 3).await;
}

#[tokio::test]
async fn another_network_or_protocol_is_refused() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut mainnet = session(1, 1);
    mainnet.network = "mainnet".into();
    solver.hello = mainnet.hello();
    connect(&host)
        .await
        .write_all(&solver.snapshot())
        .await
        .unwrap();
    until("network", || host.health.refused(Refused::Network) == 1).await;

    let mut hello = session(1, 1).hello();
    if let Some(Kind::Hello(inner)) = hello.kind.as_mut() {
        inner.protocol = PROTOCOL + 1;
    }
    solver.hello = hello;
    connect(&host)
        .await
        .write_all(&solver.snapshot())
        .await
        .unwrap();
    until("protocol", || host.health.refused(Refused::Protocol) == 1).await;
    assert_eq!(host.health.phase(), Phase::Waiting);
}

/// F4: a Hello on a new connection does not make an old copy fresh.
#[tokio::test]
async fn only_frames_that_confirm_the_copy_refresh_it() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    drop(stream);
    until("closed", || host.health.resyncs(Resync::Closed) == 1).await;
    // The solver reconnects and keeps sending Hellos, never a snapshot.
    let mut reconnect = connect(&host).await;
    for _ in 0..6 {
        let mut out = Vec::new();
        wire::encode(&solver.hello, &mut out);
        reconnect.write_all(&out).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!host.health.fresh(), "a Hello is not a confirmation");
}

#[tokio::test]
async fn a_silent_connection_is_closed() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    until("silent", || host.health.resyncs(Resync::Silent) == 1).await;
    // Bytes that are not a frame end a connection too.
    let mut garbage = connect(&host).await;
    garbage.write_all(&[0, 0, 0, 2, 0xff, 0xff]).await.unwrap();
    let mut buf = [0_u8; 8];
    let read = tokio::time::timeout(Duration::from_secs(2), garbage.read(&mut buf))
        .await
        .expect("closed by the host");
    assert!(matches!(read, Ok(0) | Err(_)));
}

/// F1: a new session's lag is measured against its own first frame, not
/// the old process's clock.
#[tokio::test]
async fn each_session_measures_lag_from_its_own_start() {
    let host = host(config()).await;
    let mut first = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&first.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    // A process that has run for minutes...
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut out = Vec::new();
    first
        .state
        .next_frame(first.connection, &mut first.last, &mut out)
        .unwrap();
    let mut decoder = wire::Decoder::default();
    decoder.push(&out);
    let mut beat = decoder.next_frame().unwrap().unwrap();
    if let Some(Kind::Heartbeat(inner)) = beat.kind.as_mut() {
        inner.sent_ms += 600_000;
    }
    out.clear();
    wire::encode(&beat, &mut out);
    stream.write_all(&out).await.unwrap();
    until("confirmed", || host.health.lag() == Duration::ZERO).await;
    // ...is replaced by a new one whose clock starts at zero.
    let mut second = Solver::new(2, 2);
    connect(&host)
        .await
        .write_all(&second.snapshot())
        .await
        .unwrap();
    until("new session", || {
        host.health.sessions.load(Ordering::Relaxed) == 2
    })
    .await;
    until("synced", || host.health.fresh()).await;
    assert!(
        host.health.lag() < Duration::from_millis(100),
        "{:?}",
        host.health.lag()
    );
}

#[tokio::test]
async fn a_copy_follows_the_solvers_writer_over_tcp() {
    // Above the writer's one-second heartbeat, as in production.
    let host = host(SyncConfig {
        stale: Duration::from_secs(3),
        ready_stale: Duration::from_secs(15),
        silence: Duration::from_secs(10),
        ..config()
    })
    .await;
    let cancel = CancellationToken::new();
    let (batches_tx, batches) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(batches_tx);
    let (_prices_tx, prices_rx) = watch::channel(prices());
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, _) = watch::channel(Arc::new(crate::matching::types::QuoteBook::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    crate::quote_feed::source::spawn_feed_thread(
        Some(crate::quote_feed::source::Sending {
            endpoints: vec![host.address.to_string()],
            session: session(1, 1),
        }),
        crate::quote_feed::source::Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        crate::quote_feed::source::Outputs { book, remembered },
        cancel.clone(),
    )
    .unwrap();
    until("synced", || host.health.fresh()).await;
    for seed in 1..=20 {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: pair(),
            rate: RateKey::new(2 * seed, seed),
            priority: seed,
            min_fill_step: 0,
        });
        if seed % 3 == 0 {
            matcher.gone(note(seed - 1));
        }
        matcher.flush();
    }
    // Orders 2, 5, ..., 17 left again.
    let expected: u64 = (1..=20).filter(|seed| seed % 3 != 2 || *seed == 20).sum();
    until("followed", || volume(&host.book.borrow()) == expected).await;
    // Heartbeats keep it fresh while nothing changes.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(host.health.fresh());
    cancel.cancel();
}

/// A connection that never says Hello is closed after the silence limit,
/// however many bytes it trickles; at the cap such a connection makes room
/// for a new one.
#[tokio::test]
async fn strangers_do_not_hold_the_feed_port() {
    let host = host(SyncConfig {
        max_connections: 2,
        ..config()
    })
    .await;
    // The oldest is evicted first.
    let mut idle = connect(&host).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut trickling = connect(&host).await;
    // The solver gets in although both slots are taken.
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.phase() == Phase::Synced).await;
    assert_eq!(host.health.refused(Refused::TooMany), 1);
    let mut buf = [0_u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(1), idle.read(&mut buf)).await;
    assert!(matches!(read, Ok(Ok(0) | Err(_))), "evicted: {read:?}");
    // The other trickles a byte of a frame now and then, within the
    // silence limit: closed anyway, for never saying Hello.
    let started = Instant::now();
    while host.health.refused(Refused::NoHello) == 0 {
        assert!(started.elapsed() < Duration::from_secs(5), "never closed");
        let _ = trickling.write_all(&[0]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let read = tokio::time::timeout(Duration::from_secs(1), trickling.read(&mut buf)).await;
    assert!(matches!(read, Ok(Ok(0) | Err(_))), "closed: {read:?}");
}

/// Once the current session is gone (no connection, copy past the
/// readiness limit), a lower epoch is accepted: the database's epoch can go
/// back after a restore.
#[tokio::test]
async fn a_lower_epoch_is_accepted_once_the_session_is_gone() {
    let host = host(config()).await;
    let mut current = Solver::new(5, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&current.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    drop(stream);
    until("closed", || host.health.resyncs(Resync::Closed) == 1).await;
    until("not ready", || !host.health.ready()).await;
    let mut restored = Solver::new(3, 2);
    connect(&host)
        .await
        .write_all(&restored.snapshot())
        .await
        .unwrap();
    until("synced again", || host.health.fresh()).await;
    assert_eq!(host.health.refused(Refused::OlderSession), 0);
}

/// A new session's tokens, pairs and terms go out with its first snapshot,
/// never beside the older session's copy.
#[tokio::test]
async fn a_new_sessions_context_waits_for_its_snapshot() {
    let mut host = host(config()).await;
    let mut first = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&first.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    host.context.borrow_and_update();
    // A new process says Hello; its snapshot has not come yet.
    let second = Solver::new(2, 2);
    let mut out = Vec::new();
    wire::encode(&second.hello, &mut out);
    let mut next = connect(&host).await;
    next.write_all(&out).await.unwrap();
    until("replaced", || host.health.resyncs(Resync::Replaced) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !host.context.has_changed().unwrap(),
        "published before its snapshot"
    );
}

/// A Hello queued by a connection already closed is not taken.
#[tokio::test]
async fn a_hello_after_a_refusal_on_the_same_connection_is_ignored() {
    let host = host(config()).await;
    let mut solver = Solver::new(1, 1);
    let mut stream = connect(&host).await;
    stream.write_all(&solver.snapshot()).await.unwrap();
    until("synced", || host.health.fresh()).await;
    // A heartbeat before any Hello (refused, closed), then a Hello at once.
    let mut out = Vec::new();
    wire::encode(
        &proto::Frame {
            kind: Some(Kind::Heartbeat(proto::Heartbeat { seq: 0, sent_ms: 0 })),
        },
        &mut out,
    );
    wire::encode(&Solver::new(9, 9).hello, &mut out);
    connect(&host).await.write_all(&out).await.unwrap();
    until("refused", || host.health.refused(Refused::NoHello) == 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(host.health.resyncs(Resync::Replaced), 0);
    assert_eq!(host.health.phase(), Phase::Synced);
}

#[test]
fn the_lag_baseline_forgives_an_old_clock_step() {
    let mut baseline = LagBaseline::default();
    // First frame: offset 1000 sets the baseline.
    assert_eq!(baseline.lag(1_000, 0), Duration::ZERO);
    // The receiver's clock stepped 400 ms ahead: shows as lag at once.
    assert_eq!(baseline.lag(2_400, 1_000), Duration::from_millis(400));
    // Still seen while the old low is within the window.
    assert_eq!(baseline.lag(250_400, 249_000), Duration::from_millis(400));
    // Once the low before the step is older than the window, it is forgiven.
    assert_eq!(baseline.lag(400_400, 399_000), Duration::ZERO);
    // A real delay still shows.
    assert_eq!(baseline.lag(410_900, 409_000), Duration::from_millis(500));
}

#[test]
fn ready_fails_once_the_lag_has_been_over_stale_that_long() {
    let health = FeedHealth::new(&SyncConfig {
        stale: Duration::from_millis(20),
        ready_stale: Duration::from_millis(100),
        ..config()
    });
    let confirm = |health: &FeedHealth| {
        health.has_copy.store(true, Ordering::Release);
        health
            .confirmed_ms
            .store(health.ms(Instant::now()), Ordering::Release);
    };
    confirm(&health);
    assert!(health.fresh() && health.ready());
    // Frames keep arriving, but late: answers stop at once, readiness later.
    health.set_lag(Duration::from_secs(1));
    assert!(!health.fresh());
    assert!(health.ready());
    std::thread::sleep(Duration::from_millis(150));
    confirm(&health);
    health.set_lag(Duration::from_secs(1));
    assert!(!health.ready());
    // Back in time: ready again.
    health.set_lag(Duration::ZERO);
    assert!(health.fresh() && health.ready());
}
