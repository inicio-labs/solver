use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

use super::*;
use crate::book_feed::{BookEntry, BookFeed};
use crate::matching::types::RateKey;
use crate::price::{Quote, SymbolQuote};
use crate::quote_feed::copy::{Arrival, FeedCopy, Hello, SnapshotBuilder};
use crate::quote_feed::wire::{Decoder, MAX_FRAME_BYTES};
use crate::types::TokenId;

fn tokens() -> [TokenId; 3] {
    [
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2.try_into().unwrap(),
    ]
}

/// Prices for the pairs a-b (2 b per a, with a band) and a-c, both fresh.
fn prices() -> Arc<PriceSnapshot> {
    let [a, b, c] = tokens();
    let rules = crate::price::PairRules {
        band_bps: 30,
        quote_ttl: None,
        reference_amount: Some(rust_decimal::Decimal::from(10)),
    };
    Arc::new(
        PriceSnapshot::for_tests(
            &[(a, b, "2", Instant::now()), (a, c, "3", Instant::now())],
            &[],
            Duration::from_secs(30),
        )
        .with_pair_rules(a, b, rules),
    )
}

fn session() -> Session {
    let [a, b, _] = tokens();
    Session {
        network: "testnet".into(),
        owner_epoch: 4,
        nonce: 99,
        build: "test".into(),
        context: Context {
            tokens: Vec::new(),
            plan: crate::price::MarketPlan::new(
                [
                    (a, crate::price::AssetCode::parse("AAA").unwrap()),
                    (b, crate::price::AssetCode::parse("BBB").unwrap()),
                ],
                Vec::new(),
                crate::price::AssetCode::parse("BBB").unwrap(),
            )
            .unwrap(),
            terms: crate::price_api::AnswerTerms {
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

fn note(seed: u64) -> NoteId {
    NoteId::try_from_hex(&format!("0x{seed:064x}")).unwrap()
}

/// The receiving end of one connection: frames decoded and applied.
struct Receiver {
    decoder: Decoder,
    hello: Option<Hello>,
    building: Option<SnapshotBuilder>,
    copy: Option<FeedCopy>,
}

impl Receiver {
    fn new() -> Self {
        Self {
            decoder: Decoder::default(),
            hello: None,
            building: None,
            copy: None,
        }
    }

    fn read(&mut self, bytes: &[u8]) -> Result<(), crate::quote_feed::copy::CopyError> {
        self.decoder.push(bytes);
        let arrival = Arrival::now(Duration::ZERO);
        while let Some(frame) = self.decoder.next_frame()? {
            match frame.kind.as_ref().unwrap() {
                Kind::Hello(hello) => self.hello = Some(Hello::read(hello)?),
                Kind::SnapshotBegin(begin) => {
                    self.building = Some(SnapshotBuilder::begin(begin, arrival)?)
                }
                Kind::SnapshotPair(_) | Kind::SnapshotEnd(_) => {
                    if let Some(copy) = self.building.as_mut().unwrap().add(&frame)? {
                        self.copy = Some(copy);
                        self.building = None;
                    }
                }
                Kind::Batch(_) | Kind::Heartbeat(_) => {
                    self.copy.as_mut().unwrap().apply(&frame, arrival)?;
                }
            }
        }
        Ok(())
    }
}

/// The copy holds exactly the feed state's orders, digests, prices,
/// remembered prices and settlement times.
fn assert_same(state: &FeedState, copy: &FeedCopy) {
    assert_eq!(copy.seq(), state.seq());
    let fields = |entries: Vec<&BookEntry<u64>>| -> HashMap<u64, _> {
        entries
            .into_iter()
            .map(|e| {
                (
                    e.id,
                    (
                        e.pair,
                        e.rate.requested,
                        e.rate.offered,
                        e.priority,
                        e.min_fill_step,
                    ),
                )
            })
            .collect()
    };
    assert_eq!(
        fields(copy.book.entries().collect()),
        fields(state.book().entries().collect())
    );
    let digests = |book: &BookCopy<u64>| -> HashMap<_, _> { book.digests().collect() };
    assert_eq!(digests(&copy.book), digests(state.book()));
    assert_eq!(copy.book(), *state.published);
    let quote_values = |prices: &PriceSnapshot| -> Vec<_> {
        prices
            .symbol_quotes()
            .iter()
            .map(|quote| match quote {
                SymbolQuote::Valid(quote) => (Some(quote.update_id), Some(quote.mid)),
                SymbolQuote::Invalid { update_id } => (Some(*update_id), None),
                SymbolQuote::Missing => (None, None),
            })
            .collect()
    };
    let copied = copy.prices();
    assert_eq!(quote_values(&copied), quote_values(&state.prices));
    assert_eq!(copied.markets().parts(), state.prices.markets().parts());
    let limits = |remembered: &RememberedPrices| -> HashMap<_, _> {
        remembered
            .iter()
            .map(|(pair, memory)| (*pair, (memory.limit, memory.empty_since.is_some())))
            .collect()
    };
    assert_eq!(limits(&copy.remembered()), limits(&state.remembered));
    let stats = copy.stats();
    assert_eq!(stats.executor_accepting, state.stats.executor_accepting);
    for (pair, samples) in state.stats.pairs() {
        assert_eq!(stats.samples(pair), Some(samples));
    }
    assert_eq!(stats.pairs().count(), state.stats.pairs().count());
}

/// The model test: random book changes, price moves and settlements, two
/// connections reading at their own pace (one joins late, one is behind for
/// several rounds at a time). After every frame each copy is the feed's state.
#[test]
fn copies_built_from_frames_equal_the_feed_state() {
    let [a, b, c] = tokens();
    let mut rng = StdRng::seed_from_u64(7);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut live: Vec<u64> = Vec::new();
    let mut prices = prices();
    let mut stats = Arc::new(SettlementStats::default());
    let mut state = FeedState::new(Arc::clone(&prices), Arc::clone(&stats));
    let hello = session().hello();
    let mut connections: Vec<(u64, u64, Receiver)> = Vec::new();
    let mut seed = 0;
    let mut remembered = 0;
    for round in 0..400 {
        // Some book changes: new orders, a few leaving, a few replaced.
        for _ in 0..rng.random_range(0..6) {
            match rng.random_range(0..10) {
                0..=5 => {
                    seed += 1;
                    let pair = match rng.random_range(0..4) {
                        0 => (a, b),
                        1 => (b, a),
                        2 => (a, c),
                        _ => (c, a),
                    };
                    // Near the market (2 b per a), so the band's walk finds
                    // makers and remembers them.
                    let offered: u64 = rng.random_range(100..1_000);
                    let mut near = |value: u64| value * rng.random_range(9_960..10_040) / 10_000;
                    let requested = match pair {
                        (x, _) if x == a => near(offered * 2),
                        _ => near(offered / 2).max(1),
                    };
                    matcher.live_entry(BookEntry {
                        id: note(seed),
                        pair,
                        rate: RateKey::new(requested, offered),
                        priority: seed,
                        min_fill_step: rng.random_range(0..3),
                    });
                    live.push(seed);
                }
                6..=8 if !live.is_empty() => {
                    let gone = live.swap_remove(rng.random_range(0..live.len()));
                    matcher.gone(note(gone));
                }
                _ if !live.is_empty() => {
                    // The same note with a smaller amount (a remainder).
                    let id = live[rng.random_range(0..live.len())];
                    matcher.live_entry(BookEntry {
                        id: note(id),
                        pair: (a, b),
                        rate: RateKey::new(5, 1),
                        priority: id,
                        min_fill_step: 0,
                    });
                }
                _ => {}
            }
            if rng.random_bool(0.5) {
                matcher.flush();
            }
        }
        matcher.flush();
        if rng.random_bool(0.3) {
            let index = rng.random_range(0..2);
            let quote = match rng.random_range(0..6) {
                0 => SymbolQuote::Invalid { update_id: round },
                _ => SymbolQuote::Valid(Quote {
                    update_id: round,
                    mid: rust_decimal::Decimal::new(rng.random_range(1..9_000), 3),
                    received_at: Instant::now(),
                }),
            };
            prices = Arc::new(prices.with_quote(index, quote));
        }
        if round == 200 {
            // New markets: every quote is resent.
            prices = self::prices();
        }
        if rng.random_bool(0.1) {
            let mut next = SettlementStats::clone(&stats);
            next.record((a, b), 1_000 + round, rng.random_range(1..30));
            next.executor_accepting = rng.random_bool(0.8);
            stats = Arc::new(next);
        }
        let mut batches = Vec::new();
        while let Ok(batch) = rx.try_recv() {
            batches.push(batch);
        }
        state.round(
            batches,
            Arc::clone(&prices),
            Arc::clone(&stats),
            0,
            tokio::time::Instant::now(),
        );
        remembered += state.remembered.len();
        if round == 0 || round == 150 {
            let connection = state.register();
            let mut out = Vec::new();
            let last = state.snapshot(connection, &hello, &mut out);
            let mut receiver = Receiver::new();
            receiver.read(&out).unwrap();
            assert_eq!(receiver.hello.as_ref().unwrap().session(), (4, 99));
            assert_same(&state, receiver.copy.as_ref().unwrap());
            connections.push((connection, last, receiver));
        }
        for (index, (connection, last, receiver)) in connections.iter_mut().enumerate() {
            // The second connection is slow: it reads every few rounds.
            if index == 1 && rng.random_range(0..4) != 0 {
                continue;
            }
            let mut out = Vec::new();
            state.next_frame(*connection, last, &mut out).unwrap();
            receiver.read(&out).unwrap();
            assert_same(&state, receiver.copy.as_ref().unwrap());
        }
    }
    assert!(state.seq() > 300, "most rounds changed something");
    assert!(remembered > 0, "the band's walk remembered makers");
}

/// What the receiving end catches: a lost batch, a doubled one, a flipped
/// field.
#[test]
fn a_lost_doubled_or_changed_batch_is_caught() {
    let [a, b, _] = tokens();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let hello = session().hello();
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &hello, &mut out);
    let mut receiver = Receiver::new();
    receiver.read(&out).unwrap();

    let mut step = |seed: u64| {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(10, seed),
            priority: seed,
            min_fill_step: 0,
        });
        matcher.flush();
        let batches = vec![rx.try_recv().unwrap()];
        state.round(
            batches,
            prices(),
            Arc::new(SettlementStats::default()),
            0,
            tokio::time::Instant::now(),
        );
        let mut out = Vec::new();
        state.next_frame(connection, &mut last, &mut out).unwrap();
        out
    };
    let first = step(1);
    let second = step(2);
    let third = step(3);
    let fourth = step(4);

    let fresh = || {
        let mut copy = receiver.copy.clone().unwrap();
        let mut decoder = Decoder::default();
        move |bytes: &[u8]| {
            decoder.push(bytes);
            let frame = decoder.next_frame().unwrap().unwrap();
            copy.apply(&frame, Arrival::now(Duration::ZERO))
        }
    };
    use crate::quote_feed::copy::CopyError;
    // Lost: the second batch skips the first.
    let mut apply = fresh();
    assert!(matches!(apply(&second), Err(CopyError::Gap { .. })));
    // Doubled: the first batch twice.
    let mut apply = fresh();
    apply(&first).unwrap();
    assert!(matches!(apply(&first), Err(CopyError::Gap { .. })));
    // A changed field: the third batch's order with another amount.
    let mut apply = fresh();
    apply(&first).unwrap();
    apply(&second).unwrap();
    let mut decoder = Decoder::default();
    decoder.push(&third);
    let mut frame = decoder.next_frame().unwrap().unwrap();
    let Some(Kind::Batch(batch)) = frame.kind.as_mut() else {
        panic!("a batch");
    };
    batch.live[0].orders[0].rate_offered += 1;
    let mut changed = Vec::new();
    wire::encode(&frame, &mut changed);
    assert_eq!(apply(&changed), Err(CopyError::Mismatch));
    // In order, all apply.
    let mut apply = fresh();
    for bytes in [&first, &second, &third, &fourth] {
        apply(bytes).unwrap();
    }
}

#[test]
fn a_quiet_connection_gets_heartbeats_of_its_seq() {
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session().hello(), &mut out);
    let mut receiver = Receiver::new();
    receiver.read(&out).unwrap();
    out.clear();
    state.next_frame(connection, &mut last, &mut out).unwrap();
    let mut decoder = Decoder::default();
    decoder.push(&out);
    let frame = decoder.next_frame().unwrap().unwrap();
    assert!(matches!(
        frame.kind,
        Some(Kind::Heartbeat(proto::Heartbeat { seq: 0, .. }))
    ));
    receiver.read(&out).unwrap();
    // A connection that ends leaves nothing pending behind.
    state.unregister(connection);
    assert!(state.pending.is_empty());
}

/// Rounds while nothing reads merge into one batch of the latest states.
#[test]
fn rounds_merge_while_a_connection_is_busy() {
    let [a, b, _] = tokens();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session().hello(), &mut out);
    let mut receiver = Receiver::new();
    receiver.read(&out).unwrap();
    for (seed, offered) in [(1, 10), (1, 9), (2, 5), (1, 8)] {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(20, offered),
            priority: seed,
            min_fill_step: 0,
        });
        matcher.flush();
        let batches = vec![rx.try_recv().unwrap()];
        state.round(
            batches,
            prices(),
            Arc::new(SettlementStats::default()),
            0,
            tokio::time::Instant::now(),
        );
    }
    matcher.gone(note(2));
    matcher.flush();
    state.round(
        vec![rx.try_recv().unwrap()],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    out.clear();
    state.next_frame(connection, &mut last, &mut out).unwrap();
    let mut decoder = Decoder::default();
    decoder.push(&out);
    let Some(Kind::Batch(batch)) = decoder.next_frame().unwrap().unwrap().kind else {
        panic!("a batch");
    };
    assert_eq!((batch.from_seq, batch.to_seq), (1, 5));
    // Order 1 once, at its last amount; order 2 gone.
    assert_eq!(batch.live.len(), 1);
    assert_eq!(batch.live[0].orders.len(), 1);
    assert_eq!(batch.live[0].orders[0].rate_offered, 8);
    assert_eq!(batch.gone.len(), 1);
    receiver.read(&out).unwrap();
    assert_same(&state, receiver.copy.as_ref().unwrap());
}

/// Feed numbers stand in for note IDs: none is on the wire.
#[test]
fn no_note_id_is_sent() {
    let [a, b, _] = tokens();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let id = note(0xabcdef);
    matcher.live_entry(BookEntry {
        id,
        pair: (a, b),
        rate: RateKey::new(20, 10),
        priority: 1,
        min_fill_step: 0,
    });
    matcher.flush();
    state.round(
        vec![rx.try_recv().unwrap()],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    let connection = state.register();
    let mut out = Vec::new();
    state.snapshot(connection, &session().hello(), &mut out);
    let bytes = id.as_bytes();
    assert!(!out.windows(bytes.len()).any(|window| window == bytes));
}

// ── Writers over real sockets ────────────────────────────────────────────────

/// Read frames from one accepted connection until it closes or `count`
/// arrive.
async fn read_frames(stream: &mut TcpStream, count: usize) -> Vec<proto::Frame> {
    let mut decoder = Decoder::default();
    let mut frames = Vec::new();
    let mut buf = vec![0; 64 * 1024];
    while frames.len() < count {
        let read = stream.read(&mut buf).await.unwrap();
        if read == 0 {
            break;
        }
        decoder.push(&buf[..read]);
        while let Some(frame) = decoder.next_frame().unwrap() {
            frames.push(frame);
        }
    }
    frames
}

#[tokio::test]
async fn a_writer_sends_hello_snapshot_then_heartbeats_and_reconnects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let state = Arc::new(Mutex::new(FeedState::new(
        prices(),
        Arc::new(SettlementStats::default()),
    )));
    let (_seq_tx, seq_rx) = watch::channel(0);
    let cancel = CancellationToken::new();
    tokio::spawn(supervise(
        endpoint.clone(),
        Arc::clone(&state),
        session().hello(),
        seq_rx,
        cancel.clone(),
    ));
    let (mut stream, _) = listener.accept().await.unwrap();
    // Hello, SnapshotBegin, SnapshotEnd (no pairs), then a heartbeat.
    let frames = read_frames(&mut stream, 4).await;
    let kinds: Vec<_> = frames
        .iter()
        .map(|frame| std::mem::discriminant(frame.kind.as_ref().unwrap()))
        .collect();
    assert!(matches!(frames[0].kind, Some(Kind::Hello(_))));
    assert!(matches!(frames[1].kind, Some(Kind::SnapshotBegin(_))));
    assert!(matches!(frames[2].kind, Some(Kind::SnapshotEnd(_))));
    assert!(matches!(frames[3].kind, Some(Kind::Heartbeat(_))));
    assert_eq!(kinds.len(), 4);
    // The quote host closes: the solver comes back with a new snapshot.
    drop(stream);
    let (mut again, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("reconnects")
        .unwrap();
    let frames = read_frames(&mut again, 1).await;
    assert!(matches!(frames[0].kind, Some(Kind::Hello(_))));
    assert_eq!(lock(&state).pending.len(), 1, "only the open connection");
    cancel.cancel();
}

#[tokio::test]
async fn a_peer_that_never_reads_is_dropped_after_the_stall_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut stream = connect(&listener.local_addr().unwrap().to_string())
        .await
        .unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    // Far more than the socket buffers hold.
    let bytes = vec![0_u8; 64 << 20];
    let started = Instant::now();
    let result = write_frames(&mut stream, &bytes).await;
    assert_eq!(result, Err(Disconnect::WriteStalled));
    assert!(started.elapsed() >= WRITE_STALL);
    assert!(started.elapsed() < WRITE_STALL * 4);
}

#[tokio::test]
async fn nothing_listening_is_a_failed_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    drop(listener);
    assert!(connect(&endpoint).await.is_err());
    assert!(connect("no-such-host.invalid:1").await.is_err());
}

#[test]
fn the_frame_limit_holds_a_large_pair() {
    // A snapshot pair of 500k orders fits one frame.
    assert!(500_000 * 40 < MAX_FRAME_BYTES);
}

/// A connection that falls a book's worth behind is dropped (it comes back
/// with a snapshot) instead of growing without limit.
#[test]
fn a_connection_too_far_behind_is_dropped() {
    let [a, b, _] = tokens();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session().hello(), &mut out);
    for seed in 1..=(PENDING_CAP as u64 + 1) {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(20, 10),
            priority: seed,
            min_fill_step: 0,
        });
    }
    matcher.flush();
    state.round(
        vec![rx.try_recv().unwrap()],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    // More rounds while its write is in progress keep only the flag.
    matcher.live_entry(BookEntry {
        id: note(u64::MAX - 1),
        pair: (a, b),
        rate: RateKey::new(20, 10),
        priority: 1,
        min_fill_step: 0,
    });
    matcher.flush();
    state.round(
        vec![rx.try_recv().unwrap()],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    let pending = &state.pending[&connection];
    assert!(pending.overflowed && pending.orders.is_empty(), "bounded");
    out.clear();
    assert_eq!(
        state.next_frame(connection, &mut last, &mut out),
        Err(Disconnect::Overflowed)
    );
}

/// When the feed's copy differs from the matcher's book (a bug), quote
/// hosts get the matcher's digest: their check fails and they answer
/// not_ready instead of from the wrong book.
#[test]
fn a_pair_out_of_step_with_the_matcher_is_sent_with_the_matchers_digest() {
    let [a, b, _] = tokens();
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session().hello(), &mut out);
    let mut receiver = Receiver::new();
    receiver.read(&out).unwrap();
    let entry = BookEntry {
        id: note(1),
        pair: (a, b),
        rate: RateKey::new(20, 10),
        priority: 1,
        min_fill_step: 0,
    };
    // The matcher says the pair holds something else.
    let batch = crate::book_feed::BookBatch {
        orders: vec![OrderState::Live(entry)],
        digests: vec![((a, b), 12345)],
    };
    state.round(
        vec![batch],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    out.clear();
    state.next_frame(connection, &mut last, &mut out).unwrap();
    assert_eq!(
        receiver.read(&out),
        Err(crate::quote_feed::copy::CopyError::Mismatch)
    );
    // A new snapshot fails the same way.
    let connection = state.register();
    out.clear();
    state.snapshot(connection, &session().hello(), &mut out);
    assert_eq!(
        Receiver::new().read(&out),
        Err(crate::quote_feed::copy::CopyError::Mismatch)
    );
}

/// Price rounds do not hold up book changes: a batch right after a price
/// round reaches the in-process copy at once, and book rounds keep their
/// 250 ms pace.
#[tokio::test(start_paused = true)]
async fn book_changes_are_not_delayed_by_price_rounds() {
    let [a, b, _] = tokens();
    let (batches_tx, batches) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(batches_tx);
    let (prices_tx, prices_rx) = watch::channel(prices());
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, mut book_rx) =
        watch::channel(Arc::new(crate::matching::types::QuoteBook::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let state = Arc::new(Mutex::new(FeedState::new(
        prices(),
        Arc::new(SettlementStats::default()),
    )));
    tokio::spawn(run_rounds(
        Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        state,
        Outputs { book, remembered },
        watch::channel(0).0,
        CancellationToken::new(),
    ));
    let mut order = |seed: u64| {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(2 * seed, seed),
            priority: seed,
            min_fill_step: 0,
        });
        matcher.flush();
    };
    // A price round, then a book change 10 ms later.
    prices_tx.send_replace(prices());
    tokio::time::sleep(Duration::from_millis(10)).await;
    let sent = tokio::time::Instant::now();
    order(1);
    book_rx.changed().await.unwrap();
    assert!(
        sent.elapsed() < Duration::from_millis(20),
        "{:?}",
        sent.elapsed()
    );
    // The next book change waits for the book's pace.
    order(2);
    let sent = tokio::time::Instant::now();
    book_rx.changed().await.unwrap();
    assert!(
        sent.elapsed() >= Duration::from_millis(200),
        "{:?}",
        sent.elapsed()
    );
}

/// A pair larger than a chunk goes in several snapshot frames, and the
/// receiver adds them up.
#[test]
fn a_large_pair_is_sent_in_chunks() {
    let [a, b, _] = tokens();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(tx);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let orders = SNAPSHOT_CHUNK as u64 + 7;
    for seed in 1..=orders {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(2 * seed, seed),
            priority: seed,
            min_fill_step: 0,
        });
    }
    matcher.flush();
    state.round(
        vec![rx.try_recv().unwrap()],
        prices(),
        Arc::new(SettlementStats::default()),
        0,
        tokio::time::Instant::now(),
    );
    let connection = state.register();
    let mut out = Vec::new();
    state.snapshot(connection, &session().hello(), &mut out);
    let mut decoder = Decoder::default();
    decoder.push(&out);
    let frames: Vec<_> = std::iter::from_fn(|| decoder.next_frame().unwrap()).collect();
    let pair_frames = frames
        .iter()
        .filter(|frame| matches!(frame.kind, Some(Kind::SnapshotPair(_))))
        .count();
    assert_eq!(pair_frames, 2);
    let mut receiver = Receiver::new();
    receiver.read(&out).unwrap();
    assert_eq!(receiver.copy.unwrap().orders() as u64, orders);
}
