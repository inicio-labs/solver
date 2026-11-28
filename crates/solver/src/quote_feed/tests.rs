//! Both ends together: the solver's feed state and the quote host's sync
//! loop, joined by frames that a model link may drop, double, delay or
//! corrupt; and the two price APIs answering from the same feed.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum_test::TestServer;
use miden_protocol::note::NoteId;
use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2,
};
use proptest::prelude::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::copy::{Arrival, FeedCopy, SnapshotBuilder};
use super::host::{host_parts, HostConfig};
use super::proto::{self, frame::Kind};
use super::source::{FeedState, Session};
use super::sync::{FeedHealth, Phase, Resync, SyncConfig, SyncLoop, SyncOutputs};
use super::wire::{self, Context, Decoder};
use crate::book_feed::{BookEntry, BookFeed, Pair};
use crate::db::postgres_models::RegisteredTokenRow;
use crate::matching::types::{RateKey, SwapBookSnapshot};
use crate::price::{
    AssetCode, ClearingMarket, MarketPlan, PairRules, PriceSnapshot, Quote, Symbol, SymbolQuote,
};
use crate::price_api::{build_app, AnswerTerms, PriceApiConfig, PriceApiState, QuoteInputs};
use crate::swap_eta::{RememberedPrices, SettlementStats};
use crate::types::TokenId;

fn tokens() -> [TokenId; 3] {
    [
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_2.try_into().unwrap(),
    ]
}

fn band() -> PairRules {
    PairRules {
        band_bps: 30,
        quote_ttl: None,
        reference_amount: Some(rust_decimal::Decimal::from(10)),
    }
}

/// a/b (2 b per a, banded) and c/b (5 b per c), every token 0 decimals.
fn prices() -> Arc<PriceSnapshot> {
    let [a, b, c] = tokens();
    Arc::new(
        PriceSnapshot::for_tests(
            &[(a, b, "2", Instant::now()), (c, b, "5", Instant::now())],
            // b is the valuation quote itself (a pair and a valuation
            // cannot share a test symbol).
            &[(b, None)],
            Duration::from_secs(600),
        )
        .with_pair_rules(a, b, band()),
    )
}

fn plan() -> MarketPlan {
    let [a, b, c] = tokens();
    let market = |name: &str, base, symbol: &str, rules| ClearingMarket {
        name: name.into(),
        base,
        quote: b,
        symbol: Symbol::parse(symbol).unwrap(),
        rules,
    };
    MarketPlan::new(
        [
            (a, AssetCode::parse("AAA").unwrap()),
            (b, AssetCode::parse("BBB").unwrap()),
            (c, AssetCode::parse("CCC").unwrap()),
        ],
        vec![
            market("AAA-BBB", a, "AAABBB", band()),
            market("CCC-BBB", c, "CCCBBB", PairRules::default()),
        ],
        AssetCode::parse("BBB").unwrap(),
    )
    .unwrap()
}

fn registered() -> Vec<RegisteredTokenRow> {
    tokens()
        .into_iter()
        .map(|token| RegisteredTokenRow {
            token_id: wire::token_bytes(token),
            decimals: Some(0),
            ticker: Some("T".into()),
        })
        .collect()
}

fn terms() -> AnswerTerms {
    AnswerTerms {
        vs_currency: "bbb".into(),
        precision: "full".into(),
        swap_matching_trigger_ms: 1000,
        swap_sync_ms: 2000,
        swap_proving_ms: 2000,
        swap_block_ms: 3000,
        swap_offmarket_tolerance_bps: 50,
        clearing_fee_ppm: 1_000,
    }
}

fn session(owner_epoch: u64, nonce: u64) -> Session {
    Session {
        network: "testnet".into(),
        owner_epoch,
        nonce,
        build: "test".into(),
        context: Context {
            tokens: registered(),
            plan: plan(),
            terms: terms(),
        },
    }
}

fn note(seed: u64) -> NoteId {
    NoteId::try_from_hex(&format!("0x{seed:064x}")).unwrap()
}

/// The quote host's sync loop and what it publishes.
struct QuoteSide {
    sync: SyncLoop,
    health: Arc<FeedHealth>,
    book: watch::Receiver<Arc<SwapBookSnapshot>>,
    prices: watch::Receiver<Arc<PriceSnapshot>>,
    remembered: watch::Receiver<Arc<RememberedPrices>>,
    stats: watch::Receiver<Arc<SettlementStats>>,
}

/// Seconds since the Unix epoch now: settlement samples are counted only in
/// the last 24 hours of the clock.
fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// What answers read from the prices, remembered prices and settlement
/// times, in a form two copies can be compared by: each symbol's update and
/// mid, each remembered limit and whether its book is empty, and each
/// directed pair's median settlement time at `now`.
fn inputs_view(
    prices: &PriceSnapshot,
    remembered: &RememberedPrices,
    stats: &SettlementStats,
    now: u64,
) -> String {
    use SymbolQuote as Q;
    let mut quotes: Vec<String> = prices
        .quotes()
        .map(|(symbol, quote)| match quote {
            Q::Valid(quote) => format!("{symbol}={}@{}", quote.mid, quote.update_id),
            other => format!("{symbol}={other:?}"),
        })
        .collect();
    quotes.sort();
    let mut kept: Vec<String> = remembered
        .iter()
        .map(|(pair, price)| format!("{pair:?}={:?},{}", price.limit, price.empty_since.is_some()))
        .collect();
    kept.sort();
    let [a, b, c] = tokens();
    let medians: Vec<_> = [(a, b), (b, a), (c, b), (b, c)]
        .into_iter()
        .map(|pair| stats.median_secs(pair, now))
        .collect();
    format!(
        "quotes {quotes:?}\nremembered {kept:?}\nmedians {medians:?} accepting {}",
        stats.executor_accepting
    )
}

fn quote_host(stale: Duration) -> QuoteSide {
    let config = SyncConfig {
        network: "testnet".into(),
        stale,
        ready_stale: stale,
        ..SyncConfig::default()
    };
    let health = Arc::new(FeedHealth::new(&config));
    let (prices, prices_rx) = watch::channel(Arc::new(PriceSnapshot::default()));
    let (book, book_rx) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let (stats, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (context, _) = watch::channel(Arc::new(crate::price_api::QuoteContext::empty()));
    let sync = SyncLoop::new(
        config,
        Arc::clone(&health),
        SyncOutputs {
            prices,
            book,
            remembered,
            stats,
            context,
        },
    );
    QuoteSide {
        sync,
        health,
        book: book_rx,
        prices: prices_rx,
        remembered: remembered_rx,
        stats: stats_rx,
    }
}

/// A random step of the matcher's book: new orders near the market, some
/// leaving, some replaced by a smaller remainder.
struct Book {
    matcher: BookFeed,
    batches: mpsc::UnboundedReceiver<crate::book_feed::BookBatch>,
    live: Vec<(u64, BookEntry)>,
    seed: u64,
}

impl Book {
    fn new() -> Self {
        let (tx, batches) = mpsc::unbounded_channel();
        Self {
            matcher: BookFeed::new(tx),
            batches,
            live: Vec::new(),
            seed: 0,
        }
    }

    fn step(&mut self, rng: &mut StdRng) {
        let [a, b, c] = tokens();
        for _ in 0..rng.random_range(0..6) {
            if self.live.is_empty() || rng.random_bool(0.6) {
                self.seed += 1;
                let (pair, mid): (Pair, (u64, u64)) = match rng.random_range(0..4) {
                    0 => ((a, b), (2, 1)),
                    1 => ((b, a), (1, 2)),
                    2 => ((c, b), (5, 1)),
                    _ => ((b, c), (1, 5)),
                };
                let offered: u64 = rng.random_range(10..1_000) * mid.1;
                let requested = offered * mid.0 / mid.1 * rng.random_range(9_970..10_030) / 10_000;
                let entry = BookEntry {
                    id: note(self.seed),
                    pair,
                    rate: RateKey::new(requested.max(1), offered),
                    priority: self.seed,
                    min_fill_step: rng.random_range(0..3),
                };
                self.matcher.live_entry(entry);
                self.live.push((self.seed, entry));
            } else if rng.random_bool(0.7) {
                let (seed, _) = self.live.swap_remove(rng.random_range(0..self.live.len()));
                self.matcher.gone(note(seed));
            } else {
                let index = rng.random_range(0..self.live.len());
                let (_, entry) = &mut self.live[index];
                entry.rate = RateKey::new(entry.rate.requested / 2 + 1, entry.rate.offered / 2 + 1);
                self.matcher.live_entry(*entry);
            }
            if rng.random_bool(0.4) {
                self.matcher.flush();
            }
        }
        self.matcher.flush();
    }

    fn batches(&mut self) -> Vec<crate::book_feed::BookBatch> {
        let mut batches = Vec::new();
        while let Ok(batch) = self.batches.try_recv() {
            batches.push(batch);
        }
        batches
    }

    /// Every order of `pairs` leaves.
    fn clear(&mut self, pairs: &[Pair]) {
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.live)
            .into_iter()
            .partition(|(_, entry)| pairs.contains(&entry.pair));
        self.live = kept;
        for (seed, _) in gone {
            self.matcher.gone(note(seed));
        }
        self.matcher.flush();
    }

    /// The same orders sent again, as a restarted solver loads them.
    fn restarted(&self) -> Self {
        let mut book = Self::new();
        book.seed = self.seed;
        book.live = self.live.clone();
        for (_, entry) in &self.live {
            book.matcher.live_entry(*entry);
        }
        book.matcher.flush();
        book
    }
}

/// One connection of the model link: frames in flight, in order.
struct Link {
    connection: u64,
    close: CancellationToken,
    last: u64,
    in_flight: VecDeque<proto::Frame>,
}

fn frames(bytes: &[u8]) -> Vec<proto::Frame> {
    let mut decoder = Decoder::default();
    decoder.push(bytes);
    std::iter::from_fn(|| decoder.next_frame().unwrap()).collect()
}

/// The model test. Random book changes, price moves and settlements on the
/// solver; frames to the quote host over a link that drops, doubles, delays
/// and corrupts some; solver restarts. After every frame: whenever the
/// quote host has a copy, the book it publishes is the book the solver had
/// at that copy's seq, never another. Then, with a clean link, it catches
/// up with the solver.
#[test]
fn the_quote_hosts_copy_is_always_a_book_the_solver_had() {
    let mut faults = HashMap::<&str, usize>::new();
    let mut older_refused = 0;
    for seed in [11, 12, 13] {
        let (seen, refused) = model(seed);
        for (fault, count) in seen {
            *faults.entry(fault).or_default() += count;
        }
        older_refused += refused;
    }
    for fault in [
        "drop",
        "double",
        "reorder",
        "corrupt",
        "bad bytes",
        "restart",
        "stale",
        "older",
    ] {
        assert!(
            faults.get(fault).copied().unwrap_or(0) > 0,
            "{fault} never happened: {faults:?}"
        );
    }
    assert!(older_refused > 0, "a stray older process was refused");
}

/// The matcher's live orders, as a sorted list of their fields.
fn fields<'a>(
    entries: impl Iterator<Item = &'a BookEntry<impl Copy + 'a>>,
) -> Vec<(Pair, u64, u64, u64, u64)> {
    let mut fields: Vec<_> = entries
        .map(|e| {
            (
                e.pair,
                e.rate.requested,
                e.rate.offered,
                e.priority,
                e.min_fill_step,
            )
        })
        .collect();
    fields.sort_unstable();
    fields
}

/// One run; what faults it injected, and how many older Hellos it refused.
fn model(seed: u64) -> (HashMap<&'static str, usize>, u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut quote = quote_host(Duration::from_secs(60));
    let mut book = Book::new();
    let mut prices = prices();
    let mut stats = Arc::new(SettlementStats::default());
    let mut epoch = 1;
    let mut state = FeedState::new(Arc::clone(&prices), Arc::clone(&stats));
    let mut hello = session(epoch, epoch).hello();
    // Every book the solver published, by session and seq.
    let mut history: HashMap<((u64, u64), u64), SwapBookSnapshot> = HashMap::new();
    history.insert(((epoch, epoch), 0), SwapBookSnapshot::default());
    let mut link: Option<Link> = None;
    // Frames of connections the host has closed or a newer one replaced,
    // still on their way (their readers had queued them).
    let mut stale: VecDeque<(u64, proto::Frame)> = VecDeque::new();
    let mut next_connection = 0;
    let mut faults = HashMap::<&str, usize>::new();
    let start = now_unix();
    let rounds = 1_500;
    for round in 0..rounds {
        let clean = round >= rounds - 100;
        book.step(&mut rng);
        if rng.random_bool(0.2) {
            let index = rng.random_range(0..prices.symbol_quotes().len());
            prices = Arc::new(prices.with_quote(
                index,
                SymbolQuote::Valid(Quote {
                    update_id: round,
                    mid: rust_decimal::Decimal::new(rng.random_range(100..900), 2),
                    received_at: Instant::now(),
                }),
            ));
        }
        if rng.random_bool(0.05) {
            let mut next = SettlementStats::clone(&stats);
            let [a, b, c] = tokens();
            let pair = [(a, b), (b, a), (c, b), (b, c)][rng.random_range(0..4)];
            next.record(pair, start + round / 10, rng.random_range(1..30));
            next.executor_accepting = rng.random_bool(0.8);
            stats = Arc::new(next);
        }
        // A solver restart: a new process loads the same orders.
        if !clean && rng.random_bool(0.005) {
            *faults.entry("restart").or_default() += 1;
            epoch += 1;
            book = book.restarted();
            state = FeedState::new(Arc::clone(&prices), Arc::clone(&stats));
            hello = session(epoch, epoch).hello();
            history.insert(((epoch, epoch), 0), SwapBookSnapshot::default());
            if let Some(old) = link.take() {
                stale.extend(
                    old.in_flight
                        .into_iter()
                        .map(|frame| (next_connection, frame)),
                );
            }
        }
        state.round(
            book.batches(),
            Arc::clone(&prices),
            Arc::clone(&stats),
            0,
            tokio::time::Instant::now(),
        );
        history.insert(((epoch, epoch), state.seq()), state.book().snapshot());
        // The oracle is the matcher's book, not the feed state.
        assert_eq!(
            fields(state.book().entries()),
            fields(book.live.iter().map(|(_, entry)| entry)),
            "seed {seed} round {round}: the feed state lost the matcher's book"
        );
        // A stray older process says Hello on its own connection.
        if !clean && epoch > 1 && rng.random_bool(0.003) {
            *faults.entry("older").or_default() += 1;
            let stray = 1_000_000 + round;
            quote.sync.open(stray).unwrap();
            quote
                .sync
                .frame(stray, session(epoch - 1, 0).hello(), Instant::now());
        }

        // The link: closed by the quote host -> the solver reconnects.
        if link.as_ref().is_none_or(|link| link.close.is_cancelled()) {
            if let Some(old) = link.take() {
                state.unregister(old.connection);
                stale.extend(
                    old.in_flight
                        .into_iter()
                        .map(|frame| (next_connection, frame)),
                );
            }
            next_connection += 1;
            let close = quote.sync.open(next_connection).unwrap();
            let connection = state.register();
            let mut out = Vec::new();
            let last = state.snapshot(connection, &hello, &mut out);
            link = Some(Link {
                connection,
                close,
                last,
                in_flight: frames(&out).into(),
            });
        } else if rng.random_bool(0.7) {
            let link = link.as_mut().unwrap();
            let mut out = Vec::new();
            state
                .next_frame(link.connection, &mut link.last, &mut out)
                .unwrap();
            link.in_flight.extend(frames(&out));
        }
        let link_now = link.as_mut().unwrap();
        let connection = next_connection;
        while let Some(mut frame) = link_now.in_flight.pop_front() {
            // Now and then a frame of an old connection lands in between.
            if rng.random_bool(0.2) {
                if let Some((old, frame)) = stale.pop_front() {
                    *faults.entry("stale").or_default() += 1;
                    quote.sync.frame(old, frame, Instant::now());
                }
            }
            if !clean {
                match rng.random_range(0..200) {
                    0..=2 => {
                        *faults.entry("drop").or_default() += 1;
                        continue;
                    }
                    3..=5 => {
                        *faults.entry("double").or_default() += 1;
                        link_now.in_flight.push_front(frame.clone());
                    }
                    6..=7 => {
                        if let Some(next) = link_now.in_flight.pop_front() {
                            *faults.entry("reorder").or_default() += 1;
                            link_now.in_flight.push_front(frame);
                            frame = next;
                        }
                    }
                    8 => {
                        if let Some(Kind::Batch(batch)) = frame.kind.as_mut() {
                            if let Some(order) =
                                batch.live.first_mut().and_then(|p| p.orders.first_mut())
                            {
                                *faults.entry("corrupt").or_default() += 1;
                                order.rate_offered += 1;
                            }
                        }
                    }
                    9 => {
                        // The reader stops on them and its connection ends.
                        *faults.entry("bad bytes").or_default() += 1;
                        quote.sync.closed(connection, Some(Resync::BadFrame));
                        link_now.close.cancel();
                        break;
                    }
                    _ => {}
                }
            }
            quote.sync.frame(connection, frame, Instant::now());
            if let Some((session, seq)) = quote.sync.copy_at() {
                let had = history
                    .get(&(session, seq))
                    .unwrap_or_else(|| panic!("no book at {session:?} seq {seq}"));
                assert_eq!(
                    &**quote.book.borrow(),
                    had,
                    "round {round}: a book the solver never had"
                );
            }
            if link_now.close.is_cancelled() {
                break;
            }
        }
    }
    // One more frame on the clean link: the copy is at the solver's seq.
    let link = link.as_mut().unwrap();
    let mut out = Vec::new();
    state
        .next_frame(link.connection, &mut link.last, &mut out)
        .unwrap();
    for frame in frames(&out) {
        quote.sync.frame(next_connection, frame, Instant::now());
    }
    // Every kind of damage was seen and repaired.
    for reason in [Resync::Gap, Resync::Mismatch, Resync::BadFrame] {
        assert!(
            quote.health.resyncs(reason) > 0,
            "seed {seed}: no {reason:?} resync"
        );
    }
    // The clean rounds at the end caught it up.
    use super::sync::Refused;
    assert_eq!(quote.sync.copy_at(), Some(((epoch, epoch), state.seq())));
    // Only reordered frames ahead of a Hello: frames of closed connections
    // are ignored.
    assert!(quote.health.refused(Refused::NoHello) < 10);
    assert_eq!(quote.health.phase(), Phase::Synced);
    assert!(quote.health.fresh());
    assert_eq!(**quote.book.borrow(), state.book().snapshot());
    // And the rest of the feed: prices, remembered prices, settlement times.
    let now = start + rounds / 10;
    assert_eq!(
        inputs_view(
            &quote.prices.borrow(),
            &quote.remembered.borrow(),
            &quote.stats.borrow(),
            now
        ),
        inputs_view(&prices, state.remembered(), &stats, now),
        "seed {seed}: the copy's prices, remembered prices or settlement times differ"
    );
    assert!(
        stats.median_secs((tokens()[0], tokens()[1]), now).is_some(),
        "seed {seed}: no settlement sample in the window"
    );
    (faults, quote.health.refused(Refused::OlderSession))
}

// ── Parity: the same feed, the same answers ─────────────────────────────────

/// What a JSON answer says, without the second it was built in.
fn answer(mut value: serde_json::Value) -> serde_json::Value {
    fn strip(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                map.remove("asOf");
                map.remove("as_of");
                map.values_mut().for_each(strip);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    strip(&mut value);
    value
}

fn api_config() -> PriceApiConfig {
    PriceApiConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        max_batch: 10,
        timeout_ms: 2_000,
        workers: 2,
        max_connections: 64,
        header_timeout_ms: 75_000,
        swap_eta_wait_ms: 0,
    }
}

/// Every endpoint, on the solver's in-process API and on a quote host fed
/// by the solver's frames, answers the same JSON after every round.
#[tokio::test]
async fn the_quote_host_answers_as_the_solver_does() {
    let mut rng = StdRng::seed_from_u64(5);
    let [a, b, c] = tokens();
    // The solver: its feed state publishing to the in-process API.
    let mut prices = prices();
    let mut stats = Arc::new(SettlementStats::default());
    let mut state = FeedState::new(Arc::clone(&prices), Arc::clone(&stats));
    let (prices_tx, prices_rx) = watch::channel(Arc::clone(&prices));
    let (stats_tx, stats_rx) = watch::channel(Arc::clone(&stats));
    let (book_tx, book_rx) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered_tx, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let solver_api = TestServer::new(build_app(
        PriceApiState::new(
            &api_config(),
            &terms(),
            QuoteInputs {
                prices: prices_rx,
                book: book_rx,
                remembered: remembered_rx,
                stats: stats_rx,
            },
            registered(),
            &plan(),
        ),
        &api_config(),
    ));
    // The quote host: its sync loop publishing to its API.
    let host_config: HostConfig =
        toml::from_str("network = \"testnet\"\n[api]\nswap_eta_wait_ms = 0\nmax_batch = 10\n")
            .unwrap();
    let parts = host_parts(&host_config).unwrap();
    let health = Arc::clone(&parts.health);
    let mut sync = SyncLoop::new(host_config.sync(), Arc::clone(&parts.health), parts.outputs);
    let host_api = TestServer::new(build_app(parts.state, &host_config.api().unwrap()));
    let close = sync.open(1).unwrap();
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session(1, 1).hello(), &mut out);
    for frame in frames(&out) {
        sync.frame(1, frame, Instant::now());
    }
    assert!(health.fresh());

    let mut book = Book::new();
    let hex = |token: TokenId| token.to_hex();
    let (mut compared, mut answered, mut filled, mut medians) = (0, 0, 0, 0);
    let mut remembered_answers = 0;
    // 60 random rounds, then 3 in which every maker of the banded pair has
    // left: pair-price answers from the remembered prices.
    for round in 0..63 {
        if round < 60 {
            book.step(&mut rng);
        } else {
            if round == 60 {
                assert!(
                    !state.remembered().is_empty(),
                    "no remembered price to fall back on"
                );
            }
            book.clear(&[(a, b), (b, a)]);
        }
        // The mid moves, then settles just under the book's centre (2)
        // before the makers leave: their asks inside the band set the price,
        // so a remembered ask gives an answer other than the mid.
        if round >= 50 || rng.random_bool(0.3) {
            let mid = if round >= 50 {
                199
            } else {
                rng.random_range(195..205)
            };
            prices = Arc::new(prices.with_quote(
                0,
                SymbolQuote::Valid(Quote {
                    update_id: round,
                    mid: rust_decimal::Decimal::new(mid, 2),
                    received_at: Instant::now(),
                }),
            ));
        }
        if rng.random_bool(0.2) {
            let mut next = SettlementStats::clone(&stats);
            // At the current second: answers count the last 24 hours.
            next.record((a, b), now_unix(), rng.random_range(1..30));
            next.executor_accepting = true;
            stats = Arc::new(next);
        }
        let published = state.round(
            book.batches(),
            Arc::clone(&prices),
            Arc::clone(&stats),
            terms().clearing_fee_ppm,
            tokio::time::Instant::now(),
        );
        prices_tx.send_replace(Arc::clone(&prices));
        stats_tx.send_replace(Arc::clone(&stats));
        if let Some((remembered, levels)) = published.published {
            remembered_tx.send_replace(remembered);
            book_tx.send_replace(levels);
        }
        out.clear();
        state.next_frame(connection, &mut last, &mut out).unwrap();
        for frame in frames(&out) {
            sync.frame(1, frame, Instant::now());
        }
        assert!(!close.is_cancelled(), "the clean link stays open");

        let mut urls = vec![
            "/v2/pairs".to_string(),
            "/readyz".into(),
            format!("/v1/price/{}", hex(a)),
            format!("/v1/prices?ids={},{},{}", hex(a), hex(b), hex(c)),
        ];
        for (x, y) in [(a, b), (b, a), (c, b), (b, c), (a, c)] {
            urls.push(format!(
                "/v2/pair-price?offered_faucet={}&requested_faucet={}",
                hex(x),
                hex(y)
            ));
            for _ in 0..3 {
                let offered = rng.random_range(1..3_000);
                let requested = rng.random_range(1..3_000);
                let min_fill = rng.random_range(0..offered);
                for version in ["v1", "v2"] {
                    urls.push(format!(
                        "/{version}/swap-eta?offered_faucet={}&offered_amount={offered}&requested_faucet={}&requested_amount={requested}&min_fill_step={min_fill}",
                        hex(x),
                        hex(y)
                    ));
                }
            }
        }
        for url in urls {
            let (solver, host) = (solver_api.get(&url).await, host_api.get(&url).await);
            assert_eq!(solver.status_code(), host.status_code(), "{url}");
            let body = |response: &axum_test::TestResponse| {
                serde_json::from_str(&response.text())
                    .map(answer)
                    .unwrap_or_else(|_| serde_json::Value::String(response.text()))
            };
            let answer = body(&solver);
            assert_eq!(answer, body(&host), "round {round}: {url}");
            compared += 1;
            if solver.status_code() == 200 {
                answered += 1;
            }
            if url.starts_with("/v2/swap-eta")
                && matches!(answer["fillStatus"].as_str(), Some("full" | "partial"))
            {
                filled += 1;
            }
            if url.contains("swap-eta") && answer.to_string().contains("median24hSeconds\":") {
                medians += usize::from(!answer.to_string().contains("median24hSeconds\":null"));
            }
            if round >= 60
                && url.starts_with("/v2/pair-price")
                && (url.contains(&format!(
                    "offered_faucet={}&requested_faucet={}",
                    hex(a),
                    hex(b)
                )) || url.contains(&format!(
                    "offered_faucet={}&requested_faucet={}",
                    hex(b),
                    hex(a)
                )))
                && solver.status_code() == 200
                && answer["expectedPrice"] != answer["marketPrice"]
            {
                remembered_answers += 1;
            }
        }
    }
    // The answers compared said something: most were answers, and many
    // swap-eta checks found makers to fill against.
    assert!(compared > 2_000);
    assert!(answered * 2 > compared, "{answered} of {compared} answered");
    assert!(filled > 100, "{filled} swap-eta checks filled");
    // The settlement samples and the remembered prices reached the answers.
    assert!(
        medians > 0,
        "no swap-eta answer had a median settlement time"
    );
    assert!(
        remembered_answers > 0,
        "no pair-price answer came from a remembered price"
    );
}

// ── Decoder fuzz ─────────────────────────────────────────────────────────────

fn valid_stream() -> Vec<u8> {
    let mut book = Book::new();
    let mut rng = StdRng::seed_from_u64(1);
    let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
    let connection = state.register();
    let mut out = Vec::new();
    let mut last = state.snapshot(connection, &session(1, 1).hello(), &mut out);
    for _ in 0..5 {
        book.step(&mut rng);
        state.round(
            book.batches(),
            prices(),
            Arc::new(SettlementStats::default()),
            0,
            tokio::time::Instant::now(),
        );
        state.next_frame(connection, &mut last, &mut out).unwrap();
    }
    out
}

/// Feed `bytes` to a quote host's sync loop as one connection's stream:
/// whatever they are, nothing panics.
fn feed_bytes(bytes: &[u8]) {
    let mut quote = quote_host(Duration::from_secs(60));
    quote.sync.open(1).unwrap();
    let mut decoder = Decoder::default();
    decoder.push(bytes);
    loop {
        match decoder.next_frame() {
            Ok(Some(frame)) => quote.sync.frame(1, frame, Instant::now()),
            Ok(None) => break,
            Err(_) => {
                quote.sync.closed(1, Some(Resync::BadFrame));
                break;
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn random_frames_never_panic(
        payloads in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..512), 1..8),
        after_snapshot in any::<bool>(),
    ) {
        // Random bodies behind valid lengths, so they reach the protobuf
        // decoder and, when they decode, the sync loop: alone, or after a
        // valid Hello and snapshot.
        let mut bytes = if after_snapshot { valid_stream() } else { Vec::new() };
        for payload in payloads {
            bytes.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
            bytes.extend_from_slice(&payload);
        }
        feed_bytes(&bytes);
    }

    #[test]
    fn a_valid_stream_with_flipped_bytes_never_panics(flips in proptest::collection::vec((any::<usize>(), any::<u8>()), 1..8)) {
        let mut bytes = valid_stream();
        for (at, value) in flips {
            let at = at % bytes.len();
            bytes[at] ^= value | 1;
        }
        feed_bytes(&bytes);
    }

    #[test]
    fn a_copy_never_takes_a_frame_with_a_changed_order(field in 0_usize..4, delta in 1_u64..1_000) {
        let mut book = Book::new();
        let mut state = FeedState::new(prices(), Arc::new(SettlementStats::default()));
        let connection = state.register();
        let mut out = Vec::new();
        let mut last = state.snapshot(connection, &session(1, 1).hello(), &mut out);
        let mut frames = frames(&out).into_iter();
        frames.next();
        let Some(Kind::SnapshotBegin(begin)) = frames.next().and_then(|frame| frame.kind) else {
            panic!("a snapshot");
        };
        let mut builder = SnapshotBuilder::begin(&begin, Arrival::now(Duration::ZERO)).unwrap();
        let mut copy: Option<FeedCopy> = None;
        for frame in frames {
            copy = builder.add(&frame).unwrap();
        }
        let mut copy = copy.unwrap();
        book.matcher.live_entry(BookEntry {
            id: note(1),
            pair: (tokens()[0], tokens()[1]),
            rate: RateKey::new(20, 10),
            priority: 1,
            min_fill_step: 0,
        });
        book.matcher.flush();
        state.round(book.batches(), prices(), Arc::new(SettlementStats::default()), 0, tokio::time::Instant::now());
        out.clear();
        state.next_frame(connection, &mut last, &mut out).unwrap();
        let mut frame = self::frames(&out).remove(0);
        // The frame as sent applies: only the change can make it fail.
        prop_assert!(copy.clone().apply(&frame, Arrival::now(Duration::ZERO)).is_ok());
        let Some(Kind::Batch(batch)) = frame.kind.as_mut() else { panic!("a batch") };
        let order = &mut batch.live[0].orders[0];
        match field {
            0 => order.rate_offered += delta,
            1 => order.rate_requested += delta,
            2 => order.priority += delta,
            _ => order.min_fill_step += delta,
        }
        prop_assert_eq!(
            copy.apply(&frame, Arrival::now(Duration::ZERO)),
            Err(super::copy::CopyError::Mismatch)
        );
    }
}

// ── Hostile quote hosts against the solver ───────────────────────────────────

/// Accept connections on a local port and misbehave with each.
async fn hostile(behaviour: &'static str) -> String {
    // A small receive buffer, so a peer that never reads stalls the writer
    // instead of holding the whole snapshot in kernel buffers.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(16).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            match behaviour {
                // Takes the connection and never reads it.
                "never_reads" => held.push(stream),
                // Resets it at once.
                "reset" => {
                    // A zero linger only resets on drop; nothing blocks.
                    #[allow(deprecated)]
                    let _ = stream.set_linger(Some(Duration::ZERO));
                    drop(stream);
                }
                "accept_and_drop" => drop(stream),
                // Sends junk back and never reads.
                _ => {
                    tokio::spawn(async move {
                        use tokio::io::AsyncWriteExt;
                        let mut stream = stream;
                        let junk = vec![0xa5_u8; 64 * 1024];
                        while stream.write_all(&junk).await.is_ok() {}
                    });
                }
            }
        }
    });
    address
}

/// R2 within the solver: while every quote host misbehaves at once, the
/// feed thread keeps publishing each book change to the in-process API
/// within its round.
#[tokio::test]
#[ignore = "slow: fourteen seconds of hostile quote hosts"]
async fn hostile_quote_hosts_do_not_slow_the_in_process_copy() {
    let mut endpoints = Vec::new();
    for behaviour in ["never_reads", "reset", "accept_and_drop", "junk"] {
        endpoints.push(hostile(behaviour).await);
    }
    // An address that never answers (connect times out).
    endpoints.push("10.255.255.1:7070".into());
    let ours = endpoints.clone();
    let (batches_tx, batches) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(batches_tx);
    // A book large enough that its snapshot fills a socket's buffers.
    let [a, b, _] = tokens();
    for seed in 1..=60_000 {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(2 * seed, seed),
            priority: seed,
            min_fill_step: 0,
        });
    }
    matcher.flush();
    let (_prices_tx, prices_rx) = watch::channel(prices());
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, mut book_rx) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let cancel = CancellationToken::new();
    super::source::spawn_feed_thread_with(
        Some(super::source::Sending {
            endpoints,
            session: session(1, 1),
        }),
        super::source::Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        super::source::Outputs { book, remembered },
        cancel.clone(),
    )
    .unwrap();
    let started = Instant::now();
    let mut slowest = Duration::ZERO;
    let mut seed = 100_000;
    let mut total = 0_u64;
    // Past `TCP_USER_TIMEOUT` (10 s, Linux), so the host that never reads is
    // dropped on every platform.
    while started.elapsed() < Duration::from_secs(14) {
        seed += 1;
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (b, a),
            rate: RateKey::new(seed, 2 * seed),
            priority: seed,
            min_fill_step: 0,
        });
        matcher.flush();
        let sent = Instant::now();
        total += 2 * seed;
        loop {
            let held: u64 = book_rx
                .borrow_and_update()
                .get(&(b, a))
                .map_or(0, |levels| levels.iter().map(|level| level.volume).sum());
            if held >= total {
                break;
            }
            tokio::time::timeout(Duration::from_secs(2), book_rx.changed())
                .await
                .expect("the in-process copy kept up")
                .unwrap();
        }
        slowest = slowest.max(sent.elapsed());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    let sold: u64 = book_rx
        .borrow()
        .get(&(a, b))
        .map_or(0, |levels| levels.iter().map(|level| level.volume).sum());
    assert_eq!(
        sold,
        (1..=60_000).sum::<u64>(),
        "the startup load is in the copy"
    );
    // One round (250 ms) plus the snapshot builds sharing the thread, with
    // room for a shared CI runner.
    eprintln!("slowest change reached the in-process copy in {slowest:?}");
    assert!(
        slowest < Duration::from_millis(1_500),
        "slowest change took {slowest:?}"
    );
    // This test's endpoints only: other tests share the counters.
    let mut page = String::new();
    super::source::metrics::render(&mut page);
    // The host that never reads: a write that stalls (small send buffers,
    // macOS) or, when the snapshot fits the kernel's buffers (Linux
    // loopback), `TCP_USER_TIMEOUT` ending the connection under a write.
    for (reasons, endpoint) in [
        (&["write_stalled", "write_failed"][..], &ours[0]),
        (&["write_failed"][..], &ours[1]),
        (&["connect_failed"][..], &ours[4]),
    ] {
        assert!(
            page.lines().any(|line| reasons.iter().any(
                |reason| line.contains(&format!("endpoint=\"{endpoint}\",reason=\"{reason}\""))
            ) && !line.ends_with(" 0")),
            "no {reasons:?} for {endpoint}: {page}"
        );
    }
}
