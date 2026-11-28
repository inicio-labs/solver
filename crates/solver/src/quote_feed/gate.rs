//! The R2 gate (docs/quote-feed-r2-gate.md): does anything a quote host
//! does reach the solver? Each scenario runs the matcher's side of the feed
//! at a steady pace against a book, with the feed thread sending to quote
//! hosts that behave in one way, and measures what the solver could feel:
//!
//! - the matcher's cost of a book step (its only feed work: noting the
//!   orders and sending one batch);
//! - how long a change takes to reach the feed thread's book copy;
//! - the most order states sent and not yet published (the backlog gauge);
//! - the process's CPU time and peak memory.
//!
//! Run with `R2_GATE=1` (otherwise the test returns at once), for
//! `R2_GATE_SECS` per scenario (default 20), with `QUOTE_API_BIN` pointing
//! at a built `quote-api` for the scenarios with real quote host processes.
//! Run it alone: the backlog counters are process-wide.
//!
//! [`a_writer_that_panics_is_restarted_and_reconnects`] runs in CI: a writer
//! panic and a closed connection, against a local reader.

use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use miden_protocol::note::NoteId;
use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::source::{self, Session};
use super::wire::Context;
use crate::book_feed::{BookEntry, BookFeed};
use crate::matching::types::{RateKey, SwapBookSnapshot};
use crate::price::{AssetCode, MarketPlan, PriceSnapshot};
use crate::price_api::AnswerTerms;
use crate::swap_eta::{RememberedPrices, SettlementStats};
use crate::types::TokenId;

fn pair() -> (TokenId, TokenId) {
    (
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
    )
}

fn session() -> Session {
    let (a, b) = pair();
    Session {
        network: "gate".into(),
        owner_epoch: 1,
        nonce: rand::random(),
        build: "gate".into(),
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
                vs_currency: "bbb".into(),
                precision: "full".into(),
                swap_matching_trigger_ms: 1000,
                swap_sync_ms: 1000,
                swap_proving_ms: 1000,
                swap_block_ms: 1000,
                swap_offmarket_tolerance_bps: 0,
                clearing_fee_ppm: 0,
            },
        },
    }
}

fn note(seed: u64) -> NoteId {
    NoteId::try_from_hex(&format!("0x{seed:064x}")).unwrap()
}

/// What the quote hosts do in a scenario.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hosts {
    /// Sending is off: the baseline.
    None,
    /// A `quote-api` process that works.
    Healthy,
    /// A `quote-api` process stopped with SIGSTOP for the whole scenario
    /// after it synced (the kernel still accepts bytes for a while).
    Frozen,
    /// A `quote-api` process killed with SIGKILL and started again every
    /// ten seconds.
    Killed,
    /// Local peers that never read, reset, accept and drop, send junk, and
    /// an address that never answers.
    Hostile,
    /// A healthy host, and a writer panic injected every five seconds.
    Panics,
}

struct Scenario {
    name: &'static str,
    hosts: Hosts,
    /// Orders in the book before the steady load.
    book: u64,
    /// One step of this many changes in the middle of the scenario.
    burst: u64,
}

#[derive(Debug, Default)]
struct Report {
    /// The quote host followed the feed (scenarios with a working one).
    host_synced: Option<bool>,
    /// Connections the feed opened to the quote host.
    connects: u64,
    steps: usize,
    step_p50: Duration,
    step_p99: Duration,
    step_max: Duration,
    copy_p50: Duration,
    copy_p99: Duration,
    copy_max: Duration,
    /// Changes timed into the copy.
    copies: usize,
    backlog_max: u64,
    /// The last change sent reached the copy (within 5 s of the end).
    last_arrived: bool,
    cpu: Duration,
    peak_rss_mb: f64,
}

fn percentile(sorted: &[Duration], at: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    sorted[((sorted.len() - 1) as f64 * at).round() as usize]
}

/// User plus system CPU time of the test process: the feed thread, and the
/// load loop and hostile peers too; not the quote-api children.
fn cpu_time() -> Duration {
    // SAFETY: getrusage fills the struct it is given.
    let usage = unsafe {
        let mut usage = std::mem::zeroed::<libc::rusage>();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64)
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// `solver_quote_feed_connects_total` for `endpoint`.
fn connects_to(endpoint: &str) -> u64 {
    let mut page = String::new();
    source::metrics::render(&mut page);
    let prefix = format!("solver_quote_feed_connects_total{{endpoint=\"{endpoint}\"}} ");
    page.lines()
        .find_map(|line| line.strip_prefix(&prefix)?.parse().ok())
        .unwrap_or(0)
}

/// Peak resident memory of the whole test process so far, in MB: it only
/// rises from scenario to scenario.
fn peak_rss_mb() -> f64 {
    // SAFETY: as above.
    let usage = unsafe {
        let mut usage = std::mem::zeroed::<libc::rusage>();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    // Bytes on macOS, kilobytes on Linux.
    let bytes = if cfg!(target_os = "macos") {
        usage.ru_maxrss as f64
    } else {
        usage.ru_maxrss as f64 * 1024.0
    };
    bytes / 1_048_576.0
}

/// A `quote-api` process on free local ports.
struct QuoteApi {
    child: Child,
    feed: String,
    metrics: u16,
    config: std::path::PathBuf,
}

impl QuoteApi {
    fn start(binary: &str) -> Self {
        let port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let (feed, api, metrics) = (port(), port(), port());
        let config = std::env::temp_dir().join(format!("r2-gate-{feed}.toml"));
        std::fs::write(
            &config,
            format!(
                "network = \"gate\"\n[feed]\nlisten = \"127.0.0.1:{feed}\"\n\
                 [api]\nlisten = \"127.0.0.1:{api}\"\n\
                 [metrics]\nlisten = \"127.0.0.1:{metrics}\"\n"
            ),
        )
        .unwrap();
        let child = Command::new(binary)
            .args(["--config", config.to_str().unwrap()])
            .env("RUST_LOG", "warn")
            .spawn()
            .expect("start quote-api (QUOTE_API_BIN)");
        Self {
            child,
            feed: format!("127.0.0.1:{feed}"),
            metrics,
            config,
        }
    }

    /// Its metrics page, if it answers.
    async fn metrics_page(&self) -> Option<String> {
        let url = format!("http://127.0.0.1:{}/metrics", self.metrics);
        reqwest::get(url).await.ok()?.text().await.ok()
    }

    /// It follows the solver's feed (`quote_feed_phase 2`) within `within`.
    async fn synced_within(&self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if self
                .metrics_page()
                .await
                .is_some_and(|page| page.lines().any(|line| line == "quote_feed_phase 2"))
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    }

    fn signal(&self, signal: libc::c_int) {
        // SAFETY: a signal to our own child.
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, signal);
        }
    }

    /// SIGKILL it and start it again on the same feed port.
    fn restart(&mut self, binary: &str) {
        self.signal(libc::SIGKILL);
        let _ = self.child.wait();
        // The port may linger a moment after the kill.
        for _ in 0..50 {
            match Command::new(binary)
                .args(["--config", self.config.to_str().unwrap()])
                .env("RUST_LOG", "error")
                .spawn()
            {
                Ok(child) => {
                    self.child = child;
                    // Started, not necessarily bound: the feed's reconnects
                    // find it when it is.
                    return;
                }
                Err(_) => std::thread::sleep(Duration::from_millis(100)),
            }
        }
    }
}

impl Drop for QuoteApi {
    fn drop(&mut self) {
        self.signal(libc::SIGCONT);
        self.signal(libc::SIGKILL);
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config);
    }
}

/// Local peers that misbehave (see [`Hosts::Hostile`]).
async fn hostile_peers() -> Vec<String> {
    let mut endpoints = Vec::new();
    for behaviour in 0..4 {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(16).unwrap();
        endpoints.push(listener.local_addr().unwrap().to_string());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                match behaviour {
                    0 => held.push(stream),
                    1 => {
                        // A zero linger only resets on drop; nothing blocks.
                        #[allow(deprecated)]
                        let _ = stream.set_linger(Some(Duration::ZERO));
                    }
                    2 => drop(stream),
                    _ => {
                        tokio::spawn(async move {
                            use tokio::io::AsyncWriteExt;
                            let mut stream = stream;
                            let junk = vec![0x5a_u8; 64 * 1024];
                            while stream.write_all(&junk).await.is_ok() {}
                        });
                    }
                }
            }
        });
    }
    endpoints.push("10.255.255.1:7070".into());
    endpoints
}

async fn run(scenario: &Scenario, secs: u64, binary: Option<&str>) -> Report {
    let (a, b) = pair();
    let mut quote_api = match scenario.hosts {
        Hosts::Healthy | Hosts::Frozen | Hosts::Killed | Hosts::Panics => Some(QuoteApi::start(
            binary.expect("QUOTE_API_BIN for this scenario"),
        )),
        _ => None,
    };
    let endpoints = match scenario.hosts {
        Hosts::None => Vec::new(),
        Hosts::Hostile => hostile_peers().await,
        _ => vec![quote_api.as_ref().unwrap().feed.clone()],
    };
    // The backlog counters are process-wide: start them again for this
    // scenario's feed.
    crate::book_feed::reset_backlog();
    let (batches_tx, batches) = mpsc::unbounded_channel();
    let mut matcher = BookFeed::new(batches_tx);
    for seed in 1..=scenario.book {
        matcher.live_entry(BookEntry {
            id: note(seed),
            pair: (a, b),
            rate: RateKey::new(2 * seed, seed),
            priority: seed,
            min_fill_step: 0,
        });
    }
    matcher.flush();
    let prices = Arc::new(PriceSnapshot::for_tests(
        &[(a, b, "2", Instant::now())],
        &[],
        Duration::from_secs(3_600),
    ));
    let (_prices_tx, prices_rx) = watch::channel(prices);
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, book_rx) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let cancel = CancellationToken::new();
    let session = session();
    let nonce = session.nonce;
    source::spawn_feed_thread_with(
        (scenario.hosts != Hosts::None).then(|| source::Sending { endpoints, session }),
        source::Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        source::Outputs { book, remembered },
        cancel.clone(),
    )
    .unwrap();
    // Let the host sync before freezing it; a host that should work must.
    let host_synced = match &quote_api {
        Some(host) => Some(host.synced_within(Duration::from_secs(10)).await),
        None => {
            tokio::time::sleep(Duration::from_secs(2)).await;
            None
        }
    };
    if scenario.hosts == Hosts::Frozen {
        quote_api.as_ref().unwrap().signal(libc::SIGSTOP);
    }

    // Markers on the other side of the pair: how long until a step is in
    // the feed thread's copy.
    let marker_volume = |book: &SwapBookSnapshot| -> u64 {
        book.get(&(b, a))
            .map_or(0, |levels| levels.iter().map(|level| level.volume).sum())
    };
    let cpu_before = cpu_time();
    let started = Instant::now();
    let (mut steps, mut copies) = (Vec::new(), Vec::new());
    let mut backlog_max = 0;
    let mut seed = 10_000_000;
    let mut marker_total = 0_u64;
    let mut pending_marker: Option<(u64, Instant)> = None;
    let mut last_kill = Instant::now();
    let mut last_panic = Instant::now();
    let mut burst_done = scenario.burst == 0;
    let mut live: std::collections::VecDeque<u64> = std::collections::VecDeque::new();
    while started.elapsed() < Duration::from_secs(secs) {
        // A matcher step: a few orders in, a few out, one batch.
        let step = Instant::now();
        let changes = if !burst_done && started.elapsed() > Duration::from_secs(secs / 2) {
            burst_done = true;
            scenario.burst
        } else {
            1 + seed % 5
        };
        for _ in 0..changes {
            seed += 1;
            if live.len() > 2_000 && seed % 2 == 0 {
                let gone = live.pop_front().unwrap();
                matcher.gone(note(gone));
            } else {
                matcher.live_entry(BookEntry {
                    id: note(seed),
                    pair: (a, b),
                    rate: RateKey::new(2 * seed + 1, seed),
                    priority: seed,
                    min_fill_step: 0,
                });
                live.push_back(seed);
            }
        }
        if pending_marker.is_none() && seed % 40 == 0 {
            seed += 1;
            marker_total += 10;
            matcher.live_entry(BookEntry {
                id: note(seed),
                pair: (b, a),
                rate: RateKey::new(5, 10),
                priority: seed,
                min_fill_step: 0,
            });
            pending_marker = Some((marker_total, Instant::now()));
        }
        matcher.flush();
        steps.push(step.elapsed());
        if let Some((total, sent)) = pending_marker {
            if marker_volume(&book_rx.borrow()) >= total {
                copies.push(sent.elapsed());
                pending_marker = None;
            }
        }
        backlog_max = backlog_max.max(crate::book_feed::backlog());
        if scenario.hosts == Hosts::Killed && last_kill.elapsed() > Duration::from_secs(10) {
            quote_api.as_mut().unwrap().restart(binary.unwrap());
            last_kill = Instant::now();
        }
        if scenario.hosts == Hosts::Panics && last_panic.elapsed() > Duration::from_secs(5) {
            source::inject_writer_panic(nonce);
            last_panic = Instant::now();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The change still on its way: it must arrive, and counts at its age.
    let mut last_arrived = true;
    if let Some((total, sent)) = pending_marker {
        let deadline = Instant::now() + Duration::from_secs(5);
        while marker_volume(&book_rx.borrow()) < total && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        last_arrived = marker_volume(&book_rx.borrow()) >= total;
        copies.push(sent.elapsed());
    }
    let cpu = cpu_time().saturating_sub(cpu_before);
    let connects = quote_api.as_ref().map_or(0, |host| connects_to(&host.feed));
    cancel.cancel();
    source::PANIC_NEXT_WRITE
        .lock()
        .unwrap()
        .retain(|&wanted| wanted != nonce);
    drop(quote_api);
    // The feed thread ends within a round: the next scenario's counters are
    // its own.
    tokio::time::sleep(Duration::from_millis(500)).await;
    steps.sort_unstable();
    copies.sort_unstable();
    Report {
        host_synced,
        connects,
        steps: steps.len(),
        step_p50: percentile(&steps, 0.5),
        step_p99: percentile(&steps, 0.99),
        step_max: steps.last().copied().unwrap_or_default(),
        copy_p50: percentile(&copies, 0.5),
        copy_p99: percentile(&copies, 0.99),
        copy_max: copies.last().copied().unwrap_or_default(),
        copies: copies.len(),
        backlog_max,
        last_arrived,
        cpu,
        peak_rss_mb: peak_rss_mb(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "the R2 gate: set R2_GATE=1 (docs/quote-feed-r2-gate.md)"]
async fn r2_gate() {
    if std::env::var("R2_GATE").is_err() {
        eprintln!("R2_GATE not set: skipped");
        return;
    }
    let secs: u64 = std::env::var("R2_GATE_SECS")
        .ok()
        .and_then(|secs| secs.parse().ok())
        .unwrap_or(20);
    let binary = std::env::var("QUOTE_API_BIN").ok();
    let book = 10_000;
    // The book shapes: each scenario is compared with the baseline (sending
    // off) of its own shape, run before and after the others.
    let shapes: Vec<(u64, u64)> = if binary.is_some() {
        vec![(book, 0), (book, 100_000), (10 * book, 0)]
    } else {
        vec![(book, 0)]
    };
    let baseline = |(book, burst): (u64, u64)| Scenario {
        name: "baseline (sending off)",
        hosts: Hosts::None,
        book,
        burst,
    };
    let mut scenarios: Vec<Scenario> = shapes.iter().map(|&shape| baseline(shape)).collect();
    scenarios.push(Scenario {
        name: "hostile peers",
        hosts: Hosts::Hostile,
        book,
        burst: 0,
    });
    if binary.is_some() {
        for (name, hosts) in [
            ("healthy quote host", Hosts::Healthy),
            ("quote host frozen (SIGSTOP)", Hosts::Frozen),
            ("quote host kill -9 every 10 s", Hosts::Killed),
            ("writer panic every 5 s", Hosts::Panics),
        ] {
            scenarios.push(Scenario {
                name,
                hosts,
                book,
                burst: 0,
            });
        }
        scenarios.push(Scenario {
            name: "100k-change burst",
            hosts: Hosts::Healthy,
            book,
            burst: 100_000,
        });
        scenarios.push(Scenario {
            name: "10x book (100k orders)",
            hosts: Hosts::Healthy,
            book: 10 * book,
            burst: 0,
        });
    } else {
        eprintln!("QUOTE_API_BIN not set: only the scenarios without quote-api processes");
    }
    scenarios.extend(shapes.iter().map(|&shape| baseline(shape)));
    let mut reports = Vec::new();
    for scenario in &scenarios {
        let report = run(scenario, secs, binary.as_deref()).await;
        eprintln!("{:32} {report:?}", scenario.name);
        reports.push((scenario, report));
    }
    eprintln!(
        "\n| scenario | host synced | feed connects | steps | step p50 µs | step p99 µs | step max µs | copy p50 ms | copy p99 ms | copy max ms | backlog max | test process CPU s | process peak RSS so far MB |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    );
    for (scenario, r) in &reports {
        let name = format!(
            "{} ({}k book{})",
            scenario.name,
            scenario.book / 1_000,
            if scenario.burst > 0 { ", burst" } else { "" }
        );
        eprintln!(
            "| {name} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:.1} | {:.0} |",
            r.host_synced
                .map_or("-", |synced| if synced { "yes" } else { "NO" }),
            r.connects,
            r.steps,
            r.step_p50.as_micros(),
            r.step_p99.as_micros(),
            r.step_max.as_micros(),
            r.copy_p50.as_millis(),
            r.copy_p99.as_millis(),
            r.copy_max.as_millis(),
            r.backlog_max,
            r.cpu.as_secs_f64(),
            r.peak_rss_mb,
        );
    }
    for (scenario, report) in &reports {
        let name = scenario.name;
        // A working quote host followed the feed; kills meant reconnects.
        assert_ne!(
            report.host_synced,
            Some(false),
            "{name}: the quote host never synced"
        );
        if scenario.hosts == Hosts::Killed {
            assert!(report.connects >= 2, "{name}: {} connects", report.connects);
        }
        // About one change every 200 ms reached the copy, the last one too.
        let wanted = usize::try_from(secs)
            .unwrap_or(usize::MAX)
            .saturating_mul(2);
        assert!(
            report.copies >= wanted,
            "{name}: {} changes timed",
            report.copies
        );
        assert!(report.last_arrived, "{name}: the last change never arrived");
        // Within a second; around a burst, within five.
        let copy_limit = Duration::from_secs(if scenario.burst > 0 { 5 } else { 1 });
        assert!(
            report.copy_max < copy_limit,
            "{name}: copy max {:?}",
            report.copy_max
        );
        if scenario.burst == 0 {
            assert!(
                report.backlog_max < 10_000,
                "{name}: backlog {}",
                report.backlog_max
            );
        }
    }
    for (scenario, report) in &reports {
        if scenario.hosts == Hosts::None {
            continue;
        }
        // The matcher's step does not depend on the quote hosts: compared
        // with the slower of the two baselines of the same book shape.
        let baseline = reports
            .iter()
            .filter(|(other, _)| {
                other.hosts == Hosts::None
                    && other.book == scenario.book
                    && other.burst == scenario.burst
            })
            .map(|(_, report)| report.step_p99)
            .max()
            .expect("a baseline of each shape");
        let limit = (baseline * 2).max(baseline + Duration::from_micros(200));
        assert!(
            report.step_p99 <= limit,
            "{}: step p99 {:?} > {limit:?}",
            scenario.name,
            report.step_p99
        );
    }
}

/// Runs in CI: a writer that panics is restarted (a new connection and
/// Hello), and a connection the quote host closes is opened again.
#[tokio::test]
async fn a_writer_that_panics_is_restarted_and_reconnects() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    // The quote host's side: each connection's Hellos, in order.
    let (hellos_tx, mut hellos) = mpsc::unbounded_channel::<u64>();
    let (close_tx, close) = watch::channel(0_u64);
    tokio::spawn(async move {
        let mut connection = 0_u64;
        while let Ok((mut stream, _)) = listener.accept().await {
            connection += 1;
            let hellos_tx = hellos_tx.clone();
            let mut close = close.clone();
            tokio::spawn(async move {
                let mut decoder = super::wire::Decoder::default();
                let mut buffer = vec![0_u8; 64 * 1024];
                loop {
                    tokio::select! {
                        read = stream.read(&mut buffer) => {
                            let Ok(read @ 1..) = read else { return };
                            decoder.push(&buffer[..read]);
                            while let Ok(Some(frame)) = decoder.next_frame() {
                                if matches!(frame.kind, Some(super::proto::frame::Kind::Hello(_))) {
                                    let _ = hellos_tx.send(connection);
                                }
                            }
                        }
                        _ = close.changed() => {
                            if *close.borrow() == connection {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    let (_batches_tx, batches) = mpsc::unbounded_channel();
    let (a, b) = pair();
    let prices = Arc::new(PriceSnapshot::for_tests(
        &[(a, b, "2", Instant::now())],
        &[],
        Duration::from_secs(3_600),
    ));
    let (_prices_tx, prices_rx) = watch::channel(prices);
    let (_stats_tx, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (book, _) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered, _) = watch::channel(Arc::new(RememberedPrices::new()));
    let cancel = CancellationToken::new();
    let session = session();
    let nonce = session.nonce;
    source::spawn_feed_thread_with(
        Some(source::Sending {
            endpoints: vec![endpoint.clone()],
            session,
        }),
        source::Inputs {
            batches,
            prices: prices_rx,
            stats: stats_rx,
            fee_ppm: 0,
        },
        source::Outputs { book, remembered },
        cancel.clone(),
    )
    .unwrap();
    let panicked = |page: &str| {
        page.lines()
            .find_map(|line| {
                line.strip_prefix(&format!(
                    "solver_quote_feed_disconnects_total{{endpoint=\"{endpoint}\",reason=\"panicked\"}} "
                ))?
                .parse::<u64>()
                .ok()
            })
            .unwrap_or(0)
    };
    assert_eq!(next_hello(&mut hellos).await, 1);
    // A panic at the next frame (a heartbeat within a second): restarted
    // after a second, with a new connection and Hello.
    source::inject_writer_panic(nonce);
    assert_eq!(next_hello(&mut hellos).await, 2);
    let mut page = String::new();
    source::metrics::render(&mut page);
    assert_eq!(panicked(&page), 1, "{page}");
    // The quote host closes the connection: the writer opens a new one.
    close_tx.send_replace(2);
    assert_eq!(next_hello(&mut hellos).await, 3);
    cancel.cancel();
}

/// The connection the next Hello arrived on.
async fn next_hello(hellos: &mut mpsc::UnboundedReceiver<u64>) -> u64 {
    tokio::time::timeout(Duration::from_secs(10), hellos.recv())
        .await
        .expect("a Hello")
        .unwrap()
}
