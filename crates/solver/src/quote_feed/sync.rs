//! The quote host's side of the feed: it accepts the solver's connections,
//! keeps one session, builds a [`FeedCopy`] from the frames and publishes it
//! into the four channels the price API answers from (plus the session's
//! context). It never writes to the solver: its only answer to a problem is
//! closing the connection, after which the solver reconnects and sends a new
//! snapshot.
//!
//! ```text
//! Waiting ──snapshot accepted──▶ Synced ──gap / digest / bad frame / close──▶ Recovering
//!                                   ▲                                           │
//!                                   └──────── a fresh snapshot is accepted ─────┘
//! ```
//!
//! [`FeedHealth`] tells the handlers whether to answer: only from a copy that
//! was checked, confirmed by a frame within the stale limit, and arriving
//! with a lag below it (docs/quote-feed.md, "The receiving side's
//! obligations"). The lag is measured against the session's earliest frame,
//! so both hosts' clocks must be disciplined (NTP/chrony).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::copy::{Arrival, Changed, CopyError, FeedCopy, Hello, SnapshotBuilder};
use super::proto::{self, frame::Kind};
use super::wire::{Decoder, PROTOCOL};
use crate::matching::types::SwapBookSnapshot;
use crate::price::PriceSnapshot;
use crate::price_api::QuoteContext;
use crate::swap_eta::{RememberedPrices, SettlementStats};

/// The lag baseline is the lowest offset over this long (5 minutes).
const BASELINE_WINDOW_MS: u64 = 300_000;
const BASELINE_BUCKET_MS: u64 = 10_000;

/// A frame's lag: its `arrival - sent_ms` above the lowest of the session's
/// last [`BASELINE_WINDOW_MS`] (kept per 10 s). A one-off step between the two
/// clocks (a paused VM, drift) is forgiven once it is that old; a real delay
/// still shows as it appears.
#[derive(Debug, Default)]
struct LagBaseline {
    /// `(10 s bucket of arrival, lowest offset in it)`, oldest first.
    lowest: std::collections::VecDeque<(u64, i128)>,
}

impl LagBaseline {
    fn lag(&mut self, at_ms: u64, sent_ms: u64) -> Duration {
        let offset = i128::from(at_ms) - i128::from(sent_ms);
        let bucket = at_ms / BASELINE_BUCKET_MS;
        match self.lowest.back_mut() {
            Some((last, lowest)) if *last == bucket => *lowest = (*lowest).min(offset),
            _ => self.lowest.push_back((bucket, offset)),
        }
        let oldest = bucket.saturating_sub(BASELINE_WINDOW_MS / BASELINE_BUCKET_MS);
        while self
            .lowest
            .front()
            .is_some_and(|&(first, _)| first < oldest)
        {
            self.lowest.pop_front();
        }
        let baseline = self
            .lowest
            .iter()
            .map(|&(_, lowest)| lowest)
            .min()
            .unwrap_or(offset);
        Duration::from_millis(u64::try_from(offset - baseline).unwrap_or(u64::MAX))
    }
}

/// The receiving side's limits.
#[derive(Clone, Debug)]
pub struct SyncConfig {
    /// The network this host serves; a feed for another is refused.
    pub network: String,
    /// A connection that sends no byte for this long is closed.
    pub silence: Duration,
    /// Answers need a copy confirmed this recently, and a lag below it.
    pub stale: Duration,
    /// `/readyz` fails once the copy is this old (a load balancer then takes
    /// the host out; shorter gaps are answered `not_ready` by the handlers).
    pub ready_stale: Duration,
    /// Feed connections open at once; more are closed at accept.
    pub max_connections: usize,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            network: String::new(),
            silence: Duration::from_secs(10),
            stale: Duration::from_secs(3),
            ready_stale: Duration::from_secs(15),
            max_connections: 4,
        }
    }
}

/// Where the copy is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[repr(u8)]
pub enum Phase {
    /// No copy, no session being synced.
    Waiting = 0,
    /// A connection is sending its snapshot; no copy yet.
    Syncing = 1,
    /// Answering from a copy that the connection keeps confirming.
    Synced = 2,
    /// A copy kept from before (it ages out), waiting for a new snapshot.
    Recovering = 3,
}

/// Why the copy stopped following the solver.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr, strum::EnumIter, strum::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum Resync {
    /// A batch or heartbeat that does not follow the copy.
    Gap,
    /// A pair's digest differs from the solver's.
    Mismatch,
    /// A frame that cannot be read or applied.
    BadFrame,
    /// No byte for the silence limit.
    Silent,
    /// The solver closed the connection.
    Closed,
    /// A newer `Hello` took over.
    Replaced,
}

/// Why a connection was refused.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr, strum::EnumIter, strum::EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum Refused {
    /// A wire version this host does not speak.
    Protocol,
    /// A feed for another network.
    Network,
    /// A `Hello` from an older solver process than the current session's.
    OlderSession,
    /// Its first frame was not a readable `Hello`.
    NoHello,
    /// Too many feed connections open.
    TooMany,
}

/// The copy's health, shared with the handlers and the metrics page.
#[derive(Debug)]
pub struct FeedHealth {
    base: Instant,
    stale: Duration,
    ready_stale: Duration,
    has_copy: AtomicBool,
    /// When the copy was last confirmed, in ms after `base`.
    confirmed_ms: AtomicU64,
    lag_ms: AtomicU64,
    /// Since when the lag has been over the stale limit, in ms after `base`
    /// (0 while it is not).
    lag_over_since_ms: AtomicU64,
    seq: AtomicU64,
    orders: AtomicU64,
    phase: AtomicU8,
    /// The current session's solver build, for its info metric.
    solver_build: std::sync::Mutex<String>,
    /// When the sync loop last ran, in ms after `base` (for the watchdog).
    alive_ms: AtomicU64,
    sessions: AtomicU64,
    connections: AtomicU64,
    resyncs: [AtomicU64; <Resync as strum::EnumCount>::COUNT],
    refused: [AtomicU64; <Refused as strum::EnumCount>::COUNT],
}

impl FeedHealth {
    pub fn new(config: &SyncConfig) -> Self {
        Self {
            base: Instant::now(),
            stale: config.stale,
            ready_stale: config.ready_stale,
            has_copy: AtomicBool::new(false),
            confirmed_ms: AtomicU64::new(0),
            lag_ms: AtomicU64::new(0),
            lag_over_since_ms: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            orders: AtomicU64::new(0),
            phase: AtomicU8::new(Phase::Waiting as u8),
            solver_build: std::sync::Mutex::new(String::new()),
            alive_ms: AtomicU64::new(0),
            sessions: AtomicU64::new(0),
            connections: AtomicU64::new(0),
            resyncs: Default::default(),
            refused: Default::default(),
        }
    }

    fn ms(&self, at: Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.base).as_millis()).unwrap_or(u64::MAX)
    }

    /// How long ago the copy was last confirmed; `None` without a copy.
    pub fn copy_age(&self) -> Option<Duration> {
        self.has_copy.load(Ordering::Acquire).then(|| {
            let confirmed = self.confirmed_ms.load(Ordering::Acquire);
            Duration::from_millis(self.ms(Instant::now()).saturating_sub(confirmed))
        })
    }

    pub fn lag(&self) -> Duration {
        Duration::from_millis(self.lag_ms.load(Ordering::Relaxed))
    }

    /// Answers may be given: a checked copy, confirmed and arriving within
    /// the stale limit.
    pub fn fresh(&self) -> bool {
        self.copy_age().is_some_and(|age| age <= self.stale) && self.lag() <= self.stale
    }

    /// For `/readyz`: a copy confirmed within the readiness limit, and a lag
    /// that has not been over the stale limit for that long either (while it
    /// is over, every answer is `not_ready`).
    pub fn ready(&self) -> bool {
        let lag_over = match self.lag_over_since_ms.load(Ordering::Relaxed) {
            0 => Duration::ZERO,
            since => Duration::from_millis(self.ms(Instant::now()).saturating_sub(since)),
        };
        self.copy_age().is_some_and(|age| age <= self.ready_stale) && lag_over <= self.ready_stale
    }

    fn set_lag(&self, lag: Duration) {
        self.lag_ms.store(
            u64::try_from(lag.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        if lag <= self.stale {
            self.lag_over_since_ms.store(0, Ordering::Relaxed);
        } else if self.lag_over_since_ms.load(Ordering::Relaxed) == 0 {
            self.lag_over_since_ms
                .store(self.ms(Instant::now()).max(1), Ordering::Relaxed);
        }
    }

    pub fn phase(&self) -> Phase {
        match self.phase.load(Ordering::Relaxed) {
            0 => Phase::Waiting,
            1 => Phase::Syncing,
            2 => Phase::Synced,
            _ => Phase::Recovering,
        }
    }

    /// The sync loop ran within `within` (the watchdog's check).
    pub fn alive_within(&self, within: Duration) -> bool {
        let alive = self.alive_ms.load(Ordering::Relaxed);
        Duration::from_millis(self.ms(Instant::now()).saturating_sub(alive)) <= within
    }

    pub fn resyncs(&self, reason: Resync) -> u64 {
        self.resyncs[reason as usize].load(Ordering::Relaxed)
    }

    pub fn refused(&self, reason: Refused) -> u64 {
        self.refused[reason as usize].load(Ordering::Relaxed)
    }

    pub fn seq(&self) -> u64 {
        self.seq.load(Ordering::Relaxed)
    }

    fn set_phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Relaxed);
    }

    fn alive(&self) {
        self.alive_ms
            .store(self.ms(Instant::now()), Ordering::Relaxed);
    }

    /// The copy at `seq` with `orders` was confirmed by a frame that
    /// arrived at `at`.
    fn confirmed(&self, copy: &FeedCopy, at: Instant) {
        self.seq.store(copy.seq(), Ordering::Relaxed);
        self.orders.store(copy.orders() as u64, Ordering::Relaxed);
        self.confirmed_ms.store(self.ms(at), Ordering::Release);
        self.has_copy.store(true, Ordering::Release);
    }

    fn dropped(&self) {
        self.has_copy.store(false, Ordering::Release);
    }

    /// Append the feed's metrics to a Prometheus text page.
    pub fn render(&self, body: &mut String) {
        use strum::IntoEnumIterator;
        let age = self.copy_age().map_or(-1.0, |age| age.as_secs_f64());
        let _ = writeln!(
            body,
            "quote_feed_phase {}\n\
             quote_feed_has_copy {}\n\
             quote_feed_copy_age_seconds {age}\n\
             quote_feed_lag_seconds {}\n\
             quote_feed_seq {}\n\
             quote_feed_orders {}\n\
             quote_feed_sessions_total {}\n\
             quote_feed_connections_total {}\n\
             quote_feed_digest_mismatches_total {}",
            self.phase.load(Ordering::Relaxed),
            u8::from(self.has_copy.load(Ordering::Relaxed)),
            self.lag().as_secs_f64(),
            self.seq(),
            self.orders.load(Ordering::Relaxed),
            self.sessions.load(Ordering::Relaxed),
            self.connections.load(Ordering::Relaxed),
            crate::book_feed::digest_mismatches(),
        );
        let build = self
            .solver_build
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || " .-_".contains(*c))
            .collect::<String>();
        if !build.is_empty() {
            let _ = writeln!(body, "quote_feed_solver_build_info{{build=\"{build}\"}} 1");
        }
        for reason in Resync::iter() {
            let name: &'static str = reason.into();
            let _ = writeln!(
                body,
                "quote_feed_resyncs_total{{reason=\"{name}\"}} {}",
                self.resyncs(reason)
            );
        }
        for reason in Refused::iter() {
            let name: &'static str = reason.into();
            let _ = writeln!(
                body,
                "quote_feed_refused_total{{reason=\"{name}\"}} {}",
                self.refused(reason)
            );
        }
    }
}

/// Where the copy is published: the price API's four inputs and the
/// session's context.
pub struct SyncOutputs {
    pub prices: watch::Sender<Arc<PriceSnapshot>>,
    pub book: watch::Sender<Arc<SwapBookSnapshot>>,
    pub remembered: watch::Sender<Arc<RememberedPrices>>,
    pub stats: watch::Sender<Arc<SettlementStats>>,
    pub context: watch::Sender<Arc<QuoteContext>>,
}

impl SyncOutputs {
    /// Publish what `changed` says moved: a price-only batch does not rebuild
    /// the book or wake the requests waiting on it.
    fn publish(&self, copy: &FeedCopy, changed: Changed) {
        if changed.prices {
            self.prices.send_replace(Arc::new(copy.prices()));
        }
        if changed.stats {
            self.stats.send_replace(Arc::new(copy.stats()));
        }
        // The remembered prices first, and with every book: a handler
        // reading the book first never sees older ones.
        if changed.book || changed.remembered {
            self.remembered.send_replace(Arc::new(copy.remembered()));
        }
        if changed.book {
            self.book.send_replace(Arc::new(copy.book()));
        }
    }
}

/// What a connection's reader tells the sync loop.
#[derive(Debug)]
enum Event {
    Frame {
        connection: u64,
        frame: Box<proto::Frame>,
        at: Instant,
    },
    Closed {
        connection: u64,
        reason: Option<Resync>,
    },
}

/// Read frames from one connection until it closes, goes silent, sends
/// bytes that are not frames, or the sync loop closes it.
async fn read_connection(
    connection: u64,
    mut stream: TcpStream,
    events: mpsc::Sender<Event>,
    close: CancellationToken,
    silence: Duration,
) {
    let mut decoder = Decoder::default();
    let mut buf = vec![0; 64 * 1024];
    let reason = 'read: loop {
        let read = tokio::select! {
            () = close.cancelled() => break None,
            read = tokio::time::timeout(silence, stream.read(&mut buf)) => read,
        };
        let read = match read {
            Err(_) => break Some(Resync::Silent),
            Ok(Err(_) | Ok(0)) => break Some(Resync::Closed),
            Ok(Ok(read)) => read,
        };
        decoder.push(&buf[..read]);
        loop {
            match decoder.next_frame() {
                Ok(Some(frame)) => {
                    let event = Event::Frame {
                        connection,
                        frame: Box::new(frame),
                        at: Instant::now(),
                    };
                    if events.send(event).await.is_err() {
                        break 'read None;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(%error, "quote feed: unreadable frame");
                    break 'read Some(Resync::BadFrame);
                }
            }
        }
    };
    let _ = events.send(Event::Closed { connection, reason }).await;
}

/// The connection whose session the copy follows.
#[derive(Debug)]
struct Current {
    connection: u64,
    /// The snapshot arriving, and when its first frame came: the copy dates
    /// from then, not from its last frame.
    building: Option<(SnapshotBuilder, Instant)>,
    synced: bool,
}

/// An open feed connection.
#[derive(Debug)]
struct Connection {
    close: CancellationToken,
    said_hello: bool,
    opened: Instant,
}

/// The sync loop's state.
pub(crate) struct SyncLoop {
    config: SyncConfig,
    health: Arc<FeedHealth>,
    outputs: SyncOutputs,
    connections: HashMap<u64, Connection>,
    session: Option<(u64, u64)>,
    /// The session's tokens, pairs and terms, published with its first
    /// accepted snapshot (never beside an older session's copy).
    session_context: Option<Arc<QuoteContext>>,
    current: Option<Current>,
    baseline: LagBaseline,
    copy: Option<FeedCopy>,
    /// The session the copy came from (an older one's copy is kept until it
    /// ages out or a new snapshot replaces it). Kept for tests only.
    #[cfg(test)]
    copy_session: Option<(u64, u64)>,
}

impl SyncLoop {
    pub(crate) fn new(config: SyncConfig, health: Arc<FeedHealth>, outputs: SyncOutputs) -> Self {
        Self {
            config,
            health,
            outputs,
            connections: HashMap::new(),
            session: None,
            session_context: None,
            current: None,
            baseline: LagBaseline::default(),
            copy: None,
            #[cfg(test)]
            copy_session: None,
        }
    }

    /// The session and seq of the copy, if there is one.
    #[cfg(test)]
    pub(crate) fn copy_at(&self) -> Option<((u64, u64), u64)> {
        Some((self.copy_session?, self.copy.as_ref()?.seq()))
    }

    fn close(&mut self, connection: u64) {
        if let Some(open) = self.connections.remove(&connection) {
            open.close.cancel();
        }
    }

    /// A new connection, and how the loop closes it. At the cap, the oldest
    /// connection that has not said `Hello` makes room; with none, `None`.
    pub(crate) fn open(&mut self, connection: u64) -> Option<CancellationToken> {
        if self.connections.len() >= self.config.max_connections {
            let oldest = self
                .connections
                .iter()
                .filter(|(_, open)| !open.said_hello)
                .min_by_key(|(_, open)| open.opened)
                .map(|(&id, _)| id);
            self.health.refused[Refused::TooMany as usize].fetch_add(1, Ordering::Relaxed);
            self.close(oldest?);
        }
        let close = CancellationToken::new();
        self.connections.insert(
            connection,
            Connection {
                close: close.clone(),
                said_hello: false,
                opened: Instant::now(),
            },
        );
        self.health.connections.fetch_add(1, Ordering::Relaxed);
        Some(close)
    }

    /// Close connections that have not said `Hello` within the silence
    /// limit, however many bytes they trickle.
    fn close_silent_strangers(&mut self) {
        let silence = self.config.silence;
        let late: Vec<u64> = self
            .connections
            .iter()
            .filter(|(_, open)| !open.said_hello && open.opened.elapsed() > silence)
            .map(|(&id, _)| id)
            .collect();
        for connection in late {
            self.refuse(connection, Refused::NoHello);
        }
    }

    fn refuse(&mut self, connection: u64, reason: Refused) {
        self.health.refused[reason as usize].fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            reason = <&str>::from(reason),
            "quote feed: connection refused"
        );
        self.close(connection);
    }

    /// The current connection stops: close it, count why, and keep the copy
    /// (it ages out) unless the frame may have half applied to it.
    fn resync(&mut self, reason: Resync, keep_copy: bool) {
        self.health.resyncs[reason as usize].fetch_add(1, Ordering::Relaxed);
        if let Some(current) = self.current.take() {
            self.close(current.connection);
        }
        if !keep_copy && self.copy.take().is_some() {
            #[cfg(test)]
            {
                self.copy_session = None;
            }
            self.health.dropped();
        }
        self.health.set_phase(if self.copy.is_some() {
            Phase::Recovering
        } else {
            Phase::Waiting
        });
        tracing::warn!(reason = <&str>::from(reason), "quote feed: resyncing");
    }

    /// The feed's lag at a frame built `sent_ms` into its session and
    /// received at `at`: how much later than the session's earliest frame.
    fn delay(&mut self, sent_ms: u64, at: Instant) -> Duration {
        let lag = self.baseline.lag(self.health.ms(at), sent_ms);
        self.health.set_lag(lag);
        lag
    }

    fn hello(&mut self, connection: u64, hello: &proto::Hello) {
        let hello = match Hello::read(hello) {
            Ok(hello) => hello,
            Err(error) => {
                tracing::warn!(%error, "quote feed: unreadable Hello");
                return self.refuse(connection, Refused::NoHello);
            }
        };
        if hello.protocol != PROTOCOL {
            return self.refuse(connection, Refused::Protocol);
        }
        if hello.network != self.config.network {
            return self.refuse(connection, Refused::Network);
        }
        // An older process while the current one is connected or its copy
        // is recent: a stray. Once the current session is gone (no
        // connection, copy past the readiness limit), a lower epoch is
        // accepted: the database's epoch can go back after a restore.
        let current_alive = self.current.is_some() || self.health.ready();
        if current_alive
            && self
                .session
                .is_some_and(|(epoch, _)| hello.owner_epoch < epoch)
        {
            return self.refuse(connection, Refused::OlderSession);
        }
        if let Some(open) = self.connections.get_mut(&connection) {
            open.said_hello = true;
        }
        if self.session != Some(hello.session()) {
            // A new solver process: a new clock base, new feed numbers and
            // possibly new tokens, pairs or terms.
            self.session = Some(hello.session());
            self.baseline = LagBaseline::default();
            *self
                .health
                .solver_build
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = hello.build.clone();
            self.health.sessions.fetch_add(1, Ordering::Relaxed);
            let context = &hello.context;
            self.session_context = Some(Arc::new(QuoteContext::new(
                &context.terms,
                context.tokens.clone(),
                &context.plan,
            )));
            tracing::info!(
                owner_epoch = hello.owner_epoch,
                build = %hello.build,
                "quote feed: new solver session"
            );
        }
        if let Some(previous) = self.current.take() {
            if previous.connection != connection {
                self.health.resyncs[Resync::Replaced as usize].fetch_add(1, Ordering::Relaxed);
                self.close(previous.connection);
            }
        }
        self.current = Some(Current {
            connection,
            building: None,
            synced: false,
        });
        self.health.set_phase(if self.copy.is_some() {
            Phase::Recovering
        } else {
            Phase::Syncing
        });
    }

    pub(crate) fn frame(&mut self, connection: u64, frame: proto::Frame, at: Instant) {
        let said_hello = match self.connections.get(&connection) {
            // Closed already: frames its reader had queued, a Hello too.
            None => return,
            Some(open) => open.said_hello,
        };
        if let Some(Kind::Hello(hello)) = &frame.kind {
            return self.hello(connection, hello);
        }
        if !said_hello {
            return self.refuse(connection, Refused::NoHello);
        }
        // Frames of a connection a newer one replaced.
        if self
            .current
            .as_ref()
            .is_none_or(|current| current.connection != connection)
        {
            return;
        }
        let sent_ms = match &frame.kind {
            Some(Kind::SnapshotBegin(begin)) => Some(begin.sent_ms),
            Some(Kind::Batch(batch)) => Some(batch.sent_ms),
            Some(Kind::Heartbeat(beat)) => Some(beat.sent_ms),
            _ => None,
        };
        let delay = match sent_ms {
            Some(sent) => self.delay(sent, at),
            None => self.health.lag(),
        };
        let arrival = Arrival {
            at,
            at_tokio: tokio::time::Instant::from_std(at),
            delay,
        };
        let current = self.current.as_mut().expect("checked above");
        match &frame.kind {
            Some(Kind::SnapshotBegin(begin)) => match SnapshotBuilder::begin(begin, arrival) {
                Ok(builder) => {
                    current.building = Some((builder, at));
                    current.synced = false;
                }
                Err(_) => self.resync(Resync::BadFrame, true),
            },
            Some(Kind::SnapshotPair(_) | Kind::SnapshotEnd(_)) => {
                let Some((builder, begun)) = current.building.as_mut() else {
                    return self.resync(Resync::BadFrame, true);
                };
                let begun = *begun;
                match builder.add(&frame) {
                    Ok(None) => {}
                    Ok(Some(copy)) => {
                        current.building = None;
                        current.synced = true;
                        // The session's context goes out with its book.
                        if let Some(context) = &self.session_context {
                            self.outputs.context.send_replace(Arc::clone(context));
                        }
                        self.outputs.publish(&copy, Changed::all());
                        self.health.confirmed(&copy, begun);
                        self.health.set_phase(Phase::Synced);
                        tracing::info!(
                            seq = copy.seq(),
                            orders = copy.orders(),
                            "quote feed: synced"
                        );
                        self.copy = Some(copy);
                        #[cfg(test)]
                        {
                            self.copy_session = self.session;
                        }
                    }
                    // A bad snapshot says nothing about the copy from before.
                    Err(CopyError::Mismatch) => self.resync(Resync::Mismatch, true),
                    Err(_) => self.resync(Resync::BadFrame, true),
                }
            }
            Some(Kind::Batch(_) | Kind::Heartbeat(_)) => {
                let (true, Some(copy)) = (current.synced, self.copy.as_mut()) else {
                    return self.resync(Resync::BadFrame, true);
                };
                match copy.apply(&frame, arrival) {
                    Ok(changed) => {
                        self.outputs.publish(copy, changed);
                        self.health.confirmed(copy, at);
                    }
                    // Nothing applied: the copy is still a real state.
                    Err(CopyError::Gap { have, got }) => {
                        tracing::warn!(have, got, "quote feed: gap");
                        self.resync(Resync::Gap, true);
                    }
                    Err(CopyError::Mismatch) => self.resync(Resync::Mismatch, false),
                    Err(_) => self.resync(Resync::BadFrame, false),
                }
            }
            Some(Kind::Hello(_)) | None => self.resync(Resync::BadFrame, true),
        }
    }

    pub(crate) fn closed(&mut self, connection: u64, reason: Option<Resync>) {
        self.connections.remove(&connection);
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.connection == connection)
        {
            self.resync(reason.unwrap_or(Resync::Closed), true);
        }
    }
}

/// Accept the solver's connections on `listener` and keep the copy until
/// `cancel` fires.
pub async fn run_sync(
    listener: TcpListener,
    config: SyncConfig,
    health: Arc<FeedHealth>,
    outputs: SyncOutputs,
    cancel: CancellationToken,
) {
    let (events_tx, mut events) = mpsc::channel(64);
    let mut sync = SyncLoop::new(config, health, outputs);
    let mut next_connection = 0_u64;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        sync.health.alive();
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else {
                    // A full descriptor table or similar: try again shortly.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                next_connection += 1;
                let Some(close) = sync.open(next_connection) else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                tracing::info!(%peer, "quote feed: connection");
                tokio::spawn(read_connection(
                    next_connection,
                    stream,
                    events_tx.clone(),
                    close,
                    sync.config.silence,
                ));
            }
            event = events.recv() => match event {
                Some(Event::Frame { connection, frame, at }) => sync.frame(connection, *frame, at),
                Some(Event::Closed { connection, reason }) => sync.closed(connection, reason),
                None => return,
            },
            _ = tick.tick() => sync.close_silent_strangers(),
            () = cancel.cancelled() => {
                for open in sync.connections.values() {
                    open.close.cancel();
                }
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
