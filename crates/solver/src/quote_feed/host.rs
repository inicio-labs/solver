//! The quote host (`quote-api` binary): the public price API answered from
//! the quote feed instead of the solver's own state.
//!
//! Three listeners: the feed (private, the solver connects to it), the
//! public API (the same handlers and limits as the solver's, on their own
//! thread and runtime) and a metrics page (private). Every handler answers
//! `503 not_ready` unless the copy is checked and fresh. Under systemd, the
//! process pings the watchdog only while the feed loop and the API's runtime
//! both run tasks, so a frozen process is restarted.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context as _, Result};
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::routing::get;
use axum::Router;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::sync::{run_sync, FeedHealth, SyncConfig, SyncOutputs};
use crate::matching::types::SwapBookSnapshot;
use crate::order_link::host::OrderLink;
use crate::price::PriceSnapshot;
use crate::price_api::{self, Freshness, PriceApiConfig, PriceApiState, QuoteContext, QuoteInputs};
use crate::swap_eta::{RememberedPrices, SettlementStats};

/// `quote-api.toml`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// The network this host serves (the solver's `quote_feed.network`).
    pub network: String,
    #[serde(default)]
    pub feed: FeedSettings,
    #[serde(default)]
    pub api: ApiSettings,
    #[serde(default)]
    pub metrics: MetricsSettings,
    #[serde(default)]
    pub orders: OrdersSettings,
    #[serde(default)]
    pub node: NodeSettings,
}

/// `[node]`: the Miden node the order door asks "is this note in a block?".
/// Needed when `[orders]` is on.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct NodeSettings {
    /// The node's RPC URL; empty means none.
    pub endpoint: String,
    pub timeout_ms: u64,
}

impl Default for NodeSettings {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            timeout_ms: 2000,
        }
    }
}

/// `[orders]`: the order link listener (docs/wallet-orders.md). Off by
/// default.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct OrdersSettings {
    pub enabled: bool,
    /// Where the solver's order link connects (keep it private).
    pub listen: String,
    pub max_connections: usize,
}

impl Default for OrdersSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: "0.0.0.0:7072".into(),
            max_connections: 2,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct FeedSettings {
    /// Where the solver connects (keep it private).
    pub listen: String,
    pub silence_ms: u64,
    pub stale_ms: u64,
    pub ready_stale_ms: u64,
    pub max_connections: usize,
}

impl Default for FeedSettings {
    fn default() -> Self {
        let sync = SyncConfig::default();
        Self {
            listen: "0.0.0.0:7070".into(),
            silence_ms: sync.silence.as_millis() as u64,
            stale_ms: sync.stale.as_millis() as u64,
            ready_stale_ms: sync.ready_stale.as_millis() as u64,
            max_connections: sync.max_connections,
        }
    }
}

/// The public API's limits, as `engine.price_query_*` on the solver.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ApiSettings {
    /// The public listener, `address:port`.
    pub listen: String,
    pub max_batch: usize,
    pub timeout_ms: u64,
    pub workers: usize,
    pub max_connections: usize,
    pub header_timeout_ms: u64,
    pub swap_eta_wait_ms: u64,
}

impl Default for ApiSettings {
    fn default() -> Self {
        Self {
            listen: "0.0.0.0:8080".into(),
            max_batch: 50,
            timeout_ms: 3000,
            workers: 2,
            max_connections: 1024,
            header_timeout_ms: 75_000,
            swap_eta_wait_ms: 5000,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MetricsSettings {
    /// `/metrics` and `/livez` for the operator (keep it private).
    pub listen: String,
}

impl Default for MetricsSettings {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:9100".into(),
        }
    }
}

impl HostConfig {
    pub fn load(path: &str) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
        let config: Self = toml::from_str(&text).with_context(|| format!("parse {path}"))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.network.trim().is_empty() {
            return Err(anyhow!(
                "network must be set (the solver's quote_feed.network)"
            ));
        }
        let api = &self.api;
        for (name, value, min, max) in [
            ("api.workers", api.workers as u64, 1, 64),
            ("api.max_connections", api.max_connections as u64, 1, 65_536),
            (
                "api.header_timeout_ms",
                api.header_timeout_ms,
                1_000,
                600_000,
            ),
            ("api.max_batch", api.max_batch as u64, 1, 400),
            (
                "feed.max_connections",
                self.feed.max_connections as u64,
                1,
                16,
            ),
            // Above two of the solver's one-second heartbeats.
            ("feed.silence_ms", self.feed.silence_ms, 2_001, 600_000),
            // Above the solver's one-second heartbeat, with room for lag.
            ("feed.stale_ms", self.feed.stale_ms, 1_500, 600_000),
            // Each node call of the order door; two of them and the solver's
            // five seconds fit the request's nine.
            ("node.timeout_ms", self.node.timeout_ms, 100, 2_000),
            (
                "orders.max_connections",
                self.orders.max_connections as u64,
                1,
                16,
            ),
            // At least `feed.stale_ms`: checked below.
            (
                "feed.ready_stale_ms",
                self.feed.ready_stale_ms,
                0,
                3_600_000,
            ),
        ] {
            if !(min..=max).contains(&value) {
                return Err(anyhow!(
                    "{name} must be between {min} and {max}, got {value}"
                ));
            }
        }
        if self.orders.enabled && self.node.endpoint.trim().is_empty() {
            return Err(anyhow!("orders.enabled needs node.endpoint"));
        }
        if self.feed.ready_stale_ms < self.feed.stale_ms {
            return Err(anyhow!(
                "feed.ready_stale_ms must be at least feed.stale_ms"
            ));
        }
        for (name, listen) in [
            ("feed.listen", &self.feed.listen),
            ("api.listen", &self.api.listen),
            ("metrics.listen", &self.metrics.listen),
            ("orders.listen", &self.orders.listen),
        ] {
            listen
                .parse::<SocketAddr>()
                .map_err(|error| anyhow!("{name} must be address:port, got {listen:?}: {error}"))?;
        }
        Ok(())
    }

    pub fn sync(&self) -> SyncConfig {
        SyncConfig {
            network: self.network.clone(),
            silence: Duration::from_millis(self.feed.silence_ms),
            stale: Duration::from_millis(self.feed.stale_ms),
            ready_stale: Duration::from_millis(self.feed.ready_stale_ms),
            max_connections: self.feed.max_connections,
        }
    }

    /// The price API's limits; the answer terms come from each session's
    /// `Hello`.
    pub fn api(&self) -> Result<PriceApiConfig> {
        let api = &self.api;
        Ok(PriceApiConfig {
            listen: api.listen.parse().context("api.listen")?,
            max_batch: api.max_batch,
            timeout_ms: api.timeout_ms,
            workers: api.workers,
            max_connections: api.max_connections,
            header_timeout_ms: api.header_timeout_ms,
            swap_eta_wait_ms: api.swap_eta_wait_ms,
        })
    }
}

/// The receiving channels, their senders for the sync loop, and the state
/// the handlers read.
pub struct HostParts {
    pub outputs: SyncOutputs,
    pub state: PriceApiState,
    pub health: Arc<FeedHealth>,
    /// The order link; served only when `[orders]` is on.
    pub orders: crate::order_link::host::OrderLink,
}

/// Wire the sync loop's outputs to a price API state answering from them.
pub fn host_parts(config: &HostConfig) -> Result<HostParts> {
    process_start_time();
    let health = Arc::new(FeedHealth::new(&config.sync()));
    let (prices, prices_rx) = watch::channel(Arc::new(PriceSnapshot::default()));
    let (book, book_rx) = watch::channel(Arc::new(SwapBookSnapshot::default()));
    let (remembered, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let (stats, stats_rx) = watch::channel(Arc::new(SettlementStats::default()));
    let (context, context_rx) = watch::channel(Arc::new(QuoteContext::empty()));
    let state = PriceApiState::with_context(
        &config.api()?,
        QuoteInputs {
            prices: prices_rx,
            book: book_rx,
            remembered: remembered_rx,
            stats: stats_rx,
        },
        context_rx,
        Freshness::Feed(Arc::clone(&health)),
    );
    Ok(HostParts {
        outputs: SyncOutputs {
            prices,
            book,
            remembered,
            stats,
            context,
        },
        state,
        health,
        orders: crate::order_link::host::OrderLink::default(),
    })
}

/// When this process started, in seconds since the Unix epoch (taken on the
/// first call: `host_parts` makes it at startup).
fn process_start_time() -> f64 {
    static START: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *START.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |since| since.as_secs_f64())
    })
}

/// Append the quote host's metrics page.
pub fn render_metrics(health: &FeedHealth, orders: &OrderLink, body: &mut String) {
    health.render(body);
    let (open, refused, cap) = price_api::connection_counts();
    use std::fmt::Write;
    let _ = writeln!(
        body,
        "quote_api_open_connections {open}\n\
         quote_api_refused_connections_total {refused}\n\
         quote_api_max_connections {cap}\n\
         quote_api_not_ready_total {}\n\
         quote_process_start_time_seconds {:.3}",
        price_api::not_ready_count(),
        process_start_time()
    );
    if let Some(linked) = orders.linked_now() {
        let _ = writeln!(body, "quote_order_link_linked {}", u8::from(linked));
    }
    price_api::request_metrics::render("quote_api", body);
    if let Some(resident) = resident_bytes() {
        let _ = writeln!(body, "quote_process_resident_bytes {resident}");
    }
    let _ = writeln!(
        body,
        "quote_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
}

/// The process's resident memory (`VmRSS`, Linux only).
fn resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

async fn metrics(
    State((health, orders)): State<(Arc<FeedHealth>, OrderLink)>,
) -> impl axum::response::IntoResponse {
    let mut body = String::new();
    render_metrics(&health, &orders, &mut body);
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], body)
}

/// The private metrics page: `/metrics`, and `/livez` for a supervisor.
fn metrics_app(health: Arc<FeedHealth>, orders: OrderLink) -> Router {
    Router::new()
        .route("/metrics", get(metrics))
        .route("/livez", get(|| async { "ok" }))
        .with_state((health, orders))
}

/// Run the quote host until `cancel` fires or a part of it stops.
pub async fn run_host(config: HostConfig, cancel: CancellationToken) -> Result<()> {
    let parts = host_parts(&config)?;
    let feed: SocketAddr = config.feed.listen.parse().context("feed.listen")?;
    let metrics_addr: SocketAddr = config.metrics.listen.parse().context("metrics.listen")?;
    let feed_listener = TcpListener::bind(feed)
        .await
        .with_context(|| format!("bind the feed on {feed}"))?;
    let metrics_listener = TcpListener::bind(metrics_addr)
        .await
        .with_context(|| format!("bind metrics on {metrics_addr}"))?;
    let api_cfg = config.api()?;
    if config.orders.enabled {
        parts.orders.mark_serving();
    }
    let orders = if config.orders.enabled {
        let endpoint = miden_client::rpc::Endpoint::try_from(config.node.endpoint.as_str())
            .map_err(|error| anyhow!("node.endpoint: {error}"))?;
        let node: Arc<dyn miden_client::rpc::NodeRpcClient> = Arc::new(
            miden_client::rpc::GrpcClient::new(&endpoint, config.node.timeout_ms),
        );
        crate::order_link::route::orders_router(crate::order_link::route::OrdersDoor::new(
            parts.orders.clone(),
            node,
            Duration::from_millis(config.node.timeout_ms),
            parts.outputs.context.subscribe(),
        ))
    } else {
        axum::Router::new()
    };
    let (api_thread, api_ready) =
        price_api::spawn_api_thread(api_cfg.clone(), parts.state.clone(), orders, cancel.clone())?;
    api_ready
        .await
        .map_err(|_| anyhow!("the API thread stopped before it was ready"))??;
    tracing::info!(%feed, metrics = %metrics_addr, "quote host listening");

    let metrics_server = tokio::spawn({
        let app = metrics_app(Arc::clone(&parts.health), parts.orders.clone());
        let cancel = cancel.clone();
        async move {
            axum::serve(metrics_listener, app)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await
        }
    });
    if config.orders.enabled {
        let addr: SocketAddr = config.orders.listen.parse().context("orders.listen")?;
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("bind the order link on {addr}"))?;
        tracing::info!(orders = %addr, "order link listening");
        let link = parts.orders.clone();
        let (network, max) = (config.network.clone(), config.orders.max_connections);
        let cancel = cancel.clone();
        tokio::spawn(async move { link.serve(listener, network, max, cancel).await });
    }
    let watchdog = tokio::spawn(watchdog::run(Arc::clone(&parts.health), cancel.clone()));
    let sync = tokio::spawn(run_sync(
        feed_listener,
        config.sync(),
        Arc::clone(&parts.health),
        parts.outputs,
        cancel.clone(),
    ));

    // A shutdown stops the servers too: only a stop on their own is an error
    // (the process exits non-zero and its supervisor restarts it).
    let mut api_thread = tokio::task::spawn_blocking(move || api_thread.join());
    let mut api_done = false;
    let stopped = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        result = metrics_server => Some(format!("the metrics server stopped: {result:?}")),
        result = sync => Some(format!("the feed loop stopped: {result:?}")),
        result = &mut api_thread => {
            api_done = true;
            Some(format!("the public API stopped: {result:?}"))
        }
    };
    if let Some(stopped) = &stopped {
        tracing::error!("{stopped}");
    }
    watchdog::notify("STOPPING=1");
    cancel.cancel();
    watchdog.abort();
    if !api_done {
        api_thread
            .await
            .map_err(|_| anyhow!("join the API thread"))?
            .map_err(|_| anyhow!("the API thread panicked"))?;
    }
    match stopped {
        Some(stopped) => Err(anyhow!(stopped)),
        None => Ok(()),
    }
}

/// systemd's watchdog (`WatchdogSec`): pinged only while the feed loop runs
/// and the API runtime's workers run tasks. Without `NOTIFY_SOCKET` it does
/// nothing.
mod watchdog {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use crate::quote_feed::sync::FeedHealth;

    #[cfg(unix)]
    pub(super) fn notify(message: &str) -> bool {
        let Some(path) = std::env::var_os("NOTIFY_SOCKET") else {
            return false;
        };
        let Ok(socket) = std::os::unix::net::UnixDatagram::unbound() else {
            return false;
        };
        // An abstract socket name starts with '@'.
        let path = path.to_string_lossy().into_owned();
        let sent = if let Some(name) = path.strip_prefix('@') {
            #[cfg(target_os = "linux")]
            {
                use std::os::linux::net::SocketAddrExt;
                std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes())
                    .and_then(|address| socket.send_to_addr(message.as_bytes(), &address))
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = name;
                return false;
            }
        } else {
            socket.send_to(message.as_bytes(), &path)
        };
        sent.is_ok()
    }

    #[cfg(not(unix))]
    pub(super) fn notify(_: &str) -> bool {
        false
    }

    /// A quarter of the watchdog interval systemd asked for, if it asked: a
    /// missed ping or two never reaches the deadline.
    fn interval() -> Option<Duration> {
        let usec: u64 = std::env::var("WATCHDOG_USEC").ok()?.parse().ok()?;
        Some(Duration::from_micros(usec) / 4)
    }

    pub(super) async fn run(health: Arc<FeedHealth>, cancel: CancellationToken) {
        notify("READY=1");
        let Some(every) = interval() else {
            return;
        };
        let mut tick = tokio::time::interval(every);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                () = cancel.cancelled() => return,
            }
            // The feed loop and the API's workers both run. Not checked
            // through the public port: a full connection cap there is load,
            // not a freeze.
            if health.alive_within(Duration::from_secs(5))
                && crate::price_api::runtime_alive_within(Duration::from_secs(5))
            {
                notify("WATCHDOG=1");
            }
        }
    }
}

#[cfg(test)]
mod tests;
