//! Observability HTTP server: liveness, readiness, and local solver metrics.
//!
//! All endpoints are unauthenticated by design — supervisors and monitoring
//! scrapers shouldn't need a bearer token. The server binds on `127.0.0.1`
//! only and runs on a separate port (`obs_port`) from the admin server so
//! operators can firewall them independently.
//!
//! ## Semantics
//!
//! * `GET /health` — always returns `200 OK` with body `"ok"`. Tells a
//!   supervisor (systemd, k8s liveness) that the process is alive and able
//!   to serve HTTP. If this fails the supervisor should restart the process.
//!
//! * `GET /readyz` — returns `200 OK` only when all of:
//!     1. A PostgreSQL read answers and the writer session still holds its
//!        ownership lock (the schema is verified once, at startup).
//!     2. The time since the last successful `sync_state` is below the
//!        configured freshness threshold.
//!     3. The time since the spend watch's last finished round is below the
//!        same threshold.
//!   Otherwise returns `503 Service Unavailable` with a short text body
//!   indicating which check failed. Used by load balancers / k8s readiness
//!   probes to stop routing traffic during transient degradation WITHOUT
//!   restarting the process.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use tokio::sync::{mpsc, watch};

use crate::db::postgres_pool::{LatencySnapshot, LATENCY_BUCKET_US};
use crate::db::DbPool;
use crate::gateway::WatcherGauges;
use crate::price::{FeedMetrics, PriceSnapshot};
use crate::types::{now_unix, BookUpdate, ExecutionBatch};

/// Shared observability state.
///
/// `last_sync_unix_seconds` is initialised to the wall-clock time at start
/// (a grace period) and updated by the ingest task after each successful
/// `sync_state`. `/readyz` uses it to gate readiness.
#[derive(Clone)]
pub struct ObsState {
    pub db_pool: DbPool,
    pub last_sync_unix_seconds: Arc<AtomicU64>,
    /// When the spend watch last finished a round in which every check
    /// worked; starts at "now" like
    /// `last_sync_unix_seconds`.
    pub spend_watch_unix_seconds: Arc<AtomicU64>,
    pub readiness_freshness_secs: u64,
    /// Read only for their remaining capacity in `/metrics`.
    book_tx: mpsc::Sender<BookUpdate>,
    exec_tx: mpsc::Sender<ExecutionBatch>,
    /// Latest Binance quotes, for per-symbol age in `/metrics`.
    prices: watch::Receiver<Arc<PriceSnapshot>>,
    feed_metrics: Arc<FeedMetrics>,
}

impl ObsState {
    pub fn new(
        db_pool: DbPool,
        readiness_freshness_secs: u64,
        book_tx: mpsc::Sender<BookUpdate>,
        exec_tx: mpsc::Sender<ExecutionBatch>,
        prices: watch::Receiver<Arc<PriceSnapshot>>,
        feed_metrics: Arc<FeedMetrics>,
    ) -> Self {
        Self {
            db_pool,
            last_sync_unix_seconds: Arc::new(AtomicU64::new(now_unix())),
            spend_watch_unix_seconds: Arc::new(AtomicU64::new(now_unix())),
            readiness_freshness_secs,
            book_tx,
            exec_tx,
            prices,
            feed_metrics,
        }
    }

    /// Build the observability router (`/health`, `/readyz`, `/metrics`).
    pub fn router(self) -> Router {
        Router::new()
            .route("/health", get(health))
            .route("/readyz", get(readyz))
            .route("/metrics", get(metrics))
            .with_state(self)
    }

    /// Handle for the ingest task to record successful syncs. Cheap clone —
    /// just bumps the Arc<AtomicU64> rather than passing the whole state.
    pub fn last_sync_handle(&self) -> Arc<AtomicU64> {
        self.last_sync_unix_seconds.clone()
    }

    /// Handle for the spend watch to record finished rounds.
    pub fn spend_watch_handle(&self) -> Arc<AtomicU64> {
        self.spend_watch_unix_seconds.clone()
    }
}

async fn health() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok")
}

fn append_latency(body: &mut String, metric: &str, latency: &LatencySnapshot) {
    let bounds = LATENCY_BUCKET_US
        .iter()
        .map(|us| (*us as f64 / 1_000_000.0).to_string())
        .chain(["+Inf".to_string()]);
    for (bound, count) in bounds.zip(latency.buckets) {
        let _ = writeln!(body, "{metric}_bucket{{le=\"{bound}\"}} {count}");
    }
    let _ = writeln!(body, "{metric}_sum {}", latency.sum_us as f64 / 1_000_000.0);
    let _ = writeln!(body, "{metric}_count {}", latency.buckets[8]);
}

/// Price feed health and per-symbol quote state (rendered by the feed), and
/// pairs the matcher skipped for want of a usable price, and how pairs with
/// a band (ADR 0007) were priced.
fn append_price_metrics(body: &mut String, feed: &FeedMetrics, snapshot: &PriceSnapshot) {
    feed.render(snapshot, body);
    for (reason, count) in crate::matcher::price_skips() {
        let _ = writeln!(
            body,
            "solver_matcher_price_skips_total{{reason=\"{reason}\"}} {count}"
        );
    }
    let _ = writeln!(
        body,
        "solver_matcher_bounded_off_mid_total {}",
        crate::matcher::bounded_off_mid()
    );
    for (reason, count) in crate::matcher::bounded_fallbacks() {
        let _ = writeln!(
            body,
            "solver_matcher_bounded_fallback_total{{reason=\"{reason}\"}} {count}"
        );
    }
}

/// How often the node refuses or drops our settlements, and how many inputs
/// failed settlements release. `unconfirmed_maker_input` marks a settlement
/// that spent a maker order whose note was not seen yet (ADR 0008).
fn append_settlement_metrics(body: &mut String) {
    for (code, attempt, count) in crate::executor::metrics::refusals() {
        let _ = writeln!(
            body,
            "solver_executor_settlement_refusals_total{{code=\"{code}\",attempt=\"{attempt}\"}} {count}"
        );
    }
    for (kind, count) in crate::executor::metrics::conflicts() {
        let _ = writeln!(
            body,
            "solver_executor_settlement_conflicts_total{{kind=\"{kind}\"}} {count}"
        );
    }
    for (unconfirmed, count) in crate::executor::metrics::dropped() {
        let _ = writeln!(
            body,
            "solver_executor_settlements_dropped_total{{unconfirmed_maker_input=\"{unconfirmed}\"}} {count}"
        );
    }
    for (reason, count) in crate::executor::metrics::bounced() {
        let _ = writeln!(
            body,
            "solver_executor_inputs_bounced_total{{reason=\"{reason}\"}} {count}"
        );
    }
    let _ = writeln!(
        body,
        "solver_executor_reservation_stopped_input_total {}",
        crate::executor::metrics::reservation_stopped_inputs()
    );
    let (retired, unmatched, dropped) = crate::executor::metrics::external_spends();
    let _ = writeln!(body, "solver_executor_external_spends_total {retired}");
    let _ = writeln!(body, "solver_executor_unmatched_spends {unmatched}");
    let _ = writeln!(
        body,
        "solver_executor_unmatched_spends_dropped_total {dropped}"
    );
}

/// Numbers the ops agent's checks read: ticks (a stalled matcher stops them),
/// the last chain sync, settlements confirmed, given back or failed before
/// submission, how long the oldest matched order and the executor's oldest
/// unfinished work have waited, the fee runway, and which build is running.
/// Read from memory; no database.
fn append_health_metrics(body: &mut String, last_sync_unix_seconds: u64) {
    use crate::executor::metrics as exec;
    let now_ms = crate::types::now_millis();
    // The histogram's buckets first, then the count: a confirmation between
    // the two reads raises the count, never a bucket above it.
    let (buckets, sum_seconds) = exec::settlement_times();
    let confirmed = exec::settlements_confirmed();
    let _ = writeln!(
        body,
        "solver_matcher_ticks_total {}\n\
         solver_chain_last_sync_timestamp_seconds {last_sync_unix_seconds}\n\
         solver_settlements_confirmed_total {confirmed}",
        crate::matcher::ticks(),
    );
    for (bound, count) in buckets {
        let _ = writeln!(
            body,
            "solver_settlement_duration_seconds_bucket{{le=\"{bound}\"}} {count}"
        );
    }
    let _ = writeln!(
        body,
        "solver_settlement_duration_seconds_bucket{{le=\"+Inf\"}} {confirmed}\n\
         solver_settlement_duration_seconds_sum {sum_seconds}\n\
         solver_settlement_duration_seconds_count {confirmed}"
    );
    // Buckets first, the count last: `tick_times` reads them in that order.
    let (tick_buckets, tick_sum, ticks_timed) = crate::matcher::tick_times();
    for (bound, count) in tick_buckets {
        let _ = writeln!(
            body,
            "solver_matcher_tick_duration_seconds_bucket{{le=\"{bound}\"}} {count}"
        );
    }
    let _ = writeln!(
        body,
        "solver_matcher_tick_duration_seconds_bucket{{le=\"+Inf\"}} {ticks_timed}\n\
         solver_matcher_tick_duration_seconds_sum {tick_sum}\n\
         solver_matcher_tick_duration_seconds_count {ticks_timed}"
    );
    let (open, refused, cap) = crate::price_api::connection_counts();
    let _ = writeln!(
        body,
        "solver_price_api_open_connections {open}\n\
         solver_price_api_refused_connections_total {refused}\n\
         solver_price_api_max_connections {cap}\n\
         solver_price_mirror_backlog {}\n\
         solver_price_mirror_digest_mismatches_total {}",
        crate::book_feed::backlog(),
        crate::book_feed::digest_mismatches()
    );
    for (cause, count) in exec::settlements_released() {
        let _ = writeln!(
            body,
            "solver_settlements_released_total{{cause=\"{cause}\"}} {count}"
        );
    }
    for (step, cause, count) in exec::failed_before_submit() {
        let _ = writeln!(
            body,
            "solver_executor_failed_before_submit_total{{step=\"{step}\",cause=\"{cause}\"}} {count}"
        );
    }
    let _ = writeln!(
        body,
        "solver_matcher_oldest_matched_order_age_seconds {}\n\
         solver_executor_oldest_unfinished_age_seconds {}",
        crate::matcher::oldest_matched_order_age_secs(now_ms),
        exec::oldest_unfinished_age_secs(now_ms),
    );
    if let Some((balance, base_fee, checked_at)) = exec::fee() {
        let _ = writeln!(
            body,
            "solver_fee_balance_base_units {balance}\n\
             solver_fee_base_fee_base_units {base_fee}\n\
             solver_fee_checked_timestamp_seconds {checked_at}"
        );
    }
    crate::quote_feed::source::metrics::render(body);
    crate::price_api::request_metrics::render("solver_price_api", body);
    let _ = writeln!(
        body,
        "solver_build_info{{version=\"{}\",commit=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION"),
        build_commit(),
    );
}

/// The commit this binary was built from (`SOLVER_GIT_COMMIT`), or `unknown`.
fn build_commit() -> String {
    option_env!("SOLVER_GIT_COMMIT")
        .unwrap_or("unknown")
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(40)
        .collect()
}

/// The version and commit, as the quote feed's `Hello` reports them.
pub(crate) fn build_id() -> String {
    format!("{} {}", env!("CARGO_PKG_VERSION"), build_commit())
}

/// Each maker's orders the matcher can choose, and matchable orders on pairs
/// this solver does not clear, as the matcher last counted them (at most a
/// second ago).
fn append_book_metrics(body: &mut String) {
    for (maker_id, live) in crate::matcher::maker_live_orders() {
        let _ = writeln!(
            body,
            "solver_maker_live_orders{{maker_id=\"{maker_id}\"}} {live}"
        );
    }
    let _ = writeln!(
        body,
        "solver_matcher_orders_on_unconfigured_pairs {}",
        crate::matcher::orders_on_unconfigured_pairs()
    );
}

/// Lines of a metrics page that Prometheus' text format would refuse, and
/// repeated series. Empty when the page parses: one bad line fails a whole scrape.
#[cfg(test)]
pub(crate) fn exposition_errors(body: &str) -> Vec<String> {
    let mut errors = Vec::new();
    let mut seen = std::collections::HashSet::new();
    // The text format wants each metric's lines in one group; a histogram's
    // `_bucket`, `_sum` and `_count` lines are one metric.
    let mut finished = std::collections::HashSet::new();
    let mut current: Option<String> = None;
    for (number, line) in body.lines().enumerate() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match parse_sample(line) {
            Ok(series) => {
                let name = series.split('{').next().unwrap_or_default();
                let family = ["_bucket", "_sum", "_count"]
                    .iter()
                    .find_map(|suffix| name.strip_suffix(suffix))
                    .unwrap_or(name)
                    .to_string();
                if current.as_deref() != Some(family.as_str()) {
                    if finished.contains(&family) {
                        errors.push(format!("line {}: metric {family} is split", number + 1));
                    }
                    if let Some(previous) = current.replace(family) {
                        finished.insert(previous);
                    }
                }
                if !seen.insert(series.clone()) {
                    errors.push(format!("line {}: repeated series {series}", number + 1));
                }
            }
            Err(why) => errors.push(format!("line {}: {why}: {line}", number + 1)),
        }
    }
    errors
}

/// `name{labels} value [timestamp]` -> the series (name and labels).
#[cfg(test)]
fn parse_sample(line: &str) -> Result<String, &'static str> {
    let name_end = line
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ':'))
        .unwrap_or(line.len());
    let name = &line[..name_end];
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        return Err("bad metric name");
    }
    let mut rest = &line[name_end..];
    let mut series = name.to_string();
    if let Some(labels) = rest.strip_prefix('{') {
        let mut chars = labels.char_indices();
        let closed;
        loop {
            let Some((start, c)) = chars.next() else {
                return Err("labels not closed");
            };
            if c == '}' {
                closed = start;
                break;
            }
            if c == ',' {
                continue;
            }
            if !(c.is_ascii_alphabetic() || c == '_') {
                return Err("bad label name");
            }
            loop {
                match chars.next() {
                    Some((_, c)) if c.is_ascii_alphanumeric() || c == '_' => {}
                    Some((_, '=')) => break,
                    _ => return Err("bad label name"),
                }
            }
            if !matches!(chars.next(), Some((_, '"'))) {
                return Err("label value not quoted");
            }
            loop {
                match chars.next() {
                    Some((_, '\\')) => {
                        if !matches!(chars.next(), Some((_, '\\' | '"' | 'n'))) {
                            return Err("bad escape in label value");
                        }
                    }
                    Some((_, '"')) => break,
                    Some((_, '\n')) | None => return Err("label value not closed"),
                    Some(_) => {}
                }
            }
        }
        let end = closed + 1;
        series.push('{');
        series.push_str(&labels[..end]);
        rest = &labels[end..];
    }
    let mut fields = rest
        .strip_prefix(' ')
        .ok_or("no space before the value")?
        .split(' ');
    let value = fields.next().unwrap_or("");
    if !matches!(value, "NaN" | "+Inf" | "-Inf") && value.parse::<f64>().is_err() {
        return Err("bad value");
    }
    if let Some(timestamp) = fields.next() {
        if timestamp.parse::<i64>().is_err() || fields.next().is_some() {
            return Err("bad timestamp");
        }
    }
    Ok(series)
}

/// What the maker-note watcher last saw. It publishes these after each
/// successful round, so a scrape reads no database. Absent when the maker
/// gateway is disabled.
fn append_maker_metrics(body: &mut String, watcher: Option<WatcherGauges>) {
    if let Some(gauges) = watcher {
        let _ = writeln!(
            body,
            "solver_maker_watcher_synced_block {}\n\
             solver_maker_watcher_block_read_age_seconds {}\n\
             solver_maker_pending_lineages {}\n\
             solver_maker_oldest_pending_lineage_age_seconds {}\n\
             solver_maker_unconfirmed_orders {}\n\
             solver_maker_oldest_unconfirmed_order_age_seconds {}\n\
             solver_maker_waiting_orders {}\n\
             solver_maker_watcher_unobserved_notes {}",
            gauges.synced_block,
            gauges.read_age_secs,
            gauges.pending_lineages,
            gauges.oldest_pending_age_secs,
            gauges.unconfirmed,
            gauges.oldest_unconfirmed_age_secs,
            gauges.waiting,
            gauges.unobserved
        );
    }
}

async fn metrics(
    State(state): State<ObsState>,
) -> ([(axum::http::HeaderName, &'static str); 1], String) {
    let pool = state.db_pool.telemetry_snapshot();
    let book_capacity = state.book_tx.capacity();
    let exec_capacity = state.exec_tx.capacity();
    let mut body = format!(
        "solver_db_read_total {}\n\
         solver_db_read_errors_total {}\n\
         solver_db_write_total {}\n\
         solver_db_write_errors_total {}\n\
         solver_db_lock_timeouts_total {}\n\
         solver_db_statement_timeouts_total {}\n\
         solver_db_deadlocks_total {}\n\
         solver_db_writer_reconnects_total {}\n\
         solver_db_read_connections {}\n\
         solver_db_read_idle_connections {}\n\
         solver_db_writer_busy {}\n\
         solver_db_fatal_shutdown_requested {}\n\
         solver_matcher_book_channel_remaining {}\n\
         solver_matcher_executor_channel_remaining {}\n\
         solver_matcher_executor_full_skipped_ticks_total {}\n\
         solver_matcher_ordered_update_backlog {}\n",
        pool.read_total,
        pool.read_errors,
        pool.write_total,
        pool.write_errors,
        pool.lock_timeouts,
        pool.statement_timeouts,
        pool.deadlocks,
        pool.writer_reconnects,
        pool.read_connections,
        pool.read_idle_connections,
        u8::from(pool.writer_busy),
        u8::from(pool.fatal_shutdown_requested),
        book_capacity,
        exec_capacity,
        crate::matcher::skipped_executor_full_ticks(),
        crate::matcher::ordered_update_backlog(),
    );
    for (metric, latency) in [
        ("solver_db_read_pool_wait_seconds", &pool.read_wait),
        ("solver_db_read_duration_seconds", &pool.read_duration),
        ("solver_db_writer_wait_seconds", &pool.writer_wait),
        ("solver_db_write_duration_seconds", &pool.write_duration),
    ] {
        append_latency(&mut body, metric, latency);
    }
    let snapshot = state.prices.borrow().clone();
    append_price_metrics(&mut body, &state.feed_metrics, &snapshot);
    append_settlement_metrics(&mut body);
    append_health_metrics(
        &mut body,
        state.last_sync_unix_seconds.load(Ordering::Relaxed),
    );
    crate::spend_watch::render(
        &mut body,
        state.spend_watch_unix_seconds.load(Ordering::Relaxed),
    );
    append_maker_metrics(&mut body, crate::gateway::watcher_gauges());
    append_book_metrics(&mut body);
    crate::gateway::metrics::render(&mut body);
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], body)
}

async fn readyz(State(state): State<ObsState>) -> (StatusCode, String) {
    // 1. A read answers and the writer session still holds its lock.
    if let Err(e) = state.db_pool.readiness_check().await {
        tracing::warn!(error = %e, "readyz: DB unreachable");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("db unreachable: {e}"),
        );
    }

    // 2. Last sync recent enough?
    let last = state.last_sync_unix_seconds.load(Ordering::Relaxed);
    let age = now_unix().saturating_sub(last);
    if age > state.readiness_freshness_secs {
        tracing::warn!(
            age_secs = age,
            threshold_secs = state.readiness_freshness_secs,
            "readyz: sync stale"
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "sync stale: {}s since last successful sync (threshold {}s)",
                age, state.readiness_freshness_secs
            ),
        );
    }

    // 3. Spend watch rounds recent enough? A watcher that cannot reach the
    //    node or write its spends leaves spent orders in the book.
    let last = state.spend_watch_unix_seconds.load(Ordering::Relaxed);
    let age = now_unix().saturating_sub(last);
    if age > state.readiness_freshness_secs {
        tracing::warn!(
            age_secs = age,
            threshold_secs = state.readiness_freshness_secs,
            "readyz: spend watch stale"
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "spend watch stale: {}s since its last round (threshold {}s)",
                age, state.readiness_freshness_secs
            ),
        );
    }

    (StatusCode::OK, "ready".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::postgres_test::TestDb;
    use crate::price::test_support::{eth, usdt};
    use axum_test::TestServer;
    use std::time::{Duration, Instant};

    /// A valid quote older than the TTL is `valid` but not `fresh`: alerts on
    /// `fresh` see a stalled feed.
    #[test]
    fn price_metrics_report_feed_health_and_quote_freshness() {
        let feed = FeedMetrics::new(["wss://a.test".into(), "wss://a.test".into()]);
        feed.connected[1].store(true, Ordering::Relaxed);
        feed.connections[1].store(3, Ordering::Relaxed);
        feed.frames[0].store(7, Ordering::Relaxed);
        feed.conflicting_updates.store(4, Ordering::Relaxed);
        feed.last_publish_delay_us.store(1_500, Ordering::Relaxed);
        let received = Instant::now().checked_sub(Duration::from_secs(5)).unwrap();
        let snapshot = PriceSnapshot::for_tests(
            &[(eth(), usdt(), "2000", received)],
            &[],
            Duration::from_secs(1),
        );
        let symbol = snapshot.quotes().next().unwrap().0.to_string();
        let mut body = String::new();
        append_price_metrics(&mut body, &feed, &snapshot);
        for line in [
            // Two readers on one endpoint stay apart by position.
            "solver_price_feed_connected{reader=\"0\",endpoint=\"wss://a.test\"} 0".to_string(),
            "solver_price_feed_connected{reader=\"1\",endpoint=\"wss://a.test\"} 1".to_string(),
            "solver_price_feed_connections_total{reader=\"1\",endpoint=\"wss://a.test\"} 3"
                .to_string(),
            "solver_price_feed_frames_total{reader=\"0\",endpoint=\"wss://a.test\"} 7".to_string(),
            "solver_price_feed_conflicting_updates_total 4".to_string(),
            "solver_price_feed_publish_delay_seconds 0.0015".to_string(),
            format!("solver_price_quote_valid{{symbol=\"{symbol}\"}} 1"),
            format!("solver_price_quote_fresh{{symbol=\"{symbol}\"}} 0"),
            "solver_matcher_price_skips_total{reason=\"stale\"} ".to_string(),
            "solver_matcher_bounded_off_mid_total ".to_string(),
            "solver_matcher_bounded_fallback_total{reason=\"walk_found_nothing\"} ".to_string(),
            "solver_matcher_bounded_fallback_total{reason=\"nothing_at_price\"} ".to_string(),
            "solver_matcher_bounded_fallback_total{reason=\"walk_error\"} ".to_string(),
        ] {
            assert!(body.contains(&line), "missing {line:?} in:\n{body}");
        }
        let prefix = format!("solver_price_quote_age_seconds{{symbol=\"{symbol}\"}} ");
        let age = body
            .lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .unwrap();
        assert!(age.parse::<f64>().unwrap() >= 5.0);
        let mid = format!("solver_price_quote_mid{{symbol=\"{symbol}\"}} ");
        let mid = body
            .lines()
            .find_map(|line| line.strip_prefix(mid.as_str()))
            .unwrap();
        assert!(mid.parse::<f64>().unwrap() > 0.0);
        assert_eq!(exposition_errors(&body), Vec::<String>::new());
    }

    /// Every label is rendered, at zero too, so alerts can rely on the series.
    #[test]
    fn settlement_metrics_render_every_label() {
        let mut body = String::new();
        append_settlement_metrics(&mut body);
        for code in [
            "expired",
            "state_conflict",
            "capacity",
            "fee",
            "auth_failed",
            "other_code",
            "no_details",
            "local",
        ] {
            for attempt in ["first", "resubmission"] {
                let line = format!(
                    "solver_executor_settlement_refusals_total{{code=\"{code}\",attempt=\"{attempt}\"}} "
                );
                assert!(body.contains(&line), "{line} missing from {body}");
            }
        }
        assert!(body.contains(
            "solver_executor_settlements_dropped_total{unconfirmed_maker_input=\"false\"} "
        ));
        for reason in ["refused", "dropped", "expired"] {
            let line = format!("solver_executor_inputs_bounced_total{{reason=\"{reason}\"}} ");
            assert!(body.contains(&line), "{line} missing from {body}");
        }
    }

    /// The rendered numbers are the counters' values. The counters are
    /// process-wide, so compare against the value before recording.
    #[test]
    fn settlement_metrics_render_the_counted_values() {
        use crate::executor::metrics::{
            record_refusal, record_release, RefusalAttempt, RefusalCode, ReleaseCause,
        };
        fn value(body: &str, prefix: &str) -> u64 {
            body.lines()
                .find_map(|line| line.strip_prefix(prefix)?.trim().parse().ok())
                .unwrap()
        }
        let refused =
            "solver_executor_settlement_refusals_total{code=\"capacity\",attempt=\"resubmission\"}";
        // The executor's PostgreSQL test counts drops; this one uses causes
        // nothing else records, so the two cannot race.
        let bounced = "solver_executor_inputs_bounced_total{reason=\"expired\"}";
        let mut before = String::new();
        append_settlement_metrics(&mut before);
        record_refusal(RefusalCode::Capacity, RefusalAttempt::Resubmission);
        record_release(ReleaseCause::Expired, 3, false);
        let mut after = String::new();
        append_settlement_metrics(&mut after);
        assert_eq!(value(&after, refused), value(&before, refused) + 1);
        assert_eq!(value(&after, bounced), value(&before, bounced) + 3);
    }

    /// The tick histogram and the price API's connection numbers render as
    /// valid series: cumulative buckets, `+Inf` equal to the count.
    #[test]
    fn health_metrics_include_tick_times_and_price_api_connections() {
        let mut body = String::new();
        append_health_metrics(&mut body, 0);
        assert_eq!(exposition_errors(&body), Vec::<String>::new());
        let value = |prefix: &str| -> f64 {
            body.lines()
                .find_map(|line| line.strip_prefix(prefix)?.trim().parse().ok())
                .unwrap_or_else(|| panic!("missing {prefix:?} in:\n{body}"))
        };
        let buckets: Vec<f64> = body
            .lines()
            .filter(|line| line.starts_with("solver_matcher_tick_duration_seconds_bucket"))
            .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
            .collect();
        assert_eq!(buckets.len(), 13, "twelve bounds and +Inf");
        assert!(buckets.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(
            value("solver_matcher_tick_duration_seconds_bucket{le=\"+Inf\"}"),
            value("solver_matcher_tick_duration_seconds_count")
        );
        assert!(body.contains("solver_matcher_tick_duration_seconds_bucket{le=\"0.001\"} "));
        assert!(body.contains("solver_matcher_tick_duration_seconds_bucket{le=\"5\"} "));
        for name in [
            "solver_price_api_open_connections ",
            "solver_price_api_refused_connections_total ",
            "solver_price_api_max_connections ",
            "solver_price_mirror_backlog ",
            "solver_price_mirror_digest_mismatches_total ",
        ] {
            value(name);
        }
    }

    #[test]
    fn maker_metrics_report_what_the_watcher_published() {
        let mut body = String::new();
        append_maker_metrics(
            &mut body,
            Some(WatcherGauges {
                synced_block: 120,
                read_age_secs: 1.5,
                pending_lineages: 3,
                oldest_pending_age_secs: 42.25,
                unconfirmed: 2,
                oldest_unconfirmed_age_secs: 4.5,
                waiting: 1,
                unobserved: 0,
            }),
        );
        assert_eq!(
            body,
            "solver_maker_watcher_synced_block 120\n\
             solver_maker_watcher_block_read_age_seconds 1.5\n\
             solver_maker_pending_lineages 3\n\
             solver_maker_oldest_pending_lineage_age_seconds 42.25\n\
             solver_maker_unconfirmed_orders 2\n\
             solver_maker_oldest_unconfirmed_order_age_seconds 4.5\n\
             solver_maker_waiting_orders 1\n\
             solver_maker_watcher_unobserved_notes 0\n"
        );
        // With the gateway disabled no watcher runs, and the lines are absent.
        let mut empty = String::new();
        append_maker_metrics(&mut empty, None);
        assert_eq!(empty, "");
    }

    fn test_state(db: &TestDb) -> ObsState {
        let (book_tx, _) = tokio::sync::mpsc::channel(1);
        let (exec_tx, _) = tokio::sync::mpsc::channel(1);
        ObsState::new(
            db.pool.clone(),
            60,
            book_tx,
            exec_tx,
            watch::channel(Arc::new(PriceSnapshot::default())).1,
            Arc::new(FeedMetrics::default()),
        )
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn health_returns_200() {
        let db = TestDb::new().await.unwrap();
        let state = test_state(&db);
        let server = TestServer::new(state.router());
        let res = server.get("/health").await;
        res.assert_status_ok();
        res.assert_text("ok");
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn readyz_returns_200_when_fresh() {
        let db = TestDb::new().await.unwrap();
        let state = test_state(&db);
        // Constructor initialises last_sync to "now", so first /readyz must pass.
        let server = TestServer::new(state.router());
        let res = server.get("/readyz").await;
        res.assert_status_ok();
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn readyz_returns_503_when_sync_stale() {
        let db = TestDb::new().await.unwrap();
        let state = test_state(&db);
        // Force last_sync into the distant past so the freshness check fails.
        state
            .last_sync_unix_seconds
            .store(now_unix() - 3600, Ordering::Relaxed);
        let server = TestServer::new(state.router());
        let res = server.get("/readyz").await;
        res.assert_status(StatusCode::SERVICE_UNAVAILABLE);
        assert!(res.text().contains("sync stale"));
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn readyz_updates_when_handle_writes() {
        let db = TestDb::new().await.unwrap();
        let state = test_state(&db);
        let handle = state.last_sync_handle();
        // Stale first, then refreshed via the handle the ingest task would hold.
        state
            .last_sync_unix_seconds
            .store(now_unix() - 3600, Ordering::Relaxed);
        let server = TestServer::new(state.clone().router());
        let stale = server.get("/readyz").await;
        stale.assert_status(StatusCode::SERVICE_UNAVAILABLE);

        handle.store(now_unix(), Ordering::Relaxed);
        let fresh = server.get("/readyz").await;
        fresh.assert_status_ok();
    }

    #[test]
    fn exposition_check_finds_lines_prometheus_would_refuse() {
        let good = "# a comment\n\
                    solver_up 1\n\
                    solver_x_total{a=\"1\",b=\"q\\\"u\\\\o\\nte\"} 2.5\n\
                    solver_y{a=\"1\",} +Inf 1700000000000\n\
                    solver_z NaN\n";
        assert_eq!(exposition_errors(good), Vec::<String>::new());
        for bad in [
            "solver_x",
            "solver_x  1",
            "solver_x one",
            "1solver 1",
            "solver_x{a=1} 1",
            "solver_x{a=\"1} 1",
            "solver_x{a=\"\\q\"} 1",
            "solver_x{a-b=\"1\"} 1",
            "solver_x 1 now",
        ] {
            assert_eq!(exposition_errors(bad).len(), 1, "{bad:?} passed");
        }
        assert_eq!(exposition_errors("solver_x 1\nsolver_x 2\n").len(), 1);
        // One metric's lines in two groups, a histogram's parts included.
        let split = "solver_h_bucket{le=\"1\"} 1\nsolver_y 2\nsolver_h_count 1\n";
        assert_eq!(exposition_errors(split).len(), 1, "{split:?} passed");
        let together =
            "solver_h_bucket{le=\"1\"} 1\nsolver_h_sum 0.5\nsolver_h_count 1\nsolver_y 2\n";
        assert_eq!(exposition_errors(together), Vec::<String>::new());
    }

    #[test]
    fn health_metrics_parse_and_name_every_release_cause() {
        let mut body = String::new();
        append_health_metrics(&mut body, 1_700_000_000);
        assert_eq!(exposition_errors(&body), Vec::<String>::new());
        assert!(body.contains("solver_chain_last_sync_timestamp_seconds 1700000000\n"));
        for cause in ["refused", "dropped", "expired"] {
            assert!(
                body.contains(&format!(
                    "solver_settlements_released_total{{cause=\"{cause}\"}}"
                )),
                "{body}"
            );
        }
        for step in ["build", "execute", "prove"] {
            for cause in ["rpc", "other"] {
                assert!(
                    body.contains(&format!(
                        "solver_executor_failed_before_submit_total{{step=\"{step}\",cause=\"{cause}\"}} "
                    )),
                    "{body}"
                );
            }
        }
        assert!(body.contains("solver_matcher_oldest_matched_order_age_seconds "));
        assert!(body.contains("solver_executor_oldest_unfinished_age_seconds "));
    }

    #[tokio::test]
    #[ignore = "requires SOLVER_TEST_DATABASE_URL"]
    async fn metrics_exposes_pool_and_channel_capacity() {
        let db = TestDb::new().await.unwrap();
        let (book_tx, _book_rx) = tokio::sync::mpsc::channel(3);
        let (exec_tx, _exec_rx) = tokio::sync::mpsc::channel(2);
        let state = ObsState::new(
            db.pool.clone(),
            60,
            book_tx,
            exec_tx,
            watch::channel(Arc::new(PriceSnapshot::default())).1,
            Arc::new(FeedMetrics::default()),
        );
        db.pool.read(|_| Ok(())).await.unwrap();
        let server = TestServer::new(state.router());
        let response = server.get("/metrics").await;
        response.assert_status_ok();
        let body = response.text();
        assert!(body.contains("solver_db_read_total 1"));
        assert!(body.contains("solver_db_fatal_shutdown_requested 0"));
        assert!(body.contains("solver_db_read_duration_seconds_bucket{le=\"+Inf\"} 1"));
        assert!(body.contains("solver_matcher_book_channel_remaining 3"));
        assert!(body.contains("solver_matcher_executor_channel_remaining 2"));
        assert!(body.contains("solver_executor_settlements_dropped_total"));
        assert!(body.contains("solver_matcher_ticks_total "));
        assert!(body.contains("solver_chain_last_sync_timestamp_seconds "));
        assert!(body.contains("solver_settlements_confirmed_total "));
        assert!(body.contains("solver_settlements_released_total{cause=\"expired\"} "));
        assert!(body.contains("solver_executor_oldest_unfinished_age_seconds "));
        assert!(body.contains("solver_build_info{version=\""));
        let errors = exposition_errors(&body);
        assert!(
            errors.is_empty(),
            "the metrics page would not parse: {errors:?}"
        );
        db.pool.fatal_token().cancel();
        let failed = server.get("/metrics").await;
        assert!(failed
            .text()
            .contains("solver_db_fatal_shutdown_requested 1"));
        server
            .get("/readyz")
            .await
            .assert_status(StatusCode::SERVICE_UNAVAILABLE);
    }
}
