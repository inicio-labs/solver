//! Per-maker counters for orders that go live at accept (ADR 0008), for
//! `/metrics`. Makers are few, so every counter is labelled by maker ID. Each
//! is counted after the transaction that did it commits.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

use crate::db::maker_db::{AcceptFallback, DeadCause};
use crate::maker::MakerId;

/// Orders that went live at accept.
pub(crate) const LIVE_AT_ACCEPT: &str = "solver_maker_live_at_accept_total";
/// Unconfirmed orders a node refusal named as unknown notes.
pub(crate) const UNKNOWN_NOTES_NAMED: &str = "solver_maker_unknown_notes_named_total";
/// Unconfirmed orders a failed settlement sent to `waiting`.
pub(crate) const SENT_TO_WAITING: &str = "solver_maker_sent_to_waiting_total";
/// Orders back in the book from `waiting` once their note landed.
pub(crate) const WAITING_RETURNED: &str = "solver_maker_waiting_returned_total";
/// Orders the cap cancelled: `note_not_received`.
pub(crate) const CAP_CANCELS: &str = "solver_maker_cap_cancels_total";
/// Orders closed because their note's lookup did not decode for the cap's
/// whole window while other notes read: `note_not_received`.
pub(crate) const UNREADABLE_CANCELS: &str = "solver_maker_unreadable_cancels_total";
/// Submits with less than the settlement buffer left before their expiry
/// (ADR 0009): accepted, but the matcher never chooses them.
pub(crate) const SUBMITS_NEAR_EXPIRY: &str = "solver_maker_submits_near_expiry_total";
/// Newer lineages a self-trade read found beyond the round's own claims.
pub(crate) const STP_NEWER_ROWS: &str = "solver_maker_stp_newer_rows_total";
pub(crate) const STP_CANCELS: &str = "solver_maker_stp_on_submit_cancels_total";
pub(crate) const DEAD_ON_ARRIVAL: &str = "solver_maker_submits_dead_on_arrival_total";
const ACCEPT_FALLBACKS: &str = "solver_maker_accept_fallbacks_total";
const UNCONFIRMED_ACTIVATIONS: &str = "solver_maker_unconfirmed_activations_total";

type Key = (&'static str, MakerId, &'static str, &'static str);

static COUNTS: LazyLock<Mutex<BTreeMap<Key, u64>>> = LazyLock::new(Mutex::default);

/// Service-wide gateway numbers (no maker label): a reconnect herd shows as a
/// full intake queue, intake-full replies and a jump in open streams.
static INTAKE_DEPTH: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
static INTAKE_FULL: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
static OPEN_STREAMS: AtomicU64 = AtomicU64::new(0);
/// Crossed pairs of makers' open orders at their submitted prices
/// (`maker_db::crossed_open_pairs_tx`), counted every few minutes: 0 unless
/// self-trade prevention at submit has a bug (ADR 0009). Negative while no
/// count has succeeded, or the last one failed: the gauge is absent then, so
/// a failed count never reads as "none".
static CROSSED_PAIRS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(-1);

/// Record the latest crossed-pairs count, or `None` when it failed.
pub(crate) fn record_crossed_pairs(pairs: Option<i64>) {
    CROSSED_PAIRS.store(pairs.unwrap_or(-1).max(-1), Ordering::Relaxed);
}

/// The two intake queues.
#[derive(Clone, Copy)]
pub(crate) enum Queue {
    Submit = 0,
    Cancel = 1,
}

const QUEUE_NAMES: [&str; 2] = ["submit", "cancel"];

/// Commands waiting in each intake queue, as the intake writer last saw them.
pub(crate) fn record_intake_depth(submits: usize, cancels: usize) {
    INTAKE_DEPTH[Queue::Submit as usize].store(submits as u64, Ordering::Relaxed);
    INTAKE_DEPTH[Queue::Cancel as usize].store(cancels as u64, Ordering::Relaxed);
}

/// A command refused at once because its intake queue was full (the maker
/// gets UNAVAILABLE "intake is full").
pub(crate) fn count_intake_full(queue: Queue) {
    INTAKE_FULL[queue as usize].fetch_add(1, Ordering::Relaxed);
}

/// Held by each running event stream; counts it open until dropped.
pub(crate) struct OpenStream(());

impl OpenStream {
    pub(crate) fn open() -> Self {
        OPEN_STREAMS.fetch_add(1, Ordering::Relaxed);
        Self(())
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        OPEN_STREAMS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Gateway calls, each counted once when its handler answers: by method, by
/// gRPC code and by maker (`unknown` until an API key is accepted). One short
/// lock per call on the gateway's own thread, beside a database round trip.
#[derive(Default)]
pub(crate) struct Calls(Mutex<BTreeMap<CallKey, u64>>);

/// Method, gRPC code, and the maker if its key was accepted.
type CallKey = (&'static str, &'static str, Option<MakerId>);

/// The process's gateway calls, as `/metrics` shows them.
pub(crate) static CALLS: LazyLock<Calls> = LazyLock::new(Calls::default);

impl Calls {
    pub(crate) fn add(&self, method: &'static str, code: tonic::Code, maker_id: Option<MakerId>) {
        *self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry((method, code_name(code), maker_id))
            .or_default() += 1;
    }

    pub(crate) fn render(&self, body: &mut String) {
        let calls = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for ((method, code, maker_id), count) in calls.iter() {
            let _ = match maker_id {
                Some(maker_id) => writeln!(
                    body,
                    "solver_gateway_requests_total{{method=\"{method}\",code=\"{code}\",maker_id=\"{maker_id}\"}} {count}"
                ),
                None => writeln!(
                    body,
                    "solver_gateway_requests_total{{method=\"{method}\",code=\"{code}\",maker_id=\"unknown\"}} {count}"
                ),
            };
        }
    }

    #[cfg(test)]
    pub(crate) fn get(
        &self,
        method: &'static str,
        code: tonic::Code,
        maker_id: Option<MakerId>,
    ) -> u64 {
        let calls = self.0.lock().unwrap_or_else(|e| e.into_inner());
        calls
            .get(&(method, code_name(code), maker_id))
            .copied()
            .unwrap_or(0)
    }
}

fn code_name(code: tonic::Code) -> &'static str {
    use tonic::Code;
    match code {
        Code::Ok => "ok",
        Code::Cancelled => "cancelled",
        Code::Unknown => "unknown",
        Code::InvalidArgument => "invalid_argument",
        Code::DeadlineExceeded => "deadline_exceeded",
        Code::NotFound => "not_found",
        Code::AlreadyExists => "already_exists",
        Code::PermissionDenied => "permission_denied",
        Code::ResourceExhausted => "resource_exhausted",
        Code::FailedPrecondition => "failed_precondition",
        Code::Aborted => "aborted",
        Code::OutOfRange => "out_of_range",
        Code::Unimplemented => "unimplemented",
        Code::Internal => "internal",
        Code::Unavailable => "unavailable",
        Code::DataLoss => "data_loss",
        Code::Unauthenticated => "unauthenticated",
    }
}

fn render_service_wide(body: &mut String) {
    // One metric at a time, every queue in it: the text format wants each
    // metric's lines together.
    for (metric, values) in [
        ("solver_maker_intake_queue_depth", &INTAKE_DEPTH),
        ("solver_maker_intake_full_total", &INTAKE_FULL),
    ] {
        for (queue, value) in QUEUE_NAMES.iter().zip(values.iter()) {
            let _ = writeln!(
                body,
                "{metric}{{queue=\"{queue}\"}} {}",
                value.load(Ordering::Relaxed)
            );
        }
    }
    let _ = writeln!(
        body,
        "solver_maker_open_streams {}",
        OPEN_STREAMS.load(Ordering::Relaxed),
    );
    let crossed = CROSSED_PAIRS.load(Ordering::Relaxed);
    if crossed >= 0 {
        let _ = writeln!(body, "solver_maker_crossed_open_pairs {crossed}");
    }
}

fn add(metric: &'static str, maker_id: MakerId, label: (&'static str, &'static str)) {
    add_by(metric, maker_id, label, 1);
}

fn add_by(metric: &'static str, maker_id: MakerId, label: (&'static str, &'static str), by: u64) {
    *COUNTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry((metric, maker_id, label.0, label.1))
        .or_default() += by;
}

pub(crate) fn count(metric: &'static str, maker_id: MakerId) {
    add(metric, maker_id, ("", ""));
}

pub(crate) fn count_by(metric: &'static str, maker_id: MakerId, by: u64) {
    add_by(metric, maker_id, ("", ""), by);
}

/// An order a crossing submit cancelled (ADR 0009): the submit itself when
/// it arrived after a newer crossing order (`entering`), else an older one.
pub(crate) fn count_stp_cancel(maker_id: MakerId, entering: bool) {
    let loser = if entering { "entering" } else { "older" };
    add(STP_CANCELS, maker_id, ("loser", loser));
}

/// A submit its maker had cancelled or cut off before it arrived.
pub(crate) fn count_dead_on_arrival(maker_id: MakerId, cause: DeadCause) {
    add(DEAD_ON_ARRIVAL, maker_id, ("reason", cause.into()));
}

/// A submit that took the confirmed path although the switch is on.
pub(crate) fn count_fallback(maker_id: MakerId, reason: AcceptFallback) {
    add(ACCEPT_FALLBACKS, maker_id, ("reason", reason.into()));
}

/// An unconfirmed order whose note was found: `via` the watcher's round,
/// its exact `lookup`, or our own `settlement`.
pub(crate) fn count_activation(maker_id: MakerId, via: &'static str) {
    add(UNCONFIRMED_ACTIVATIONS, maker_id, ("via", via));
}

/// The count of `metric` for `maker_id` with `label` (`("", "")` for none).
#[cfg(test)]
pub(crate) fn counted(
    metric: &'static str,
    maker_id: MakerId,
    label: (&'static str, &'static str),
) -> u64 {
    COUNTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&(metric, maker_id, label.0, label.1))
        .copied()
        .unwrap_or(0)
}

pub(crate) fn render(body: &mut String) {
    render_service_wide(body);
    CALLS.render(body);
    let counts = COUNTS.lock().unwrap_or_else(|e| e.into_inner());
    for ((metric, maker_id, label, value), count) in counts.iter() {
        let _ = if label.is_empty() {
            writeln!(body, "{metric}{{maker_id=\"{maker_id}\"}} {count}")
        } else {
            writeln!(
                body,
                "{metric}{{maker_id=\"{maker_id}\",{label}=\"{value}\"}} {count}"
            )
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The crossed-pairs gauge is absent until a count succeeds, shows it,
    /// and is absent again after a failed count. Process-wide: the only
    /// test that records it.
    #[test]
    fn the_crossed_pairs_gauge_shows_only_a_successful_count() {
        let rendered = || {
            let mut body = String::new();
            render_service_wide(&mut body);
            body
        };
        assert!(!rendered().contains("solver_maker_crossed_open_pairs"));
        record_crossed_pairs(Some(0));
        assert!(rendered().contains("solver_maker_crossed_open_pairs 0\n"));
        record_crossed_pairs(Some(2));
        assert!(rendered().contains("solver_maker_crossed_open_pairs 2\n"));
        record_crossed_pairs(None);
        assert!(!rendered().contains("solver_maker_crossed_open_pairs"));
    }

    /// The self-trade counters render with their labels (ADR 0009).
    #[test]
    fn self_trade_counters_render_with_their_labels() {
        // A maker ID no other test uses: the counters are process-wide.
        let maker_id = 9_000_001;
        count_stp_cancel(maker_id, true);
        count_stp_cancel(maker_id, false);
        count_stp_cancel(maker_id, false);
        count_dead_on_arrival(maker_id, DeadCause::CutOff);
        count(SUBMITS_NEAR_EXPIRY, maker_id);
        count_by(STP_NEWER_ROWS, maker_id, 7);
        let mut body = String::new();
        render(&mut body);
        assert_eq!(crate::obs::exposition_errors(&body), Vec::<String>::new());
        for line in [
            "solver_maker_stp_on_submit_cancels_total{maker_id=\"9000001\",loser=\"entering\"} 1\n",
            "solver_maker_stp_on_submit_cancels_total{maker_id=\"9000001\",loser=\"older\"} 2\n",
            "solver_maker_submits_dead_on_arrival_total{maker_id=\"9000001\",reason=\"cut_off\"} 1\n",
            "solver_maker_submits_near_expiry_total{maker_id=\"9000001\"} 1\n",
            "solver_maker_stp_newer_rows_total{maker_id=\"9000001\"} 7\n",
        ] {
            assert!(body.contains(line), "{line} missing from {body}");
        }
    }

    #[test]
    fn service_wide_numbers_parse_and_move() {
        let open = OpenStream::open();
        count_intake_full(Queue::Submit);
        record_intake_depth(7, 1);
        let mut body = String::new();
        render_service_wide(&mut body);
        assert_eq!(crate::obs::exposition_errors(&body), Vec::<String>::new());
        assert!(
            body.contains("solver_maker_intake_queue_depth{queue=\"submit\"} 7\n"),
            "{body}"
        );
        assert!(
            body.contains("solver_maker_intake_queue_depth{queue=\"cancel\"} 1\n"),
            "{body}"
        );
        assert!(
            body.contains("solver_maker_intake_full_total{queue=\"submit\"} "),
            "{body}"
        );
        let streams = |body: &str| -> u64 {
            body.lines()
                .find_map(|l| l.strip_prefix("solver_maker_open_streams "))
                .unwrap()
                .parse()
                .unwrap()
        };
        let with = streams(&body);
        drop(open);
        let mut after = String::new();
        render_service_wide(&mut after);
        assert_eq!(streams(&after) + 1, with);
    }

    #[test]
    fn calls_render_by_method_code_and_maker() {
        let calls = Calls::default();
        calls.add("submit_order", tonic::Code::Ok, Some(7));
        calls.add("submit_order", tonic::Code::Ok, Some(7));
        calls.add("submit_order", tonic::Code::InvalidArgument, Some(7));
        calls.add("heartbeat", tonic::Code::Unauthenticated, None);
        let mut body = String::new();
        calls.render(&mut body);
        assert_eq!(crate::obs::exposition_errors(&body), Vec::<String>::new());
        assert_eq!(
            body,
            "solver_gateway_requests_total{method=\"heartbeat\",code=\"unauthenticated\",maker_id=\"unknown\"} 1\n\
             solver_gateway_requests_total{method=\"submit_order\",code=\"invalid_argument\",maker_id=\"7\"} 1\n\
             solver_gateway_requests_total{method=\"submit_order\",code=\"ok\",maker_id=\"7\"} 2\n"
        );
        assert_eq!(calls.get("submit_order", tonic::Code::Ok, Some(7)), 2);
    }

    #[test]
    fn counters_render_per_maker_and_label() {
        // Counters are process-wide: use a maker ID no other test uses.
        let maker = 9_000_001;
        count(CAP_CANCELS, maker);
        count(CAP_CANCELS, maker);
        count_fallback(maker, AcceptFallback::WatcherStale);
        count_activation(maker, "watcher");
        let mut body = String::new();
        render(&mut body);
        for line in [
            "solver_maker_cap_cancels_total{maker_id=\"9000001\"} 2",
            "solver_maker_accept_fallbacks_total{maker_id=\"9000001\",reason=\"watcher_stale\"} 1",
            "solver_maker_unconfirmed_activations_total{maker_id=\"9000001\",via=\"watcher\"} 1",
        ] {
            assert!(body.lines().any(|l| l == line), "{line} missing:\n{body}");
        }
    }
}
