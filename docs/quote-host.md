# Quote host (`quote-api`)

A separate process, on its own machine, that answers the public price API (`docs/price-api.md`)
from the solver's [quote feed](quote-feed.md). Wallet traffic then never reaches the solver's host,
and nothing the quote host does can slow the solver: the solver only writes to it.

The handlers, routes, limits and answers are the solver's own code (`price_api`): the quote host
fills the same four inputs (prices, book levels, remembered prices, settlement times) from its copy
of the feed, and the tokens, pairs and answer terms from each session's `Hello`.

## Run

```bash
cargo build --release -p quote-api
```

```bash
./target/release/quote-api --config quote-api.toml
```

Configuration: [`quote-api.toml.example`](../quote-api.toml.example) (also `$QUOTE_API_CONFIG`).
`LOG_FORMAT=json` logs newline-delimited JSON. On the solver, set `[quote_feed]` (`enabled`, the
quote host's private name and feed port, the same `network`).

| Port | Who | What |
|---|---|---|
| `feed.listen` (7070) | the solver only | the feed; the host never writes on it |
| `api.listen` (0.0.0.0:8080) | the load balancer | the public price API, `/livez`, `/readyz` |
| `metrics.listen` (127.0.0.1:9100) | the operator | `/metrics`, `/livez` |

## When it answers

Every endpoint but `/livez` answers `503 {"error":"not_ready"}` (with `Retry-After: 1`) unless the copy is **checked and
recent**:

- checked: it came from a snapshot whose every pair's digest matched the solver's, and every batch
  since applied with matching digests;
- recent: a frame confirmed it (an applied batch, an accepted snapshot, a heartbeat of its seq)
  within `feed.stale_ms` (3 s), and the feed's lag is below it too.

`/readyz` fails after `feed.ready_stale_ms` (15 s) without a confirmed copy, or once the lag has
been above `feed.stale_ms` that long (frames still arrive, all late), so a short gap is answered
`not_ready` without taking the host out of the target group, and a host that stays behind leaves it.

What happens on the feed:

| Event | Copy | Connection |
|---|---|---|
| gap (a batch that does not follow) | kept, ages out | closed: the solver reconnects with a snapshot |
| digest differs, or a frame half applied | dropped at once | closed |
| bad snapshot | the old copy kept | closed |
| no byte for `feed.silence_ms` (10 s) | kept, ages out | closed |
| `Hello` of another network or protocol | unchanged | refused |
| `Hello` of an older solver process (lower `owner_epoch`) | unchanged | refused while the current session is connected or its copy is recent; accepted once it is gone (the database's epoch can go back after a restore) |
| no `Hello` within `feed.silence_ms` | — | closed; at the connection cap the oldest such connection makes room for a new one |
| `Hello` of the same or a newer one | kept until the new snapshot | replaces the current one |

## Watchdog

Under systemd with `WatchdogSec`, the process sends `READY=1` at start, `WATCHDOG=1` every quarter
of the interval while the feed loop ran within 5 s and the public API's runtime ran a task within
5 s, and `STOPPING=1` on shutdown. A frozen process (the kernel still accepting bytes, so the
solver's timeouts would not fire) is then restarted, and the restart closes the feed connection. It
does not go through the public port: a full connection cap there is load, not a freeze.

## Trust

The feed has no authentication: whoever reaches the feed port can send a feed. Only the solver may
reach it (the security groups under Deploy). Both hosts need a disciplined clock (chrony, as on
Amazon Linux by default): the lag is measured against the lowest `arrival − sent_ms` of the
session's last 5 minutes, so a one-off clock step stops counting as lag once it is that old.

## Metrics

| Metric | Meaning |
|---|---|
| `quote_feed_phase` | 0 waiting, 1 syncing, 2 synced, 3 recovering (a kept copy, waiting for a snapshot) |
| `quote_feed_has_copy`, `quote_feed_copy_age_seconds` | a checked copy, and how long since a frame confirmed it (−1 without one) |
| `quote_feed_lag_seconds` | how much later the last frame arrived than the session's quickest of the last 5 minutes |
| `quote_feed_solver_build_info{build}` | the current session's solver build (from its `Hello`) |
| `quote_feed_seq`, `quote_feed_orders` | the copy's seq and live orders |
| `quote_feed_resyncs_total{reason}` | `gap`, `mismatch`, `bad_frame`, `silent`, `closed`, `replaced` |
| `quote_feed_refused_total{reason}` | `protocol`, `network`, `older_session`, `no_hello`, `too_many` |
| `quote_feed_sessions_total`, `quote_feed_connections_total` | solver processes seen, feed connections accepted |
| `quote_feed_digest_mismatches_total` | batches after which a pair differed (any is a bug) |
| `quote_api_requests_total{route,code}`, `quote_api_request_duration_seconds{route}` | answered requests (long polls included) |
| `quote_api_open_connections`, `quote_api_refused_connections_total`, `quote_api_max_connections` | the public listener's connections |
| `quote_api_not_ready_total` | `not_ready` answers given |
| `quote_process_resident_bytes` | resident memory (`VmRSS`, Linux) |
| `quote_process_start_time_seconds` | when the process started (Unix seconds; a change is a restart) |
