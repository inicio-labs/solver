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

## Deploy

The DevOps side sets up and owns the hosts, the load balancer and the security groups; this repository
gives what they run: [`deploy/quote-host/`](../deploy/quote-host/).

### Host

- One machine in a private subnet, in an Auto Scaling group of exactly one (a dead machine is replaced
  in minutes). The load balancer lists two availability zones, ready for a second host.
- A **private DNS name** inside the VPC (for example `quote-feed.internal`) that follows the machine
  when it is replaced. The solver resolves it on every connection attempt.
- The image: Amazon Linux 2023 or another with systemd 247 or later and cgroup v2 (the unit's
  `ProtectProc` and `ProcSubset`; an older systemd ignores them with a warning). Amazon Linux 2 has
  systemd 219: not enough.
- A replacement machine comes up serving: the launch template's user data (or the image) installs
  the unit, both slot configs and the current build (from S3), then runs `deploy.sh` with it. A
  machine that only boots the image has nothing to run.
- Hardening: a minimal image, no SSH (SSM Session Manager through a VPC endpoint), a minimal
  instance role, IMDSv2 only with a hop limit of 1, read-only root where the image allows it.
- Two slots, `blue` and `green`, each a systemd instance of
  [`quote-api@.service`](../deploy/quote-host/quote-api@.service) with its own binary
  (`/opt/quote-api/<slot>/quote-api`) and config (`/etc/quote-api/<slot>.toml`:
  [`blue.toml`](../deploy/quote-host/blue.toml), [`green.toml`](../deploy/quote-host/green.toml)).
  Blue listens on 7070 (feed), 8080 (API), 9100 (metrics); green on 7071, 8081, 9101.
- The unit runs as a dynamic user with no capabilities, a read-only system, a 1 GiB memory limit, a
  15 s watchdog, and restarts after a second, without a start limit. The slot configs must be
  readable by that user (mode 0644, owned by root; they hold no secret): a 0600 file makes the slot
  fail to start, over and over.
- `deploy.sh` enables the serving slot and disables the other, so a reboot starts only the slot the
  load balancer points at.
- The Auto Scaling group uses **EC2** health checks, not the load balancer's: `/readyz` fails while the
  solver is down, and replacing the quote host would not help.
- The metrics ports listen on loopback: a local agent on the host scrapes both slots as job
  `quote-api` and ships the samples (the idle slot shows as down, which the alerts expect). The
  solver's metrics are scraped as job `solver`: the alerts use both names.

### Network

| Security group | Inbound | Outbound |
|---|---|---|
| `quote-sg` (the quote host) | 7070-7071 (feed) and 7072-7073 (order link, docs/wallet-orders.md) from `solver-sg`; 8080-8081 from `alb-sg` | VPC endpoints only: SSM (sessions), Elastic Load Balancing (`deploy.sh`), S3 (builds), and the monitoring backend the local agent writes to. With `[orders]` on: also the Miden node's RPC, through a NAT with its own egress IP (wallet orders must not use the solver's node rate budget). A security group cannot name a host, so this rule is 443 to anywhere: a DNS Firewall allow-list for the node's host name (or a VPC-internal proxy) keeps the host that parses public bodies to the node only |
| `solver-sg` (the solver) | its API port from `alb-sg` until the port is closed (cutover step 5); **no** rule naming `quote-sg` | 7070-7073 to `quote-sg` |
| `alb-sg` | 443 from CloudFront's origin-facing prefix list | 8080-8081 to `quote-sg` |

The solver lists both slots, so it always reaches the one that serves:

```toml
[quote_feed]
enabled = true
endpoints = ["quote-feed.internal:7070", "quote-feed.internal:7071"]
network = "testnet"
```

The idle slot refuses connections; the solver retries it every 30 s, which shows only as
`solver_quote_feed_disconnects_total{reason="connect_failed"}` for that endpoint.

### A new build, without a gap

[`deploy.sh`](../deploy/quote-host/deploy.sh) `<binary>`, as root on the host, with
`QUOTE_TARGET_GROUP_ARN` set (a target group of target type `instance`):

1. takes a lock (one deploy at a time), finds the serving slot from the target group (refusing to go
   on if both are registered), installs the binary into the other slot, enables and starts it;
2. waits until it has synced the solver's feed (`quote_feed_phase 2`) and its `/readyz` answers, up to
   2 minutes;
3. registers the new slot's API port in the target group and waits, up to 10 minutes, until it is
   healthy, or `unused` (the group is on no listener yet: before the cutover moves traffic);
   deregisters the old one and waits for it to drain;
4. stops and disables the old slot.

If anything fails before the old slot's target is deregistered, the script stops, disables and
deregisters the new slot, and the old one keeps serving. If it died anyway (the machine rebooted
mid-deploy) and the next run says both slots are registered: `aws elbv2 describe-target-health`
shows which port is healthy; deregister the other port and `systemctl disable --now
quote-api@<its slot>`.

The old slot keeps its binary: running `deploy.sh` with it is the rollback. Set the target group's
deregistration delay to about 30 s (the longest request is a `/v2/swap-eta` wait: 5 s, inside an 8 s
request timeout). The solver is
never restarted for a quote host deploy.

### Load balancer health check

`GET /readyz` on the slot's API port, every 5 s, unhealthy after 2 failures. CloudFront's origin read
timeout about 10 s.

## Alerts

[`deploy/quote-host/alerts.yml`](../deploy/quote-host/alerts.yml), with promtool tests beside it.
While the solver is down, the quote host's alerts follow from it: let `SolverDown` inhibit them
(Alertmanager `inhibit_rules`: source `alertname="SolverDown"`, targets `alertname=~"QuoteHost(NotSynced|CopyStale|OrderLinkDown)|SolverQuoteFeedDown"`).

| Alert | Means | Do |
|---|---|---|
| `QuoteHostDown` | no slot answers its metrics page, or nothing is scraped at all | systemd restarts it; if it keeps failing, `journalctl -u quote-api@<slot>`; the ASG replaces a dead machine |
| `QuoteHostRestarting` | more than two restarts in 15 minutes (`quote_process_start_time_seconds` changed) | the watchdog or crashes: `journalctl -u quote-api@<slot>` |
| `QuoteHostNotSynced` | no checked copy for a minute: quotes answer `not_ready` | is the solver up and `solver_quote_feed_connected` 1? Security groups, the private name, `quote_feed_refused_total` |
| `QuoteHostCopyStale` | a copy, but nothing confirmed it for over 3 s for a minute | the feed stalls: solver's `solver_quote_feed_disconnects_total`, network |
| `QuoteHostDigestMismatch` | a pair differed from the solver's book, in a snapshot or a batch (`quote_feed_resyncs_total{reason="mismatch"}`): a bug | it resynced by itself; keep the logs of both sides and open an issue |
| `QuoteHostResyncing` | more than 3 resyncs an hour | `quote_feed_resyncs_total` by reason: `silent` = network, `gap`/`bad_frame` = a bug |
| `QuoteHostOlderSolver` | an older solver process still sends | find and stop it (a solver that did not exit) |
| `QuoteHostWrongFeed` | a feed of another network or wire version | the solver's `quote_feed.network` or a build mismatch |
| `QuoteHostOrderLinkDown` | `[orders]` is on and no slot has the solver's order link for a minute: every wallet order answers 503 (docs/wallet-orders.md) | is the solver up with `quote_feed.orders`? Its log says `order link down; reconnecting` (once a minute, with the error); the host's log names each linked solver's address (`order link accepted`). Then security group 7072-7073 and the private name |
| `QuoteHostLagging` | frames over a second late for 5 minutes | network, or the host is overloaded (CPU, `quote_process_resident_bytes`) |
| `QuoteHostLagOutage` | frames over 3 s late for a minute: every quote answers `not_ready` | as `QuoteHostLagging`, now; `/readyz` fails after `feed.ready_stale_ms` and the load balancer has nowhere else to go |
| `SolverDown` | the solver's metrics page does not answer, or nothing is scraped | the solver's own runbook; quotes follow |
| `SolverQuoteFeedThreadDown` | the solver's feed thread stopped (`solver_quote_feed_up 0`) | a bug: quote hosts go `not_ready`; the solver keeps settling; restart it at a quiet moment |
| `SolverQuoteFeedDown` | the solver has no quote host connected for 2 minutes | as `QuoteHostNotSynced`; the solver itself is unaffected |
| `SolverQuoteFeedStalling` | connections stall (no write progress for 5 s), fail under a write (`TCP_USER_TIMEOUT` on Linux; also each quote host restart) or writers panic, over 3 an hour | a frozen or overloaded quote host; a panic is a bug |
| `SolverPriceMirrorBehind` | the feed thread's copy is over 10,000 states behind the matcher | the feed thread is stuck or overloaded; quotes from this solver are stale |
| `SolverUnmatchedSpendsDropped` | the executor gave up on a spend of a note in its store after 30 minutes without finding its order row (`solver_executor_unmatched_spends_dropped_total`) | a spend of one of our private remainders whose order row never came; the solver's warn log (`matched no order row for 30 minutes; given up`) gives the count only. Check the settlements confirmed around that time: a remainder that never got its row is a bug to report |
