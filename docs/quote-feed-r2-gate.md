# Quote feed: the R2 gate

R2: a quote-side failure must not affect the solver at all. The solver's only exposure is its feed
thread (`quote_feed::source`): the matcher notes changed orders and sends one batch per step (the
same work whether sending is on or off), and the feed thread, on its own thread and runtime at a
lower priority, keeps the in-process API's copy and writes to the quote hosts. The gate checks that
no quote host behaviour changes what the solver can feel.

## What it measures

`crates/solver/src/quote_feed/gate.rs` (`r2_gate`, ignored): for each scenario, a book of orders,
then a matcher step every 5 ms (a few orders in or out, one batch) against the feed thread sending to
quote hosts that behave in one way:

| Scenario | Quote hosts |
|---|---|
| baseline | sending off, one per book shape (10k book; 10k book with the burst; 100k book), run first and again last |
| hostile peers | at once: one that never reads (4 KiB receive buffer), one that resets, one that accepts and drops, one that sends junk, an address that never answers |
| healthy | a `quote-api` process |
| frozen | a `quote-api` process stopped with SIGSTOP after it synced |
| kill -9 | a `quote-api` process killed and started again every 10 s |
| writer panic | healthy, and a writer panic injected every 5 s |
| burst | healthy, and one step of 100,000 changes half way |
| 10x book | healthy, 100,000 orders |

Per scenario:
- whether a quote host that should work followed the feed, and how many connections the feed opened
  to it;
- the matcher step's p50/p99/max;
- how long a step takes to reach the in-process price API's copy (p50/p99/max; the change still on
  its way at the end is waited for up to 5 s and counts at its age);
- the largest backlog (order states sent and not yet in the copy);
- the test process's CPU time (the feed thread, but also the load loop and the hostile peers; not the
  `quote-api` children) and its peak resident memory so far (it only rises between scenarios). Both
  are reported, not checked.

It fails when:
- a quote host that should work never synced, or the kill scenario never reconnected;
- fewer than two changes a second were timed into the copy, or the last change sent never arrived;
- a change took a second or more to reach the copy (five seconds around the burst);
- outside the burst, the backlog reached 10,000;
- a scenario's step p99 is above twice the slower of its shape's two baselines (or that plus 200 µs).

The writer-panic restart and the reconnect after a closed connection also run in CI, on their own:
`a_writer_that_panics_is_restarted_and_reconnects`.

## Run

```bash
cargo build --release -p quote-api
```

```bash
R2_GATE=1 R2_GATE_SECS=1800 QUOTE_API_BIN=$PWD/target/release/quote-api cargo test --release -p solver --lib quote_feed::gate -- --ignored --nocapture
```

Run it alone (the command filters to it): the backlog counters are process-wide. Without `R2_GATE`
the test returns at once (CI runs ignored tests). Without `QUOTE_API_BIN` only the 10k baseline and
the hostile peers run.

## Local run (2026-11-29, Apple M-series laptop, debug build, 12 s per scenario)

| scenario | host synced | feed connects | steps | step p50 µs | step p99 µs | step max µs | copy p50 ms | copy p99 ms | copy max ms | backlog max | test process CPU s | peak RSS so far MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| baseline, 10k book | - | 0 | 1781 | 66 | 139 | 1698 | 195 | 250 | 250 | 100 | 0.3 | 27 |
| baseline, 10k book, burst | - | 0 | 1751 | 64 | 159 | 188454 | 196 | 311 | 311 | 52065 | 0.5 | 39 |
| baseline, 100k book | - | 0 | 1772 | 67 | 187 | 964 | 199 | 248 | 248 | 100 | 0.3 | 90 |
| hostile peers | - | 0 | 1777 | 68 | 195 | 701 | 201 | 252 | 252 | 100 | 0.4 | 92 |
| healthy quote host | yes | 1 | 1781 | 59 | 153 | 674 | 196 | 246 | 246 | 100 | 0.2 | 92 |
| quote host frozen (SIGSTOP) | yes | 1 | 1783 | 19 | 70 | 144 | 191 | 250 | 250 | 99 | 0.1 | 92 |
| quote host kill -9 every 10 s | yes | 2 | 1781 | 61 | 142 | 550 | 193 | 245 | 245 | 99 | 0.3 | 92 |
| writer panic every 5 s | yes | 3 | 1777 | 64 | 175 | 2208 | 196 | 249 | 249 | 99 | 0.3 | 92 |
| 100k-change burst | yes | 1 | 1757 | 18 | 105 | 170353 | 192 | 257 | 257 | 52041 | 0.3 | 92 |
| 10x book (100k orders) | yes | 1 | 1787 | 37 | 117 | 781 | 196 | 248 | 248 | 100 | 0.2 | 98 |
| baseline, 10k book (again) | - | 0 | 1783 | 43 | 147 | 621 | 201 | 248 | 248 | 100 | 0.2 | 98 |
| baseline, 10k book, burst (again) | - | 0 | 1749 | 56 | 154 | 186032 | 200 | 295 | 295 | 52061 | 0.5 | 98 |
| baseline, 100k book (again) | - | 0 | 1780 | 56 | 139 | 4057 | 195 | 243 | 243 | 100 | 0.3 | 100 |

Every scenario's step p99 is within the limit set by its own shape's baselines (the highest, hostile
peers at 195 µs, against a 10k baseline of 139 and 147 µs). The baselines themselves vary by up to
50 µs between their two runs, which is the noise of a laptop debug build. A change reaches the copy
within one round (250 ms), 311 ms around the burst. The burst's step max (about 170-190 ms) is the
matcher noting 100,000 changes in one step in a debug build; it is the same with sending off.

What this run does not show:
- It was on macOS: the feed thread's lower priority and `TCP_USER_TIMEOUT` are Linux-only and did
  nothing here.
- A laptop with idle cores shows no CPU contention, which is the only way a quote host can reach the
  matcher's step. On a 4-vCPU t3, with burstable credits, it can.
- Twelve seconds per scenario is one kill and two panics; a frozen host's kernel buffers did not fill
  in that time, so its connection was never dropped for stalling.
- A debug build, not the release build the command above uses.

## Not covered here

The plan's full gate runs the **whole solver** on a t3 of the production class against the mock
chain under steady load, for 30 minutes per scenario, and compares the matcher's tick p50/p99
(`solver_matcher_tick_duration_seconds`), settlement time, CPU credits and RSS with a baseline, with
no solver restart or alert. That needs the load rig and a t3 host, and has not been run. This gate
covers the feed's own part of it: what the matcher pays per step and what the feed thread does while
quote hosts misbehave.
