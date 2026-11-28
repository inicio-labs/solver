# Moving the public price API to the quote host

From: wallets → team hostname → CloudFront + WAF → ALB → **solver**'s price API (step A, live).
To: the same hostname and ALB → **quote host** ([docs/quote-host.md](quote-host.md)), with the
solver's API port closed. Wallets see no change of URL or answer format; on the quote host every
endpoint can answer `503 not_ready` (docs/price-api.md, Status codes) — tell the wallet teams before
step 3.

The solver is never restarted by a quote host change, and every step up to step 5 can be undone by
moving the ALB back to the solver's target (step 5 and after: see Rollback).

## Steps, per network (testnet first, then mainnet)

1. **Step A live**: the hostname reaches the solver through CloudFront, the WAF and the ALB; the
   solver's API port is open only to the ALB's security group.
2. **Quote host up**, from the deploy kit (docs/quote-host.md, Deploy), and the solver's
   `[quote_feed]` on (a solver restart, the only one): both slots' feed ports, the network name.
   Add the quote host's target group to the ALB listener's forward action **at weight 0** first:
   it gets no traffic, but its targets are health-checked, which `deploy.sh` waits for. Check
   `quote_feed_phase 2` on the host and `max(solver_quote_feed_connected) == 1` on the solver (one
   per endpoint: the idle slot's is 0).
3. **Shadow for 72 h**, on the solver's host (it reaches its own API on loopback), with a
   temporary rule letting `solver-sg` reach the quote host's API ports (8080-8081 in `quote-sg`,
   removed after the soak):

   ```bash
   quote-shadow --old http://127.0.0.1:8080 --new http://quote-feed.internal:8080 --interval-ms 1000 --duration-secs 259200
   ```

   `--new` is the serving slot's port (8080 for blue, 8081 for green): restart the shadow after a
   quote host deploy. A JSON summary every minute and at the end (also on Ctrl-C or SIGTERM), with
   counts per route and a verdict. Two answers are the same when every number in them is within
   `--tolerance-bps` (50) of each other; an answer that matches one of the solver's of the last three
   rounds is **lag**. A question that differs three rounds in a row is **persistent** and printed
   with both answers and the time; one that differs in more than a tenth of its last 100 rounds is
   **flapping**, and stays listed. Either is a bug to fix before going on. The run fails too if the
   quote host did not answer, or a route got fewer than 200 answers. While the solver restarts its
   answers are counted as `solver_unreachable`, not compared. Keep it running through step 4 (it
   compares the two APIs directly, whatever the ALB's weights) until step 5.
4. **Weights**: the quote host's target group (on the listener since step 2, at 0) to 10 % → 50 % →
   100 %, at least an hour each, watching the alerts (docs/quote-host.md, Alerts), the ALB's 5xx by
   target group and the quote host's `rate(quote_api_not_ready_total[5m])` (the solver's own API has
   no such count; its `not_ready` is its startup only).
5. **Close the solver's API port**: its security group rule from the ALB. R2 holds only after this:
   until then, public traffic can still reach the solver's host. The solver keeps listening (and the
   shadow keeps working on loopback); `engine.price_query_bind` is not changed here, so reopening the
   rule is the whole rollback. The listener goes with the removal (step 6).
6. **Removal**: once mainnet has passed the soak below, the removal release takes the in-process price
   API and its startup gate out of the solver; from then on only the quote host serves. Before
   deploying it, set `engine.price_query_bind = "127.0.0.1"` and leave the other
   `engine.price_query_*` and `engine.swap_eta_wait_ms` lines in `solver.toml` (they are ignored with
   a warning, and the release before needs them). The release refuses to start with a public
   `price_query_bind` (the load balancer may still point at it), or with any of them while
   `[quote_feed]` is off (nothing would serve the API). Remove them once the rollback window (a week
   on the removal release) is over.

## Soak passed (72 h, per network)

- no `QuoteHostDigestMismatch` (`quote_feed_resyncs_total{reason="mismatch"}` did not move);
- `quote_feed_resyncs_total` for `gap`, `bad_frame` and `silent`: fewer than one a day;
- `max_over_time(quote_feed_lag_seconds[72h])` below 0.5 s (the gauge is the last frame's lag, so
  the worst sample, not a quantile);
- `increase(quote_api_not_ready_total[72h])` only around quote host deploys and solver restarts;
- `quote-shadow --duration-secs 259200`: verdict `pass`;
- the solver's `solver_matcher_tick_duration_seconds` p99 at most 10 % above its baseline (the same
  hours of the week before step 2).

## Rollback

Up to step 5: the ALB back to the solver's target group (its port is open), then the quote host,
then the solver's `[quote_feed]` last (it changes nothing for the solver when no quote host
listens). After step 5: reopen the solver's security group rule from the ALB first; the solver
still listens, so nothing else changes. After step 6 (the removal release) there is no solver API
to go back to: deploy the release before it with the kept `engine.price_query_*` lines,
`engine.price_query_bind` back to its address before step 6 (for example `"0.0.0.0"`), and reopen the
security group rule from the ALB; then the ALB back to the solver's target group.
