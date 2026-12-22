# Miden PSWAP Solver

An off-chain **matching engine + settlement bot** for Miden
[PSWAP](https://0xmiden.github.io) (partially-fillable swap) notes. It watches
the chain for resting swap orders, matches compatible ones **off-chain**
with exact-price pairwise batch clearing, and **settles
the matches on-chain** by consuming the notes from its own account — keeping the
price spread as surplus.

Because PSWAP notes are permissionlessly fillable, the solver needs no special
privileges: it is just a well-capitalised participant that consumes matched
orders atomically and pockets the difference.

---

## How it works

```mermaid
flowchart TB
    subgraph chain["Miden network"]
        NODE["RPC node<br/>(rpc.&lt;net&gt;.miden.io)"]
        PROVER["tx-prover<br/>(remote, optional)"]
    end
    BIN["Binance Spot<br/>(bookTicker, exchangeInfo)"]
    OPS["Operator / monitoring"]

    subgraph proc["solver-bin process"]
        subgraph main["main thread — current_thread runtime + LocalSet (Send services)"]
            MATCH["Matcher<br/>pairwise batch clearing"]
            ADMIN["Admin HTTP<br/>127.0.0.1:3001"]
            OBS["Obs HTTP<br/>127.0.0.1:9090"]
        end
        subgraph ingestthr["ingest OS thread — !Send KEYLESS client"]
            INGEST["Ingest<br/>sync chain, parse PSWAP notes,<br/>detect consumed nullifiers"]
        end
        subgraph pricethr["price-feed OS thread — own runtime"]
            PRICE["Two bookTicker readers<br/>+ publisher"]
        end
        subgraph exethr["executor OS thread — !Send KEYSTORE client"]
            EXEC["Executor<br/>build + submit settlement tx,<br/>capture surplus"]
        end
        DB[("App DB — PostgreSQL/diesel<br/>orders · tokens · sync state")]
        KS["Filesystem keystore<br/>Falcon-512 signing key"]
    end

    NODE <-->|sync notes / nullifiers| INGEST
    NODE <-->|submit settlement| EXEC
    EXEC -.->|prove| PROVER
    BIN -->|bookTicker / exchangeInfo| PRICE
    PRICE -->|price snapshot| MATCH
    OPS -->|Bearer token| ADMIN
    OPS -->|/health /readyz /metrics| OBS

    INGEST -->|new orders / consumed notes| MATCH
    MATCH -->|matched batch| EXEC
    EXEC -->|re-feed unmatched| MATCH
    KS -->|signs as solver account| EXEC

    INGEST <--> DB
    EXEC <--> DB
    ADMIN --> DB
    OBS --> DB
```

### Execution model (L2 threading)

A miden `Client` is `!Send`, so each client, and each service that must not
stall the matcher, runs on its own OS thread with its own runtime. They are
connected only by `Send` channels and the database pool:

| Thread | Client | Role |
|---|---|---|
| **main** (`current_thread` runtime + `LocalSet`) | — | the matcher, admin HTTP, obs HTTP. The matcher never touches the database: it learns every change from the book channel. |
| **ingest** | keyless (no authenticator) | syncs the chain and parses new public PSWAP notes into orders. Holds **no keys**. |
| **executor** | keystore-backed | builds, proves and submits the settlement transaction that consumes matched notes; captures surplus; claims incoming funds. The **only** signing path. |
| **spend-watch** | node RPC only | watches every order note for its spend and retires spent orders. |
| **price-feed** | — | two Binance `bookTicker` readers and the publisher of the price snapshot ([ADR 0004](docs/adr/0004-binance-bookticker-prices.md)). |
| **quote-feed** | — | sends the book, order by order, to the quote hosts ([docs/quote-host.md](docs/quote-host.md)). |
| **price-api** | — | the solver's own public price API, until the quote hosts take over (#114). |
| **maker-gateway** (when enabled) | node RPC + a watcher client | the makers' gRPC API: intake, the note watcher, event streams ([ADR 0003](docs/adr/0003-market-maker-v1-gateway.md)). |
| **wallet-door**, **order-link** (when wallet orders are on) | node RPC only | wallet orders sent through a quote host ([docs/wallet-orders.md](docs/wallet-orders.md)). |
| **router** (off) | — | external RFQ routing; must stay disabled (see Configuration). |

Data flow: `ingest`, the maker gateway and the executor write orders and
settlements to the shared PostgreSQL app DB, and publish each committed
change to the matcher on the book channel; the matcher sends matched batches
to the executor. The order lifecycle
is `Active → Settling → Executed → OnchainNullified` (the last is terminal and
authoritative — the chain nullifier is the source of truth).

### Workspace layout

| Crate | Purpose |
|---|---|
| `solver-bin` (root) | binary: config loading, tracing, Ctrl-C, wires `solver::start`. |
| `crates/solver` | the engine: matching, ingest, executor, admin, obs, price, db. |
| `crates/consume-script` | the MASM "consume-asset" tx script (sweeps surplus into the solver vault). |
| `crates/quote-api` | the quote host: the public price API answered from the solver's quote feed, and `quote-shadow` for the cutover. See [docs/quote-host.md](docs/quote-host.md). |
| `crates/e2e` | standalone devnet end-to-end harness (provision/fund/load/run). See [crates/e2e/README.md](crates/e2e/README.md). |
| `crates/mock-binance` | local stand-in for Binance Spot market data (`exchangeInfo` + combined `bookTicker` stream) for devnet/local runs and tests. Tiny, no miden deps. |
| `crates/mock-mirror` | devnet liquidity harness: posts favorable PSWAP counter-orders so the solver matches. See [crates/mock-mirror/README.md](crates/mock-mirror/README.md). |
| `crates/lp-sdk` | `pswap-lp-sdk`: client SDK external DEXes (liquidity providers) use to receive and fill routed orders over the RFQ websocket. Standalone — no solver or `miden-client` dependency. See [crates/lp-sdk/README.md](crates/lp-sdk/README.md). |

---

## Configuration

Copy the template and fill it in (the real file is gitignored):

```bash
cp solver.toml.example solver.toml
```

Config can be pointed at any path via `--config <path>` or the `SOLVER_CONFIG`
env var (default: `./solver.toml`).

### PostgreSQL schema preparation

The solver application database is PostgreSQL. The two Miden client stores
remain separate SQLite files. Prepare a fresh application database before the
first run; ordinary startup only verifies its migration history and acquires
one PostgreSQL-held solver ownership lock:

```bash
SOLVER_MIGRATION_DATABASE_URL='postgresql://…' cargo run --bin solver-bin -- migrate-db
SOLVER_DATABASE_URL='postgresql://…' cargo run --bin solver-bin -- check-db
SOLVER_DATABASE_URL='postgresql://writer@…?connect_timeout=5&sslmode=verify-full' \
SOLVER_READ_DATABASE_URL='postgresql://reader@…?connect_timeout=5&sslmode=verify-full' \
  cargo run --bin solver-bin
```

`migrate-db` uses a role allowed to create the schema and its migration-history
table. `check-db` only reads that history and requires an exact match with the
migrations compiled into this solver binary. A missing, older, or newer schema
causes an error. The normal runtime role needs `SELECT` permission on
`__diesel_schema_migrations`; it does not need schema-creation permission.
PostgreSQL credentials belong in environment variables or the deployment's
secret store, not in committed configuration.
The writer role needs DML on the application tables and sequence usage; the
reader role needs SELECT on those tables and the migration-history table.
The runtime does not run migrations, copy SQLite data, or open a second writer.

The PostgreSQL schema and query tests use a real database and each create an
isolated temporary schema inside it. Run them with an operator-capable test URL:

```bash
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --lib -- --ignored --test-threads=2
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_startup_failure -- --ignored
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_already_consumed -- --ignored
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_three_user_direct -- --ignored
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_partial_fill -- --ignored
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_unpriced_direct -- --ignored
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --test integration_maker_gateway -- --ignored
```

`integration_unpriced_direct` locks audit finding C2: a pair whose Binance
market is not confirmed never settles. CI runs all six.
Deploy and rollback order for later schema changes is in
[docs/postgres-runbook.md](docs/postgres-runbook.md#schema-migrations).

### `[rpc]`
| Field | Req | Description |
|---|---|---|
| `endpoint` | ✅ | Miden node gRPC URL (e.g. `https://rpc.devnet.miden.io`). Must match the network your account is provisioned on. |
| `timeout_ms` | ✅ | Per-RPC timeout in ms (e.g. `10000`). |

### `[solver]`
| Field | Req | Description |
|---|---|---|
| `account_id` | ✅ | Hex id of the solver's on-chain account. Must be a **0.15-format** id provisioned on the target network. |
| `keystore_path` | ✅ | Filesystem keystore **directory** holding the account's Falcon-512 key (see [Credentials](#credentials)). |
| `executor_store_path` | ✅ | miden-client store for the **executor** (signing) client. The solver account state lives here. |
| `ingest_store_path` | ✅ | miden-client store for the **keyless ingest** client. **Must be a distinct file** from the executor store. |
| `read_pool_size` | — | Concurrent PostgreSQL read connections. Default `4`. |
| `app_db_path` | removed | Former SQLite application database path. Ignored if still present; the application database is PostgreSQL (`SOLVER_DATABASE_URL`). |

### `[[pairs]]` (one block per trading pair)
| Field | Req | Description |
|---|---|---|
| `name` | ✅ | Human label, e.g. `"USDC-ETH"`. |
| `asset_x_faucet_id` | ✅ | Hex faucet id of token X. |
| `asset_x_binance_asset` | — | Binance asset code of X (e.g. `"ETH"`). The price API values X by the `<ASSET><valuation quote>` market; without it X has no price. |
| `asset_y_faucet_id` | ✅ | Hex faucet id of token Y. |
| `asset_y_binance_asset` | — | Binance asset code of Y (e.g. `"USDT"`). |
| `binance_symbol` | — | Approved Binance Spot symbol of the direct X/Y market (e.g. `"ETHUSDT"`); needs both asset codes. Without it the pair never clears internally. Orientation comes from Binance's listing. |
| `band_bps` | — | Bounded clearing price ([ADR 0007](docs/adr/0007-bounded-clearing-price.md)): the batch price may move up to this many basis points either side of the Binance mid, to the price that trades the most volume (then the one closest to the mid). Default `0` clears at the mid. At most `100`. The price API quotes with the same rule ([price API](docs/price-api.md#pairs-with-a-price-band)). |
| `reference_amount` | with a band | The size `/v2/pair-price` quotes at on a pair with a band: a decimal number of whole `asset_y` tokens, e.g. `"0.004"` ETH for about $10. Required when `band_bps` is above `0`. |
| `quote_ttl_ms` | — | This pair's quote freshness in milliseconds, 1 to 300,000; without it `binance.quote_ttl_ms`. The matcher and the price API both use it. |

### `[engine]`
| Field | Req | Default | Description |
|---|---|---|---|
| `pulse_interval_ms` | ✅ | — | Matcher tick interval. |
| `fetch_interval_ms` | ✅ | — | Chain sync interval (ingest + executor). |
| `clearing_fee_ppm` | — | `0` | Protocol fee and minimum eligibility edge in ppm. Clearing always uses a fresh, exact Binance midpoint. |
| `admin_port` | — | `3001` | Admin HTTP port (binds `127.0.0.1` only). |
| `obs_port` | — | `9090` | Observability HTTP port (binds `127.0.0.1` only). |
| `debug_mode` | — | `false` | Ignored since Miden 0.16 (miden-client removed debug mode); a warning is logged if set. |
| `readiness_freshness_secs` | — | `60` | `/readyz` returns 503 if the last successful sync is older than this. |
| `verify_interval_ms` | — | `5000` | In verification mode (cannot settle: no fee headroom, RPC or PostgreSQL down), how often the executor re-checks before accepting batches again. |
| `spend_watch_interval_ms` | — | `1000` | How often the spend watch asks the node whether watched order notes were spent ([docs/spend-watch.md](docs/spend-watch.md)). 100 to 2000. |
| `router_enabled` | — | `false` | Must remain disabled: the clearing matcher does not route notes externally. |

> The RFQ router library is retained for separate integration; the running solver uses only pair clearing. Historical design:
> [docs/external-liquidity-routing.md](docs/external-liquidity-routing.md). DEX-side
> integration + the `pswap-lp-sdk`: [docs/filler-integration.md](docs/filler-integration.md).

### `[binance]` — the price source

Binance Spot public market data is the solver's only price source
([ADR 0004](docs/adr/0004-binance-bookticker-prices.md)); no API key. Two readers
each stream every configured symbol's `<symbol>@bookTicker`; the publisher keeps
the highest update ID per symbol and publishes the exact midpoint
`(bid + ask) / 2`. The matcher clears a pair only while its quote is younger
than `quote_ttl_ms`; the price API applies the same TTL.

| Field | Req | Default | Description |
|---|---|---|---|
| `quote_ttl_ms` | ✅ | — | A quote is usable — for clearing, swap guidance and wallet prices alike — while `now − received_at < quote_ttl_ms` (local receipt time). At most `300000`: the TTL is what pauses clearing when both readers stall. |
| `max_spread_bps` | ✅ | — | Widest accepted spread `10_000 × (ask − bid) / mid`, inclusive. A wider or crossed quote makes the symbol invalid until a newer valid one. |
| `min_notional` | — | unset | Least displayed notional (`quantity × price`, in the symbol's quote asset, e.g. `"5000"`) on each side of a quote; a thinner side makes the quote invalid, so a one-lot top of book cannot set the price. Unset accepts any positive size. |
| `stream_endpoints` | — | `["wss://data-stream.binance.vision:443", "wss://stream.binance.com:443"]` | Stream base URLs (scheme and host only) of the two readers; logs and metrics name each reader by its endpoint. Different endpoints by default, so one endpoint failing does not take out both readers. Binance refuses some regions on the main endpoint (observed for the US); there, point both readers at the market-data endpoint. Plaintext `ws://` is accepted for loopback hosts only. |
| `rest_endpoint` | — | `https://data-api.binance.vision` | `exchangeInfo` checks (scheme and host only), one request per symbol. |
| `valuation_quote_asset` | — | `"USDT"` | The price API values each token by `<ASSET><QUOTE>`; the quote asset itself is worth 1. |
| `connect_timeout_ms` / `request_timeout_ms` | — | `10000` | Handshake and HTTP timeouts. |
| `idle_timeout_ms` | — | `60000` | Reconnect a stream with no frame at all; Binance pings every 20 s. |
| `data_idle_timeout_ms` | — | `60000` | Reconnect a stream that stays up but delivers no quote (a stalled backend keeps pinging). |
| `connection_lifetime_secs` | — | `82800` | Longest connection, below Binance's 24 h limit; each lasts a random 50–100% of it, so the readers renew apart. |
| `retry_min_ms` / `retry_max_ms` | — | `500` / `60000` | Jittered exponential backoff (each delay a random 50–100% of its step, capped) for reconnects and `exchangeInfo` retries. |
| `max_connection_attempts` | — | `30` | Connection attempts per 5 minutes, both readers together. Binance allows 300 per IP counted over every process behind that IP, so the sum across your processes must stay below 300 (each value 1–299). |
| `validation_timeout_secs` | — | `60` | How long startup retries failed `exchangeInfo` lookups before it fails. |
| `stable_connection_secs` | — | `60` | A connection that delivered a quote and lasted this long resets its reader's backoff, so a flapping endpoint keeps backing off. |
| `shutdown_timeout_ms` | — | `5000` | How long the feed's tasks get to stop at shutdown before they are aborted, so a stuck DNS lookup cannot hold the process. |
| `log_interval_secs` | — | `10` | Repeated feed warnings (rejected quotes, reconnects) are logged at most once per interval, with a count of the skipped ones. |

At startup every configured market is checked once through `exchangeInfo`,
and startup fails on any problem, with all of them listed, so the
configuration is fixed before the solver runs:

- a symbol Binance does not list, lists with other assets, or lists with spot
  trading disallowed. This includes the wallet-valuation market of every
  token with a Binance asset code, `<ASSET><valuation_quote_asset>` (e.g.
  `USDCUSDT`);
- a clearing pair whose token has no on-chain decimals yet (startup reads them
  from the database once ingest has fetched them);
- a lookup that cannot succeed (a wrong REST path, another bad request, an
  unreadable answer): startup fails at once;
- a lookup still failing for a temporary reason (a network failure or
  timeout, a rate limit, a Binance server error) at `validation_timeout_secs`:
  such lookups are retried with backoff until then.

A symbol in a temporary state (`BREAK`, `HALT`) is subscribed with a warning
instead: its book sends nothing until trading resumes, so the TTL pauses the
pair, and it resumes on its own. Markets are static configuration: a new market
means a change to `solver.toml` and a restart.

Binance's `serverShutdown` event, which precedes a disconnect, reconnects at
once; a connection that keeps answering pings but delivers no quote is replaced
after `data_idle_timeout_ms`.

**Devnet / local.** Faucet tokens have no Binance market of their own: map
them to real assets and price them on Binance's public **Spot Testnet**. It
has the same API and real symbols, needs no API key, and there is nothing to
run locally:

```toml
[binance]
stream_endpoints = ["wss://stream.testnet.binance.vision", "wss://stream.testnet.binance.vision"]
rest_endpoint = "https://testnet.binance.vision"
quote_ttl_ms = 30000   # testnet markets update only when their book changes
max_spread_bps = 100
```
`e2e provision` writes this section. Its prices are not yours to set, its
markets are quieter than Binance's (keep the TTL long), and it is reset from
time to time. For fixed prices, failure drills or offline work, run the bundled
mock (`crates/mock-binance`) and point both endpoints at it:

```bash
cargo run -p mock-binance --release -- \
  --market ETHUSDT=ETH/USDT:2718.65/2718.66 --market BTCUSDT=BTC/USDT:86369.99/86370
# change a quote at runtime / inspect them
curl "http://127.0.0.1:8089/set?symbol=ETHUSDT&bid=3000&ask=3000.5"
curl  "http://127.0.0.1:8089/markets"
```
```toml
[binance]
stream_endpoints = ["ws://127.0.0.1:8089", "ws://127.0.0.1:8089"]
rest_endpoint = "http://127.0.0.1:8089"
quote_ttl_ms = 30000
max_spread_bps = 100
```
**Don't point a mainnet solver at the testnet or a mock.**

### Environment variables
| Var | Description |
|---|---|
| `SOLVER_ADMIN_TOKEN` | Bearer token for `/admin/*`. **If unset, all admin routes return 404** (token management disabled). |
| `RUST_LOG` | Log filter. Default `info,solver=info`. Use `solver=debug` for per-tick matcher detail. |
| `LOG_FORMAT` | `pretty` (default) or `json` for log aggregators. |
| `SOLVER_CONFIG` | Config path (overridden by `--config`). |

---

## Credentials

The solver authenticates as `solver.account_id` using a **filesystem keystore**
— there is **no password, env var, or CLI secret**. At startup the executor
client is built with `FilesystemKeyStore::new(keystore_path)` passed as its
`authenticator` ([src/client_factory.rs](src/client_factory.rs)); when it
settles a batch it looks up the account's Falcon-512 key in that directory and
signs. The ingest client is built **keyless** and never signs.

You provision the account + key **out-of-band** before first run:
the account record must exist in `executor_store_path` and its key in
`keystore_path`. Use the `miden` CLI, or our harness:
`cargo run -p e2e --release -- provision` creates a wallet, writes the key into
the keystore, and emits a ready config.

> ⚠️ **The keystore directory is the solver's private key.** Anything that can
> read it can drain the solver. Restrict filesystem permissions, keep it off
> shared volumes, and back it up securely.

---

## Adding a trading pair

A "pair" is two tokens the solver tracks, priced by an approved Binance market.
Pairs and their markets are **static configuration** (restart to change) — add a
`[[pairs]]` block:
```toml
[[pairs]]
name = "ETH-USDC"
asset_x_faucet_id = "0x…eth_faucet"
asset_x_binance_asset = "ETH"
asset_y_faucet_id = "0x…usdc_faucet"
asset_y_binance_asset = "USDC"
binance_symbol = "ETHUSDC"
```

The admin API (requires `SOLVER_ADMIN_TOKEN`) registers a token at runtime, which
**subscribes ingest** to its notes. It accepts only a token mapped to a Binance
asset in `solver.toml` (others get `422`), since prices come from that file
alone:
```bash
curl -X POST http://127.0.0.1:3001/admin/tokens \
  -H "Authorization: Bearer $SOLVER_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"token_id":"0x…eth_faucet"}'
```
Other admin routes: `GET /admin/tokens` (list) and `DELETE /admin/tokens`
(remove) — same body shape, all Bearer-auth.

Once a configured pair's Binance market is confirmed and quoting, the matcher
clears crossing orders between the two tokens automatically.

---

## Observability

- `GET http://127.0.0.1:9090/health` — liveness (always 200 while the process is up).
- `GET http://127.0.0.1:9090/readyz` — readiness: 200 only if a PostgreSQL read answers, the writer still holds its ownership lock, the last sync is recent, and the spend watch finished a round within the same threshold; otherwise 503. The schema is verified once at startup.
- `GET http://127.0.0.1:9090/metrics` — Prometheus text counters and gauges for PostgreSQL operations, writer ownership, channel capacity, and matching ticks skipped under executor backpressure. For the Binance feed, per reader (`{reader="0"|"1",endpoint="…"}`, the position and endpoint in `stream_endpoints`): `solver_price_feed_connected`, `_connections_total`, `_frames_total`, `_discarded_frames_total`, `_rejected_quotes_total`; overall: `_reader_panics_total`, `_server_shutdowns_total`, `_publications_total`, `_conflicting_updates_total` (the two endpoints disagreed on one update ID), `_budget_waits_total` (attempts the shared connection budget delayed), `solver_price_feed_publish_delay_seconds`; per symbol: `solver_price_quote_valid{symbol}` (the newest update passed validation), `solver_price_quote_fresh{symbol}` (and is younger than the TTL — alert on this one), `solver_price_quote_age_seconds{symbol}`; and for the matcher `solver_matcher_price_skips_total{reason}` (`no_market`, `no_quote`, `invalid`, `stale`, `future_receipt`).
  Suggested alerts: `solver_price_quote_fresh == 0` for a configured symbol longer than a few TTLs; `solver_price_feed_connected == 0` on both readers; `solver_price_feed_conflicting_updates_total` rising (endpoint divergence); `rate(solver_matcher_price_skips_total{reason="stale"})` while orders wait.
  Settlements:
  - `solver_executor_settlement_refusals_total{code,attempt}`: submissions the node refused, by its error code. `code` is `expired`, `state_conflict` (notes spent or unknown, duplicate outputs, account state), `capacity`, `fee`, `auth_failed` (e.g. a note already spent on chain), `other_code`, `no_details` (bad proof, validator, stale key) or `local` (failed on our side, or on another call before the submission was sent). `attempt` is `first` or `resubmission`: a resubmission follows an unknown outcome or a restart, and its refusal can refuse a duplicate of our own first copy. The node's text is in the refusal's log line, at `warn`: a refusal is an expected outcome counted here, and `error` is kept for problems no counter reports.
  - `solver_executor_settlements_dropped_total{unconfirmed_maker_input}`: settlements the node accepted that never reached a block (a node restart, a dropped parent transaction), counted once their release commits. It counts only submissions the client recorded as accepted, so it is a lower bound: one accepted while the client failed to record it counts as `expired` below. `unconfirmed_maker_input="true"` when the settlement spent a maker order that went live at accept and whose note was not seen yet ([ADR 0008](docs/adr/0008-maker-orders-live-at-accept.md)).
  - `solver_executor_settlement_conflicts_total{kind}`: first refusals that were state conflicts, by what the node's text says: `unknown_notes`, `unknown_notes_unmatched` (unknown notes, but no ID in the text is ours), `mempool_nullifiers`, `account_mismatch`, `duplicate_outputs`, `unreadable`.
  - `solver_executor_inputs_bounced_total{reason}`: inputs that failed settlements released back to the book (before the maker cancel check), with `reason` one of `refused`, `dropped` or `expired` (never recorded as accepted, validity window passed).

  Health and pipeline, read from memory (no database); the ops agent's checks use these:
  - `solver_matcher_ticks_total` (stops moving if the matcher stalls), `solver_chain_last_sync_timestamp_seconds`, and `solver_build_info{version,commit}` (`commit` from `SOLVER_GIT_COMMIT` at build time, else `unknown`).
  - `solver_settlements_confirmed_total`, and `solver_settlements_released_total{cause}` (`refused`, `dropped`, `expired`, `not_sent`): one per settlement. `not_sent` is a settlement that never reached the node because the solver stopped while proving it ([ADR 0010](docs/adr/0010-reserve-before-proving.md)); a failed proof counts once, in `solver_executor_failed_before_submit_total{step="prove"}`.
  - `solver_settlement_duration_seconds` (histogram; buckets 5, 10, 20, 30, 45, 60, 90, 120, 300 and 600 s): how long each confirmed settlement took, from when the executor prepared it to its confirmation. A settlement recovered after a restart counts from the restart. The ops agent's settlement time objective reads the 60 s bucket.
  - `solver_executor_failed_before_submit_total{step,cause}`: settlements that failed before submission. `step` is `build`, `execute` or `prove`; `cause` is `rpc` (a node call failed, and the orders go straight back) or `other` (the same composition would fail again; its orders are held back with a growing delay).
  - `solver_matcher_oldest_matched_order_age_seconds`: how long ago the matcher first chose the order, matched longest ago, that has still not settled. The clock runs while the order is in flight, or back in the book and chosen again; it stops when the order leaves the book, or when it is back and a clearing tick does not choose it. 0 when there is none.
  - `solver_executor_oldest_unfinished_age_seconds`: how long the executor has held its oldest unfinished work: a settlement waiting for its outcome, batches held while it verifies it can settle (node, fee, database), or the batch it is working on. 0 when there is none. Both ages live in memory and start again after a restart.
  - `solver_fee_balance_base_units`, `solver_fee_base_fee_base_units` and `solver_fee_checked_timestamp_seconds`: what the last fee headroom check saw. Absent before the first check, and on a chain that charges no fee (no fee parameters, or a base fee of 0), where the check stops early.
  - `solver_matcher_tick_duration_seconds` (histogram; buckets 1, 2, 5, 10, 20, 50, 100, 200, 500 ms, 1, 2 and 5 s): how long each matching tick took, from the time it was due (so a tick that starts late counts its wait) to its end (queued updates, expiry, clearing, routing). Compare it with the public API idle and loaded to see whether wallet traffic slows matching.
  - Price API (public, own thread): `solver_price_api_open_connections`, `solver_price_api_refused_connections_total` (closed at accept because the cap was reached), `solver_price_api_max_connections` (the cap in force: `engine.price_query_max_connections`, lowered at start if the open-file limit leaves less than it plus 256 descriptors for the rest of the solver), `solver_price_mirror_backlog` (order states the matcher sent to the API's book copy that quotes cannot see yet: up to one 250 ms round while the copy keeps up; it grows while it falls behind, stalls or has stopped), and `solver_price_mirror_digest_mismatches_total` (batches after which a pair in the copy had a check value other than the matcher's; any is a bug: nothing repairs the copy, so a pair out of step counts again with each batch that touches it, and is logged at ERROR once).
  - Wallet orders (docs/wallet-orders.md): on a quote host, `quote_order_link_linked` (1 while a solver's order link is up). Their spends, and our private remainders', are the spend watch's.
  - Quote feed (`[quote_feed]`, docs/quote-feed.md): `solver_quote_feed_connected{endpoint}` (1 while a connection to that quote host is open), `solver_quote_feed_connects_total{endpoint}`, `solver_quote_feed_up` (1 while the feed thread's round loop runs; 0 means the book copy stopped moving), `solver_quote_feed_disconnects_total{endpoint,reason}` (`connect_failed`, `write_stalled`: no progress writing for 5 s, `write_failed`: the quote host closed or reset it, `overflowed`: it fell 250,000 order states behind, `panicked`: the writer was restarted), `solver_quote_feed_sent_bytes_total`, `solver_quote_feed_writes_total` and `solver_quote_feed_snapshots_total` (one per connection). The book copy behind `solver_price_mirror_backlog` now lives on the quote feed's thread, which runs whether or not sending is on.
  - `solver_price_quote_mid{symbol}`: the mid the matcher clears at. Maker intake: `solver_maker_intake_queue_depth{queue}`, `solver_maker_intake_full_total{queue}`, `solver_maker_open_streams`. Counted every 5 minutes, `solver_maker_crossed_open_pairs`: crossed pairs of a maker's open orders at their submitted prices, which self-trade prevention at submit (ADR 0009) leaves none of; anything above 0 is a bug (the runbook lists them). Absent until a count succeeds, and after a failed one.

  - Spend watch ([docs/spend-watch.md](docs/spend-watch.md)): `solver_spend_watch_last_round_timestamp_seconds` (when the watcher last finished a round in which every check worked, new notes' first checks included; `/readyz` turns 503 once it is older than `readiness_freshness_secs`), `solver_spend_watch_checked_block` (the chain tip the last round checked to), `solver_spend_watch_watched` (notes watched), `solver_spend_watch_inbox` (watches sent but not read yet; it should stay near 0), `solver_spend_watch_spends_found_total` (watched notes found spent, each once, whoever wrote it first) and `solver_spend_watch_node_errors_total` (rounds the node failed; the next round repeats them).
  - `solver_orders_spent_total{source}`: orders changed to spent (counted when the write commits), by the path that wrote it first: `watcher`, `ingest` (its own sync reports every spend of a note it found by tag, our own fills of public orders included), `executor` (a check while confirming or releasing a settlement) or `startup`.

  Suggested alerts: the oldest unfinished age over a few minutes (the executor is stuck; nothing settles); the oldest matched age over a few minutes while settlements still confirm (one order keeps failing); matched orders waiting and no confirmation in 10 minutes; failures (released plus failed before submission) over a quarter of attempts in 10 minutes.

  Maker gateway, published by the maker-note watcher after each successful round, so a scrape reads no database; absent when the gateway is disabled:
  - `solver_maker_watcher_synced_block` and `solver_maker_watcher_block_read_age_seconds`: the chain tip the last successful round read, and how long ago that round started reading the chain (counted from the watcher's start until the first one succeeds).
  - `solver_maker_watcher_round_seconds`: how long the last successful round took, from reading the pending notes to committing its decisions. It depends on the pending notes only (one note lookup per `note_ids_limit` of them), not on uptime.
  - `solver_maker_pending_lineages` and `solver_maker_oldest_pending_lineage_age_seconds`: submitted orders whose note the watcher has not resolved yet, and the age of the oldest by the database clock.
  - `solver_maker_unconfirmed_orders`, `solver_maker_oldest_unconfirmed_order_age_seconds` and `solver_maker_waiting_orders`: of those, orders that went live at accept and can still trade, wait or settle (not cancelled by their maker), the oldest one's age, and those waiting out of the book for their note. The solver refuses to start with the gateway off while the first is above 0.
  - `solver_maker_watcher_unobserved_notes`: notes the last round could not read the node's answer for; they are retried every round, each alone.

  Calls and books, per maker:
  - `solver_gateway_requests_total{method,code,maker_id}`: every gateway call, counted once when its handler answers. `method` is the RPC in snake case (`submit_order`, `cancel_all`, `cancel_order`, `heartbeat`, `stream_events`, `list_active_maker_orders`, `get_command`); `code` is the gRPC code in snake case (`ok`, `invalid_argument`, `unauthenticated`, `already_exists`, `unavailable`, ...); `maker_id` is `unknown` until an API key is accepted. Submits that went through are `submit_order` with `ok` (an exact retry counts again); a stream counts when it opens. A request the server refuses before the handler (for example over the size limit) is not counted.
  - `solver_maker_live_orders{maker_id}`: the maker's orders the matcher can choose now (in the book, not in a settlement, not expired), counted at most once a second. A maker seen since start stays listed, at 0 once it has none.
  - `solver_matcher_orders_on_unconfigured_pairs`: orders in the book on a pair with no `[[pairs]]` block, counted at most once a second. Makers cannot place these (the gateway refuses the pair); they are users' public orders that internal clearing never fills. No pair label: anyone can mint a token.

  Admin changes (adding or removing a token, creating a maker, issuing or revoking a key) each log one `info` line, `admin change`, with its action, from `solver::admin`; the key itself is never logged. Nothing else in that module logs at `info`, so a log counter can alert on them.

  Self-trade prevention at submit ([ADR 0009](docs/adr/0009-self-trade-prevention-at-submit.md)), per maker (`{maker_id}`), counted after each intake commit: `solver_maker_stp_on_submit_cancels_total{loser}` (`older`: an order cancelled by a crossing submit with a higher seq, including one held by a settlement, which that settlement may still fill; `entering`: a submit that lost to a newer crossing order, which it arrived after or in the same round as), `solver_maker_submits_dead_on_arrival_total{reason}` (`cancelled`, `cut_off`: a submit its maker had already stopped) and `solver_maker_stp_newer_rows_total` (orders of the maker on the pair with a higher seq than a submit's, read by its round beyond the round's own: a steady trickle is normal with several senders or retries). A submit with more than 1,000 of its maker's orders on the pair above its seq is refused with `FAILED_PRECONDITION` before it is claimed (counted in `solver_gateway_requests_total{method="submit_order",code="failed_precondition"}`), so one round never reads a long history: the sign of a seq counter gone backwards. `solver_maker_submits_near_expiry_total` counts, for every accepted submit (a replayed reply is not counted again), one with less than `maker_settlement_buffer_ms` left before its expiry: accepted, never chosen. `solver_executor_reservation_stopped_input_total` counts reservations refused because an input got a stop row after the matcher chose it (a `CancelOrder` or self-trade prevention), not a `CancelAll` cutoff. Per-maker counters appear at their first increment.

  Live at accept, per maker (`{maker_id}`), counted after each commit: `solver_maker_live_at_accept_total`, `solver_maker_accept_fallbacks_total{reason}` (`watcher_stale`), `solver_maker_unknown_notes_named_total`, `solver_maker_sent_to_waiting_total`, `solver_maker_waiting_returned_total`, `solver_maker_cap_cancels_total`, `solver_maker_unreadable_cancels_total` (closed after the node's answer for their note did not decode for the cap's window) and `solver_maker_unconfirmed_activations_total{via}` (`watcher`, `settlement`). Alerts for these are in the [runbook](docs/postgres-runbook.md#maker-orders-live-at-accept).

  Suggested alerts: `solver_maker_watcher_block_read_age_seconds > 30` for 2 minutes (no successful watcher round); `solver_maker_watcher_round_seconds > 2` for 10 minutes and `increase(solver_maker_accept_fallbacks_total{reason="watcher_stale"}[10m]) > 0` (rounds too slow for orders to go live at accept); `changes(solver_maker_watcher_synced_block[5m]) == 0` (the chain or the watcher's view of it is stuck); `solver_maker_pending_lineages` growing for an hour (submissions whose note never lands are never cleaned up; the oldest age then stays high); `increase(solver_executor_settlements_dropped_total[10m]) > 0` (each drop stalls our settlements for about 20 blocks).

---

## Price-query API

A **public, read-only** HTTP endpoint for wallets to fetch a token's current
price by faucet id (for swap UIs). It runs on its **own OS thread** (isolated
from the fund-handling matcher), serves only **registered** tokens, and is
bound to `127.0.0.1` by default (`price_query_bind`).

```bash
GET /v1/price/{faucet_id}?precision=&allow_stale=
GET /v1/prices?ids=<faucet_a>,<faucet_b>          # → { "<faucet_id>": {…}, … }
GET /v2/pairs                                     # tokens and pairs the solver swaps
GET /v2/pair-price?offered_faucet=&requested_faucet=
GET /v2/swap-eta?offered_faucet=&offered_amount=&requested_faucet=&requested_amount=&min_fill_step=
GET /v1/swap-eta?offered_faucet=&offered_amount=&requested_faucet=&requested_amount=   # frozen
GET /livez                                        # health checks for a load balancer
GET /readyz
```
```jsonc
// GET /v1/price/0x8fe0…?precision=4
{ "faucet_id":"0x8fe0…", "ticker":"ETH", "vs_currency":"usdt",
  "price":"2718.6550",   // price of ONE WHOLE token; value a base-unit amount via (units / 10^decimals) * price
  "precision":"4",       // decimals of the PRICE number (config `price_precision` or ?precision=full|0-18)
  "decimals":8,          // the TOKEN's on-chain decimals (null if unknown at startup) — distinct from `precision`
  "as_of":1781896971, "stale":false, "source":"binance" }
```
- **404** unknown faucet · **503** `no_market` (no Binance market configured for
  the token — nothing to retry), `no_price` (its market has no valid quote right
  now), or `stale` (quote at least `quote_ttl_ms` old; pass
  `?allow_stale=true` to get a 200 with `stale:true`) · **400** bad faucet id /
  precision / over-`price_query_max_batch`.
- A token's price is the exact Binance midpoint of `<ASSET><QUOTE>` (its
  `asset_*_binance_asset` against `[binance].valuation_quote_asset`, default
  USDT); the quote asset itself is `1`. `decimals`/`ticker` are fetched on-chain
  when ingest registers the config tokens at boot. The price API loads the
  registered tokens **once at startup** and keeps them in memory, so requests
  never read PostgreSQL. A registration change (admin API, or a token added to
  `solver.toml`) and metadata a failed boot fetch missed show after a restart;
  removing a token from `solver.toml` does not unregister it.
- `/v2/pairs` lists the tokens and pairs the solver swaps (static until a
  restart). `/v2/pair-price` and `/v2/swap-eta` are the swap flow: the price to
  build an ask from, then the solver's verdict on that order. `/v1/swap-eta` is the
  original check, frozen. See `docs/price-api.md`.
- **CORS** is enabled (any origin, GET) so browser wallets / extensions can
  fetch it cross-origin. Front it with HTTPS in production — browsers block
  `http://` calls from an `https://` page (mixed content).
- Versioned: the swap model lives under `/v2`; `/v1` keeps answering as it always has, so existing clients do not break.
- See the `[engine]` price-query knobs in `solver.toml.example`.

---

## Testing

```bash
cargo test -p solver               # unit tests (integration tests are #[ignore]d; see CI)
SOLVER_TEST_DATABASE_URL='postgresql://…' cargo test -p solver --lib -- --ignored --test-threads=2
cargo test -p consume-script       # MASM script compiles + behaves
```
- **Random books:** `crates/solver/src/clearing/matching/tests/rounding_props.rs`
  clears 2,000 seeded random books and checks every plan: the solver never pays
  out more than the notes release, and every fill stays inside its order's
  limits.
- **Price-query API** (`crates/solver/src/price_api/tests.rs`, `axum-test`):
  end-to-end cases, in memory (the API reads no database):
  `cargo test -p solver price_api` —
  - **Registered-vs-priced:** unregistered faucet → `404`; registered but no
    price yet → `503` (not a misleading 404).
  - **Faithful price:** a sub-$1 value (`0.0034`) is preserved at `full`, never
    rounded to `0.00`.
  - **Precision:** `?precision=2` rounds half up to 2 dp; `0` → an
    integer; `18` is accepted; `19`, `-1`, and garbage → `400`; omitting the
    param falls back to the configured `price_precision` default.
  - **Token decimals & ticker:** served from the registered tokens loaded at
    startup; `null` (never a fabricated default) when the on-chain fetch had
    not landed.
  - **Staleness fails closed:** a quote at least the TTL old → `503`, unless
    `?allow_stale=true` (then `200` with `"stale":true`).
  - **Batch (`/v1/prices`):** returns a map, caps the id count (`> max_batch` →
    `400`), and omits unknown, unpriced and stale ids (empty `ids` → empty map).
  - **Surface hardening:** malformed faucet id → `400` with a JSON error body;
    routes are `/v1`- or `/v2`-scoped (no prefix → `404`) and GET-only (`POST` → `405`).
- **Binance price feed** (`crates/solver/src/price/binance`): exact midpoint,
  orientation, spread and TTL boundaries (incl. proptests), and the feed's two
  readers against `mock-binance` — reconnects, `Retry-After`, invalid quotes,
  frame limits, a blocked caller thread, reader panics. A live check against
  Binance's public endpoints:
  `cargo test -p solver --lib live_binance -- --ignored --nocapture`.
- **Live devnet end-to-end:** see [crates/e2e/README.md](crates/e2e/README.md)
  (`provision → load → run`, verifies on-chain settlement). The price API was
  also verified live on devnet — the ingest thread fetched MTA's on-chain
  `decimals=8`/`ticker=MTA`, and `GET /v1/price/<MTA>?precision=4` returned the
  served price with those fields.

---

## Running it

```bash
# 1. Build the binary.
cargo build --release --bin solver-bin

# 2. Provision a solver account + keystore on the target network (one-time).
#    Easiest: the e2e harness (also funds it + writes a config):
cargo run -p e2e --release -- provision
#    …or provision with the `miden` CLI and note the account id + keystore dir.

# 3. Create and fill the config.
cp solver.toml.example solver.toml
#    Set: [rpc] endpoint/timeout; [solver] account_id + the keystore/3 store
#    paths; one or more [[pairs]] with faucet ids, Binance asset codes and
#    the approved binance_symbol; [engine] intervals/ports; [binance]
#    quote_ttl_ms + max_spread_bps. (See the Configuration tables above.)

# 4. Provide secrets via env (admin token enables runtime token management).
export SOLVER_ADMIN_TOKEN="$(openssl rand -hex 32)"

# 5. Run.
./target/release/solver-bin --config solver.toml
#    (or: SOLVER_CONFIG=/path/solver.toml ./target/release/solver-bin)

# 6. Verify it's live and synced.
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9090/readyz   # 200
```

The solver now watches its configured pairs, matches crossing orders, and
settles them on-chain. Watch progress with `RUST_LOG=solver=info` (look for
`ingested PSWAP orders`, `matcher produced batch`, `batch executed successfully`).
Shut down with Ctrl-C (graceful: in-flight work drains before exit).

### Upgrading from Miden 0.17 (one-time)

The solver runs miden-client 0.19. A client store written by 0.17 does not open
in 0.18 or later: the client caches the node's RPC limits in the store's
`settings` table, and 0.18 added a field to that value. The client reads it first
and stops with `failed to deserialize data from the store`. Every other record
(accounts, notes, transactions) reads as it is. The cached limits are only a copy
of what the node reports, so delete that one row and the client fetches them again
on its first sync.

The remote prover (`[rpc] prover_endpoint`) must run 0.19 too. The executor sends it
the transaction inputs, which carry the reference block header, and that header holds
the network's validator set. A prover built on 0.17 refuses a quorum smaller than the
validator count, so it fails every request against current mainnet blocks with
`quorum is 2 but must equal the validator count of 3`, even once the solver syncs.

Do this once, with the solver stopped, before the first start on 0.19:

```bash
# 0. Confirm the prover endpoint runs 0.19, and run one settlement on testnet
#    through the same prover_endpoint.

# 1. Stop the solver (Ctrl-C or the service manager; in-flight work drains).

# 2. Back up the client stores, with their -wal/-shm files if present.
#    EXECUTOR = [solver] executor_store_path, INGEST = [solver] ingest_store_path.
for store in "$EXECUTOR" "$INGEST"; do
  [ -f "$store" ] && cp -p "$store"* /path/to/backup/
done

# 3. Delete the cached RPC limits in each store (needs the sqlite3 CLI,
#    e.g. `apt-get install sqlite3`).
for store in "$EXECUTOR" "$INGEST"; do
  [ -f "$store" ] && sqlite3 "$store" \
    "DELETE FROM settings WHERE scope = 0 AND name = 'rpc_limits';"
done

# 4. Start the 0.19 binary, check it is synced (step 6 above), and that the
#    first settlement confirms (`batch executed successfully` in the log).
```

If step 3 is skipped, the solver does not start: the executor or ingest client
fails with `failed to deserialize data from the store`. Stop it, run step 3, and
start it again. No PostgreSQL migration is needed.

### The maker watcher keeps no client store (one-time cleanup)

Before this version, the maker watcher kept its own client store,
`"$INGEST.maker.sqlite3"` (`INGEST` = `[solver] ingest_store_path`). It only grew,
and each round got slower with it ([#139](https://github.com/inicio-labs/solver/issues/139)).
The watcher now asks the node about each pending note directly and keeps nothing
between rounds, so the file is no longer opened. Once the new version has started
and `solver_maker_watcher_round_seconds` is low, delete it:

```bash
rm -f "$INGEST.maker.sqlite3" "$INGEST.maker.sqlite3-wal" "$INGEST.maker.sqlite3-shm"
```

Nothing is lost: pending orders are re-read from PostgreSQL on every round.
