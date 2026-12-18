//! Top-level entry point: takes a [`ClientFactory`] + parsed config, wires up
//! the full pipeline across the main thread and the worker threads (the
//! README's execution model lists them) and runs until shutdown.
//!
//! L2 threading model: `Client<AUTH>` is `!Send`, so each client lives on its
//! own OS thread (own `current_thread` runtime + `LocalSet`), built there via
//! the factory. The `Send` services (matcher, admin, obs) stay on the caller's
//! LocalSet — the "main coordination thread". The Binance price feed has its
//! own thread so a long clearing pass cannot stall its sockets. They are
//! connected only by `Send` channels.
//!
//! Lives in the library so `main.rs` stays tiny — its only jobs are to load
//! `solver.toml`, construct a `ClientFactory`, set up the Ctrl-C handler, and
//! hand off to `start`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use miden_protocol::account::AccountId;
use thiserror::Error;
use tokio::sync::{oneshot, watch};
use tokio::task::LocalSet;
use tokio_util::sync::CancellationToken;

use crate::book_feed::QuoteBook;
use crate::client_factory::ClientFactory;
use crate::config::SolverConfig;
use crate::db;
use crate::matcher::ClearingRuntime;
use crate::pipeline::{self, PipelineConfig};
use crate::price::{spawn_price_feed_thread, FeedMetrics};
use crate::swap_eta::RememberedPrices;
use crate::types::TokenId;

#[derive(Debug, Error)]
#[error("critical solver worker stopped unexpectedly")]
struct CriticalWorkerStopped;

const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(15);

/// Worker OS threads, named for the shutdown log.
type Workers = Vec<(&'static str, std::thread::JoinHandle<()>)>;

/// Join every worker thread, bounded by [`SHUTDOWN_DEADLINE`].
async fn join_threads(threads: Workers) -> Result<()> {
    let joined = tokio::task::spawn_blocking(move || {
        let mut failed = false;
        for (name, handle) in threads {
            if let Err(error) = handle.join() {
                tracing::error!(thread = name, ?error, "solver worker panicked");
                failed = true;
            }
        }
        if failed {
            Err(anyhow!("a solver worker panicked during shutdown"))
        } else {
            Ok(())
        }
    });
    tokio::time::timeout(SHUTDOWN_DEADLINE, joined)
        .await
        .context("solver workers did not stop within fifteen seconds; supervisor must restart")?
        .context("solver worker join task stopped")?
}

/// After a startup failure: stop and join the threads started so far, so
/// nothing outlives `start`, and return `error`.
async fn abort_startup(
    cancel: &CancellationToken,
    threads: Workers,
    error: anyhow::Error,
) -> anyhow::Error {
    cancel.cancel();
    if let Err(join_error) = join_threads(threads).await {
        tracing::error!(%join_error, "solver workers did not stop cleanly");
    }
    error
}

/// Wait for a worker thread's readiness report.
async fn ready(rx: oneshot::Receiver<Result<()>>, thread: &str) -> Result<()> {
    rx.await.unwrap_or_else(|_| {
        Err(anyhow!(
            "{thread} thread exited before signalling readiness"
        ))
    })
}

/// Long-running tasks of a client thread, named for the shutdown log.
pub(crate) type ClientTasks = Vec<(&'static str, tokio::task::JoinHandle<()>)>;

/// Readiness of a client thread, reported once its setup finished.
pub(crate) type ClientReady = oneshot::Receiver<anyhow::Result<()>>;

/// Run a `!Send` Miden client on its own OS thread. `setup` builds the client
/// and spawns its tasks; its result is reported on the returned readiness
/// channel. The thread then supervises those tasks: if one exits on its own
/// (not via `cancel`), the whole solver shuts down, because nothing else would
/// notice a dead ingest or executor.
pub(crate) fn spawn_client_thread<S, F>(
    name: &'static str,
    cancel: CancellationToken,
    setup: S,
) -> anyhow::Result<(std::thread::JoinHandle<()>, ClientReady)>
where
    S: FnOnce() -> F + Send + 'static,
    F: std::future::Future<Output = anyhow::Result<ClientTasks>>,
{
    let (ready_tx, ready_rx) = oneshot::channel();
    let thread = std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            run_on_local_runtime(name, async move {
                let tasks = match setup().await {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                let _ = ready_tx.send(Ok(()));
                supervise(tasks, &cancel).await;
            });
        })
        .with_context(|| format!("spawn {name} thread"))?;
    Ok((thread, ready_rx))
}

/// Wait for cancellation or the first task to exit, then stop and drain every
/// task inside this runtime, so the `!Send` client they share is dropped here
/// rather than by `LocalSet::drop` after the runtime is gone (which panics).
async fn supervise(tasks: ClientTasks, cancel: &CancellationToken) {
    let aborts: Vec<_> = tasks.iter().map(|(_, task)| task.abort_handle()).collect();
    let mut running = tokio::task::JoinSet::new();
    for (name, task) in tasks {
        running.spawn_local(async move {
            let _ = task.await;
            name
        });
    }
    tokio::select! {
        _ = cancel.cancelled() => {}
        Some(Ok(name)) = running.join_next() => {
            tracing::error!(task = name, "client task exited unexpectedly; triggering shutdown");
            cancel.cancel();
        }
    }
    for abort in aborts {
        abort.abort();
    }
    while running.join_next().await.is_some() {}
}

/// Build a `current_thread` tokio runtime + `LocalSet` and run `fut` to
/// completion on it. Used as the body of each client OS thread so the `!Send`
/// `Client` it constructs never crosses a thread boundary.
pub(crate) fn run_on_local_runtime<F: std::future::Future<Output = ()>>(thread_name: &str, fut: F) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(thread = thread_name, error = %e, "failed to build thread runtime");
            return;
        }
    };
    let local = LocalSet::new();
    local.block_on(&rt, fut);
}

/// Wire up the full solver pipeline and run until shutdown.
///
/// **Must be called from within a `tokio::task::LocalSet` context.** Internally
/// uses `spawn_local` for all tasks because `Client<FilesystemKeyStore>` is
/// `!Send` (upstream `Arc<dyn Trait>` fields without `Send + Sync` bounds).
///
/// Owns: DB pool, all pipeline tasks, the Binance price-feed thread, and the
/// ingest and executor client threads (each builds its own Miden client).
///
/// Reads from env:
/// - `SOLVER_ADMIN_TOKEN` — bearer token for admin endpoints. When unset, admin
///   routes return 404 (server still binds for symmetry with handles).
///
/// Exposes (all 127.0.0.1 only):
/// - `admin_port` — auth-gated GET/POST/DELETE for token registry.
/// - `obs_port`   — auth-free `GET /health` (liveness) and `GET /readyz`
///   (readiness, gated on DB reachability + `last successful sync` age).
pub async fn start(
    factory: Arc<dyn ClientFactory>,
    solver_id: AccountId,
    config: SolverConfig,
    cancel: CancellationToken,
) -> Result<()> {
    // Internal worker failure must not look like an operator-requested stop.
    // Cancelling this child stops the pipeline without cancelling its parent.
    let shutdown_requested = cancel;
    let cancel = shutdown_requested.child_token();
    // 1. DB pool, shared by the pipeline, the executor and the maker gateway
    //    (the price API reads it once, at startup).
    let writer_url = std::env::var("SOLVER_DATABASE_URL")
        .context("set SOLVER_DATABASE_URL for the PostgreSQL application database")?;
    let reader_url = std::env::var("SOLVER_READ_DATABASE_URL")
        .context("set SOLVER_READ_DATABASE_URL for the PostgreSQL read-only role")?;
    let app_name = format!("solver/{}", solver_id.to_hex());
    let db_pool = db::DbPool::open(
        writer_url,
        reader_url,
        config.solver.read_pool_size,
        app_name,
    )
    .await
    .context("open PostgreSQL application database")?;
    let db_fatal = db_pool.fatal_token();

    // Orders that went live at accept are capped and activated by the maker
    // gateway's watcher. Without it they would trade unchecked, and waiting
    // ones would never return (ADR 0008).
    if !config.engine.maker_gateway_enabled {
        let unconfirmed = db_pool
            .read(db::maker_db::unconfirmed_count_tx)
            .await
            .context("count maker orders that went live at accept")?;
        if unconfirmed > 0 {
            anyhow::bail!(
                "{unconfirmed} maker order(s) went live at accept and still lack their note, \
                 but engine.maker_gateway_enabled is false: enable the gateway, or stop the \
                 solver and run `solver-bin cancel-unconfirmed` first"
            );
        }
    }

    // 2. Env-sourced secrets.
    let admin_token = std::env::var("SOLVER_ADMIN_TOKEN").ok();
    if admin_token.is_none() {
        tracing::warn!(
            "SOLVER_ADMIN_TOKEN not set — admin endpoints disabled (all /admin/* paths return 404). \
             Set this env var to enable token registration without a restart."
        );
    }

    // 3. Binance markets from config: faucet asset codes, approved clearing
    //    symbols, wallet valuation. `SolverConfig::load` already validated the
    //    mapping; the feed checks every market against `exchangeInfo` once,
    //    and startup waits for that check (step 13).
    let market_plan = config
        .market_plan()
        .context("invalid Binance market configuration")?;
    // A band lets the pair's batch price move off the mid (ADR 0007).
    for pair in config
        .pairs
        .iter()
        .filter(|pair| pair.binance_symbol.is_some())
    {
        let quote_ttl_ms = pair
            .quote_ttl_ms
            .unwrap_or(config.binance.quote_ttl.as_millis() as u64);
        tracing::info!(
            pair = %pair.name,
            band_bps = pair.band_bps,
            quote_ttl_ms,
            reference_amount = pair.reference_amount.as_deref(),
            "pair clearing rules"
        );
    }

    // 4. Configured tokens to register. A pair with an approved Binance symbol
    //    clears internally; the matcher reads its price from the snapshot.
    let initial_tokens: Vec<TokenId> = config
        .faucet_pairs()
        .context("invalid pair faucet ids")?
        .into_iter()
        .flat_map(|(x, y)| [x, y])
        .collect();

    // 5. Each Miden client is built on its own OS thread below (a `!Send`
    //    `Client` cannot cross threads); `factory` carries only `Send` config.

    // 6. Build the channels and observability state. The shared `last_sync` atomic is
    //    initialised to `now()` here so /readyz is healthy during the boot
    //    grace period before the first sync completes.
    let channels = pipeline::create_channels();
    let feed_metrics = Arc::new(FeedMetrics::new(config.binance.stream_endpoints.clone()));
    let obs_state = crate::obs::ObsState::new(
        db_pool.clone(),
        config.engine.readiness_freshness_secs,
        channels.book_tx.clone(),
        channels.exec_tx.clone(),
        channels.prices_rx.clone(),
        feed_metrics.clone(),
    );
    let last_sync_handle = obs_state.last_sync_handle();
    let spend_watch_handle = obs_state.spend_watch_handle();

    // 7. Build the PipelineConfig.
    let binance_tokens = market_plan.tokens().collect();
    // Makers quote only pairs that clear internally. Startup fails unless
    // Binance confirms every one of them.
    let maker_markets = market_plan
        .clearing_pairs()
        .map(|(x, y)| crate::maker::market_key(x, y))
        .collect();
    let pipeline_config = PipelineConfig::new(
        &config.engine,
        db_pool.clone(),
        initial_tokens,
        binance_tokens,
        admin_token,
        cancel.clone(),
    );

    // 8. DB-only boot work (no client) on this thread.
    pipeline::prepare_db(&pipeline_config)
        .await
        .context("prepare_db")?;

    let (clearing_bootstrap, bootstrap_rx) = tokio::sync::oneshot::channel();
    let routing = config.engine.router_enabled.then(|| {
        crate::router::Routing::new(
            channels.quotes_rx.clone(),
            channels.route_tx.clone(),
            config.engine.router_inflight_ttl_ms,
        )
    });
    let clearing = ClearingRuntime {
        bootstrap: bootstrap_rx,
        routing,
        prices: channels.prices_rx.clone(),
        config: crate::clearing::ClearingConfig {
            protocol_fee_ppm: config.engine.clearing_fee_ppm,
            ..crate::clearing::ClearingConfig::default()
        },
        maker_settlement_buffer_ms: config.engine.maker_settlement_buffer_ms,
    };

    // 9. Spawn the `Send` services (matcher, admin) on THIS thread's
    //     LocalSet — the main coordination thread.
    let core = pipeline::spawn_core_services(
        &pipeline_config,
        channels.book_rx,
        channels.exec_tx,
        channels.feed_tx,
        channels.subscribe_tx,
        clearing,
    );

    // 10. Observability server (Send; on the main thread).
    let obs_port = config.engine.obs_port;
    let obs_cancel = cancel.clone();
    let obs_router = obs_state.router();
    let obs_handle = tokio::task::spawn_local(async move {
        let listener = match tokio::net::TcpListener::bind(format!("127.0.0.1:{obs_port}")).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(error = %e, port = obs_port, "failed to bind observability port");
                return;
            }
        };
        if let Err(e) = axum::serve(listener, obs_router)
            .with_graceful_shutdown(async move { obs_cancel.cancelled().await })
            .await
        {
            tracing::error!(error = %e, "observability server failed");
        }
    });

    // 11. INGEST THREAD (keyless) and 12. EXECUTOR THREAD (keystore): each
    //     gets its own OS thread with a `current_thread` runtime + `LocalSet`;
    //     the `!Send` `Client` is built on-thread and never crosses a boundary.
    //     Both report readiness (or a build/spawn error) on a oneshot so a
    //     startup failure surfaces at the gate below instead of dying silently
    //     in a detached thread. The thread bodies live next to the code they
    //     run — `crate::ingest` / `crate::executor`.
    // The spend watch's door opens before ingest's boot sends it every open
    // order; the watcher thread drains it once started below.
    let spend_inbox = db_pool
        .spend_door()
        .open()
        .ok_or_else(|| anyhow!("spend watch door already open"))?;
    let (ingest_thread, ingest_ready_rx) = crate::ingest::spawn_ingest_thread(
        factory.clone(),
        db_pool.clone(),
        cancel.clone(),
        channels.book_tx.clone(),
        channels.subscribe_rx,
        Duration::from_millis(config.engine.fetch_interval_ms),
        last_sync_handle,
        solver_id,
        clearing_bootstrap,
    )?;
    // Finish durable-note recovery and book hydration before the executor can
    // confirm/reactivate attempts. This prevents a stale startup snapshot from
    // overwriting an outcome produced concurrently with hydration.
    let ingest_ready = tokio::select! {
        ready = ready(ingest_ready_rx, "ingest") => ready,
        _ = db_fatal.cancelled() => Err(anyhow!("critical PostgreSQL failure during ingest startup")),
    };
    let mut threads: Workers = vec![("ingest", ingest_thread)];
    if let Err(error) = ingest_ready {
        let error = error.context("ingest startup recovery failed");
        return Err(abort_startup(&cancel, threads, error).await);
    }
    // 11b. WALLET ORDER DOOR + ORDER LINK THREADS (docs/wallet-orders.md),
    //      once ingest's recovery and book hydration are done. The door serves
    //      wallet orders one at a time with its own node connection; its end
    //      stops the solver. The order link dials the quote hosts' order
    //      listeners and feeds the door; it is outside the shutdown join, so
    //      nothing a quote host does can stop the solver.
    if config.quote_feed.orders {
        let (door_tx, requests) = tokio::sync::mpsc::channel(crate::order_link::DOOR_QUEUE);
        let door = crate::wallet_order::door::Door {
            requests,
            traded: market_plan.clearing_pairs().collect(),
        };
        let spawned = crate::wallet_order::door::spawn_door_thread(
            factory.clone(),
            door,
            db_pool.clone(),
            channels.book_tx.clone(),
            solver_id,
            cancel.clone(),
        );
        match spawned {
            Ok((thread, ready_rx)) => {
                threads.push(("wallet-door", thread));
                if let Err(error) = ready(ready_rx, "wallet-door").await {
                    return Err(abort_startup(&cancel, threads, error).await);
                }
            }
            Err(error) => return Err(abort_startup(&cancel, threads, error).await),
        }
        let linked = start_order_link(
            &factory,
            &config,
            db_pool.owner_epoch(),
            solver_id,
            door_tx,
            &cancel,
        )
        .await;
        if let Err(error) = linked {
            return Err(
                abort_startup(&cancel, threads, error.context("start the order link")).await,
            );
        }
    }
    // 11c. SPEND WATCH THREAD (docs/spend-watch.md): asks the node whether
    //      watched order notes were spent and retires their orders. Its end
    //      stops the solver.
    let spawned = crate::spend_watch::spawn_spend_watch_thread(
        factory.clone(),
        spend_inbox,
        db_pool.clone(),
        channels.book_tx.clone(),
        Duration::from_millis(config.engine.spend_watch_interval_ms),
        cancel.clone(),
        spend_watch_handle,
    );
    match spawned {
        Ok((thread, ready_rx)) => {
            threads.push(("spend-watch", thread));
            if let Err(error) = ready(ready_rx, "spend-watch").await {
                return Err(abort_startup(&cancel, threads, error).await);
            }
        }
        Err(error) => return Err(abort_startup(&cancel, threads, error).await),
    }
    let spawned = crate::executor::spawn_executor_thread(
        factory.clone(),
        db_pool.clone(),
        cancel.clone(),
        solver_id,
        channels.exec_rx,
        channels.book_tx.clone(),
        channels.stats_tx,
        Duration::from_millis(config.engine.fetch_interval_ms),
        Duration::from_millis(config.engine.verify_interval_ms),
    );
    let exec_ready_rx = match spawned {
        Ok((thread, ready_rx)) => {
            threads.push(("executor", thread));
            ready_rx
        }
        Err(error) => return Err(abort_startup(&cancel, threads, error).await),
    };

    // 12a. PRICE-FEED THREAD: Binance readers and publisher on their own
    //      runtime. A pair stays paused until fresh quotes arrive. The thread
    //      cancels `cancel` when it ends, so a feed failure stops the solver.
    //      Pair prices are in base units, so the plan takes the tokens'
    //      on-chain decimals, which ingest startup has just recorded; a
    //      clearing token without them fails the market check.
    let decimals = match db_pool.read(db::postgres_db::load_token_decimals_tx).await {
        Ok(decimals) => decimals,
        Err(error) => {
            let error = anyhow::Error::from(error).context("load token decimals");
            return Err(abort_startup(&cancel, threads, error).await);
        }
    };
    let spawned = spawn_price_feed_thread(
        config.binance.clone(),
        market_plan.clone().with_decimals(decimals),
        channels.prices_tx,
        feed_metrics,
        cancel.clone(),
    );
    let feed_ready = match spawned {
        Ok((thread, ready)) => {
            threads.push(("price-feed", thread));
            ready
        }
        Err(error) => return Err(abort_startup(&cancel, threads, error).await),
    };
    // The feed checks every configured Binance market once. A market Binance
    // rejects, or a lookup that cannot succeed, fails startup at the gate
    // below with the full list, to be fixed in solver.toml.
    let feed_ready = async move {
        match feed_ready.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => Err(anyhow!("Binance market check failed: {message}")),
            Err(_) => Err(anyhow!(
                "price feed stopped during the Binance market check"
            )),
        }
    };

    // 12b. PRICE-QUERY API THREAD (public, read-only): its own OS thread +
    //      multi-thread runtime so wallet traffic can't starve settlement. Serves
    //      from memory only; never touches a `!Send` client.
    let listen = format!(
        "{}:{}",
        config.engine.price_query_bind, config.engine.price_query_port
    );
    let price_api_cfg = match listen.parse() {
        Ok(listen) => crate::price_api::PriceApiConfig {
            listen,
            max_batch: config.engine.price_query_max_batch,
            timeout_ms: config.engine.price_query_timeout_ms,
            workers: config.engine.price_query_workers,
            max_connections: config.engine.price_query_max_connections,
            header_timeout_ms: config.engine.price_query_header_timeout_ms,
            swap_eta_wait_ms: config.engine.swap_eta_wait_ms,
        },
        Err(error) => {
            let error = anyhow!("price-api listen address {listen}: {error}");
            return Err(abort_startup(&cancel, threads, error).await);
        }
    };
    let terms = answer_terms(&config);
    // The registered tokens, with the decimals and tickers ingest startup has
    // just recorded: the price API keeps them in memory, so public traffic
    // never reads PostgreSQL. A registration change shows after a restart.
    let tokens = match db_pool
        .read(db::postgres_db::get_registered_tokens_tx)
        .await
    {
        Ok(tokens) => tokens,
        Err(error) => {
            let error = anyhow::Error::from(error).context("load registered tokens");
            return Err(abort_startup(&cancel, threads, error).await);
        }
    };
    // 12b'. QUOTE FEED THREAD (docs/quote-feed.md): the only reader of the
    //       matcher's book batches. It keeps the copy the price API quotes
    //       from and, when `[quote_feed]` is on, sends it to the quote hosts.
    //       Outside the shutdown join: nothing waits for it, and nothing a
    //       quote host does reaches the matcher.
    let (book_out, book_rx) = watch::channel(Arc::new(QuoteBook::default()));
    let (remembered_out, remembered_rx) = watch::channel(Arc::new(RememberedPrices::new()));
    let sending = config
        .quote_feed
        .enabled
        .then(|| crate::quote_feed::source::Sending {
            endpoints: config.quote_feed.endpoints.clone(),
            session: crate::quote_feed::source::Session {
                network: config.quote_feed.network.clone(),
                owner_epoch: u64::try_from(db_pool.owner_epoch()).unwrap_or(0),
                nonce: rand::random(),
                build: crate::obs::build_id(),
                context: crate::quote_feed::wire::Context {
                    tokens: tokens.clone(),
                    plan: market_plan.clone(),
                    terms: terms.clone(),
                },
            },
        });
    let spawned = crate::quote_feed::source::spawn_feed_thread(
        sending,
        crate::quote_feed::source::Inputs {
            batches: channels.feed_rx,
            prices: channels.prices_rx.clone(),
            stats: channels.stats_rx.clone(),
            fee_ppm: config.engine.clearing_fee_ppm,
        },
        crate::quote_feed::source::Outputs {
            book: book_out,
            remembered: remembered_out,
        },
        cancel.clone(),
    );
    if let Err(error) = spawned {
        let error = anyhow::Error::from(error).context("spawn quote feed thread");
        return Err(abort_startup(&cancel, threads, error).await);
    }

    let spawned = crate::price_api::spawn_price_api_thread(
        price_api_cfg,
        &terms,
        crate::price_api::QuoteInputs {
            prices: channels.prices_rx,
            book: book_rx,
            remembered: remembered_rx,
            stats: channels.stats_rx,
        },
        tokens,
        market_plan,
        cancel.clone(),
    );
    let price_api_ready_rx = match spawned {
        Ok((thread, ready_rx)) => {
            threads.push(("price-api", thread));
            ready_rx
        }
        Err(error) => return Err(abort_startup(&cancel, threads, error).await),
    };

    // 12c. ROUTER THREAD (external liquidity RFQ websocket): its own OS thread +
    //      multi-thread runtime (like the price-API) so DEX traffic can't stall
    //      settlement. Only spawned when enabled; allow-list tokens come from the
    //      `SOLVER_ROUTER_TOKENS` env var (comma-separated).
    let router_ready_rx = if config.engine.router_enabled {
        let auth_tokens: Vec<String> = std::env::var("SOLVER_ROUTER_TOKENS")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if auth_tokens.is_empty() {
            tracing::warn!(
                "router_enabled but SOLVER_ROUTER_TOKENS is empty — all DEX connections rejected"
            );
        }
        let router_cfg = crate::router::RouterConfig {
            bind: config.engine.router_bind.clone(),
            port: config.engine.router_port,
            max_connections: config.engine.router_max_connections,
            max_msg_bytes: config.engine.router_max_msg_bytes,
            quote_ttl_ms: config.engine.router_quote_ttl_ms,
            auth_tokens,
        };
        match crate::router::spawn_router_thread(
            router_cfg,
            channels.quotes_tx,
            channels.route_rx,
            cancel.clone(),
        ) {
            Ok((thread, ready_rx)) => {
                threads.push(("router", thread));
                Some(ready_rx)
            }
            Err(error) => {
                let error = error.context("router startup failed");
                return Err(abort_startup(&cancel, threads, error).await);
            }
        }
    } else {
        None
    };

    // 12d. MAKER GATEWAY THREAD (ADR 0003): gRPC maker commands and the maker
    //      intake writer on their own OS thread, runtime and database session,
    //      so maker traffic cannot slow ingest or settlement. Only spawned when
    //      enabled; committed cancels reach the matcher in book update order.
    let gateway_ready_rx = if config.engine.maker_gateway_enabled {
        let gateway_cfg = crate::gateway::GatewayConfig {
            bind: config.engine.maker_gateway_bind.clone(),
            port: config.engine.maker_gateway_port,
            watch_interval: Duration::from_millis(config.engine.maker_watch_interval_ms),
            maker_store_path: std::path::PathBuf::from(format!(
                "{}.maker.sqlite3",
                config.solver.ingest_store_path
            )),
            markets: maker_markets,
            round_submits: config.engine.maker_intake_round_submits,
            submit_queue: config.engine.maker_intake_submit_queue,
            cancel_queue: config.engine.maker_intake_cancel_queue,
            stream: crate::gateway::StreamConfig {
                buffer: config.engine.maker_stream_buffer,
                heartbeat: Duration::from_millis(config.engine.maker_stream_heartbeat_ms),
            },
            settlement_buffer: Duration::from_millis(config.engine.maker_settlement_buffer_ms),
            live_at_accept: config.engine.maker_live_at_accept,
            unconfirmed_cap: crate::gateway::UnconfirmedCap {
                secs: config.engine.maker_unconfirmed_cancel_after_secs,
                blocks: config.engine.maker_unconfirmed_cancel_after_blocks,
            },
        };
        // The core writer notifies it after every commit that appended maker
        // events.
        let maker_events = crate::gateway::EventWake::global().clone();
        let spawned = factory.rpc().and_then(|rpc| {
            crate::gateway::spawn_gateway_thread(
                gateway_cfg,
                db_pool.clone(),
                maker_events,
                rpc,
                channels.book_tx.clone(),
                cancel.clone(),
            )
        });
        match spawned {
            Ok((thread, ready_rx)) => {
                threads.push(("maker-gateway", thread));
                Some(ready_rx)
            }
            Err(error) => {
                let error = error.context("maker gateway startup failed");
                return Err(abort_startup(&cancel, threads, error).await);
            }
        }
    } else {
        None
    };

    // 13. Startup gate: every worker must report ready (client built and
    //     tasks spawned, the Binance market check passed) before startup is
    //     considered successful. The first failure cancels everything, joins
    //     and returns its error. A worker that stops meanwhile (the feed
    //     thread cancels `cancel` when it ends) fails startup at once instead
    //     of being masked by a later "solver running". A failing worker
    //     reports before it stops, so the readiness results are checked first
    //     (`biased`): the real error wins over the generic one.
    let router_ready = async move {
        match router_ready_rx {
            Some(rx) => ready(rx, "router").await,
            None => Ok(()),
        }
    };
    let gateway_ready = async move {
        match gateway_ready_rx {
            Some(rx) => ready(rx, "maker-gateway").await,
            None => Ok(()),
        }
    };
    let startup: Result<()> = tokio::select! {
      biased;
      result = async {
        tokio::try_join!(
            ready(exec_ready_rx, "executor"),
            feed_ready,
            ready(price_api_ready_rx, "price-api"),
            router_ready,
            gateway_ready,
        )
        .map(|_| ())
      } => result,
      _ = db_fatal.cancelled() => Err(anyhow!("critical PostgreSQL failure during startup")),
      _ = cancel.cancelled() => Err(anyhow!("a solver worker stopped during startup")),
    };

    if let Err(error) = startup {
        let error = error.context("startup failed");
        return Err(abort_startup(&cancel, threads, error).await);
    }
    tracing::info!("ingest + executor + price-feed + price-api threads ready; solver running");

    // 14. Await shutdown: cancellation, or any main-thread Send service
    //     exiting. The client threads are joined in step 15.
    tokio::select! {
        _ = db_fatal.cancelled() => {
            tracing::error!("critical PostgreSQL failure; stopping the whole solver");
        }
        _ = cancel.cancelled() => {
            tracing::info!("cancellation received");
        }
        res = core.matcher_handle => {
            tracing::info!(?res, "matcher task exited");
        }
        res = core.admin_handle => {
            tracing::info!(?res, "admin task exited");
        }
        res = obs_handle => {
            tracing::info!(?res, "observability task exited");
        }
    }

    // 15. Trigger cancel (idempotent) and join the client threads so their
    //     runtimes drain before the process exits.
    cancel.cancel();
    join_threads(threads).await?;
    if !shutdown_requested.is_cancelled() {
        return Err(CriticalWorkerStopped.into());
    }
    Ok(())
}

/// The settings that shape quotes, sent to quote hosts in each `Hello` and
/// used by the in-process price API.
fn answer_terms(config: &SolverConfig) -> crate::price_api::AnswerTerms {
    crate::price_api::AnswerTerms {
        vs_currency: config
            .binance
            .valuation_quote_asset
            .to_string()
            .to_ascii_lowercase(),
        precision: config.engine.price_precision.clone(),
        swap_matching_trigger_ms: config.engine.pulse_interval_ms,
        swap_sync_ms: config.engine.fetch_interval_ms,
        swap_proving_ms: config.engine.swap_proving_estimate_ms,
        swap_block_ms: config.engine.swap_block_time_ms,
        swap_offmarket_tolerance_bps: config.engine.swap_offmarket_tolerance_bps,
        clearing_fee_ppm: config.engine.clearing_fee_ppm,
    }
}

/// Start the order link thread: its hello names this network's genesis block
/// so the quote host can check its own node against it.
async fn start_order_link(
    factory: &Arc<dyn ClientFactory>,
    config: &SolverConfig,
    owner_epoch: i64,
    solver_id: AccountId,
    door: tokio::sync::mpsc::Sender<crate::wallet_order::door::DoorRequest>,
    cancel: &CancellationToken,
) -> Result<()> {
    use miden_protocol::crypto::utils::Serializable;
    let (genesis, _) = factory
        .rpc()?
        .get_block_header_by_number(Some(miden_protocol::block::BlockNumber::GENESIS), false)
        .await
        .context("read the genesis block")?;
    let hello = crate::order_link::proto::LinkHello {
        protocol: crate::order_link::PROTOCOL,
        network: config.quote_feed.network.clone(),
        owner_epoch: u64::try_from(owner_epoch).unwrap_or(0),
        nonce: rand::random(),
        build: crate::obs::build_id(),
        genesis: genesis.commitment().to_bytes(),
        solver_account: <[u8; 15]>::from(solver_id).to_vec(),
    };
    crate::order_link::solver::spawn_order_link_thread(
        crate::order_link::solver::Linking {
            endpoints: config.quote_feed.orders_endpoints.clone(),
            hello,
            solver_id,
            door,
        },
        cancel.clone(),
    )?;
    Ok(())
}
