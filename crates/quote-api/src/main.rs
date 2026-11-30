//! `quote-api`: the public price API, answered from the solver's quote feed
//! (docs/quote-host.md). The solver connects to it; it never connects to
//! the solver.
//!
//! `quote-api [--config <path>]`, default `quote-api.toml` or
//! `$QUOTE_API_CONFIG`. `LOG_FORMAT=json` logs newline-delimited JSON.

use std::env;

use anyhow::{anyhow, Result};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

use solver::quote_feed::host::{run_host, HostConfig};

fn init_tracing() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,solver=info"));
    let json = env::var("LOG_FORMAT").is_ok_and(|format| format.eq_ignore_ascii_case("json"));
    if json {
        tracing_subscriber::registry()
            .with(filter)
            .with(
                fmt::layer()
                    .json()
                    .with_current_span(true)
                    .with_span_list(false),
            )
            .init();
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().compact())
            .init();
    }
}

/// `--config <path>`, else `$QUOTE_API_CONFIG`, else `quote-api.toml`.
fn config_path() -> Result<String> {
    let mut args = env::args().skip(1);
    match (args.next().as_deref(), args.next(), args.next()) {
        (None, ..) => Ok(env::var("QUOTE_API_CONFIG").unwrap_or_else(|_| "quote-api.toml".into())),
        (Some("--config"), Some(path), None) => Ok(path),
        _ => Err(anyhow!("usage: quote-api [--config <path>]")),
    }
}

/// SIGTERM or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(error) => {
                    tracing::error!(%error, "cannot listen for SIGTERM");
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

fn main() -> Result<()> {
    init_tracing();
    let config = HostConfig::load(&config_path()?)?;
    // The feed loop, the metrics page and the watchdog share this thread;
    // the public API runs on its own thread and runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let cancel = CancellationToken::new();
        tokio::spawn({
            let cancel = cancel.clone();
            async move {
                shutdown_signal().await;
                tracing::info!("shutting down");
                cancel.cancel();
            }
        });
        run_host(config, cancel).await
    })
}
