//! Market-maker gateway (ADR 0003): authenticated gRPC commands on their own
//! thread, written by the maker intake on its own database session; the
//! maker-note watcher that makes submitted notes Live; and each maker's event
//! feed streamed from durable rows.

mod config;
mod error;
mod events;
pub(crate) mod intake;
pub(crate) mod metrics;
pub mod self_trade;
mod service;
mod watcher;

pub use crate::maker::EventWake;
pub use config::{GatewayConfig, StreamConfig};
pub use events::append_event_tx;
pub use service::spawn_gateway_thread;
pub use watcher::UnconfirmedCap;
pub(crate) use watcher::{watcher_gauges, WatcherGauges};

/// Generated from `proto/maker/v1/gateway.proto`.
pub mod proto {
    tonic::include_proto!("solver.maker.v1");
}
