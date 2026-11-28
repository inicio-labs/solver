//! The quote feed (docs/quote-feed.md): the solver's book, Binance prices,
//! remembered makers' prices and settlement times, sent one way to quote
//! hosts that answer the public price API from them.
//!
//! - [`wire`]: the frames and their conversions, shared by both sides.
//! - [`source`]: the solver's feed thread. It is the only reader of the
//!   matcher's book batches, keeps the copy the in-process price API quotes
//!   from, and writes frames to each configured quote host.
//! - [`copy`]: the receiving end's copy, built from frames.
//! - [`host`]: the quote host itself (`quote-api` binary).
//! - [`sync`]: the quote host's receiver: one session, a checked copy, and
//!   whether answers may be given from it.

pub mod copy;
pub mod host;
pub mod source;
pub mod sync;
pub mod wire;

/// Generated from `proto/quote/v1/feed.proto`.
#[allow(clippy::all)]
pub mod proto {
    tonic::include_proto!("solver.quote.v1");
}

#[cfg(test)]
mod tests;

#[cfg(all(test, unix))]
mod gate;
