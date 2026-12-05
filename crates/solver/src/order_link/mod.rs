//! The order link (docs/wallet-orders.md): wallet orders from a quote host
//! to the solver. The SOLVER opens the connection, like the book feed, so
//! the solver's host takes no incoming connection.
//!
//! - [`solver`]: the solver's link thread. It dials each quote host, sends a
//!   hello, checks each request's note and hands it to ingest's door, and
//!   writes the answer back.
//! - [`host`]: the quote host's end. It keeps one link under the feed's
//!   session rule and lets the HTTP door ask it.
//!
//! Named loop-back: an order goes in on this link and comes back out to the
//! quote host as a book change on the feed.

use std::time::Duration;

use crate::wallet_order::door::{DoorAnswer, Retry};

pub mod host;
pub mod route;
pub mod solver;

#[cfg(test)]
mod route_tests;
#[cfg(test)]
mod tests;

/// Generated from `proto/quote/v1/orders.proto`.
#[allow(clippy::all)]
pub mod proto {
    tonic::include_proto!("solver.quote.orders.v1");
}

use proto::link_frame::Kind;
use proto::note_answer::{RetryReason, State};

/// The link's wire version.
pub const PROTOCOL: u32 = 1;
/// The longest frame either side accepts: a note at the size cap and room for
/// the fields around it.
pub const MAX_FRAME_BYTES: usize = crate::wallet_order::MAX_NOTE_BYTES + 1024;
/// Both sides send a heartbeat this often.
pub const HEARTBEAT: Duration = Duration::from_secs(1);
/// This long without a frame ends the link.
pub const SILENCE: Duration = Duration::from_secs(5);
/// Wallet orders waiting for ingest at most; more are told to retry.
pub const DOOR_QUEUE: usize = 16;
/// The longest a request may ask the solver to wait.
pub const MAX_WAIT: Duration = Duration::from_secs(10);

pub(crate) fn frame(kind: Kind) -> proto::LinkFrame {
    proto::LinkFrame { kind: Some(kind) }
}

/// The wire form of the door's answer to request `number`.
pub(crate) fn answer_to_wire(number: u64, answer: &DoorAnswer) -> proto::NoteAnswer {
    use miden_protocol::crypto::utils::Serializable;
    let mut wire = proto::NoteAnswer {
        number,
        ..Default::default()
    };
    match answer {
        DoorAnswer::Live(id) | DoorAnswer::Settling(id) | DoorAnswer::Done(id) => {
            wire.note_id = id.to_bytes();
            wire.set_state(match answer {
                DoorAnswer::Live(_) => State::Live,
                DoorAnswer::Settling(_) => State::Settling,
                _ => State::Done,
            });
        }
        DoorAnswer::Invalid(reason) => {
            wire.set_state(State::Invalid);
            wire.reason = (*reason).to_owned();
        }
        DoorAnswer::Retry { reason, after } => {
            wire.set_state(State::Retry);
            let code: &'static str = (*reason).into();
            wire.reason = code.to_owned();
            wire.set_retry_reason(match reason {
                Retry::NotInBlock => RetryReason::NotInBlock,
                Retry::Behind => RetryReason::Behind,
                Retry::PairNotTraded => RetryReason::PairNotTraded,
                Retry::Unavailable => RetryReason::Unavailable,
                Retry::Busy => RetryReason::Busy,
            });
            wire.retry_after_ms = u32::try_from(after.as_millis()).unwrap_or(u32::MAX);
        }
    }
    wire
}

/// A retry answer for a request the solver could not hand to the door.
pub(crate) fn retry_answer(number: u64, reason: Retry, after: Duration) -> proto::NoteAnswer {
    answer_to_wire(number, &DoorAnswer::Retry { reason, after })
}
