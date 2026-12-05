//! The wallet order door on the solver side: what ingest does with one
//! wallet order between two syncs.

use std::collections::HashSet;
use std::time::Duration;

use miden_protocol::account::AccountId;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::NoteId;
use tokio::sync::{mpsc, oneshot};

use super::check::{check_structure, pair_traded};
use crate::db::{self, DbPool};
use crate::ingest::{Admission, MidenClient};
use crate::types::{BookUpdate, OrderStatus, TokenId};

/// One wallet order handed to ingest. `deadline` is when the sender stops
/// waiting; a request past it is dropped unanswered.
#[derive(Debug)]
pub struct DoorRequest {
    pub note: Vec<u8>,
    pub deadline: tokio::time::Instant,
    pub reply: oneshot::Sender<DoorAnswer>,
}

/// Why a wallet should send the order again later.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum Retry {
    /// The node has no block holding the note yet.
    NotInBlock,
    /// The note is in a block ingest has not synced yet.
    Behind,
    /// The pair is not one the solver clears (now).
    PairNotTraded,
    /// The solver could not finish the request (node or database trouble).
    Unavailable,
    /// Too many wallet orders are waiting for ingest.
    Busy,
}

/// The solver's answer for one wallet order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DoorAnswer {
    /// In the book.
    Live(NoteId),
    /// In one of our settlements.
    Settling(NoteId),
    /// No longer in the book: filled, or spent on chain (also when it
    /// arrived spent).
    Done(NoteId),
    /// Can never be taken; the reason is a fixed code.
    Invalid(&'static str),
    Retry {
        reason: Retry,
        after: Duration,
    },
}

/// What the door needs from ingest's world.
pub struct Door {
    pub requests: mpsc::Receiver<DoorRequest>,
    /// Pairs the solver clears, as configured, either direction.
    pub traded: HashSet<(TokenId, TokenId)>,
}

/// Requests handled between two syncs at most: the sync deadline always wins.
pub const MAX_PER_GAP: usize = 8;

/// Handle one wallet order on ingest's thread. `next_sync` is when ingest
/// syncs next, for the "behind" retry hint.
pub async fn handle(
    client: &mut dyn MidenClient,
    pool: &DbPool,
    book_tx: &mpsc::Sender<BookUpdate>,
    solver_id: AccountId,
    traded: &HashSet<(TokenId, TokenId)>,
    bytes: &[u8],
    until_next_sync: Duration,
) -> DoorAnswer {
    let checked = match check_structure(bytes, solver_id) {
        Ok(checked) => checked,
        Err(invalid) => return DoorAnswer::Invalid(invalid.code()),
    };
    let id = checked.id;
    if !pair_traded(checked.pair, traded) {
        return retry(Retry::PairNotTraded, Duration::from_secs(60));
    }
    // Already ours: answer from the row, no node call.
    let key = id.to_bytes().to_vec();
    match pool
        .read(move |conn| db::postgres_db::order_status_tx(conn, &key))
        .await
    {
        Ok(Some(status)) => return answer_for(id, &status),
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(%id, %error, "wallet order: reading its row failed");
            return retry(Retry::Unavailable, Duration::from_secs(2));
        }
    }
    let admitted = match client
        .admit_committed(std::slice::from_ref(&checked.note), true)
        .await
    {
        Ok(admitted) => admitted,
        Err(error) => {
            tracing::warn!(%id, %error, "wallet order: node lookup or import failed");
            return retry(Retry::Unavailable, Duration::from_secs(2));
        }
    };
    match admitted.get(&id) {
        Some(Admission::Unspent) => {}
        Some(Admission::Spent) => return DoorAnswer::Done(id),
        Some(Admission::Behind) => {
            return retry(Retry::Behind, until_next_sync.max(Duration::from_secs(1)))
        }
        Some(Admission::NotInBlock) | None => {
            return retry(Retry::NotInBlock, Duration::from_secs(2))
        }
    }
    let note = checked.note;
    let saved = pool
        .write_book(book_tx, move |conn| {
            db::postgres_db::persist_door_order_tx(conn, &note)
        })
        .await;
    if let Err(error) = saved {
        // The note stays in ingest's store; a restart's recovery turns it
        // into an order. Until then the wallet retries.
        tracing::warn!(%id, %error, "wallet order: saving it failed");
        return retry(Retry::Unavailable, Duration::from_secs(2));
    }
    tracing::info!(%id, "wallet order taken");
    let key = id.to_bytes().to_vec();
    match pool
        .read(move |conn| db::postgres_db::order_status_tx(conn, &key))
        .await
    {
        Ok(Some(status)) => answer_for(id, &status),
        _ => DoorAnswer::Live(id),
    }
}

fn retry(reason: Retry, after: Duration) -> DoorAnswer {
    DoorAnswer::Retry { reason, after }
}

/// A row's status as the wallet sees it.
pub fn answer_for(id: NoteId, status: &str) -> DoorAnswer {
    if status == OrderStatus::Active.as_str() || status == OrderStatus::Waiting.as_str() {
        DoorAnswer::Live(id)
    } else if status == OrderStatus::Settling.as_str() {
        DoorAnswer::Settling(id)
    } else {
        DoorAnswer::Done(id)
    }
}
