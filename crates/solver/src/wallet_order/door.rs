//! The wallet order door on the solver side: one wallet order at a time, on
//! the door's own thread with its own node connection. A node lookup and a
//! save; the spend watch follows the order from there.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use miden_client::rpc::NodeRpcClient;
use miden_protocol::account::AccountId;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteId};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::check::{check_structure, pair_traded};
use crate::db::{self, DbPool};
use crate::ingest::ChainResult;
use crate::types::{BookUpdate, OrderStatus, TokenId};

/// One wallet order handed to the door. `deadline` is when the sender stops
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
    /// The pair is not one the solver clears (now).
    PairNotTraded,
    /// The solver could not finish the request (node or database trouble).
    Unavailable,
    /// Too many wallet orders are waiting for the door.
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

/// Where a wallet order's note stands on chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoteState {
    /// In a block and unspent.
    Unspent,
    /// Already spent on chain.
    Spent,
    /// The node has no block holding it yet.
    NotInBlock,
}

/// The one node lookup the door makes.
#[async_trait]
pub trait DoorChain: Send + Sync {
    /// Where each of `notes` stands on chain. Nothing is stored anywhere:
    /// the spend watch follows every order's note once it is saved.
    async fn note_states(&self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteState>>;
}

#[async_trait]
impl DoorChain for Arc<dyn NodeRpcClient> {
    async fn note_states(&self, notes: &[Note]) -> ChainResult<HashMap<NoteId, NoteState>> {
        let ids: Vec<NoteId> = notes.iter().map(Note::id).collect();
        let mut in_block = HashSet::new();
        for chunk in ids.chunks(miden_protocol::MAX_INPUT_NOTES_PER_TX) {
            for fetched in self.get_notes_by_id(chunk).await? {
                in_block.insert(fetched.id());
            }
        }
        // Only notes in a block can be spent. GENESIS: an "ever spent?"
        // check over the whole nullifier history.
        let by_nullifier: HashMap<_, NoteId> = notes
            .iter()
            .filter(|note| in_block.contains(&note.id()))
            .map(|note| (note.nullifier(), note.id()))
            .collect();
        let mut spent = HashSet::new();
        let nullifiers: Vec<_> = by_nullifier.keys().copied().collect();
        for chunk in nullifiers.chunks(miden_protocol::MAX_INPUT_NOTES_PER_TX) {
            let heights = self
                .get_nullifier_commit_heights(
                    chunk.iter().copied().collect::<BTreeSet<_>>(),
                    BlockNumber::GENESIS,
                )
                .await?;
            for (nullifier, height) in heights {
                if height.is_some() {
                    spent.extend(by_nullifier.get(&nullifier).copied());
                }
            }
        }
        Ok(ids
            .into_iter()
            .map(|id| {
                let state = if spent.contains(&id) {
                    NoteState::Spent
                } else if in_block.contains(&id) {
                    NoteState::Unspent
                } else {
                    NoteState::NotInBlock
                };
                (id, state)
            })
            .collect())
    }
}

/// What the door is handed at startup.
pub struct Door {
    pub requests: mpsc::Receiver<DoorRequest>,
    /// Pairs the solver clears, as configured, either direction.
    pub traded: HashSet<(TokenId, TokenId)>,
}

/// Handle one wallet order.
pub async fn handle(
    chain: &dyn DoorChain,
    pool: &DbPool,
    book_tx: &mpsc::Sender<BookUpdate>,
    solver_id: AccountId,
    traded: &HashSet<(TokenId, TokenId)>,
    bytes: &[u8],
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
    // One lookup, nothing stored: the spend watch follows the order once
    // it is saved.
    let states = match chain.note_states(std::slice::from_ref(&checked.note)).await {
        Ok(states) => states,
        Err(error) => {
            tracing::warn!(%id, %error, "wallet order: node lookup failed");
            return retry(Retry::Unavailable, Duration::from_secs(2));
        }
    };
    match states.get(&id) {
        Some(NoteState::Unspent) => {}
        Some(NoteState::Spent) => return DoorAnswer::Done(id),
        Some(NoteState::NotInBlock) | None => {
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
        // The wallet retries.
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

/// Serve wallet orders one at a time until `cancel`. A request whose sender
/// stopped waiting is skipped: it already answered the wallet.
pub async fn run(
    chain: Arc<dyn DoorChain>,
    mut door: Door,
    pool: DbPool,
    book_tx: mpsc::Sender<BookUpdate>,
    solver_id: AccountId,
    cancel: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            _ = cancel.cancelled() => break,
            request = door.requests.recv() => request,
        };
        let Some(request) = request else {
            // Every sender is gone, so nothing more comes. Wait for the
            // shutdown: the door's end would stop the solver.
            cancel.cancelled().await;
            break;
        };
        if request.deadline <= tokio::time::Instant::now() || request.reply.is_closed() {
            continue;
        }
        let answer = handle(
            chain.as_ref(),
            &pool,
            &book_tx,
            solver_id,
            &door.traded,
            &request.note,
        )
        .await;
        let _ = request.reply.send(answer);
    }
    tracing::info!("wallet order door cancelled, shutting down");
}

/// Spawn the door on its own thread with its own node connection. Its end,
/// a panic included, stops the solver ([`crate::start::spawn_client_thread`]).
pub(crate) fn spawn_door_thread(
    factory: Arc<dyn crate::client_factory::ClientFactory>,
    door: Door,
    pool: DbPool,
    book_tx: mpsc::Sender<BookUpdate>,
    solver_id: AccountId,
    cancel: CancellationToken,
) -> anyhow::Result<(std::thread::JoinHandle<()>, crate::start::ClientReady)> {
    use anyhow::Context;
    let task_cancel = cancel.clone();
    crate::start::spawn_client_thread("wallet-door", cancel, move || async move {
        let rpc = factory.rpc().context("build wallet door rpc")?;
        let chain: Arc<dyn DoorChain> = Arc::new(rpc);
        let task =
            tokio::task::spawn_local(run(chain, door, pool, book_tx, solver_id, task_cancel));
        Ok(vec![("wallet-door", task)])
    })
}
