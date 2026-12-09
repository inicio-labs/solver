//! The public wallet order door on the quote host (docs/wallet-orders.md):
//! `POST /v1/orders` takes a note that is in a block, `GET /v1/orders` says
//! whether the door is open. Cheap, stateless checks and the quote host's
//! own "is it in a block?" lookup run here; the solver repeats them and has
//! the last word.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use miden_client::rpc::NodeRpcClient;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::NoteId;
use serde_json::json;
use tokio::sync::{watch, Semaphore};
use tower_http::cors::{Any, CorsLayer};
use tower_http::set_header::SetResponseHeaderLayer;

use super::host::{LinkError, OrderLink};
use super::proto::note_answer::{RetryReason, State as AnswerState};
use crate::price_api::QuoteContext;
use crate::wallet_order::{check_structure, MAX_NOTE_BYTES};

/// Requests in this route at once; more get 429.
pub const IN_FLIGHT_MAX: usize = 64;
/// How long the route waits for the solver.
const SOLVER_WAIT: Duration = Duration::from_secs(5);
/// A whole request's deadline, body included; past it the wallet gets 503.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(9);
/// How long an answer is reused for the same note.
const ANSWER_TTL: Duration = Duration::from_secs(2);
/// How long "the solver does not clear this pair" is reused for a note.
const PAIR_REFUSAL_TTL: Duration = Duration::from_secs(60);
/// How long the node's genesis is trusted before it is read again, and how
/// long a failed read keeps the door closed.
const GENESIS_TTL: Duration = Duration::from_secs(60);
const GENESIS_FAILED_TTL: Duration = Duration::from_secs(5);

/// When the node's genesis was last read, and what it was (`None`: the read
/// failed).
type GenesisRead = (Instant, Option<Vec<u8>>);

/// The door's shared state.
#[derive(Clone)]
pub struct OrdersDoor {
    link: OrderLink,
    node: Arc<dyn NodeRpcClient>,
    /// Each node call's deadline (`node.timeout_ms`).
    node_wait: Duration,
    /// The last genesis read: when, and what (`None`: the read failed). One
    /// read at a time; the others wait for it.
    node_genesis: Arc<tokio::sync::Mutex<Option<GenesisRead>>>,
    /// The solver's context from the feed: its clearing pairs.
    context: watch::Receiver<Arc<QuoteContext>>,
    in_flight: Arc<Semaphore>,
    /// Reused answers by note, with the time each stops being reused.
    answers: Arc<Mutex<HashMap<NoteId, (Instant, Answer)>>>,
}

impl OrdersDoor {
    pub fn new(
        link: OrderLink,
        node: Arc<dyn NodeRpcClient>,
        node_wait: Duration,
        context: watch::Receiver<Arc<QuoteContext>>,
    ) -> Self {
        Self {
            link,
            node,
            node_wait,
            node_genesis: Arc::default(),
            context,
            in_flight: Arc::new(Semaphore::new(IN_FLIGHT_MAX)),
            answers: Arc::default(),
        }
    }

    /// Open: a solver is linked, its hello named its account, and our node
    /// is up and on its network.
    async fn open(&self) -> Result<(), &'static str> {
        let Some(theirs) = self.link.genesis() else {
            return Err("no_solver");
        };
        if self.link.solver_account().is_none() {
            return Err("no_solver");
        }
        let ours = self.genesis().await.ok_or("node_unavailable")?;
        if ours != theirs {
            return Err("wrong_network");
        }
        Ok(())
    }

    /// The node's genesis, read again after [`GENESIS_TTL`] (a failed read
    /// after [`GENESIS_FAILED_TTL`]), so the door's state follows the node.
    async fn genesis(&self) -> Option<Vec<u8>> {
        let mut cached = self.node_genesis.lock().await;
        if let Some((at, genesis)) = cached.as_ref() {
            let ttl = if genesis.is_some() {
                GENESIS_TTL
            } else {
                GENESIS_FAILED_TTL
            };
            if at.elapsed() < ttl {
                return genesis.clone();
            }
        }
        let lookup = self
            .node
            .get_block_header_by_number(Some(BlockNumber::GENESIS), false);
        let genesis = match tokio::time::timeout(self.node_wait, lookup).await {
            Ok(Ok((header, _))) => Some(header.commitment().to_bytes()),
            _ => None,
        };
        *cached = Some((Instant::now(), genesis.clone()));
        genesis
    }

    /// A node call failed: the door reads as closed until the next read.
    async fn node_failed(&self) {
        *self.node_genesis.lock().await = Some((Instant::now(), None));
    }

    fn remembered(&self, id: NoteId) -> Option<Answer> {
        let mut answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        answers.retain(|_, (until, _)| *until > now);
        answers.get(&id).map(|(_, answer)| answer.clone())
    }

    fn remember(&self, id: NoteId, answer: &Answer) {
        let ttl = match answer {
            Answer::PairNotTraded { .. } => PAIR_REFUSAL_TTL,
            Answer::Busy | Answer::Unavailable { .. } => return,
            _ => ANSWER_TTL,
        };
        let mut answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        answers.insert(id, (Instant::now() + ttl, answer.clone()));
    }

    /// Holds `count` of the route's request slots.
    #[cfg(test)]
    pub(crate) fn hold(&self, count: u32) -> tokio::sync::OwnedSemaphorePermit {
        self.in_flight
            .clone()
            .try_acquire_many_owned(count)
            .unwrap()
    }
}

/// What the wallet gets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    /// 200 with the order's state.
    Taken { id: NoteId, state: &'static str },
    /// 400: the wallet must stop.
    Invalid { id: Option<NoteId>, reason: String },
    /// 409: not in a block yet.
    NotInBlock { id: NoteId },
    /// 422: the solver does not clear this pair; the wallet should stop.
    PairNotTraded { id: NoteId },
    /// 503: try again after `after`.
    Unavailable {
        id: Option<NoteId>,
        reason: String,
        after: Duration,
    },
    /// 429.
    Busy,
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        let hex = |id: &NoteId| id.to_hex();
        let retry = |after: Duration| {
            let secs = after.as_secs().max(1).to_string();
            [(
                header::RETRY_AFTER,
                HeaderValue::from_str(&secs).expect("digits"),
            )]
        };
        match self {
            Answer::Taken { id, state } => {
                (StatusCode::OK, Json(json!({ "noteId": hex(&id), "state": state }))).into_response()
            }
            Answer::Invalid { id, reason } => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "noteId": id.as_ref().map(hex), "error": "invalid", "reason": reason })),
            )
                .into_response(),
            Answer::NotInBlock { id } => (
                StatusCode::CONFLICT,
                retry(Duration::from_secs(2)),
                Json(json!({ "noteId": hex(&id), "error": "not_in_block" })),
            )
                .into_response(),
            Answer::PairNotTraded { id } => (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "noteId": hex(&id), "error": "pair_not_traded" })),
            )
                .into_response(),
            Answer::Unavailable { id, reason, after } => (
                StatusCode::SERVICE_UNAVAILABLE,
                retry(after),
                Json(json!({ "noteId": id.as_ref().map(hex), "error": "unavailable", "reason": reason })),
            )
                .into_response(),
            Answer::Busy => (
                StatusCode::TOO_MANY_REQUESTS,
                retry(Duration::from_secs(1)),
                Json(json!({ "error": "busy" })),
            )
                .into_response(),
        }
    }
}

fn unavailable(id: Option<NoteId>, reason: &str, after: Duration) -> Answer {
    Answer::Unavailable {
        id,
        reason: reason.to_owned(),
        after,
    }
}

/// The routes, with their own limits: a body cap at the note size, one
/// deadline for the whole request that answers 503 like any other (never
/// 408), no caching on any answer, and CORS for POST.
pub fn orders_router(door: OrdersDoor) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE])
        .expose_headers([header::RETRY_AFTER])
        .max_age(Duration::from_secs(600));
    Router::new()
        .route("/v1/orders", get(status).post(post_order))
        .with_state(door)
        .layer(DefaultBodyLimit::max(MAX_NOTE_BYTES))
        .layer(axum::middleware::from_fn(deadline))
        .layer(SetResponseHeaderLayer::overriding(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        ))
        .layer(axum::middleware::from_fn(crate::price_api::count_request))
        .layer(cors)
}

/// [`REQUEST_TIMEOUT`] over the whole request, reading the body included.
async fn deadline(request: Request, next: Next) -> Response {
    match tokio::time::timeout(REQUEST_TIMEOUT, next.run(request)).await {
        Ok(response) => response,
        Err(_) => unavailable(None, "timeout", Duration::from_secs(2)).into_response(),
    }
}

async fn status(State(door): State<OrdersDoor>) -> Json<serde_json::Value> {
    match door.open().await {
        Ok(()) => Json(json!({ "open": true })),
        Err(reason) => Json(json!({ "open": false, "reason": reason })),
    }
}

/// `application/octet-stream`, in any case, with or without parameters.
fn is_octets(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/octet-stream"))
}

async fn post_order(
    State(door): State<OrdersDoor>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    if !is_octets(&headers) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(json!({ "error": "content_type", "reason": "send application/octet-stream" })),
        )
            .into_response();
    }
    let body = match body {
        Ok(body) => body,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(json!({ "error": "too_large", "reason": format!("a note is at most {MAX_NOTE_BYTES} bytes") })),
            )
                .into_response();
        }
        Err(rejection) => return rejection.into_response(),
    };
    let Ok(_permit) = door.in_flight.clone().try_acquire_owned() else {
        return Answer::Busy.into_response();
    };
    answer(&door, body).await.into_response()
}

pub(crate) async fn answer(door: &OrdersDoor, body: Bytes) -> Answer {
    if let Err(reason) = door.open().await {
        return unavailable(None, reason, Duration::from_secs(5));
    }
    let Some(solver) = door.link.solver_account() else {
        return unavailable(None, "no_solver", Duration::from_secs(5));
    };
    let checked = match check_structure(&body, solver) {
        Ok(checked) => checked,
        Err(invalid) => {
            return Answer::Invalid {
                id: None,
                reason: invalid.code().to_owned(),
            }
        }
    };
    let id = checked.id;
    if let Some(remembered) = door.remembered(id) {
        return remembered;
    }
    // The pair is checked here, from the solver's own context, so an order
    // the solver would never take costs no node call and no room in its door.
    let context = door.context.borrow().clone();
    if !context.is_known() {
        return unavailable(Some(id), "not_ready", Duration::from_secs(5));
    }
    if !context.trades(checked.pair) {
        let answer = Answer::PairNotTraded { id };
        door.remember(id, &answer);
        return answer;
    }
    let lookup = tokio::time::timeout(door.node_wait, door.node.get_notes_by_id(&[id])).await;
    let in_block = match lookup {
        Ok(Ok(found)) => found.iter().any(|note| note.id() == id),
        Ok(Err(_)) | Err(_) => {
            door.node_failed().await;
            return unavailable(Some(id), "node_unavailable", Duration::from_secs(2));
        }
    };
    if !in_block {
        let answer = Answer::NotInBlock { id };
        door.remember(id, &answer);
        return answer;
    }
    let answer = match door.link.ask(body.to_vec(), SOLVER_WAIT).await {
        Ok(wire) => from_solver(id, &wire),
        Err(LinkError::Busy) => Answer::Busy,
        Err(LinkError::NotLinked) => unavailable(Some(id), "no_solver", Duration::from_secs(5)),
        Err(LinkError::Timeout) => unavailable(Some(id), "solver_slow", Duration::from_secs(2)),
    };
    door.remember(id, &answer);
    answer
}

/// The solver's answer as the wallet sees it.
fn from_solver(id: NoteId, wire: &super::proto::NoteAnswer) -> Answer {
    let after = Duration::from_millis(u64::from(wire.retry_after_ms));
    match wire.state() {
        AnswerState::Live => Answer::Taken { id, state: "live" },
        AnswerState::Settling => Answer::Taken {
            id,
            state: "settling",
        },
        AnswerState::Done => Answer::Taken { id, state: "done" },
        AnswerState::Invalid => Answer::Invalid {
            id: Some(id),
            reason: wire.reason.clone(),
        },
        AnswerState::Retry => match wire.retry_reason() {
            RetryReason::NotInBlock => Answer::NotInBlock { id },
            RetryReason::Busy => Answer::Busy,
            RetryReason::PairNotTraded => Answer::PairNotTraded { id },
            RetryReason::Behind | RetryReason::Unavailable | RetryReason::Unspecified => {
                unavailable(Some(id), &wire.reason, after)
            }
        },
        AnswerState::Unspecified => unavailable(Some(id), "unavailable", after),
    }
}
