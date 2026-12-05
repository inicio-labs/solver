//! The public wallet order door on the quote host (docs/wallet-orders.md):
//! `POST /v1/orders` takes a note that is in a block, `GET /v1/orders` says
//! whether the door is open. Cheap, stateless checks and the quote host's
//! own "is it in a block?" lookup run here; the solver repeats them and has
//! the last word.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use miden_client::rpc::NodeRpcClient;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::NoteId;
use serde_json::json;
use tokio::sync::{OnceCell, Semaphore};
use tower_http::cors::{Any, CorsLayer};
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::timeout::TimeoutLayer;

use super::host::{LinkError, OrderLink};
use super::proto::note_answer::State as AnswerState;
use crate::wallet_order::{check_structure, MAX_NOTE_BYTES};

/// Requests in this route at once; more get 429.
pub const IN_FLIGHT_MAX: usize = 64;
/// How long the route waits for the solver.
const SOLVER_WAIT: Duration = Duration::from_secs(5);
/// The node lookup's own deadline.
const NODE_WAIT: Duration = Duration::from_secs(2);
/// A whole request's deadline; past it the wallet gets 503.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(9);
/// How long an answer is reused for the same note.
const ANSWER_TTL: Duration = Duration::from_secs(2);

/// The door's shared state.
#[derive(Clone)]
pub struct OrdersDoor {
    link: OrderLink,
    node: Arc<dyn NodeRpcClient>,
    /// The node's genesis commitment, read once.
    node_genesis: Arc<OnceCell<Vec<u8>>>,
    in_flight: Arc<Semaphore>,
    answers: Arc<Mutex<HashMap<NoteId, (Instant, Answer)>>>,
}

impl OrdersDoor {
    pub fn new(link: OrderLink, node: Arc<dyn NodeRpcClient>) -> Self {
        Self {
            link,
            node,
            node_genesis: Arc::new(OnceCell::new()),
            in_flight: Arc::new(Semaphore::new(IN_FLIGHT_MAX)),
            answers: Arc::default(),
        }
    }

    /// Open: a solver is linked and our node is on its network.
    async fn open(&self) -> Result<(), &'static str> {
        let Some(theirs) = self.link.genesis() else {
            return Err("no_solver");
        };
        let ours = self
            .node_genesis
            .get_or_try_init(|| async {
                let lookup = self
                    .node
                    .get_block_header_by_number(Some(BlockNumber::GENESIS), false);
                match tokio::time::timeout(NODE_WAIT, lookup).await {
                    Ok(Ok((header, _))) => Ok(header.commitment().to_bytes()),
                    _ => Err("node_unavailable"),
                }
            })
            .await?;
        if *ours != theirs {
            return Err("wrong_network");
        }
        Ok(())
    }

    fn remembered(&self, id: NoteId) -> Option<Answer> {
        let mut answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        answers.retain(|_, (at, _)| at.elapsed() < ANSWER_TTL);
        answers.get(&id).map(|(_, answer)| answer.clone())
    }

    fn remember(&self, id: NoteId, answer: &Answer) {
        let mut answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        answers.insert(id, (Instant::now(), answer.clone()));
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

/// The routes, with their own limits: a body cap at the note size, a
/// timeout that answers 503 (never 408), no caching, and CORS for POST.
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
        .layer(SetResponseHeaderLayer::overriding(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        ))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::SERVICE_UNAVAILABLE,
            REQUEST_TIMEOUT,
        ))
        .layer(DefaultBodyLimit::max(MAX_NOTE_BYTES))
        .layer(axum::middleware::from_fn(crate::price_api::count_request))
        .layer(cors)
}

async fn status(State(door): State<OrdersDoor>) -> Json<serde_json::Value> {
    Json(json!({ "open": door.open().await.is_ok() }))
}

async fn post_order(State(door): State<OrdersDoor>, headers: HeaderMap, body: Bytes) -> Response {
    let octets = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/octet-stream"));
    if !octets {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(json!({ "error": "content_type", "reason": "send application/octet-stream" })),
        )
            .into_response();
    }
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
    let lookup = tokio::time::timeout(NODE_WAIT, door.node.get_notes_by_id(&[id])).await;
    let in_block = match lookup {
        Ok(Ok(found)) => found.iter().any(|note| note.id() == id),
        Ok(Err(_)) | Err(_) => {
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
    if !matches!(answer, Answer::Busy | Answer::Unavailable { .. }) {
        door.remember(id, &answer);
    }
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
        AnswerState::Retry if wire.reason == "not_in_block" => Answer::NotInBlock { id },
        AnswerState::Retry if wire.reason == "busy" => Answer::Busy,
        AnswerState::Retry => unavailable(Some(id), &wire.reason, after),
        AnswerState::Unspecified => unavailable(Some(id), "unavailable", after),
    }
}
