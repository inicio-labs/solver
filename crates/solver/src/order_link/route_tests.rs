//! The quote host's order door over HTTP: a mock node, a real order link and
//! a fake solver door behind it.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::http::{header, HeaderName, HeaderValue, Method, StatusCode};
use axum_test::TestServer;
use miden_client::rpc::NodeRpcClient;
use miden_client::testing::mock::MockRpcApi;
use miden_protocol::block::BlockNumber;
use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::{Note, NoteType};
use miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE;
use miden_testing::MockChain;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::host::OrderLink;
use super::proto;
use super::route::{orders_router, OrdersDoor};
use super::solver::{run, Linking};
use super::PROTOCOL;
use crate::db::postgres_test::{order_of, Side};
use crate::price_api::QuoteContext;
use crate::types::TokenId;
use crate::wallet_order::door::{DoorAnswer, DoorRequest};
use crate::wallet_order::MAX_NOTE_BYTES;

fn solver() -> miden_protocol::account::AccountId {
    ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
        .try_into()
        .unwrap()
}

struct Rig {
    server: TestServer,
    door: OrdersDoor,
    cancel: CancellationToken,
    committed: Note,
    /// Orders that reached the solver's ingest.
    asked: Arc<AtomicUsize>,
    context: watch::Sender<Arc<QuoteContext>>,
}

/// The pair `note` trades.
fn pair_of(note: &Note) -> (TokenId, TokenId) {
    crate::wallet_order::check_structure(&note.to_bytes(), solver())
        .unwrap()
        .pair
}

/// A door whose node holds `committed`, linked (unless `link` is false) to a
/// solver whose ingest answers every order as live, and that trades
/// `committed`'s pair.
async fn rig(link: bool, genesis_matches: bool) -> Rig {
    rig_with(link, genesis_matches, true).await
}

async fn rig_with(link: bool, genesis_matches: bool, names_account: bool) -> Rig {
    let committed = order_of(1, Side::Sell, 100, 50, NoteType::Private);
    let asked = Arc::new(AtomicUsize::new(0));
    let mut builder = MockChain::builder();
    builder.add_output_note(miden_protocol::transaction::RawOutputNote::Full(
        committed.clone(),
    ));
    let rpc = Arc::new(MockRpcApi::new(builder.build().unwrap()));
    let (genesis, _) = rpc
        .get_block_header_by_number(Some(BlockNumber::GENESIS), false)
        .await
        .unwrap();
    let order_link = OrderLink::default();
    let cancel = CancellationToken::new();
    if link {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn({
            let (order_link, cancel) = (order_link.clone(), cancel.clone());
            async move {
                order_link
                    .serve(listener, "testnet".into(), 2, cancel)
                    .await
            }
        });
        let (door_tx, mut door) = mpsc::channel::<DoorRequest>(4);
        let asked = asked.clone();
        tokio::spawn(async move {
            while let Some(request) = door.recv().await {
                asked.fetch_add(1, Ordering::Relaxed);
                let id = crate::wallet_order::check_structure(&request.note, solver())
                    .unwrap()
                    .id;
                let _ = request.reply.send(DoorAnswer::Live(id));
            }
        });
        let genesis = if genesis_matches {
            genesis.commitment().to_bytes()
        } else {
            vec![0; 32]
        };
        tokio::spawn(run(
            Linking {
                endpoints: vec![addr],
                hello: proto::LinkHello {
                    protocol: PROTOCOL,
                    network: "testnet".into(),
                    owner_epoch: 1,
                    nonce: 1,
                    build: "test".into(),
                    genesis,
                    solver_account: if names_account {
                        <[u8; 15]>::from(solver()).to_vec()
                    } else {
                        Vec::new()
                    },
                },
                solver_id: solver(),
                door: door_tx,
            },
            cancel.clone(),
        ));
        for _ in 0..100 {
            if order_link.linked() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(order_link.linked());
    }
    let node: Arc<dyn NodeRpcClient> = rpc;
    let (context, context_rx) =
        watch::channel(Arc::new(QuoteContext::trading(HashSet::from([pair_of(
            &committed,
        )]))));
    let door = OrdersDoor::new(order_link, node, Duration::from_secs(2), context_rx);
    let server = TestServer::new(orders_router(door.clone()));
    Rig {
        server,
        door,
        cancel,
        committed,
        asked,
        context,
    }
}

async fn post(rig: &Rig, body: Vec<u8>) -> axum_test::TestResponse {
    rig.server
        .post("/v1/orders")
        .content_type("application/octet-stream")
        .bytes(Bytes::from(body))
        .await
}

#[tokio::test]
async fn a_committed_order_is_taken() {
    let rig = rig(true, true).await;
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status_ok();
    let body: Value = response.json();
    assert_eq!(body["state"], "live");
    assert_eq!(body["noteId"], rig.committed.id().to_hex());
    assert_eq!(response.header(header::CACHE_CONTROL), "no-store");
    let open: Value = rig.server.get("/v1/orders").await.json();
    assert_eq!(open["open"], true);
    rig.cancel.cancel();
}

#[tokio::test]
async fn a_note_in_no_block_is_409_and_never_reaches_the_solver() {
    let rig = rig(true, true).await;
    let elsewhere = order_of(2, Side::Sell, 100, 50, NoteType::Private);
    let response = post(&rig, elsewhere.to_bytes()).await;
    response.assert_status(StatusCode::CONFLICT);
    assert_eq!(response.header(header::RETRY_AFTER), "2");
    let body: Value = response.json();
    assert_eq!(body["error"], "not_in_block");
    assert_eq!(body["noteId"], elsewhere.id().to_hex());
    rig.cancel.cancel();
}

#[tokio::test]
async fn junk_is_400_and_wrong_bodies_are_413_and_415() {
    let rig = rig(true, true).await;
    let response = post(&rig, vec![1, 2, 3]).await;
    response.assert_status(StatusCode::BAD_REQUEST);
    let body: Value = response.json();
    assert_eq!(body["reason"], "not_a_note");
    let response = post(&rig, vec![0; MAX_NOTE_BYTES + 1]).await;
    response.assert_status(StatusCode::PAYLOAD_TOO_LARGE);
    let body: Value = response.json();
    assert_eq!(body["error"], "too_large");
    assert_eq!(response.header(header::CACHE_CONTROL), "no-store");
    let response = rig
        .server
        .post("/v1/orders")
        .content_type("application/json")
        .bytes(Bytes::from(rig.committed.to_bytes()))
        .await;
    response.assert_status(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    // The media type is not case-sensitive, and parameters are fine.
    let response = rig
        .server
        .post("/v1/orders")
        .content_type("Application/Octet-Stream; charset=binary")
        .bytes(Bytes::from(rig.committed.to_bytes()))
        .await;
    response.assert_status_ok();
    rig.cancel.cancel();
}

#[tokio::test]
async fn without_a_solver_or_on_another_network_the_door_is_closed() {
    let rig = rig(false, true).await;
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status(StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.maybe_header(header::RETRY_AFTER).is_some());
    let body: Value = response.json();
    assert_eq!(body["reason"], "no_solver");
    let open: Value = rig.server.get("/v1/orders").await.json();
    assert_eq!(open["open"], false);
    assert_eq!(open["reason"], "no_solver");

    // A solver whose hello named no account cannot take orders either.
    let rig = rig_with(true, true, false).await;
    let open: Value = rig.server.get("/v1/orders").await.json();
    assert_eq!(open["open"], false);
    assert_eq!(open["reason"], "no_solver");
    rig.cancel.cancel();

    let rig = rig_other_network().await;
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status(StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = response.json();
    assert_eq!(body["reason"], "wrong_network");
    rig.cancel.cancel();
}

async fn rig_other_network() -> Rig {
    rig(true, false).await
}

#[tokio::test]
async fn browsers_may_post_and_read_retry_after() {
    let rig = rig(false, true).await;
    let response = rig
        .server
        .method(Method::OPTIONS, "/v1/orders")
        .add_header(
            header::ORIGIN,
            HeaderValue::from_static("https://wallet.example"),
        )
        .add_header(
            HeaderName::from_static("access-control-request-method"),
            HeaderValue::from_static("POST"),
        )
        .add_header(
            HeaderName::from_static("access-control-request-headers"),
            HeaderValue::from_static("content-type"),
        )
        .await;
    let methods = response.header(header::ACCESS_CONTROL_ALLOW_METHODS);
    assert!(methods.to_str().unwrap().contains("POST"), "{methods:?}");
    let response = rig
        .server
        .get("/v1/orders")
        .add_header(
            header::ORIGIN,
            HeaderValue::from_static("https://wallet.example"),
        )
        .await;
    let exposed = response.header(header::ACCESS_CONTROL_EXPOSE_HEADERS);
    assert!(
        exposed.to_str().unwrap().contains("retry-after"),
        "{exposed:?}"
    );
}

#[tokio::test]
async fn an_untraded_pair_is_422_remembered_and_never_reaches_the_node_or_solver() {
    let rig = rig(true, true).await;
    rig.context
        .send(Arc::new(QuoteContext::trading(HashSet::from([(
            solver(),
            solver(),
        )]))))
        .unwrap();
    for _ in 0..2 {
        let response = post(&rig, rig.committed.to_bytes()).await;
        response.assert_status(StatusCode::UNPROCESSABLE_ENTITY);
        let body: Value = response.json();
        assert_eq!(body["error"], "pair_not_traded");
        assert_eq!(body["noteId"], rig.committed.id().to_hex());
    }
    // Remembered for its minute: once the pair trades, the note still gets
    // the old answer until then.
    rig.context
        .send(Arc::new(QuoteContext::trading(HashSet::from([pair_of(
            &rig.committed,
        )]))))
        .unwrap();
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status(StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(rig.asked.load(Ordering::Relaxed), 0);
    rig.cancel.cancel();
}

#[tokio::test]
async fn before_the_solvers_context_arrives_the_door_says_not_ready() {
    let rig = rig(true, true).await;
    rig.context.send(Arc::new(QuoteContext::empty())).unwrap();
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status(StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = response.json();
    assert_eq!(body["reason"], "not_ready");
    assert_eq!(rig.asked.load(Ordering::Relaxed), 0);
    rig.cancel.cancel();
}

#[tokio::test]
async fn an_answer_is_reused_for_two_seconds() {
    let rig = rig(true, true).await;
    for _ in 0..3 {
        post(&rig, rig.committed.to_bytes())
            .await
            .assert_status_ok();
    }
    assert_eq!(
        rig.asked.load(Ordering::Relaxed),
        1,
        "asked the solver once"
    );
    tokio::time::sleep(Duration::from_millis(2100)).await;
    post(&rig, rig.committed.to_bytes())
        .await
        .assert_status_ok();
    assert_eq!(rig.asked.load(Ordering::Relaxed), 2, "asked again after it");
    rig.cancel.cancel();
}

#[tokio::test]
async fn past_sixty_four_requests_the_door_is_429_with_retry_after() {
    let rig = rig(true, true).await;
    // The documented cap, written out: the contract is 64.
    let held = rig.door.hold(63);
    post(&rig, rig.committed.to_bytes())
        .await
        .assert_status_ok();
    let _last = rig.door.hold(1);
    let response = post(&rig, rig.committed.to_bytes()).await;
    response.assert_status(StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.header(header::RETRY_AFTER), "1");
    assert_eq!(response.header(header::CACHE_CONTROL), "no-store");
    drop(held);
    rig.cancel.cancel();
}
