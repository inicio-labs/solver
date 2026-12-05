//! The quote host's order door over HTTP: a mock node, a real order link and
//! a fake solver door behind it.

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
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::host::OrderLink;
use super::proto;
use super::route::{orders_router, OrdersDoor};
use super::solver::{run, Linking};
use super::PROTOCOL;
use crate::db::postgres_test::{order_of, Side};
use crate::wallet_order::door::{DoorAnswer, DoorRequest};
use crate::wallet_order::MAX_NOTE_BYTES;

fn solver() -> miden_protocol::account::AccountId {
    ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
        .try_into()
        .unwrap()
}

struct Rig {
    server: TestServer,
    cancel: CancellationToken,
    committed: Note,
}

/// A door whose node holds `committed`, linked (unless `link` is false) to a
/// solver whose ingest answers every order as live.
async fn rig(link: bool, genesis_matches: bool) -> Rig {
    let committed = order_of(1, Side::Sell, 100, 50, NoteType::Private);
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
        tokio::spawn(async move {
            while let Some(request) = door.recv().await {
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
                    solver_account: <[u8; 15]>::from(solver()).to_vec(),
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
    let server = TestServer::new(orders_router(OrdersDoor::new(order_link, node)));
    Rig {
        server,
        cancel,
        committed,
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
    let response = rig
        .server
        .post("/v1/orders")
        .content_type("application/json")
        .bytes(Bytes::from(rig.committed.to_bytes()))
        .await;
    response.assert_status(StatusCode::UNSUPPORTED_MEDIA_TYPE);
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
