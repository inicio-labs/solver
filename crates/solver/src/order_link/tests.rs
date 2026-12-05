//! The order link end to end on localhost: a quote host end, a solver link
//! and a fake ingest door.

use std::time::Duration;

use miden_protocol::crypto::utils::Serializable;
use miden_protocol::note::NoteType;
use miden_protocol::testing::account_id::ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::host::{LinkError, OrderLink};
use super::proto::{self, note_answer::State};
use super::solver::{run, Linking};
use super::PROTOCOL;
use crate::db::postgres_test::{order_of, Side};
use crate::wallet_order::door::{DoorAnswer, DoorRequest};

fn solver() -> miden_protocol::account::AccountId {
    ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
        .try_into()
        .unwrap()
}

fn hello(epoch: u64) -> proto::LinkHello {
    proto::LinkHello {
        protocol: PROTOCOL,
        network: "testnet".into(),
        owner_epoch: epoch,
        nonce: 7,
        build: "test".into(),
        genesis: vec![9; 32],
        solver_account: <[u8; 15]>::from(solver()).to_vec(),
    }
}

struct Rig {
    link: OrderLink,
    cancel: CancellationToken,
    door: mpsc::Receiver<DoorRequest>,
    addr: String,
}

async fn rig(door_room: usize) -> Rig {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let link = OrderLink::default();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let (link, cancel) = (link.clone(), cancel.clone());
        async move { link.serve(listener, "testnet".into(), 2, cancel).await }
    });
    let (door_tx, door) = mpsc::channel(door_room);
    start_solver(&addr, 1, door_tx, &cancel);
    let rig = Rig {
        link,
        cancel,
        door,
        addr,
    };
    wait_linked(&rig.link).await;
    rig
}

fn start_solver(
    addr: &str,
    epoch: u64,
    door: mpsc::Sender<DoorRequest>,
    cancel: &CancellationToken,
) {
    let linking = Linking {
        endpoints: vec![addr.to_owned()],
        hello: hello(epoch),
        solver_id: ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
            .try_into()
            .unwrap(),
        door,
    };
    tokio::spawn(run(linking, cancel.clone()));
}

async fn wait_linked(link: &OrderLink) {
    for _ in 0..100 {
        if link.linked() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the solver never linked");
}

#[tokio::test]
async fn a_wallet_order_reaches_ingest_and_its_answer_comes_back() {
    let mut rig = rig(4).await;
    assert_eq!(rig.link.genesis(), Some(vec![9; 32]));
    assert_eq!(rig.link.solver_account(), Some(solver()));
    let note = order_of(1, Side::Sell, 100, 50, NoteType::Private);
    tokio::spawn(async move {
        let request = rig.door.recv().await.unwrap();
        let id = crate::wallet_order::check_structure(
            &request.note,
            ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
                .try_into()
                .unwrap(),
        )
        .unwrap()
        .id;
        request.reply.send(DoorAnswer::Live(id)).unwrap();
    });
    let answer = rig
        .link
        .ask(note.to_bytes(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(answer.state(), State::Live);
    assert_eq!(answer.note_id, note.id().to_bytes());
    rig.cancel.cancel();
}

#[tokio::test]
async fn junk_is_answered_by_the_link_and_never_reaches_ingest() {
    let mut rig = rig(4).await;
    let answer = rig
        .link
        .ask(vec![1, 2, 3], Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(answer.state(), State::Invalid);
    assert_eq!(answer.reason, "not_a_note");
    assert!(rig.door.try_recv().is_err());
    rig.cancel.cancel();
}

#[tokio::test]
async fn a_full_door_is_busy_and_a_silent_one_times_out() {
    let rig = rig(1).await;
    let note = order_of(2, Side::Sell, 100, 50, NoteType::Private).to_bytes();
    // Nobody reads the door: the first request waits, the second finds it full.
    let first = tokio::spawn({
        let (link, note) = (rig.link.clone(), note.clone());
        async move { link.ask(note, Duration::from_millis(500)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = rig.link.ask(note, Duration::from_secs(2)).await.unwrap();
    assert_eq!(second.state(), State::Retry);
    assert_eq!(second.reason, "busy");
    assert_eq!(first.await.unwrap(), Err(LinkError::Timeout));
    rig.cancel.cancel();
}

#[tokio::test]
async fn without_a_solver_the_host_says_not_linked() {
    let link = OrderLink::default();
    let answer = link.ask(vec![1], Duration::from_millis(100)).await;
    assert_eq!(answer, Err(LinkError::NotLinked));
}

#[tokio::test]
async fn an_older_solver_cannot_take_the_link_while_the_current_one_is_up() {
    let mut rig = rig(4).await;
    // A newer solver (epoch 2) takes over...
    let (newer_tx, mut newer) = mpsc::channel(4);
    start_solver(&rig.addr, 2, newer_tx, &rig.cancel);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let note = order_of(3, Side::Sell, 100, 50, NoteType::Private);
    let id = note.id();
    tokio::spawn(async move {
        let request = newer.recv().await.unwrap();
        request.reply.send(DoorAnswer::Done(id)).unwrap();
    });
    let answer = rig
        .link
        .ask(note.to_bytes(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(answer.state(), State::Done, "the newer solver answers");
    // ...and the older one (epoch 1) keeps being refused: it never sees a request.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(rig.door.try_recv().is_err());
    rig.cancel.cancel();
}
