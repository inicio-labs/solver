//! The order link end to end on localhost: a quote host end, a solver link
//! and a fake wallet order door.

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
async fn a_wallet_order_reaches_the_door_and_its_answer_comes_back() {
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
async fn junk_is_answered_by_the_link_and_never_reaches_the_door() {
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
        while let Some(request) = newer.recv().await {
            let _ = request.reply.send(DoorAnswer::Done(id));
        }
    });
    let answer = rig
        .link
        .ask(note.to_bytes(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(answer.state(), State::Done, "the newer solver answers");
    // ...and an older one (epoch 1) is refused while it is up: a hello sent
    // by hand is closed, and the newer solver still answers.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut older = tokio::net::TcpStream::connect(&rig.addr).await.unwrap();
        let mut bytes = Vec::new();
        crate::quote_feed::wire::encode(
            &super::frame(proto::link_frame::Kind::Hello(hello(1))),
            &mut bytes,
        );
        older.write_all(&bytes).await.unwrap();
        let mut buf = [0u8; 64];
        let read = tokio::time::timeout(Duration::from_secs(2), older.read(&mut buf)).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "the host closed the older solver's link"
        );
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let answer = rig
        .link
        .ask(note.to_bytes(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(answer.state(), State::Done, "still the newer solver");
    assert!(rig.door.try_recv().is_err());
    rig.cancel.cancel();
}

#[tokio::test]
async fn a_request_its_asker_stops_waiting_for_leaves_no_entry() {
    let rig = rig(4).await;
    let note = order_of(4, Side::Sell, 100, 50, NoteType::Private).to_bytes();
    // Nobody reads the door, so no answer comes; the asker goes away first
    // (a wallet that disconnects, or the route's own timeout).
    let asking = tokio::spawn({
        let link = rig.link.clone();
        async move { link.ask(note, Duration::from_secs(30)).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(rig.link.pending_len(), 1);
    asking.abort();
    let _ = asking.await;
    assert_eq!(rig.link.pending_len(), 0);
    rig.cancel.cancel();
}

#[tokio::test]
async fn a_peer_that_trickles_bytes_without_a_hello_is_dropped() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rig = rig(4).await;
    let mut stream = tokio::net::TcpStream::connect(&rig.addr).await.unwrap();
    // A length prefix for a large frame, then one byte a second: each read
    // alone is inside the silence limit, the hello never is.
    stream.write_all(&1000_u32.to_be_bytes()).await.unwrap();
    let started = tokio::time::Instant::now();
    let mut closed = false;
    for _ in 0..12 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if stream.write_all(&[0]).await.is_err() {
            closed = true;
            break;
        }
        let mut byte = [0u8; 1];
        if let Ok(Ok(0)) =
            tokio::time::timeout(Duration::from_millis(10), stream.read(&mut byte)).await
        {
            closed = true;
            break;
        }
    }
    assert!(closed, "the host kept a peer that never said hello");
    assert!(started.elapsed() < super::SILENCE + Duration::from_secs(2));
    rig.cancel.cancel();
}

#[tokio::test]
async fn a_solver_on_another_network_is_never_linked() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let link = OrderLink::default();
    let cancel = CancellationToken::new();
    tokio::spawn({
        let (link, cancel) = (link.clone(), cancel.clone());
        async move { link.serve(listener, "mainnet".into(), 2, cancel).await }
    });
    let (door_tx, _door) = mpsc::channel(4);
    start_solver(&addr, 1, door_tx, &cancel);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!link.linked(), "a testnet solver linked to a mainnet host");
    cancel.cancel();
}

#[tokio::test]
async fn the_linked_metric_is_shown_only_while_the_link_is_served() {
    let quiet = OrderLink::default();
    assert_eq!(quiet.linked_now(), None, "no line with [orders] off");
    quiet.mark_serving();
    assert_eq!(quiet.linked_now(), Some(false), "served, no solver yet");

    let rig = rig(4).await;
    assert_eq!(rig.link.linked_now(), Some(true));
    rig.cancel.cancel();
    for _ in 0..100 {
        if rig.link.linked_now() == Some(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the metric still says linked after the link closed");
}
