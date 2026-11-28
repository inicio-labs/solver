use std::time::{Duration, Instant};

use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};

use super::*;
use crate::book_feed::{BookEntry, Pair};
use crate::matching::types::RateKey;
use crate::quote_feed::wire::Decoder;

fn pair() -> Pair {
    (
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
    )
}

fn arrival() -> Arrival {
    Arrival::now(Duration::ZERO)
}

fn entry(id: u64) -> BookEntry<u64> {
    BookEntry {
        id,
        pair: pair(),
        rate: RateKey::new(20, 10 + id),
        priority: id,
        min_fill_step: 0,
    }
}

fn begin(pairs: u32) -> proto::SnapshotBegin {
    let prices = PriceSnapshot::for_tests(
        &[(pair().0, pair().1, "2", Instant::now())],
        &[],
        Duration::from_secs(5),
    );
    proto::SnapshotBegin {
        seq: 3,
        sent_ms: 0,
        state: Some(proto::State {
            markets: Some(wire::markets_to_wire(prices.markets(), prices.ttl())),
            quotes: vec![wire::quote_to_wire(
                0,
                &prices.symbol_quotes()[0],
                Instant::now(),
            )],
            ..proto::State::default()
        }),
        pairs,
    }
}

fn snapshot_pair(entries: &[BookEntry<u64>]) -> proto::Frame {
    proto::Frame {
        kind: Some(Kind::SnapshotPair(proto::SnapshotPair {
            orders: Some(proto::PairOrders {
                pair: Some(wire::pair_to_wire(pair())),
                orders: entries.iter().map(wire::order_to_wire).collect(),
            }),
        })),
    }
}

fn end(digest: u128) -> proto::Frame {
    proto::Frame {
        kind: Some(Kind::SnapshotEnd(proto::SnapshotEnd {
            seq: 3,
            digests: vec![wire::digest_to_wire(pair(), digest)],
        })),
    }
}

/// The error of a builder step, or `None` when it succeeded.
fn error(result: Result<Option<FeedCopy>, CopyError>) -> Option<CopyError> {
    result.err()
}

fn digest(entries: &[BookEntry<u64>]) -> u128 {
    entries
        .iter()
        .fold(0, |sum, entry| sum.wrapping_add(entry.hash()))
}

#[test]
fn a_snapshot_with_the_solvers_digests_builds_a_copy() {
    let orders = [entry(1), entry(2)];
    let mut builder = SnapshotBuilder::begin(&begin(1), arrival()).unwrap();
    assert_eq!(
        builder
            .add(&snapshot_pair(&orders))
            .unwrap()
            .map(|c| c.seq()),
        None
    );
    let copy = builder.add(&end(digest(&orders))).unwrap().unwrap();
    assert_eq!((copy.seq(), copy.orders()), (3, 2));
    assert!(copy
        .prices()
        .order_market(pair().0, pair().1, Instant::now())
        .is_ok());
}

#[test]
fn a_snapshot_that_differs_is_refused() {
    let orders = [entry(1), entry(2)];
    // A wrong digest.
    let mut builder = SnapshotBuilder::begin(&begin(1), arrival()).unwrap();
    builder.add(&snapshot_pair(&orders)).unwrap();
    assert_eq!(
        error(builder.add(&end(digest(&orders) ^ 1))),
        Some(CopyError::Mismatch)
    );
    // A pair the solver held but did not send.
    let mut builder = SnapshotBuilder::begin(&begin(0), arrival()).unwrap();
    assert_eq!(
        error(builder.add(&end(digest(&orders)))),
        Some(CopyError::Mismatch)
    );
    // Fewer pairs than announced.
    let mut builder = SnapshotBuilder::begin(&begin(2), arrival()).unwrap();
    builder.add(&snapshot_pair(&orders)).unwrap();
    assert_eq!(
        error(builder.add(&end(digest(&orders)))),
        Some(CopyError::Unexpected("snapshot end"))
    );
    // One order twice.
    let mut builder = SnapshotBuilder::begin(&begin(1), arrival()).unwrap();
    assert_eq!(
        error(builder.add(&snapshot_pair(&[entry(1), entry(1)]))),
        Some(CopyError::Wire(WireError::Invalid("order id")))
    );
}

#[test]
fn frames_out_of_place_are_refused() {
    let mut builder = SnapshotBuilder::begin(&begin(0), arrival()).unwrap();
    let beat = proto::Frame {
        kind: Some(Kind::Heartbeat(proto::Heartbeat { seq: 3, sent_ms: 0 })),
    };
    assert_eq!(
        error(builder.add(&beat)),
        Some(CopyError::Unexpected("batch"))
    );
    let mut builder = SnapshotBuilder::begin(&begin(0), arrival()).unwrap();
    let empty_end = proto::Frame {
        kind: Some(Kind::SnapshotEnd(proto::SnapshotEnd {
            seq: 3,
            digests: Vec::new(),
        })),
    };
    let mut copy = builder.add(&empty_end).unwrap().unwrap();
    assert_eq!(copy.apply(&beat, arrival()), Ok(Changed::default()));
    let late_beat = proto::Frame {
        kind: Some(Kind::Heartbeat(proto::Heartbeat { seq: 9, sent_ms: 0 })),
    };
    assert_eq!(
        copy.apply(&late_beat, arrival()),
        Err(CopyError::Gap { have: 3, got: 9 })
    );
    assert_eq!(
        copy.apply(&snapshot_pair(&[]), arrival()),
        Err(CopyError::Unexpected("snapshot"))
    );
    // Bytes that are not a frame never reach the copy.
    let mut decoder = Decoder::default();
    decoder.push(&[0, 0, 0, 1, 0xff]);
    assert!(decoder.next_frame().is_err());
}

#[test]
fn a_batch_must_give_a_digest_for_each_pair_it_changes() {
    let mut builder = SnapshotBuilder::begin(&begin(0), arrival()).unwrap();
    let empty_end = proto::Frame {
        kind: Some(Kind::SnapshotEnd(proto::SnapshotEnd {
            seq: 3,
            digests: Vec::new(),
        })),
    };
    let mut copy = builder.add(&empty_end).unwrap().unwrap();
    let batch = |digests: Vec<proto::PairDigest>| proto::Frame {
        kind: Some(Kind::Batch(proto::Batch {
            from_seq: 4,
            to_seq: 4,
            sent_ms: 0,
            live: vec![proto::PairOrders {
                pair: Some(wire::pair_to_wire(pair())),
                orders: vec![wire::order_to_wire(&entry(1))],
            }],
            gone: Vec::new(),
            digests,
            state: None,
        })),
    };
    assert_eq!(
        copy.clone().apply(&batch(Vec::new()), arrival()),
        Err(CopyError::Mismatch)
    );
    let right = wire::digest_to_wire(pair(), entry(1).hash());
    assert_eq!(
        copy.apply(&batch(vec![right]), arrival())
            .map(|changed| changed.book),
        Ok(true)
    );
    assert_eq!((copy.seq(), copy.orders()), (4, 1));
}
