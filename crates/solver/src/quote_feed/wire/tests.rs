use std::time::{Duration, Instant};

use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
};
use rand::{Rng, SeedableRng};

use super::*;
use crate::price::test_support::{eth, market, plan, usdt};
use crate::price::PriceSnapshot;

fn heartbeat(seq: u64) -> proto::Frame {
    proto::Frame {
        kind: Some(proto::frame::Kind::Heartbeat(proto::Heartbeat {
            seq,
            sent_ms: 7,
        })),
    }
}

#[test]
fn frames_come_back_whatever_the_chunks() {
    let frames: Vec<_> = (0..50).map(heartbeat).collect();
    let mut bytes = Vec::new();
    for frame in &frames {
        encode(frame, &mut bytes);
    }
    let mut rng = rand::rngs::StdRng::seed_from_u64(3);
    let mut decoder = Decoder::default();
    let mut read = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let end = (at + rng.random_range(1..9)).min(bytes.len());
        decoder.push(&bytes[at..end]);
        at = end;
        while let Some(frame) = decoder.next_frame().unwrap() {
            read.push(frame);
        }
    }
    assert_eq!(read, frames);
    assert_eq!(decoder.buffered(), 0);
}

#[test]
fn a_partial_frame_waits_and_a_bad_one_is_refused() {
    let mut bytes = Vec::new();
    encode(&heartbeat(1), &mut bytes);
    let mut decoder = Decoder::default();
    decoder.push(&bytes[..bytes.len() - 1]);
    assert_eq!(decoder.next_frame(), Ok(None));
    decoder.push(&bytes[bytes.len() - 1..]);
    assert_eq!(decoder.next_frame(), Ok(Some(heartbeat(1))));

    let mut too_long = Decoder::default();
    too_long.push(&(MAX_FRAME_BYTES as u32 + 1).to_be_bytes());
    assert_eq!(
        too_long.next_frame(),
        Err(WireError::TooLong(MAX_FRAME_BYTES + 1))
    );

    let mut garbage = Decoder::default();
    garbage.push(&[0, 0, 0, 3, 0xff, 0xff, 0xff]);
    assert!(matches!(garbage.next_frame(), Err(WireError::Decode(_))));
}

fn pair() -> Pair {
    (
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap(),
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap(),
    )
}

#[test]
fn plain_values_round_trip_and_bad_ones_are_refused() {
    assert_eq!(pair_from(Some(&pair_to_wire(pair()))), Ok(pair()));
    assert_eq!(
        digest_from(&digest_to_wire(pair(), u128::MAX - 5)),
        Ok((pair(), u128::MAX - 5))
    );
    let entry = BookEntry {
        id: 9_u64,
        pair: pair(),
        rate: RateKey::new(30, 10),
        priority: 4,
        min_fill_step: 2,
    };
    let back = order_from(pair(), &order_to_wire(&entry)).unwrap();
    assert_eq!(
        (
            back.id,
            back.rate.requested,
            back.rate.offered,
            back.priority,
            back.min_fill_step
        ),
        (9, 30, 10, 4, 2)
    );
    let price = BatchPrice::from_ratio(3, 7).unwrap();
    assert_eq!(price_from(Some(&price_to_wire(price))), Ok(price));

    assert_eq!(token_from(&[1; 14]), Err(WireError::Invalid("token id")));
    let zero = proto::Order {
        rate_offered: 0,
        ..order_to_wire(&entry)
    };
    assert_eq!(
        order_from(pair(), &zero),
        Err(WireError::Invalid("order amount"))
    );
    let no_base = proto::Price {
        base_units: vec![0; 32],
        ..price_to_wire(price)
    };
    assert_eq!(price_from(Some(&no_base)), Err(WireError::Invalid("price")));
    let short = proto::PairDigest {
        digest: vec![0; 15],
        ..digest_to_wire(pair(), 1)
    };
    assert_eq!(digest_from(&short), Err(WireError::Invalid("digest")));
}

#[test]
fn the_context_round_trips() {
    let rules = PairRules {
        band_bps: 30,
        quote_ttl: Some(Duration::from_millis(1500)),
        reference_amount: Some("12.5".parse().unwrap()),
    };
    let mut market = market("ETH-USDT", eth(), usdt(), "ETHUSDT");
    market.rules = rules;
    let context = Context {
        tokens: vec![RegisteredTokenRow {
            token_id: token_bytes(eth()),
            decimals: Some(18),
            ticker: Some("ETH".into()),
        }],
        plan: plan(vec![market]),
        terms: AnswerTerms {
            vs_currency: "usdt".into(),
            precision: "full".into(),
            swap_matching_trigger_ms: 1,
            swap_sync_ms: 2,
            swap_proving_ms: 3,
            swap_block_ms: 4,
            swap_offmarket_tolerance_bps: 5,
            clearing_fee_ppm: 6,
        },
    };
    let wire = context_to_wire(&context);
    let back = context_from(Some(&wire)).unwrap();
    assert_eq!(context_to_wire(&back), wire);
    assert_eq!(back.terms, context.terms);
    assert_eq!(back.plan.clearing_markets()[0].rules, rules);

    for change in [
        |terms: &mut proto::Terms| terms.clearing_fee_ppm = crate::clearing::PPM_DENOMINATOR,
        |terms: &mut proto::Terms| terms.proving_ms = u64::MAX,
        |terms: &mut proto::Terms| terms.offmarket_tolerance_bps = 10_001,
    ] {
        let mut bad = wire.clone();
        change(bad.terms.as_mut().unwrap());
        assert_eq!(
            context_from(Some(&bad)).unwrap_err(),
            WireError::Invalid("terms")
        );
    }

    let mut bad = wire.clone();
    bad.clearing[0].symbol = "ETH-USDT".into();
    assert_eq!(
        context_from(Some(&bad)).unwrap_err(),
        WireError::Invalid("symbol")
    );
    assert_eq!(
        context_from(None).unwrap_err(),
        WireError::Missing("context")
    );
}

#[test]
fn markets_round_trip_and_an_unlisted_symbol_is_refused() {
    let snapshot = PriceSnapshot::for_tests(
        &[(pair().0, pair().1, "2", Instant::now())],
        &[(pair().1, None)],
        Duration::from_secs(3),
    );
    let wire = markets_to_wire(snapshot.markets(), snapshot.ttl());
    let (markets, ttl) = markets_from(&wire).unwrap();
    assert_eq!(ttl, Duration::from_secs(3));
    assert_eq!(markets.parts(), snapshot.markets().parts());

    let mut bad = wire.clone();
    bad.pairs[0].symbol = 5;
    assert_eq!(
        markets_from(&bad).unwrap_err(),
        WireError::Invalid("markets")
    );
}

#[test]
fn a_quote_keeps_its_age_plus_the_delay() {
    let now = Instant::now();
    let received_at = now.checked_sub(Duration::from_millis(2_000)).unwrap();
    let quote = SymbolQuote::Valid(Quote {
        update_id: 11,
        mid: "1.25".parse().unwrap(),
        received_at,
    });
    let wire = quote_to_wire(2, &quote, now);
    let arrived = now + Duration::from_millis(40);
    let (index, back) = quote_from(&wire, arrived, Duration::from_millis(40)).unwrap();
    assert_eq!(index, 2);
    let SymbolQuote::Valid(back) = back else {
        panic!("a valid quote");
    };
    assert_eq!((back.update_id, back.mid), (11, "1.25".parse().unwrap()));
    // Dated as old as it was when sent, plus the delay on the way.
    assert_eq!(arrived - back.received_at, Duration::from_millis(2_040));

    for state in [SymbolQuote::Missing, SymbolQuote::Invalid { update_id: 4 }] {
        let wire = quote_to_wire(0, &state, now);
        assert_eq!(quote_from(&wire, now, Duration::ZERO).unwrap(), (0, state));
    }
}

#[test]
fn a_remembered_price_keeps_how_long_the_book_was_empty() {
    let now = tokio::time::Instant::now();
    let limit = BatchPrice::from_ratio(5, 2).unwrap();
    let memory = Remembered {
        limit,
        empty_since: Some(now.checked_sub(Duration::from_millis(3_000)).unwrap()),
    };
    let wire = remembered_to_wire(pair(), &memory, now);
    let arrived = now + Duration::from_millis(10);
    let (back_pair, back) = remembered_from(&wire, arrived, Duration::from_millis(10)).unwrap();
    let back = back.unwrap();
    assert_eq!(back_pair, pair());
    assert_eq!(back.limit, limit);
    assert_eq!(
        arrived - back.empty_since.unwrap(),
        Duration::from_millis(3_010)
    );

    let found = Remembered {
        limit,
        empty_since: None,
    };
    let wire = remembered_to_wire(pair(), &found, now);
    assert_eq!(
        remembered_from(&wire, now, Duration::ZERO).unwrap().1,
        Some(found)
    );
}

/// An age longer than the receiver's clock can date fails closed: the
/// quote is treated as missing, the memory as expired.
#[test]
fn an_age_beyond_the_clock_fails_closed() {
    let now = Instant::now();
    let quote = proto::SymbolQuote {
        symbol: 0,
        quote: Some(proto::symbol_quote::Quote::Valid(proto::ValidQuote {
            update_id: 1,
            mid: "2".into(),
            age_ms: u64::MAX / 2,
        })),
    };
    // Where the clock can date it (macOS), it is that old; where it cannot
    // (Linux, past the uptime), it is missing. Never fresher.
    match quote_from(&quote, now, Duration::ZERO).unwrap().1 {
        SymbolQuote::Missing => {}
        SymbolQuote::Valid(valid) => {
            assert!(now.duration_since(valid.received_at) >= Duration::from_millis(u64::MAX / 2))
        }
        other => panic!("{other:?}"),
    }
    let memory = proto::RememberedPrice {
        pair: Some(pair_to_wire(pair())),
        limit: Some(price_to_wire(BatchPrice::from_ratio(1, 1).unwrap())),
        empty_for_ms: Some(u64::MAX / 2),
    };
    let now = tokio::time::Instant::now();
    let (_, back) = remembered_from(&memory, now, Duration::ZERO).unwrap();
    assert!(back.is_none_or(|memory| !memory.alive(now)), "{back:?}");
}
