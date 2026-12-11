//! The swap quote's fill check ([`crate::swap_eta::judge`]) against the
//! matcher itself: the same book, as notes in the matcher's book and as the
//! quote book the price API reads, must give the same fill.

use std::sync::Arc;

use miden_protocol::asset::{AssetAmount, FungibleAsset};
use miden_protocol::crypto::rand::{FeltRng, RandomCoin};
use miden_protocol::note::{Note, NoteType};
use miden_protocol::testing::account_id::{
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
    ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE,
};
use miden_protocol::Word;
use miden_standards::note::{PswapNote, PswapNoteStorage};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::clearing_book::ClearingBook;
use crate::book_feed::{BookCopy, BookEntry};
use crate::clearing::{BatchPrice, ClearingConfig, ClearingOutcome, Order, OrderSide, PairMatcher};
use crate::swap_eta::{judge, FillStatus, PriceBand, ProposedOrder, Verdict, VerdictTerms};
use crate::types::{BookOrder, TokenId};

fn base() -> TokenId {
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap()
}

fn quote() -> TokenId {
    ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap()
}

/// An order: `sell` offers base for quote, else quote for base.
#[derive(Clone, Copy, Debug)]
struct Spec {
    sell: bool,
    offered: u64,
    requested: u64,
    min_fill_step: u64,
}

impl Spec {
    fn sell(offered: u64, requested: u64, min_fill_step: u64) -> Self {
        Self {
            sell: true,
            offered,
            requested,
            min_fill_step,
        }
    }

    fn buy(offered: u64, requested: u64, min_fill_step: u64) -> Self {
        Self {
            sell: false,
            offered,
            requested,
            min_fill_step,
        }
    }

    fn tokens(&self) -> (TokenId, TokenId) {
        if self.sell {
            (base(), quote())
        } else {
            (quote(), base())
        }
    }

    fn side(&self) -> OrderSide {
        if self.sell {
            OrderSide::SellBase
        } else {
            OrderSide::BuyBase
        }
    }

    fn proposed(&self) -> ProposedOrder {
        ProposedOrder {
            offered: self.offered,
            requested: self.requested,
            min_fill_step: self.min_fill_step,
        }
    }

    fn note(&self, seq: u64, coin: &mut RandomCoin) -> BookOrder {
        let (offered_token, requested_token) = self.tokens();
        let creator = ACCOUNT_ID_REGULAR_PUBLIC_ACCOUNT_IMMUTABLE_CODE
            .try_into()
            .unwrap();
        let note: Note = PswapNote::builder()
            .sender(creator)
            .storage(
                PswapNoteStorage::builder()
                    .min_requested_asset(
                        FungibleAsset::new(requested_token, self.requested).unwrap(),
                    )
                    .min_fill_step(AssetAmount::new(self.min_fill_step).unwrap())
                    .creator_account_id(creator)
                    .build(),
            )
            .serial_number(coin.draw_word())
            .note_type(NoteType::Public)
            .offered_asset(FungibleAsset::new(offered_token, self.offered).unwrap())
            .build()
            .unwrap()
            .into();
        BookOrder {
            priority_seq: seq,
            arrival_unix: 1,
            note: Arc::new(note),
            maker: None,
        }
    }
}

/// The verdict's fill part: status, fillable offered, fillable requested.
type Fill = (FillStatus, u64, u64);

fn fill_of(spec: &Spec, paid: u64, released: u64) -> Fill {
    if paid >= spec.requested {
        (FillStatus::Full, spec.offered, spec.requested)
    } else if released > 0 {
        (FillStatus::Partial, released, paid)
    } else {
        (FillStatus::None, 0, 0)
    }
}

/// The resting `book` as both the matcher and the price API hold it.
struct Books {
    resting: Vec<BookOrder>,
    copy: BookCopy,
}

impl Books {
    fn new(book: &[Spec], coin: &mut RandomCoin) -> Self {
        let resting: Vec<BookOrder> = book
            .iter()
            .enumerate()
            .map(|(i, spec)| spec.note(i as u64 + 1, coin))
            .collect();
        let mut copy = BookCopy::with_levels();
        for order in &resting {
            copy.insert(BookEntry::of(&Order::from_book_order(order).unwrap()));
        }
        Self { resting, copy }
    }

    /// What the matcher pays and releases `ours`, the newest order, at
    /// `price`: `(paid, released)`, `(0, 0)` when it is not filled.
    fn matcher(&self, ours: &BookOrder, price: BatchPrice, fee_ppm: u32) -> (u64, u64) {
        let mut book = ClearingBook::default();
        for order in self.resting.iter().chain([ours]) {
            book.insert(order).unwrap();
        }
        let config = ClearingConfig {
            protocol_fee_ppm: fee_ppm,
            ..ClearingConfig::default()
        };
        let batch = book
            .build_pair_batch(base(), quote(), price, &config)
            .unwrap();
        let ClearingOutcome::Accepted(plan) = PairMatcher::new(&batch, &config).clear().unwrap()
        else {
            return (0, 0);
        };
        plan.candidate
            .executions
            .iter()
            .find(|execution| execution.order_id == ours.note.id())
            .map_or((0, 0), |execution| {
                (
                    execution.payment.amount().as_u64(),
                    execution.release.amount().as_u64(),
                )
            })
    }

    /// The price API's verdict on `ours` at `price`.
    fn quote(&self, ours: &Spec, price: BatchPrice, fee_ppm: u32) -> Verdict {
        let book = self.copy.quote_book();
        let (offered, requested) = ours.tokens();
        judge(
            ours.side(),
            price,
            VerdictTerms {
                fee_ppm,
                tolerance_bps: 0,
            },
            ours.proposed(),
            (offered, requested),
            book.queue((offered, requested)),
            book.queue((requested, offered)),
        )
        .unwrap()
    }
}

/// The quote's verdict on `ours`, checked against the matcher on the same
/// book: its fill, and `max_offered` against the largest order at its rate.
fn checked(book: &[Spec], ours: Spec, price: BatchPrice, fee_ppm: u32) -> Verdict {
    let mut coin = RandomCoin::new(Word::default());
    let books = Books::new(book, &mut coin);
    let verdict = books.quote(&ours, price, fee_ppm);
    assert_eq!(verdict.band, PriceBand::AtMarket, "{ours:?}");

    let newest = book.len() as u64 + 1;
    let (paid, released) = books.matcher(&ours.note(newest, &mut coin), price, fee_ppm);
    assert_eq!(
        (
            verdict.status,
            verdict.fillable_offered,
            verdict.fillable_requested
        ),
        fill_of(&ours, paid, released),
        "fill of {ours:?} in {book:?}"
    );

    let scale = AssetAmount::MAX.as_u64() / ours.offered.max(ours.requested);
    let largest = Spec {
        offered: ours.offered * scale,
        requested: ours.requested * scale,
        min_fill_step: 0,
        ..ours
    };
    let (_, most) = books.matcher(&largest.note(newest, &mut coin), price, fee_ppm);
    assert_eq!(
        verdict.max_offered,
        Some(most),
        "max offered of {ours:?} in {book:?}"
    );
    verdict
}

fn one() -> BatchPrice {
    BatchPrice::from_ratio(1, 1).unwrap()
}

fn status(verdict: &Verdict) -> (FillStatus, u64, u64) {
    (
        verdict.status,
        verdict.fillable_offered,
        verdict.fillable_requested,
    )
}

/// Issue #91: an older order with a minimum the buyers cannot reach does
/// not count ahead of ours; it takes no part, and ours fills.
#[test]
fn an_unreachable_minimum_ahead_does_not_block_ours() {
    let book = [
        // Ahead of ours (a better rate), all or nothing, larger than the
        // buyers.
        Spec::sell(5_000, 4_900, 4_900),
        Spec::buy(1_000, 990, 0),
    ];
    let v = checked(&book, Spec::sell(500, 495, 0), one(), 0);
    assert_eq!(status(&v), (FillStatus::Full, 500, 495));
}

/// A buyer that only fills whole, larger than ours, cannot trade with ours:
/// nothing fills, though a larger order at our rate would take it.
#[test]
fn a_larger_all_or_nothing_buyer_does_not_fill_ours() {
    let book = [Spec::buy(10_000, 9_900, 9_900)];
    let v = checked(&book, Spec::sell(500, 495, 0), one(), 0);
    assert_eq!(status(&v), (FillStatus::None, 0, 0));
    assert_eq!(v.max_offered, Some(10_000));
}

/// The matcher fills the most volume first: our all-or-nothing order is
/// filled in place of a better-priced flexible seller ahead, because that
/// trades 100 instead of 40.
#[test]
fn our_own_minimum_can_take_the_fill_from_an_order_ahead() {
    let book = [Spec::sell(40, 30, 0), Spec::buy(100, 99, 0)];
    let v = checked(&book, Spec::sell(100, 99, 100), one(), 0);
    assert_eq!(status(&v), (FillStatus::Full, 100, 99));
}

/// Our order behind a full window of eligible orders on its side is not in
/// the batch at all, whatever the buyers hold.
#[test]
fn an_order_behind_a_full_window_does_not_fill() {
    let mut book: Vec<Spec> = (0..100).map(|_| Spec::sell(10, 9, 0)).collect();
    book.push(Spec::buy(100_000, 99_000, 0));
    let v = checked(&book, Spec::sell(10, 9, 0), one(), 0);
    assert_eq!(status(&v), (FillStatus::None, 0, 0));
}

fn random_spec(rng: &mut StdRng, sell: bool) -> Spec {
    let offered = rng.random_range(1_000..1_000_000u64);
    // Within 3% of the mid; about a third are not eligible at it.
    let rate = rng.random_range(0.97..1.01);
    let requested = ((offered as f64 * rate) as u64).max(1);
    let min_fill_step = match rng.random_range(0..10) {
        0 => requested,
        1 => ((requested as f64 * rng.random_range(0.1..0.9)) as u64).max(1),
        _ => 0,
    };
    Spec {
        sell,
        offered,
        requested,
        min_fill_step,
    }
}

/// Random books, with and without the fee: the quote's verdict is the
/// matcher's fill every time.
#[test]
fn the_quote_fills_what_the_matcher_fills() {
    let mut rng = StdRng::seed_from_u64(91);
    let mut filled = 0;
    for case in 0..150 {
        let mut book = Vec::new();
        for sell in [true, false] {
            for _ in 0..rng.random_range(0..25) {
                book.push(random_spec(&mut rng, sell));
            }
        }
        let fee_ppm = if case % 2 == 0 { 0 } else { 1_000 };
        // Ours: at market.
        let sell = rng.random_bool(0.5);
        let offered = rng.random_range(1_000..2_000_000u64);
        let requested = ((offered as f64 * rng.random_range(0.95..0.998)) as u64).max(1);
        let min_fill_step = match rng.random_range(0..3) {
            0 => 0,
            1 => ((requested as f64 * rng.random_range(0.1..0.9)) as u64).max(1),
            _ => requested,
        };
        let ours = Spec {
            sell,
            offered,
            requested,
            min_fill_step,
        };
        let v = checked(&book, ours, one(), fee_ppm);
        if v.status != FillStatus::None {
            filled += 1;
        }
    }
    // The books are not all empty or all out of reach.
    assert!((30..150).contains(&filled), "filled {filled} of 150");
}

/// The quote's copy of the PSWAP payout gives out what the note does, for
/// every payment up to and past the ask.
#[test]
fn the_quote_pays_out_what_the_note_does() {
    let mut rng = StdRng::seed_from_u64(479);
    let mut coin = RandomCoin::new(Word::default());
    for _ in 0..2_000 {
        let offered = match rng.random_range(0..3) {
            0 => rng.random_range(1..1_000u64),
            1 => rng.random_range(1..1_000_000_000u64),
            _ => rng.random_range(1..=AssetAmount::MAX.as_u64()),
        };
        let requested = match rng.random_range(0..3) {
            0 => rng.random_range(1..1_000u64),
            1 => rng.random_range(1..1_000_000_000u64),
            _ => rng.random_range(1..=AssetAmount::MAX.as_u64()),
        };
        let spec = Spec::sell(offered, requested, 0);
        let order = Order::from_book_order(&spec.note(1, &mut coin)).unwrap();
        for payment in [
            1,
            requested / 2,
            requested.saturating_sub(1),
            requested,
            rng.random_range(1..=requested),
        ] {
            let payment = payment.max(1);
            assert_eq!(
                crate::clearing::pswap_payout(offered, requested, payment).unwrap(),
                order
                    .pswap_note()
                    .calculate_offered_for_requested(payment)
                    .unwrap(),
                "{offered} for {requested}, paid {payment}"
            );
        }
    }
}
