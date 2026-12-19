use std::num::NonZeroU64;
use std::ops::RangeInclusive;
use std::sync::Arc;

use miden_protocol::asset::{AssetAmount, FungibleAsset};
use miden_protocol::note::{Note, NoteId};
use miden_standards::note::PswapNote;
use ruint::aliases::U256;

use crate::maker::MakerTag;
use crate::types::{BookOrder, FilledNote, UnixSecs};

use super::config::PPM_DENOMINATOR;
use super::math::{checked_mul, mul_div_ceil, mul_div_floor, ppm_floor, to_asset_amount};
use super::types::{BatchPrice, ClearingError, InvalidOrderReason, OrderExecution};
use crate::types::TokenId;

/// An order's price, compared exactly by cross-multiplication: no floating
/// point, no precision loss. Rate = requested / offered; a lower rate is a
/// more generous order. The live book's index key (see [`OrderKey`]).
#[derive(Clone, Copy, Debug)]
pub struct RateKey {
    pub requested: u64,
    pub offered: u64,
}

impl RateKey {
    pub fn new(requested: u64, offered: u64) -> Self {
        Self { requested, offered }
    }
}

impl PartialEq for RateKey {
    fn eq(&self, other: &Self) -> bool {
        (self.requested as u128) * (other.offered as u128)
            == (other.requested as u128) * (self.offered as u128)
    }
}
impl Eq for RateKey {}

impl PartialOrd for RateKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for RateKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let lhs = self.requested as u128 * other.offered as u128;
        let rhs = other.requested as u128 * self.offered as u128;
        lhs.cmp(&rhs)
    }
}

/// Orders sort by exact rate first, then by their original FIFO sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OrderKey {
    pub(crate) rate: RateKey,
    priority: u64,
}

/// A direct lifecycle view for callers; the book index controls matchability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookStatus {
    Active,
    Inactive,
}

#[derive(Clone, Debug)]
pub struct Order {
    pswap: PswapNote,
    note: Arc<Note>,
    priority: NonZeroU64,
    status: BookStatus,
    arrival_unix: UnixSecs,
    maker: Option<MakerTag>,
}

impl Order {
    #[cfg(test)]
    pub fn from_note(note: &Note, priority_sequence: u64) -> Result<Self, ClearingError> {
        Self::new(
            Arc::new(note.clone()),
            priority_sequence,
            crate::types::now_unix(),
        )
    }

    fn new(
        note: Arc<Note>,
        priority_sequence: u64,
        arrival_unix: UnixSecs,
    ) -> Result<Self, ClearingError> {
        let priority = NonZeroU64::new(priority_sequence).ok_or(ClearingError::InvalidOrder {
            note_id: note.id(),
            reason: InvalidOrderReason::MissingPriority,
        })?;
        let pswap =
            PswapNote::try_from(note.as_ref()).map_err(|source| ClearingError::InvalidPswap {
                note_id: note.id(),
                source,
            })?;
        Ok(Self {
            pswap,
            note,
            priority,
            status: BookStatus::Active,
            arrival_unix,
            maker: None,
        })
    }

    /// Parse the shared original note once, preserving its attachments.
    pub fn from_book_order(order: &BookOrder) -> Result<Self, ClearingError> {
        let mut parsed = Self::new(order.note.clone(), order.priority_seq, order.arrival_unix)?;
        parsed.maker = order.maker;
        Ok(parsed)
    }

    /// Maker-owned orders and private notes stay in the common book but
    /// cannot be offered to RFQ: routing hands the whole note to an outside
    /// DEX, and a private note's contents must not leave the solver.
    pub(crate) fn can_route_to_rfq(&self) -> bool {
        self.maker.is_none()
            && self.note.metadata().note_type() == miden_protocol::note::NoteType::Public
    }

    pub fn id(&self) -> NoteId {
        self.note.id()
    }

    pub(crate) fn note(&self) -> &miden_protocol::note::Note {
        &self.note
    }

    pub fn priority_sequence(&self) -> u64 {
        self.priority.get()
    }

    pub fn is_active(&self) -> bool {
        self.status == BookStatus::Active
    }

    pub(crate) fn activate(&mut self) {
        self.status = BookStatus::Active;
    }

    pub(crate) fn deactivate(&mut self) {
        self.status = BookStatus::Inactive;
    }

    pub(crate) fn index_key(&self) -> ((TokenId, TokenId), OrderKey) {
        let offered = self.offered_asset();
        let requested = self.requested_asset();
        (
            (offered.faucet_id(), requested.faucet_id()),
            OrderKey {
                rate: RateKey::new(requested.amount().as_u64(), offered.amount().as_u64()),
                priority: self.priority_sequence(),
            },
        )
    }

    pub fn pswap_note(&self) -> &PswapNote {
        &self.pswap
    }

    pub fn offered_asset(&self) -> FungibleAsset {
        *self.pswap.offered_asset()
    }

    pub fn requested_asset(&self) -> FungibleAsset {
        *self.pswap.storage().min_requested_asset()
    }

    pub(crate) fn prepare_if_eligible(
        &self,
        side: OrderSide,
        price: BatchPrice,
        fee_ppm: u32,
    ) -> Result<Option<MatchOrder<'_>>, ClearingError> {
        MatchOrder::prepare(
            Some(self),
            self.id(),
            self.offered_asset(),
            self.requested_asset(),
            self.pswap.storage().min_fill_step(),
            side,
            price,
            fee_ppm,
        )
    }

    /// Carry the verified fill and shared original note to the executor.
    pub(crate) fn to_filled_note(&self, execution: &OrderExecution) -> FilledNote {
        FilledNote {
            note_id: self.id(),
            priority_seq: self.priority_sequence(),
            requested_filled: execution.payment.amount().as_u64(),
            note: self.note.clone(),
            arrival_unix: self.arrival_unix,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum OrderSide {
    SellBase,
    BuyBase,
}

impl OrderSide {
    pub(crate) fn opposite(self) -> Self {
        match self {
            OrderSide::SellBase => OrderSide::BuyBase,
            OrderSide::BuyBase => OrderSide::SellBase,
        }
    }
}

/// The `(comparison, payment)` units of an order offering `offered` for
/// `requested` on `side`, when it is eligible to clear at `price` after the
/// `fee_ppm` edge; `None` when it is not. The live book and the price API's
/// swap quotes share this one rule.
pub(crate) fn eligible_units(
    side: OrderSide,
    price: BatchPrice,
    fee_ppm: u32,
    offered: u64,
    requested: u64,
) -> Result<Option<(U256, U256)>, ClearingError> {
    let (comparison_units, payment_units) = match side {
        OrderSide::SellBase => (
            checked_mul(price.quote_units, offered)?,
            checked_mul(price.base_units, requested)?,
        ),
        OrderSide::BuyBase => (
            checked_mul(price.base_units, offered)?,
            checked_mul(price.quote_units, requested)?,
        ),
    };
    let eligible = match side {
        OrderSide::SellBase => {
            checked_mul(payment_units, PPM_DENOMINATOR)?
                <= checked_mul(comparison_units, PPM_DENOMINATOR - fee_ppm)?
        }
        OrderSide::BuyBase => {
            checked_mul(comparison_units, PPM_DENOMINATOR)?
                >= checked_mul(payment_units, PPM_DENOMINATOR + fee_ppm)?
        }
    };
    Ok(eligible.then_some((comparison_units, payment_units)))
}

/// The fee on a full fill worth `comparison_fill` (in the requested asset):
/// the clearing fee, but never more than the surplus over the ask.
pub(crate) fn full_fill_fee(
    comparison_fill: U256,
    requested: AssetAmount,
    fee_ppm: u32,
) -> Result<U256, ClearingError> {
    let surplus = comparison_fill.saturating_sub(U256::from(requested.as_u64()));
    Ok(surplus.min(ppm_floor(comparison_fill, fee_ppm)?))
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct FillInterval {
    pub minimum: U256,
    pub maximum: U256,
}

impl From<RangeInclusive<u128>> for FillInterval {
    fn from(range: RangeInclusive<u128>) -> Self {
        Self {
            minimum: U256::from(*range.start()),
            maximum: U256::from(*range.end()),
        }
    }
}

/// An order's exchange rate between comparison units (its fill, valued at the
/// clearing price) and payment units (the requested asset it receives).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FillScale {
    comparison_units: U256,
    payment_units: U256,
}

impl FillScale {
    pub(crate) fn new(comparison_units: U256, payment_units: U256) -> Self {
        let common = comparison_units.gcd(payment_units);
        Self {
            comparison_units: comparison_units / common,
            payment_units: payment_units / common,
        }
    }

    /// The comparison fills an order may take: from its minimum partial fill
    /// (`min_fill_step`, at most the whole ask) up to the whole order.
    pub(crate) fn fill_interval(
        self,
        min_fill_step: AssetAmount,
        requested: AssetAmount,
    ) -> Result<FillInterval, ClearingError> {
        Ok(FillInterval {
            minimum: self.to_comparison_floor(min_fill_step.min(requested))?,
            maximum: self.to_comparison_floor(requested)?,
        })
    }

    fn to_comparison_floor(self, payment: AssetAmount) -> Result<U256, ClearingError> {
        mul_div_floor(payment.as_u64(), self.comparison_units, self.payment_units)
    }

    /// What a partial fill pays, rounded up.
    pub(crate) fn to_payment_ceil(self, comparison: U256) -> Result<AssetAmount, ClearingError> {
        to_asset_amount(mul_div_ceil(
            comparison,
            self.payment_units,
            self.comparison_units,
        )?)
    }
}

/// An order as clearing reads it: its amounts, its smallest fill, and its
/// fill range at the batch price. The matcher's come from book orders (and
/// keep the note for settlement); the price API's swap quotes build them
/// from the quote book's numbers ([`MatchOrder::for_quote`]) and run the
/// same clearing on them.
#[derive(Clone, Debug)]
pub(crate) struct MatchOrder<'a> {
    /// The book order; `None` for an order the price API built.
    order: Option<&'a Order>,
    id: NoteId,
    offered: FungibleAsset,
    requested: FungibleAsset,
    side: OrderSide,
    fill_scale: FillScale,
    comparison_fills: FillInterval,
}

impl<'a> MatchOrder<'a> {
    #[allow(clippy::too_many_arguments)]
    fn prepare(
        order: Option<&'a Order>,
        id: NoteId,
        offered: FungibleAsset,
        requested: FungibleAsset,
        min_fill_step: AssetAmount,
        side: OrderSide,
        price: BatchPrice,
        fee_ppm: u32,
    ) -> Result<Option<Self>, ClearingError> {
        let Some((comparison_units, payment_units)) = eligible_units(
            side,
            price,
            fee_ppm,
            offered.amount().as_u64(),
            requested.amount().as_u64(),
        )?
        else {
            return Ok(None);
        };

        let fill_scale = FillScale::new(comparison_units, payment_units);
        let comparison_fills = fill_scale.fill_interval(min_fill_step, requested.amount())?;

        Ok(Some(Self {
            order,
            id,
            offered,
            requested,
            side,
            fill_scale,
            comparison_fills,
        }))
    }

    /// An order from the quote book's numbers, prepared as
    /// [`Order::prepare_if_eligible`] prepares a book order; `None` when it
    /// is not eligible at `price`. `id` only tells orders apart in the
    /// clearing result.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn for_quote(
        id: NoteId,
        offered: FungibleAsset,
        requested: FungibleAsset,
        min_fill_step: AssetAmount,
        side: OrderSide,
        price: BatchPrice,
        fee_ppm: u32,
    ) -> Result<Option<MatchOrder<'static>>, ClearingError> {
        MatchOrder::prepare(
            None,
            id,
            offered,
            requested,
            min_fill_step,
            side,
            price,
            fee_ppm,
        )
    }
}

impl MatchOrder<'_> {
    /// The book order; `None` for an order the price API built.
    pub(crate) fn order(&self) -> Option<&Order> {
        self.order
    }

    pub(crate) fn id(&self) -> NoteId {
        self.id
    }

    pub(crate) fn offered_amount(&self) -> AssetAmount {
        self.offered.amount()
    }

    pub(crate) fn side(&self) -> OrderSide {
        self.side
    }

    pub(crate) fn fill_interval(&self) -> FillInterval {
        self.comparison_fills
    }

    /// What the note gives out for `payment`: the PSWAP note's own rule for a
    /// book order, [`pswap_payout`] for one the price API built.
    fn payout(&self, payment: u64) -> Result<u64, ClearingError> {
        match self.order {
            Some(order) => order
                .pswap
                .calculate_offered_for_requested(payment)
                .map_err(|_| {
                    ClearingError::InternalInvariant("protocol payout calculation failed")
                }),
            None => pswap_payout(
                self.offered.amount().as_u64(),
                self.requested.amount().as_u64(),
                payment,
            ),
        }
    }

    /// The smallest comparison fill, at least `current`, at which this note
    /// gives out at least `release_needed`. `None` if even the whole order
    /// gives out less.
    ///
    /// The note gives out `floor(payment * offered / requested)`, so it needs
    /// a payment of `T = ceil(release_needed * requested / offered)`. A partial
    /// fill pays `ceil(fill * payment_units / comparison_units)`, so the
    /// smallest fill paying at least `T` is
    /// `floor((T - 1) * comparison_units / payment_units) + 1`. The result is
    /// checked with `execution`, which also covers the full-fill case.
    pub(crate) fn fill_releasing(
        &self,
        current: U256,
        release_needed: u64,
        fee_ppm: u32,
    ) -> Result<Option<U256>, ClearingError> {
        let offered = self.offered.amount().as_u64();
        let requested = self.requested.amount().as_u64();
        if release_needed > offered {
            return Ok(None);
        }
        let payment_needed = mul_div_ceil(release_needed, requested, offered)?;
        let fill = if payment_needed == U256::ZERO {
            current
        } else {
            mul_div_floor(
                payment_needed - U256::ONE,
                self.fill_scale.comparison_units,
                self.fill_scale.payment_units,
            )? + U256::ONE
        };
        let fill = fill
            .max(current)
            .max(self.comparison_fills.minimum)
            .min(self.comparison_fills.maximum);
        let Some(execution) = self.execution(fill, fee_ppm)? else {
            return Ok(None);
        };
        Ok((execution.release.amount().as_u64() >= release_needed).then_some(fill))
    }

    pub(crate) fn execution(
        &self,
        comparison_fill: U256,
        fee_ppm: u32,
    ) -> Result<Option<OrderExecution>, ClearingError> {
        if comparison_fill == U256::ZERO {
            return Ok(None);
        }

        let (offered, requested) = (self.offered, self.requested);
        let (payment_amount, protocol_fee_target) =
            if comparison_fill == self.comparison_fills.maximum {
                let fee = full_fill_fee(comparison_fill, requested.amount(), fee_ppm)?;
                (to_asset_amount(comparison_fill - fee)?, fee)
            } else {
                (
                    self.fill_scale.to_payment_ceil(comparison_fill)?,
                    U256::ZERO,
                )
            };
        let release_amount = self.payout(payment_amount.as_u64())?;
        let payment = FungibleAsset::new(requested.faucet_id(), payment_amount.as_u64())?;
        let release = FungibleAsset::new(offered.faucet_id(), release_amount)?;
        Ok(Some(OrderExecution {
            order_id: self.id,
            comparison_fill,
            payment,
            release,
            protocol_fee_target,
        }))
    }
}

/// What a PSWAP note offering `offered` for `requested` gives out for
/// `payment`: `floor(offered * payment / max(payment, requested))`, the
/// note's `calculate_offered_for_requested` (pinned to it by a test).
pub(crate) fn pswap_payout(
    offered: u64,
    requested: u64,
    payment: u64,
) -> Result<u64, ClearingError> {
    let reference = payment.max(requested);
    if reference == 0 {
        return Err(ClearingError::InternalInvariant(
            "payout of an order requesting nothing",
        ));
    }
    let amount = u64::try_from(u128::from(offered) * u128::from(payment) / u128::from(reference))
        .map_err(|_| ClearingError::ArithmeticOverflow)?;
    Ok(AssetAmount::new(amount)?.as_u64())
}

#[cfg(test)]
mod tests {
    use miden_protocol::note::NoteType;

    use super::Order;
    use crate::db::postgres_test::{order_of, Side};

    #[test]
    fn only_public_user_notes_can_be_routed() {
        let public = order_of(1, Side::Sell, 100, 50, NoteType::Public);
        let private = order_of(2, Side::Sell, 100, 50, NoteType::Private);
        assert!(Order::from_note(&public, 1).unwrap().can_route_to_rfq());
        // Routing hands the whole note to an outside DEX.
        assert!(!Order::from_note(&private, 2).unwrap().can_route_to_rfq());
    }
}
