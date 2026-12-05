//! The checks every wallet order passes before it can enter the book, the
//! same on the quote host and on the solver: a standard PSWAP the solver can
//! fill, from someone other than the solver.

use std::collections::HashSet;

use miden_protocol::account::AccountId;
use miden_protocol::asset::FungibleAsset;
use miden_protocol::crypto::utils::{BudgetedReader, ByteReader, Deserializable, SliceReader};
use miden_protocol::note::{Note, NoteId, NoteType};
use miden_standards::note::PswapNote;

use crate::types::TokenId;

/// The largest note body accepted. A standard PSWAP is a few hundred bytes.
pub const MAX_NOTE_BYTES: usize = 4096;
/// Allocation budget for decoding an untrusted note: length fields cannot ask
/// for more memory than this.
const DECODE_BUDGET: usize = 64 * 1024;

/// A note that passed [`check_structure`].
#[derive(Clone, Debug)]
pub struct CheckedNote {
    pub note: Note,
    pub id: NoteId,
    pub note_type: NoteType,
    /// `(offered token, requested token)`.
    pub pair: (TokenId, TokenId),
}

/// Why a note can never be taken: the wallet must stop, not retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum Invalid {
    TooLarge,
    NotANote,
    NotStandardPswap,
    SameToken,
    ZeroAmount,
    Unfillable,
    OwnOrder,
}

impl Invalid {
    /// The fixed reason code sent to the wallet.
    pub fn code(self) -> &'static str {
        self.into()
    }
}

/// Structural checks: no state, no network. Bytes from anyone.
pub fn check_structure(bytes: &[u8], solver_id: AccountId) -> Result<CheckedNote, Invalid> {
    if bytes.len() > MAX_NOTE_BYTES {
        return Err(Invalid::TooLarge);
    }
    let mut reader = BudgetedReader::new(SliceReader::new(bytes), DECODE_BUDGET);
    let note = Note::read_from(&mut reader).map_err(|_| Invalid::NotANote)?;
    if reader.has_more_bytes() {
        return Err(Invalid::NotANote);
    }
    let pswap = PswapNote::try_from(&note).map_err(|_| Invalid::NotStandardPswap)?;
    // Rebuilt from its parsed fields, a standard PSWAP is the same note: this
    // refuses any script, storage or metadata the standard does not produce.
    let rebuilt: Note = pswap.clone().into();
    if rebuilt.id() != note.id() {
        return Err(Invalid::NotStandardPswap);
    }
    let offered = *pswap.offered_asset();
    let requested = pswap.storage().min_requested_asset();
    if offered.faucet_id() == requested.faucet_id() {
        return Err(Invalid::SameToken);
    }
    if offered.amount().as_u64() == 0 || requested.amount().as_u64() == 0 {
        return Err(Invalid::ZeroAmount);
    }
    // The executor fills through this model; a note it rejects (for example
    // a depth that cannot grow) would fail every batch it joined.
    let full = FungibleAsset::new(requested.faucet_id(), requested.amount().as_u64())
        .map_err(|_| Invalid::Unfillable)?;
    pswap
        .execute(solver_id, None, Some(full))
        .map_err(|_| Invalid::Unfillable)?;
    if pswap.storage().creator_account_id() == solver_id {
        return Err(Invalid::OwnOrder);
    }
    Ok(CheckedNote {
        id: note.id(),
        note_type: pswap.note_type(),
        pair: (offered.faucet_id(), requested.faucet_id()),
        note,
    })
}

/// Whether `pair` (either direction) is one the solver clears. Not structural:
/// a pair can be added, so the answer is "try later", never "stop".
pub fn pair_traded(pair: (TokenId, TokenId), traded: &HashSet<(TokenId, TokenId)>) -> bool {
    traded.contains(&pair) || traded.contains(&(pair.1, pair.0))
}

#[cfg(test)]
mod tests {
    use miden_protocol::crypto::utils::Serializable;
    use miden_protocol::note::NoteType;
    use miden_protocol::testing::account_id::{
        ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET, ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1,
        ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE,
    };

    use super::*;
    use crate::db::postgres_test::{order_of, Side};

    fn solver() -> AccountId {
        ACCOUNT_ID_REGULAR_PRIVATE_ACCOUNT_UPDATABLE_CODE
            .try_into()
            .unwrap()
    }

    #[test]
    fn standard_orders_pass_and_report_their_pair() {
        for note_type in [NoteType::Public, NoteType::Private] {
            let note = order_of(1, Side::Sell, 100, 50, note_type);
            let bytes = note.to_bytes();
            assert!(
                bytes.len() <= MAX_NOTE_BYTES / 4,
                "note is {} bytes",
                bytes.len()
            );
            let checked = check_structure(&bytes, solver()).unwrap();
            assert_eq!(checked.id, note.id());
            assert_eq!(checked.note_type, note_type);
            let a: AccountId = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap();
            let b: AccountId = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET_1.try_into().unwrap();
            assert_eq!(checked.pair, (a, b));
            let traded = HashSet::from([(b, a)]);
            assert!(pair_traded(checked.pair, &traded));
            assert!(!pair_traded(checked.pair, &HashSet::new()));
        }
    }

    #[test]
    fn garbage_trailing_bytes_and_huge_bodies_are_refused() {
        assert_eq!(
            check_structure(&[1, 2, 3], solver()).unwrap_err(),
            Invalid::NotANote
        );
        let mut bytes = order_of(2, Side::Sell, 100, 50, NoteType::Private).to_bytes();
        bytes.push(0);
        assert_eq!(
            check_structure(&bytes, solver()).unwrap_err(),
            Invalid::NotANote
        );
        let huge = vec![0xFF; MAX_NOTE_BYTES + 1];
        assert_eq!(
            check_structure(&huge, solver()).unwrap_err(),
            Invalid::TooLarge
        );
        // A tiny body whose length fields ask for gigabytes fails inside the
        // budget instead of allocating.
        let lying = [0xFFu8; 64];
        assert!(check_structure(&lying, solver()).is_err());
    }

    #[test]
    fn the_solvers_own_order_is_refused() {
        let note = order_of(3, Side::Sell, 100, 50, NoteType::Private);
        let creator = PswapNote::try_from(&note)
            .unwrap()
            .storage()
            .creator_account_id();
        assert_eq!(
            check_structure(&note.to_bytes(), creator).unwrap_err(),
            Invalid::OwnOrder
        );
    }

    #[test]
    fn a_note_that_is_not_a_pswap_is_refused() {
        use miden_protocol::crypto::rand::RandomCoin;
        use miden_protocol::Word;
        use miden_standards::note::P2idNote;
        let faucet: AccountId = ACCOUNT_ID_PUBLIC_FUNGIBLE_FAUCET.try_into().unwrap();
        let p2id: Note = P2idNote::builder()
            .sender(faucet)
            .target(solver())
            .assets(vec![miden_protocol::asset::Asset::from(
                FungibleAsset::new(faucet, 5).unwrap(),
            )])
            .note_type(NoteType::Public)
            .generate_serial_number(&mut RandomCoin::new(Word::default()))
            .build()
            .unwrap()
            .into();
        assert_eq!(
            check_structure(&p2id.to_bytes(), solver()).unwrap_err(),
            Invalid::NotStandardPswap
        );
    }

    #[test]
    fn reason_codes_are_stable() {
        assert_eq!(Invalid::NotStandardPswap.code(), "not_standard_pswap");
        assert_eq!(Invalid::OwnOrder.code(), "own_order");
    }
}
