//! Wallet orders: PSWAP notes a wallet sends us directly once they are in a
//! block (the wallet order door).

pub mod check;
pub mod door;
#[cfg(test)]
mod door_tests;
#[cfg(test)]
mod door_thread_tests;

pub use check::{check_structure, pair_traded, CheckedNote, Invalid, MAX_NOTE_BYTES};
pub use door::{DoorAnswer, DoorRequest, Retry};
