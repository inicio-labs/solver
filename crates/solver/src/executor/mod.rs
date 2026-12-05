//! Executor module. Implementation in [`executor`], errors in [`error`];
//! this file only wires the submodules and re-exports their public surface
//! so callers keep using `crate::executor::{...}`.

mod error;
mod executor;
#[cfg(test)]
mod leftover_tests;
pub(crate) mod metrics;
mod refusal;
pub use error::{BatchError, ExecResult, ExecutorError};
pub use executor::*;
