//! Execution log consumers for Rayflow.
//!
//! Each stage processes a bounded batch in a caller-owned transaction. The
//! caller must serialize consumers of the same log and commit their outputs
//! with their cursor updates.

pub mod actuator;
pub mod navigator;
pub mod thruster;

pub use actuator::{CommandEntry, CommandResult};

/// Registers the command log and its results.
pub fn models() -> toasty::ModelSet {
    toasty::models!(CommandEntry, CommandResult)
}
