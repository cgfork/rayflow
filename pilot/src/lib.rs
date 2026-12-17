//! Leader-elected command, task, and job-result consumer for rayflow.
//!
//! Every pilot competes for a MySQL-backed leader lease. Only the holder
//! consumes the global command, task, and job-result logs; the others stand by
//! and take over when the lease expires or is released.

#![warn(missing_docs)]

mod config;
mod pilot;

pub use config::Config;
pub use pilot::{Error, Pilot, Step};

/// Registers core execution, command, and coordinator models.
pub fn models() -> toasty::ModelSet {
    let mut models = rayflow_core::models();
    for model in autopilot::models() {
        models.add(model);
    }
    for model in coordinator::mysql::models() {
        models.add(model);
    }
    models
}
