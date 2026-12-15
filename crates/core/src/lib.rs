//! Shared types and traits for defining Rayflow graphs, tracking node execution,
//! and scheduling jobs on agents.

// Rustdoc passes this crate as `--extern core` when compiling doctests.
// Keep the standard library paths used by derives available under that name.
#[cfg(doctest)]
extern crate std as core;

#[cfg(any(
    all(feature = "mysql", feature = "pg"),
    not(any(feature = "mysql", feature = "pg"))
))]
compile_error!("Enable exactly one core database feature: mysql or pg");

use jiff::SignedDuration;
use toasty::{
    Executor,
    stmt::{Expr, IntoStatement},
};

pub mod errors;
pub mod execution;
pub mod graph;
pub mod pagination;
pub mod poll;
pub mod scheduler;

/// Returns all Toasty models for a Rayflow core database.
pub fn models() -> toasty::ModelSet {
    use crate::{
        execution::db::{NodeRun, Run, RunConfig, Task},
        graph::db::{DraftGraph, Graph},
        poll::PollOffset,
        scheduler::db::{Instance, Job, JobResult, NodeConfig, ResourceProfile},
    };

    toasty::models!(
        Graph,
        DraftGraph,
        Run,
        RunConfig,
        NodeRun,
        Task,
        NodeConfig,
        ResourceProfile,
        Job,
        Instance,
        JobResult,
        PollOffset,
    )
}

/// A copyable identifier for graphs, nodes, and jobs.
///
/// Equality and hashing allow identifiers to serve as lookup keys during graph
/// traversal and comparison. `Debug` and `Display` let callers include them in
/// diagnostics and error messages. The core crate implements this trait for
/// [`uuid::Uuid`].
pub trait Id: Copy + Eq + std::hash::Hash + std::fmt::Debug + std::fmt::Display {}

impl crate::Id for uuid::Uuid {}

/// Executes a guarded Toasty update and returns the number of rows it affected.
///
/// Returns zero if no rows match or the condition fails. Filter the update by
/// fields it leaves unchanged, such as a primary key, so MySQL can return the
/// updated rows. Put checks on fields being updated in `condition`.
pub async fn update_if(
    executor: &mut impl Executor,
    update: impl IntoStatement<Returning = ()>,
    condition: Expr<bool>,
) -> toasty::Result<u64> {
    let mut statement = update.into_statement().into_untyped();
    statement.condition_mut_unwrap().expr = Some(condition.into());
    let response = match executor.exec_untyped(statement).await {
        Ok(response) => response,
        Err(error) if error.is_condition_failed() || error.is_record_not_found() => return Ok(0),
        Err(error) => return Err(error),
    };

    if response.values.is_count() {
        return Ok(response.values.into_count());
    }
    let mut rows = response.values.into_value_stream();
    let mut count = 0;
    while let Some(row) = rows.next().await {
        row?;
        count += 1;
    }
    Ok(count)
}

/// Reads events from an append-only log and tracks its acknowledged position.
///
/// Process events in offset order and acknowledge each offset after its work
/// succeeds. Use the same [`poll::Config`] when polling and acknowledging so both
/// operations apply the same policy to missing offsets.
#[allow(async_fn_in_trait)]
pub trait Poller<I> {
    /// Identifies the log when storing its cursor. A backend that shares cursor
    /// storage across logs gives each log a distinct name.
    const EVENT_NAME: &'static str = "";

    /// Error returned by the log or its cursor storage.
    type Err;

    /// Returns up to `maximum` events after the cursor, in ascending offset order.
    ///
    /// Waiting for a missing offset may yield a short batch or an empty iterator.
    /// Returned events remain eligible for delivery until acknowledged.
    async fn poll(
        &mut self,
        maximum: usize,
        config: poll::Config,
    ) -> Result<impl Iterator<Item = I>, Self::Err>;

    /// Acknowledges a processed offset and advances the cursor when allowed by
    /// the gap policy. Offsets at or below the cursor have already been acknowledged.
    async fn ack(&mut self, offset: u64, config: poll::Config) -> Result<(), Self::Err>;
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(untagged)]
pub enum FlexSignedDuration {
    // Handles numbers (10, -5, 1.5) and numeric strings ("10") as seconds
    Seconds(
        #[serde_as(as = "serde_with::PickFirst<(
            serde_with::DurationSeconds<i64>,
            serde_with::DurationSeconds<f64>,
            serde_with::DurationSeconds<String>
        )>")]
        SignedDuration,
    ),
    // Handles jiff friendly strings ("500ms", "1m 30s") and ISO 8601 ("PT30S")
    Jiff(SignedDuration),
}

/// Interprets JSON configuration values as signed durations.
///
/// The implementation for [`serde_json::Value`] accepts numbers and numeric
/// strings in seconds, including fractional seconds, as well as duration
/// strings such as `"10s"` and `"PT30S"`.
pub trait ValueSignedDurationExt {
    /// Parses the value, returning `None` if it cannot represent a duration.
    fn as_signed_duration(&self) -> Option<SignedDuration>;

    /// Returns whole milliseconds, or `None` if parsing or unsigned conversion fails.
    fn as_millis(&self) -> Option<u64> {
        self.as_signed_duration()?.as_millis().try_into().ok()
    }
}

impl ValueSignedDurationExt for serde_json::Value {
    fn as_signed_duration(&self) -> Option<SignedDuration> {
        serde_json::from_value::<FlexSignedDuration>(self.clone())
            .ok()
            .map(|d| match d {
                FlexSignedDuration::Seconds(sd) | FlexSignedDuration::Jiff(sd) => sd,
            })
    }
}

#[allow(async_fn_in_trait)]
pub trait Upsert<T> {
    type Key<'a>
    where
        Self: 'a;
    type Value<'a>
    where
        Self: 'a;
    async fn upsert(&mut self, key: Self::Key<'_>, value: Self::Value<'_>) -> toasty::Result<T>;
}

/// Locks records for the lifetime of the caller's transaction.
#[allow(async_fn_in_trait)]
pub trait Lock<T> {
    type Key<'a>
    where
        Self: 'a;
    /// Locks and returns the first available matching record.
    async fn lock_one<'a>(&'a mut self, key: Self::Key<'a>) -> toasty::Result<Option<T>> {
        Ok(self.lock_all(key, 1).await?.into_iter().next())
    }
    /// Locks and returns up to `limit` matching records.
    async fn lock_all<'a>(&'a mut self, key: Self::Key<'a>, limit: usize)
    -> toasty::Result<Vec<T>>;
}

#[cfg(test)]
mod tests {
    use super::ValueSignedDurationExt;
    use serde_json::json;

    #[test]
    fn negative_timeouts_do_not_wrap_to_unsigned_milliseconds() {
        assert_eq!(json!("-1s").as_millis(), None);
    }
}
