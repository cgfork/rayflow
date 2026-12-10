//! Shared types and traits for defining Rayflow graphs, tracking node execution,
//! and scheduling jobs on agents.

// Rustdoc passes this crate as `--extern core` when compiling doctests.
// Keep the standard library paths used by derives available under that name.
#[cfg(doctest)]
extern crate std as core;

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
