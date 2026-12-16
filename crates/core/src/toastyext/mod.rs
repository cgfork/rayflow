//! Extensions for Toasty executors.

pub mod util;

use toasty::{
    Executor, Result, codegen_support::core::stmt::Lock, schema::Load, stmt::IntoStatement,
};

/// Executes typed Toasty queries with an exclusive row lock.
#[allow(async_fn_in_trait)]
pub trait SelectForUpdateExt: Executor {
    /// Executes a row-select query with `FOR UPDATE` and returns its usual typed result.
    ///
    /// Run this on the transaction that will use the locked rows. The database
    /// waits for conflicting locks and holds acquired locks until the transaction ends.
    async fn select_for_update<T: Load>(
        &mut self,
        select: impl IntoStatement<Returning = T>,
    ) -> Result<T::Output> {
        let mut statement = select.into_statement().into_untyped();
        let query = statement
            .as_query_mut()
            .filter(|query| query.body.as_select().is_some())
            .ok_or_else(|| {
                toasty::Error::from_args(format_args!("FOR UPDATE requires a SELECT query"))
            })?;
        if !self.capability().select_for_update {
            return Err(toasty::Error::unsupported_feature("SELECT FOR UPDATE"));
        }
        query.locks = vec![Lock::Update];

        let response = self.exec_untyped(statement).await?;
        T::load(response.values.collect_as_value().await?)
    }
}

impl<E: Executor + ?Sized> SelectForUpdateExt for E {}
