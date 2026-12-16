//! Utilities for executing Toasty statements.

use toasty::{
    Executor,
    schema::Model,
    stmt::{Expr, IntoStatement},
};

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

pub fn table_name<M: Model>(db: &mut impl Executor) -> String {
    #[cfg(all(feature = "mysql", not(feature = "pg")))]
    let quote = '`';

    #[cfg(feature = "pg")]
    let quote = '"';

    let name = &db.schema().table_for(M::id()).name;
    let escaped = name.replace(quote, &quote.to_string().repeat(2));
    format!("{quote}{escaped}{quote}")
}

pub fn columns<const N: usize>(
    row: toasty::stmt::Value,
) -> toasty::Result<[toasty::stmt::Value; N]> {
    row.into_record().fields.try_into().map_err(|_| {
        toasty::Error::from_args(format_args!("expected {N} columns from scheduler query"))
    })
}
