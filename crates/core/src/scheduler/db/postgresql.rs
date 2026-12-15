use toasty::Transaction;

use crate::Lock;

use super::{Job, Status, load_locked_rows, locking_select, table_name};

pub(super) const IDENTIFIER_QUOTE: char = '"';

/// Locks jobs by `(priority, spec, status)` in job ID order, skipping locked rows.
impl Lock<Job> for Transaction<'_> {
    type Key<'a>
        = (i32, &'a str, Status)
    where
        Self: 'a;

    async fn lock_all<'a>(
        &'a mut self,
        (priority, spec, status): Self::Key<'a>,
        limit: usize,
    ) -> toasty::Result<Vec<Job>> {
        let jobs = table_name::<Job>(self);
        let select = locking_select(self, &format!("{jobs} j"));
        let query = toasty::sql::query(format!(
            "{select} WHERE j.spec = $1 AND j.status = $2 AND j.priority = $3 \
             ORDER BY j.id ASC LIMIT $4 FOR UPDATE OF j SKIP LOCKED"
        ))
        .bind(spec)
        .bind(status.as_str())
        .bind(priority)
        .bind(limit as u64);
        load_locked_rows(self, query).await
    }
}
