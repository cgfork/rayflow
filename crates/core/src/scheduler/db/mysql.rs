use toasty::{Transaction, stmt::Type};

use crate::Lock;

use super::{Job, MAX_CLAIMS, Status, columns, load_locked_rows, locking_select, table_name};

pub(super) const IDENTIFIER_QUOTE: char = '`';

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
        if limit == 0 {
            return Ok(Vec::new());
        }
        let jobs = table_name::<Job>(self);
        // In REPEATABLE READ, locking the status index range can block other
        // agents from writing back claims. Find candidates on that index and
        // lock their primary keys instead.
        let ids = toasty::sql::query(format!(
            "SELECT id FROM {jobs} WHERE status = ? AND spec = ? AND priority = ? \
             ORDER BY id ASC LIMIT ?"
        ))
        .bind(status.as_str())
        .bind(spec)
        .bind(priority)
        .bind(MAX_CLAIMS.max(limit as u64))
        .column_types([Type::U64])
        .exec(self)
        .await?
        .into_iter()
        .map(|row| {
            let [id] = columns(row)?;
            id.try_into()
        })
        .collect::<toasty::Result<Vec<u64>>>()?;
        let select = locking_select(self, &format!("{jobs} AS j FORCE INDEX (PRIMARY)"));
        let mut locked = Vec::with_capacity(limit.min(ids.len()));
        let mut remaining = ids.as_slice();
        while !remaining.is_empty() && locked.len() < limit {
            let size = (limit - locked.len())
                .min(remaining.len())
                .min(MAX_CLAIMS as usize);
            let (ids, rest) = remaining.split_at(size);
            remaining = rest;
            let placeholders = vec!["?"; size].join(", ");
            let mut query = toasty::sql::query(format!(
                "{select} WHERE j.spec = ? AND j.status = ? AND j.priority = ? \
                 AND j.id IN ({placeholders}) ORDER BY j.id ASC FOR UPDATE OF j SKIP LOCKED"
            ))
            .bind(spec)
            .bind(status.as_str())
            .bind(priority);
            for id in ids {
                query = query.bind(*id);
            }
            locked.extend(load_locked_rows(self, query).await?);
        }
        Ok(locked)
    }
}
