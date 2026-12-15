use toasty::{Executor, Transaction, stmt::Type};
use uuid::Uuid;

use crate::Lock;

use super::{
    Job, MAX_CLAIMS, ResourceProfile, ResourceResolver, Status, columns, load_locked_rows,
    locking_select, table_name,
};

pub(super) const IDENTIFIER_QUOTE: char = '`';

impl<E: Executor> ResourceResolver for E {
    async fn resolve(
        &mut self,
        cpu_cores: u32,
        memory_bytes: u64,
        gpu_memory_bytes: u64,
    ) -> toasty::Result<Uuid> {
        if let Some(profile) =
            ResourceProfile::filter_by_cpu_cores_and_memory_bytes_and_gpu_memory_bytes(
                cpu_cores,
                memory_bytes,
                gpu_memory_bytes,
            )
            .first()
            .exec(self)
            .await?
        {
            return Ok(profile.uuid);
        }

        // Toasty's MySQL driver cannot upsert a secondary unique key. A concurrent
        // dispatcher may have created the profile after our transaction's snapshot.
        let table = table_name::<ResourceProfile>(self);
        toasty::sql::statement(format!(
            "INSERT INTO {table} (uuid, cpu_cores, memory_bytes, gpu_memory_bytes) \
             VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id"
        ))
        .bind(Uuid::new_v4())
        .bind(cpu_cores)
        .bind(memory_bytes)
        .bind(gpu_memory_bytes)
        .exec(self)
        .await?;

        // FOR SHARE reads the winner even under REPEATABLE READ.
        let row = toasty::sql::query(format!(
            "SELECT uuid FROM {table} WHERE cpu_cores = ? AND memory_bytes = ? \
             AND gpu_memory_bytes = ? FOR SHARE"
        ))
        .bind(cpu_cores)
        .bind(memory_bytes)
        .bind(gpu_memory_bytes)
        .column_types([toasty::stmt::Type::Uuid])
        .exec(self)
        .await?
        .pop()
        .ok_or_else(|| {
            toasty::Error::from_args(format_args!("missing resource profile after upsert"))
        })?;
        row.into_record()[0].clone().try_into()
    }
}

/// Locks jobs by `(profile_id, status)` in priority and job ID order, skipping locked rows.
impl Lock<Job> for Transaction<'_> {
    type Key<'a>
        = (Uuid, Status)
    where
        Self: 'a;

    async fn lock_all<'a>(
        &'a mut self,
        (profile_id, status): Self::Key<'a>,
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
            "SELECT id FROM {jobs} WHERE status = ? AND profile_id = ? \
             ORDER BY priority DESC, id ASC LIMIT ?"
        ))
        .bind(status.as_str())
        .bind(profile_id)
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
                "{select} WHERE j.profile_id = ? AND j.status = ? \
                 AND j.id IN ({placeholders}) ORDER BY j.priority DESC, j.id ASC FOR UPDATE OF j SKIP LOCKED"
            ))
            .bind(profile_id)
            .bind(status.as_str());
            for id in ids {
                query = query.bind(*id);
            }
            locked.extend(load_locked_rows(self, query).await?);
        }
        Ok(locked)
    }
}
