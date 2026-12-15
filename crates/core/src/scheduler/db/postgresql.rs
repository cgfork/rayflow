use toasty::{Executor, Transaction};
use uuid::Uuid;

use crate::Lock;

use super::{
    Job, ResourceProfile, ResourceResolver, Status, load_locked_rows, locking_select, table_name,
};

pub(super) const IDENTIFIER_QUOTE: char = '"';

impl<E: Executor> ResourceResolver for E {
    async fn resolve(
        &mut self,
        cpu_cores: u32,
        memory_bytes: u64,
        gpu_memory_bytes: u64,
    ) -> toasty::Result<Uuid> {
        // Reusing a profile only needs an indexed read.
        let matching = ResourceProfile::filter_by_cpu_cores_and_memory_bytes_and_gpu_memory_bytes(
            cpu_cores,
            memory_bytes,
            gpu_memory_bytes,
        );
        if let Some(profile) = matching.clone().first().exec(self).await? {
            return Ok(profile.uuid);
        }

        let profile = ResourceProfile::upsert_by_cpu_cores_and_memory_bytes_and_gpu_memory_bytes(
            cpu_cores,
            memory_bytes,
            gpu_memory_bytes,
        )
        .on_create(|profile| profile.uuid(Uuid::new_v4()))
        .or_ignore()
        .exec(self)
        .await?;
        match profile {
            Some(profile) => Ok(profile.uuid),
            None => Ok(matching.one().exec(self).await?.uuid),
        }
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
        let jobs = table_name::<Job>(self);
        let select = locking_select(self, &format!("{jobs} j"));
        let query = toasty::sql::query(format!(
            "{select} WHERE j.profile_id = $1 AND j.status = $2 \
             ORDER BY j.priority DESC, j.id ASC LIMIT $3 FOR UPDATE OF j SKIP LOCKED"
        ))
        .bind(profile_id)
        .bind(status.as_str())
        .bind(limit as u64);
        load_locked_rows(self, query).await
    }
}
