use jiff::Timestamp;
use rayflow_api::agent::{AgentView, GpuDevice, ResourceCapacity};
use rayflow_core::{
    scheduler::{db::Instance, domain::Agent},
    toastyext::{SelectForUpdateExt, util::table_name},
};
use toasty::Transaction;
use uuid::Uuid;
use workflow::validate_gpu_devices;

use super::{App, AppError, Page, PageQuery};

pub type AgentInstance = Instance;

impl<S> App<S> {
    pub async fn list_agents(
        &self,
        page: PageQuery,
        online: Option<bool>,
    ) -> Result<Page<AgentView>, AppError> {
        let limit = page.limit()?;
        let now = Timestamp::now();
        let mut select = Instance::all();
        if let Some(before) = page.before {
            select = select.filter(Instance::fields().id().lt(before));
        }
        if let Some(online) = online {
            select = select.filter(if online {
                Instance::fields().online_until().gt(now)
            } else {
                Instance::fields().online_until().le(now)
            });
        }
        let rows = select
            .order_by(Instance::fields().id().desc())
            .limit(limit + 1)
            .exec(&mut self.db.clone())
            .await?;
        let items = rows
            .into_iter()
            .map(|agent| AgentView {
                online: agent.online_until > now,
                agent,
            })
            .collect();
        Ok(Page::new(items, limit, |row| row.agent.id))
    }

    pub(super) async fn observe_agent(
        &self,
        tx: &mut Transaction<'_>,
        id: Uuid,
        resources: ResourceCapacity,
        devices: &[GpuDevice],
    ) -> Result<Agent, AppError> {
        let gpu_memory = validate_gpu_devices(devices)
            .map_err(|error| AppError::InvalidRequest(error.into()))?;
        if id.is_nil() || resources.cpu_cores == 0 || resources.memory_bytes == 0 {
            return Err(AppError::InvalidRequest(
                "agent ID, CPU and memory capacity are required".into(),
            ));
        }
        let now = Timestamp::now();
        let grace = self
            .config
            .poll_timeout
            .saturating_mul(2)
            .saturating_add(std::time::Duration::from_secs(60));
        let online_until = now
            .checked_add(grace)
            .map_err(|error| AppError::InvalidRequest(error.to_string()))?;
        let table = table_name::<Instance>(tx);
        // MySQL has no Toasty upsert. Lock the unique agent identity before looking up its claims.
        toasty::sql::statement(format!(
            "INSERT INTO {table} (uuid, cpu_cores, memory_bytes, active_jobs, first_seen_at, last_seen_at, online_until) \
             VALUES (?, ?, ?, 0, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id"
        )).bind(id).bind(resources.cpu_cores).bind(resources.memory_bytes)
            .bind(now).bind(now).bind(online_until).exec(&mut *tx).await?;
        let row = tx
            .select_for_update(Instance::filter_by_uuid(id).one())
            .await?;
        Instance::filter_by_id(row.id)
            .update()
            .cpu_cores(resources.cpu_cores)
            .memory_bytes(resources.memory_bytes)
            .gpu_memory_bytes(gpu_memory)
            .gpu_devices(Some(toasty::Json(devices.to_vec())))
            .last_seen_at(now)
            .online_until(online_until)
            .exec(&mut *tx)
            .await?;
        Ok(Agent {
            id,
            cpu_cores: resources.cpu_cores,
            memory_bytes: resources.memory_bytes,
            gpu_memory_bytes: gpu_memory,
            gpu_devices: devices.to_vec(),
            active_jobs: Vec::new(),
            first_seen_at: row.first_seen_at,
            last_seen_at: now,
        })
    }
}
