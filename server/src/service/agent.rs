use connectrpc::{Encodable, RequestContext, ServiceRequest, ServiceResult};
use jiff::Timestamp;
use rayflow_api::connect::v1;
use rayflow_core::{
    pagination::Page,
    scheduler::{
        db::{GpuDevice, Instance},
        domain::Agent,
    },
    toastyext::{SelectForUpdateExt, util::table_name},
};
use toasty::Transaction;
use uuid::Uuid;
use workflow::{ResourceCapacity, validate_gpu_devices};

use super::connect::{page, reply};
use super::{App, AppError};

pub type AgentInstance = Instance;

#[derive(Debug, serde::Serialize)]
pub struct AgentView {
    #[serde(flatten)]
    pub agent: Instance,
    pub online: bool,
}

impl<S> App<S> {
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

impl<S: Send + Sync + 'static> v1::AgentService for App<S> {
    async fn list_agents<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::ListAgentsRequest>,
    ) -> ServiceResult<impl Encodable<v1::ListAgentsResponse> + Send + use<'a, S>> {
        let page = page(request.before, request.limit)?;
        let limit = page.limit();
        let now = Timestamp::now();
        let fields = Instance::fields();
        let mut select = Instance::all();
        if let Some(before) = page.before() {
            select = select.filter(fields.id().lt(before));
        }
        if let Some(online) = request.online {
            select = select.filter(if online {
                fields.online_until().gt(now)
            } else {
                fields.online_until().le(now)
            });
        }
        let rows = select
            .order_by(fields.id().desc())
            .limit(limit + 1)
            .exec(&mut self.db.clone())
            .await
            .map_err(AppError::from)?;
        let agents = Page::new(rows, limit, |agent| agent.id).map(|agent| AgentView {
            online: agent.online_until > now,
            agent,
        });
        reply::<v1::ListAgentsResponse>(&agents)
    }
}
