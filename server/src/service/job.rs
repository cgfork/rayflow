//! Job delivery and conversion of agent status reports into task events.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    time::Duration,
};

use catalog::directory::DIRECTORY_MANIFEST;
use catalog::path::validate_relative_path;
use catalog::{
    CatalogOptionalData, CatalogSystem, FileInput, FileSystem, ObjectStorage, PresignOperation,
    Transfer,
};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use rayflow_api::connect::v1;
use rayflow_core::{
    execution::db::{NodeRun, Task},
    graph::{Graph, GraphStore, Kind, Output, domain::dag::DAG},
    pagination::Page,
    scheduler::{
        ResourceSpec,
        db::{GpuDevice, Instance, Job, JobResult, Status, TaskAction},
        domain::Job as AgentJob,
    },
    toastyext::{
        SelectForUpdateExt,
        util::{columns, table_name},
    },
};
use serde::{Deserialize, de::value::StrDeserializer};
use toasty::{Executor, stmt::Type};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;
use workflow::{JobArtifactName, ResourceCapacity};

use super::{
    App, AppError,
    connect::{encode, optional_uuid, page, reply, uuid},
    job_artifact::{JobArtifact, find_artifact, lock_assignment},
};

#[derive(Debug, serde::Serialize)]
pub struct JobView {
    #[serde(flatten)]
    pub job: Job,
    pub run_id: Uuid,
    pub node_run_id: Uuid,
    pub required_cpu_cores: f64,
}

pub(super) fn output_catalog_filename(output: &Output) -> Cow<'_, str> {
    if output.kind == Kind::Directory {
        format!("{}/{DIRECTORY_MANIFEST}", output.name).into()
    } else {
        output.name.as_str().into()
    }
}

pub(super) async fn job_source(job: &Job, db: &mut impl Executor) -> Result<NodeRun, AppError> {
    let task = Task::filter_by_id(job.task_id).get(db).await?;
    Ok(NodeRun::get_by_id(db, task.node_run_id).await?)
}

async fn job_sources(
    jobs: &[Job],
    db: &mut impl Executor,
) -> Result<HashMap<Uuid, NodeRun>, AppError> {
    if jobs.is_empty() {
        return Ok(HashMap::new());
    }
    let task_ids = jobs.iter().map(|job| job.task_id).collect::<Vec<_>>();
    Task::filter(Task::fields().id().in_list(task_ids))
        .include(Task::fields().node_run())
        .exec(db)
        .await?
        .into_iter()
        .map(|task| {
            let node = task
                .node_run
                .try_get()
                .ok_or(AppError::TaskNotFound(task.id))?;
            Ok((task.id, node.clone()))
        })
        .collect()
}

fn delivery(job: Job, node: &NodeRun) -> AgentJob {
    AgentJob {
        id: job.uuid,
        graph_id: node.graph_id,
        version: node.version,
        node_id: node.node_id,
        task_id: job.task_id,
        spec: job.spec,
        priority: job.priority,
        status: job.status,
        config: Some(job.config),
        required_cpu_millicores: job.required_cpu_millicores,
        required_memory_bytes: job.required_memory_bytes,
        required_gpu_memory_bytes: job.required_gpu_memory_bytes,
        assigned_gpu_cde_device: job.assigned_gpu_cdi_device,
        expired_at: job.expired_at,
        created_at: job.created_at,
        updated_at: job.updated_at,
    }
}

impl<S> App<S> {
    async fn validate_output_filename(
        &self,
        node_run: &NodeRun,
        filename: &str,
    ) -> Result<(), AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
        let graph = self
            .read_graph(node_run.graph_id, Some(node_run.version))
            .await?;
        let node = graph
            .node(node_run.node_id)
            .ok_or(AppError::NodeNotFound(node_run.node_id))?;
        if !node.data.outputs.iter().any(|output| {
            output.name == filename
                || (output.kind == Kind::Directory
                    && filename
                        .strip_prefix(output.name.as_str())
                        .is_some_and(|suffix| suffix.starts_with('/')))
        }) {
            return Err(AppError::InvalidRequest(
                "filename is not a declared output".into(),
            ));
        }
        Ok(())
    }

    fn output_location(
        &self,
        node_run: &NodeRun,
        filename: &str,
    ) -> Result<(String, String), AppError> {
        validate_relative_path(filename)
            .map_err(|error| AppError::InvalidRequest(error.to_string()))?;
        let prefix = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?
            .prefix
            .trim_matches('/');
        let key = format!(
            "/{prefix}/{}/{}/{}/{}/{}/{}",
            node_run.run_id,
            node_run.graph_id,
            node_run.version,
            node_run.node_id,
            node_run.revision,
            filename
        );
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let url = config.object_url(&key)?;
        Ok((key, url))
    }

    pub(super) fn validate_job_claim(job: &Job, agent_id: Uuid) -> Result<(), AppError> {
        if job.status != Status::Polled
            || job.agent_id != Some(agent_id)
            || job
                .expired_at
                .is_none_or(|expiry| expiry <= jiff::Timestamp::now())
        {
            return Err(AppError::JobConflict(job.uuid));
        }
        Ok(())
    }

    async fn prepare_output_with_operation(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
        size: Option<u64>,
        format: Option<String>,
        operation: PresignOperation,
    ) -> Result<Transfer, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
        let size =
            size.ok_or_else(|| AppError::InvalidRequest("output size is required".into()))?;
        let format =
            format.ok_or_else(|| AppError::InvalidRequest("output format is required".into()))?;
        let multipart = operation.is_multipart();
        if multipart && !self.multipart_enabled() {
            return Err(AppError::InvalidRequest(
                "multipart storage is not enabled".into(),
            ));
        }
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        let job = Job::filter_by_uuid(job_id)
            .first()
            .exec(&mut tx)
            .await?
            .ok_or(AppError::JobNotFound(job_id))?;
        Self::validate_job_claim(&job, agent_id)?;
        let node_run = job_source(&job, &mut tx).await?;
        self.validate_output_filename(&node_run, &filename).await?;
        let (key, url) = self.output_location(&node_run, &filename)?;
        let id = tx
            .upsert_catalog(CatalogOptionalData {
                key: Some(key),
                url: Some(url),
                size: Some(size),
                format: Some(format),
                uploaded: Some(false),
            })
            .await?;
        tx.upsert_file(&FileInput::new(node_run.uuid, filename, id))
            .await?;
        let catalog = tx
            .get_catalog(id)
            .await?
            .ok_or_else(|| AppError::ArtifactNotFound(id.to_string()))?;
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config.object_storage(self.db.clone())?;
        if multipart && !storage.supports_multipart() {
            return Err(AppError::InvalidRequest(
                "storage provider does not support multipart uploads".into(),
            ));
        }
        let presigned = storage
            .presign_catalog(&catalog, operation, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        tx.commit().await?;
        Ok(Transfer {
            catalog,
            presigned,
            multipart,
        })
    }

    pub async fn presign_multipart_output(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
        catalog_uuid: Uuid,
        operation: PresignOperation,
    ) -> Result<catalog::PresignedUrl, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
        if !operation.is_multipart() || matches!(operation, PresignOperation::CreateMultipart) {
            return Err(AppError::InvalidRequest(
                "invalid multipart output operation".into(),
            ));
        }
        if !self.multipart_enabled() {
            return Err(AppError::InvalidRequest(
                "multipart storage is not enabled".into(),
            ));
        }
        let mut db = self.db.clone();
        let job = Job::filter_by_uuid(job_id)
            .first()
            .exec(&mut db)
            .await?
            .ok_or(AppError::JobNotFound(job_id))?;
        Self::validate_job_claim(&job, agent_id)?;
        let node_run = job_source(&job, &mut db).await?;
        self.validate_output_filename(&node_run, &filename).await?;
        let (key, _) = self.output_location(&node_run, &filename)?;
        let catalog = db
            .get_catalog(catalog_uuid)
            .await?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        if catalog.key != key || catalog.uploaded {
            return Err(AppError::InvalidRequest(
                "output catalog does not match the active multipart upload".into(),
            ));
        }
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config.object_storage(self.db.clone())?;
        if !storage.supports_multipart() {
            return Err(AppError::InvalidRequest(
                "storage provider does not support multipart uploads".into(),
            ));
        }
        storage
            .presign_catalog(&catalog, operation, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))
    }

    fn multipart_enabled(&self) -> bool {
        self.config
            .storage
            .as_ref()
            .is_some_and(|config| config.multipart_enabled)
    }

    /// Claims jobs within the request's budget, including redeliveries.
    pub async fn poll(
        &self,
        agent_id: Uuid,
        resources: ResourceCapacity,
        devices: &[GpuDevice],
        active_ids: &[Uuid],
        maximum: usize,
    ) -> Result<Vec<AgentJob>, AppError> {
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        let mut agent = self
            .observe_agent(&mut tx, agent_id, resources, devices)
            .await?;
        let now = jiff::Timestamp::from_microsecond(jiff::Timestamp::now().as_microsecond())
            .expect("current timestamp");
        let fields = Job::fields();
        let claims = Job::filter(
            fields
                .agent_id()
                .eq(Some(agent_id))
                .and(fields.status().eq(Status::Polled))
                .and(fields.expired_at().gt(Some(now))),
        )
        .order_by(fields.id().asc())
        .exec(&mut tx)
        .await?;
        let sources = job_sources(&claims, &mut tx).await?;
        let active_ids: HashSet<_> = active_ids.iter().copied().collect();
        let mut delivered = Vec::new();
        for mut job in claims {
            if !active_ids.contains(&job.uuid) && delivered.len() < maximum {
                let current = tx
                    .select_for_update(Job::filter_by_id(job.id).one())
                    .await?;
                if current.status != Status::Polled
                    || current.agent_id != Some(agent_id)
                    || current.expired_at.is_none_or(|expiry| expiry <= now)
                {
                    continue;
                }
                job = current;
                Self::claim(&mut tx, &mut job, agent_id, now).await?;
                let node = sources
                    .get(&job.task_id)
                    .ok_or(AppError::TaskNotFound(job.task_id))?;
                delivered.push(delivery(job.clone(), node));
            }
            let node = sources
                .get(&job.task_id)
                .ok_or(AppError::TaskNotFound(job.task_id))?;
            agent.active_jobs.push(delivery(job, node));
        }

        let (cpu, memory, gpu, mut devices) = agent.available_resources();
        let redelivered = delivered.len();
        let budget = maximum.saturating_sub(redelivered).min(64);
        if budget > 0 && cpu > 0 && memory > 0 {
            let table = table_name::<Job>(&mut tx);
            // Toasty lacks grouped aggregates and SKIP LOCKED on its typed builder.
            let rows = toasty::sql::query(format!(
                "SELECT priority, spec, COUNT(*), MIN(id) FROM {table} WHERE status = 'Scheduled' \
                 GROUP BY priority, spec ORDER BY priority DESC, MIN(id)"
            ))
            .column_types([Type::I32, Type::String, Type::I64, Type::U64])
            .exec(&mut tx)
            .await?;
            let mut groups = Vec::new();
            for row in rows {
                let [priority, spec, count, oldest] = columns(row)?;
                let spec = String::try_from(spec)?;
                let tier = ResourceSpec::parse(&spec).ok_or_else(|| {
                    toasty::Error::from_args(format_args!("invalid job spec {spec}"))
                })?;
                let mut limit = (budget as u64)
                    .min(i64::try_from(count)? as u64)
                    .min(cpu / tier.cpu_millicores())
                    .min(memory / tier.memory_bytes());
                let gpu_tier = tier.gpu_memory_bytes();
                if let Some(slots) = gpu.checked_div(gpu_tier) {
                    let device_slots = devices
                        .iter()
                        .map(|dev| dev.memory_bytes / gpu_tier)
                        .fold(0, u64::saturating_add);
                    limit = limit.min(slots).min(device_slots);
                }
                if limit > 0 {
                    let utilization = limit as f64
                        * (tier.cpu_millicores() as f64 / cpu as f64
                            + tier.memory_bytes() as f64 / memory as f64
                            + gpu_tier as f64 / gpu.max(1) as f64);
                    groups.push((
                        i32::try_from(priority)?,
                        utilization,
                        u64::try_from(oldest)?,
                        spec,
                        tier,
                        limit as usize,
                    ));
                }
            }
            groups.sort_unstable_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.total_cmp(&a.1))
                    .then_with(|| a.2.cmp(&b.2))
            });
            for (priority, _, _, spec, tier, limit) in groups {
                let candidates = Job::filter(
                    fields
                        .status()
                        .eq(Status::Scheduled)
                        .and(fields.spec().eq(spec.as_str()))
                        .and(fields.priority().eq(priority)),
                )
                .order_by(fields.id().asc())
                .limit(64)
                .select(fields.id())
                .exec(&mut tx)
                .await?;
                let mut locked = Vec::new();
                let mut remaining = candidates.as_slice();
                while !remaining.is_empty() && locked.len() < limit {
                    let size = remaining.len().min(limit - locked.len());
                    let (batch, rest) = remaining.split_at(size);
                    remaining = rest;
                    let placeholders = vec!["?"; size].join(", ");
                    // Primary-key locks avoid locking the scheduling index range on MySQL.
                    let mut query = toasty::sql::query(format!(
                        "SELECT id FROM {table} FORCE INDEX (PRIMARY) WHERE status = 'Scheduled' \
                         AND priority = ? AND spec = ? AND id IN ({placeholders}) ORDER BY id FOR UPDATE SKIP LOCKED"
                    )).bind(priority).bind(spec.as_str());
                    for id in batch {
                        query = query.bind(*id);
                    }
                    for row in query.column_types([Type::U64]).exec(&mut tx).await? {
                        let [id] = columns(row)?;
                        locked.push(u64::try_from(id)?);
                    }
                }
                if locked.is_empty() {
                    continue;
                }
                let jobs = Job::filter(fields.id().in_list(locked))
                    .order_by(fields.id().asc())
                    .exec(&mut tx)
                    .await?;
                let sources = job_sources(&jobs, &mut tx).await?;
                for mut job in jobs {
                    let gpu_bytes = job.required_gpu_memory_bytes;
                    if ResourceSpec::new(
                        job.required_cpu_millicores,
                        job.required_memory_bytes,
                        gpu_bytes,
                    ) != tier
                    {
                        return Err(AppError::JobConflict(job.uuid));
                    }
                    if gpu_bytes > 0 {
                        let device = devices
                            .iter_mut()
                            .filter(|dev| dev.memory_bytes >= gpu_bytes)
                            .min_by_key(|dev| (dev.memory_bytes, dev.cdi_device.clone()))
                            .ok_or(AppError::JobConflict(job.uuid))?;
                        device.memory_bytes -= gpu_bytes;
                        job.assigned_gpu_cdi_device = Some(device.cdi_device.clone());
                    }
                    let node = sources
                        .get(&job.task_id)
                        .ok_or(AppError::TaskNotFound(job.task_id))?;
                    Self::claim(&mut tx, &mut job, agent_id, now).await?;
                    delivered.push(delivery(job, node));
                }
                break;
            }
        }
        Instance::filter_by_uuid(agent_id)
            .update()
            .active_jobs(
                u32::try_from(agent.active_jobs.len() + delivered.len() - redelivered)
                    .unwrap_or(u32::MAX),
            )
            .exec(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(delivered)
    }

    async fn claim(
        tx: &mut toasty::Transaction<'_>,
        job: &mut Job,
        agent: Uuid,
        now: jiff::Timestamp,
    ) -> Result<(), AppError> {
        let expires = now
            .checked_add(std::time::Duration::from_millis(job.lease_ms))
            .ok()
            .filter(|_| job.lease_ms != 0)
            .ok_or(AppError::JobConflict(job.uuid))?;
        Job::filter_by_id(job.id)
            .update()
            .status(Status::Polled)
            .agent_id(Some(agent))
            .assigned_gpu_cdi_device(job.assigned_gpu_cdi_device.clone())
            .polled_at(Some(now))
            .expired_at(Some(expires))
            .updated_at(now)
            .exec(&mut *tx)
            .await?;
        super::job_artifact::record_assignment(tx, job.uuid, agent).await?;
        job.status = Status::Polled;
        job.agent_id = Some(agent);
        job.polled_at = Some(now);
        job.expired_at = Some(expires);
        job.updated_at = now;
        Ok(())
    }

    pub(super) async fn record_outcome(
        &self,
        job_id: Uuid,
        agent_id: Option<Uuid>,
        action: TaskAction,
    ) -> Result<Uuid, AppError> {
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        let job = tx
            .select_for_update(Job::filter_by_uuid(job_id).first())
            .await?
            .ok_or(AppError::JobNotFound(job_id))?;
        let event = Self::finish_job(&mut tx, job, agent_id, action).await?;
        tx.commit().await?;
        Ok(event)
    }

    pub(super) async fn finish_job(
        tx: &mut toasty::Transaction<'_>,
        job: Job,
        agent_id: Option<Uuid>,
        action: TaskAction,
    ) -> Result<Uuid, AppError> {
        let status = match action {
            TaskAction::Yield => Status::Yielded,
            TaskAction::Succeed => Status::Succeeded,
            TaskAction::Fail => Status::Failed,
            TaskAction::Cancel | TaskAction::Terminate => Status::Terminated,
        };
        if job.status == status
            && let Some(result) = JobResult::filter_by_job_id(job.uuid)
                .order_by(JobResult::fields().event_offset().desc())
                .first()
                .exec(&mut *tx)
                .await?
        {
            if let Some(agent_id) = agent_id {
                super::job_artifact::verify_assignment(tx, job.uuid, agent_id).await?;
            }
            return Ok(result.id);
        }
        let now = jiff::Timestamp::now();
        if let Some(agent_id) = agent_id {
            if job.status != Status::Polled
                || job.agent_id != Some(agent_id)
                || (status != Status::Failed && job.expired_at.is_none_or(|at| at <= now))
            {
                return Err(AppError::JobConflict(job.uuid));
            }
        } else if !matches!(job.status, Status::Scheduled | Status::Polled) {
            return Err(AppError::JobConflict(job.uuid));
        }
        Job::filter_by_id(job.id)
            .update()
            .status(status)
            .agent_id(None)
            .polled_at(None)
            .updated_at(now)
            .exec(&mut *tx)
            .await?;
        let id = Uuid::new_v4();
        JobResult::create()
            .id(id)
            .job_id(job.uuid)
            .action(action)
            .created_at(now)
            .exec(&mut *tx)
            .await?;
        Ok(id)
    }

    pub async fn yield_job(&self, job_id: Uuid, agent_id: Uuid) -> Result<(), AppError> {
        self.record_outcome(job_id, Some(agent_id), TaskAction::Yield)
            .await
            .map(drop)
    }
    pub async fn succeed_job(&self, job_id: Uuid, agent_id: Uuid) -> Result<(), AppError> {
        self.record_outcome(job_id, Some(agent_id), TaskAction::Succeed)
            .await
            .map(drop)
    }
    pub async fn fail_job(&self, job_id: Uuid, agent_id: Uuid) -> Result<(), AppError> {
        self.record_outcome(job_id, Some(agent_id), TaskAction::Fail)
            .await
            .map(drop)
    }
}

macro_rules! job_action {
    ($name:ident, $request:ident, $response:ident, $action:ident) => {
        async fn $name<'a>(
            &'a self,
            _context: RequestContext,
            request: ServiceRequest<'_, v1::$request>,
        ) -> ServiceResult<impl Encodable<v1::$response> + Send + use<'a, S>> {
            self.record_outcome(
                uuid(request.job_id)?,
                Some(uuid(request.agent_id)?),
                TaskAction::$action,
            )
            .await?;
            Response::ok(v1::$response::default())
        }
    };
}

impl<S> v1::JobService for App<S>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    async fn list_jobs<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::ListJobsRequest>,
    ) -> ServiceResult<impl Encodable<v1::ListJobsResponse> + Send + use<'a, S>> {
        let page = page(request.before, request.limit)?;
        let status: Option<Status> = request.status.map(parse_enum).transpose()?;
        let agent_id = optional_uuid(request.agent_id)?;
        let run_id = optional_uuid(request.run_id)?;
        let limit = page.limit();
        let mut db = self.db.clone();
        let mut select = Job::all();
        let fields = Job::fields();
        if let Some(before) = page.before() {
            select = select.filter(fields.id().lt(before));
        }
        if let Some(status) = status {
            select = select.filter(fields.status().eq(status));
        }
        if let Some(agent_id) = agent_id {
            select = select.filter(fields.agent_id().eq(Some(agent_id)));
        }
        if let Some(run_id) = run_id {
            let nodes = NodeRun::filter_by_run_id(run_id).select(NodeRun::fields().id());
            let tasks = Task::filter(Task::fields().node_run_id().in_query(nodes))
                .select(Task::fields().id());
            select = select.filter(fields.task_id().in_query(tasks));
        }
        let jobs = select
            .order_by(fields.id().desc())
            .limit(limit + 1)
            .exec(&mut db)
            .await
            .map_err(AppError::from)?;
        let page = Page::new(jobs, limit, |job| job.id);
        let sources = job_sources(&page.items, &mut db).await?;
        let mut items = Vec::with_capacity(page.items.len());
        for job in page.items {
            let node = sources
                .get(&job.task_id)
                .ok_or(AppError::TaskNotFound(job.task_id))?;
            items.push(JobView {
                run_id: node.run_id,
                node_run_id: node.uuid,
                required_cpu_cores: job.required_cpu_millicores as f64 / 1000.0,
                job,
            });
        }
        reply::<v1::ListJobsResponse>(&Page {
            items,
            next_cursor: page.next_cursor,
        })
    }

    async fn emit_task_event<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::EmitTaskEventRequest>,
    ) -> ServiceResult<impl Encodable<v1::EmitTaskEventResponse> + Send + use<'a, S>> {
        let task_id = uuid(request.task_id)?;
        let action = parse_enum(request.event)?;
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        if Task::filter_by_id(task_id)
            .first()
            .exec(&mut tx)
            .await
            .map_err(AppError::from)?
            .is_none()
        {
            return Err(AppError::TaskNotFound(task_id).into());
        }
        let job = tx
            .select_for_update(
                Job::filter_by_task_id(task_id)
                    .order_by(Job::fields().id().desc())
                    .first(),
            )
            .await
            .map_err(AppError::from)?
            .ok_or(AppError::JobNotFound(task_id))?;
        let id = Self::finish_job(&mut tx, job, None, action).await?;
        tx.commit().await.map_err(AppError::from)?;

        Response::ok(v1::EmitTaskEventResponse {
            id: id.to_string(),
            ..Default::default()
        })
    }

    async fn poll_jobs<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::PollJobsRequest>,
    ) -> ServiceResult<impl Encodable<v1::PollJobsResponse> + Send + use<'a, S>> {
        let agent_id = uuid(request.agent_id)?;
        let resources = request
            .resources
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing field resources"))?;
        let resources = ResourceCapacity {
            cpu_cores: resources.cpu_cores,
            memory_bytes: resources.memory_bytes,
        };
        let devices = request
            .gpu_devices
            .iter()
            .map(|device| GpuDevice {
                cdi_device: device.cdi_device.into(),
                memory_bytes: device.memory_bytes,
            })
            .collect::<Vec<_>>();
        let active_jobs = request
            .active_jobs
            .iter()
            .map(|id| uuid(id))
            .collect::<Result<Vec<_>, _>>()?;

        if !(1..=1000).contains(&request.batch) {
            return Err(AppError::InvalidRequest("batch must be 1 to 1000".into()).into());
        }
        let timeout = self.config.poll_timeout;
        if request
            .wait_ms
            .is_some_and(|wait_ms| Duration::from_millis(wait_ms) > timeout)
        {
            return Err(AppError::InvalidRequest(format!(
                "wait_ms must be 0 to {}",
                timeout.as_millis()
            ))
            .into());
        }
        let deadline = Instant::now() + poll_wait(request.wait_ms, timeout);
        let jobs = loop {
            let jobs = self
                .poll(
                    agent_id,
                    resources,
                    &devices,
                    &active_jobs,
                    request.batch as usize,
                )
                .await?;
            if !jobs.is_empty() || !active_jobs.is_empty() || Instant::now() >= deadline {
                break jobs;
            }
            sleep_until(deadline.min(Instant::now() + self.config.poll_retry_interval)).await;
            if Instant::now() >= deadline {
                break jobs;
            }
        };
        Response::ok(v1::PollJobsResponse {
            jobs: jobs.iter().map(encode).collect::<Result<_, _>>()?,
            ..Default::default()
        })
    }

    job_action!(cancel_job, CancelJobRequest, CancelJobResponse, Cancel);
    job_action!(yield_job, YieldJobRequest, YieldJobResponse, Yield);
    job_action!(succeed_job, SucceedJobRequest, SucceedJobResponse, Succeed);
    job_action!(fail_job, FailJobRequest, FailJobResponse, Fail);
    job_action!(
        terminate_job,
        TerminateJobRequest,
        TerminateJobResponse,
        Terminate
    );

    async fn prepare_job_artifact<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::PrepareJobArtifactRequest>,
    ) -> ServiceResult<impl Encodable<v1::PrepareJobArtifactResponse> + Send + use<'a, S>> {
        let job_id = uuid(request.job_id)?;
        let agent_id = uuid(request.agent_id)?;
        let filename = artifact_name(request.filename)?;
        let size = request.size;
        if size == 0 {
            return Err(AppError::InvalidRequest("job artifact must not be empty".into()).into());
        }
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        let assignment = lock_assignment(&mut tx, job_id, agent_id)
            .await?
            .ok_or(AppError::JobResultOwnerUnknown(job_id))?;
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let artifact = find_artifact(&mut tx, assignment, filename).await?;
        let catalog_uuid = match artifact.as_ref().and_then(|artifact| artifact.catalog_uuid) {
            Some(id) => id,
            None => {
                let prefix = config.prefix.trim_matches('/');
                let key = format!("/{prefix}/jobs/{job_id}/{}", filename.as_str());
                if tx
                    .get_catalog_by_key(&key)
                    .await
                    .map_err(AppError::from)?
                    .is_some()
                {
                    return Err(AppError::JobConflict(job_id).into());
                }
                let url = config.object_url(&key).map_err(AppError::from)?;
                let id = tx
                    .upsert_catalog(CatalogOptionalData {
                        key: Some(key),
                        url: Some(url),
                        size: Some(size),
                        format: Some("application/json".into()),
                        uploaded: None,
                    })
                    .await
                    .map_err(AppError::from)?;
                let now = jiff::Timestamp::now();
                if let Some(artifact) = artifact {
                    JobArtifact::filter_by_id(artifact.id)
                        .update()
                        .catalog_uuid(Some(id))
                        .updated_at(now)
                        .exec(&mut tx)
                        .await
                        .map_err(AppError::from)?;
                } else {
                    JobArtifact::create()
                        .job_uuid(job_id)
                        .filename(filename.as_str())
                        .agent_id(agent_id)
                        .catalog_uuid(Some(id))
                        .created_at(now)
                        .updated_at(now)
                        .exec(&mut tx)
                        .await
                        .map_err(AppError::from)?;
                }
                id
            }
        };
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        if catalog.size != size {
            return Err(AppError::InvalidRequest(
                "job artifact size does not match its prepared upload".into(),
            )
            .into());
        }
        let operation = if catalog.uploaded {
            // A retry can identify the committed object without a new write URL.
            PresignOperation::Download
        } else {
            PresignOperation::Upload
        };
        let storage = config
            .object_storage(self.db.clone())
            .map_err(AppError::from)?;
        let presigned = storage
            .presign_catalog(&catalog, operation, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        tx.commit().await.map_err(AppError::from)?;
        Response::ok(v1::PrepareJobArtifactResponse {
            catalog_uuid: catalog.uuid.to_string(),
            catalog: encode::<v1::Catalog>(&catalog)?.into(),
            presigned: encode::<v1::PresignedUrl>(&presigned)?.into(),
            multipart: false,
            ..Default::default()
        })
    }

    async fn commit_job_artifact<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::CommitJobArtifactRequest>,
    ) -> ServiceResult<impl Encodable<v1::CommitJobArtifactResponse> + Send + use<'a, S>> {
        let job_id = uuid(request.job_id)?;
        let agent_id = uuid(request.agent_id)?;
        let filename = artifact_name(request.filename)?;
        let catalog_uuid = uuid(request.catalog_uuid)?;
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        let assignment = lock_assignment(&mut tx, job_id, agent_id)
            .await?
            .ok_or(AppError::JobConflict(job_id))?;
        let prepared_catalog = find_artifact(&mut tx, assignment, filename)
            .await?
            .and_then(|artifact| artifact.catalog_uuid);
        if prepared_catalog != Some(catalog_uuid) {
            return Err(AppError::InvalidRequest(
                "catalog does not match the prepared job artifact".into(),
            )
            .into());
        }
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        if !catalog.uploaded {
            tx.update_catalog(
                catalog_uuid,
                CatalogOptionalData {
                    uploaded: Some(true),
                    ..Default::default()
                },
            )
            .await
            .map_err(AppError::from)?;
        }
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        tx.commit().await.map_err(AppError::from)?;

        Response::ok(v1::CommitJobArtifactResponse {
            catalog_uuid: catalog.uuid.to_string(),
            catalog: encode::<v1::Catalog>(&catalog)?.into(),
            ..Default::default()
        })
    }

    async fn prepare_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::PrepareOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::PrepareOutputResponse> + Send + use<'a, S>> {
        let transfer = self
            .prepare_output_with_operation(
                uuid(request.job_id)?,
                uuid(request.agent_id)?,
                request.filename.to_owned(),
                request.size,
                request.format.map(str::to_owned),
                PresignOperation::Upload,
            )
            .await?;
        Response::ok(v1::PrepareOutputResponse {
            catalog_uuid: transfer.catalog.uuid.to_string(),
            catalog: encode::<v1::Catalog>(&transfer.catalog)?.into(),
            presigned: encode::<v1::PresignedUrl>(&transfer.presigned)?.into(),
            multipart: transfer.multipart,
            ..Default::default()
        })
    }

    async fn commit_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::CommitOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::CommitOutputResponse> + Send + use<'a, S>> {
        let job_id = uuid(request.job_id)?;
        let agent_id = uuid(request.agent_id)?;
        let filename = request.filename.to_owned();
        let catalog_uuid = uuid(request.catalog_uuid)?;
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        let job = Job::filter_by_uuid(job_id)
            .first()
            .exec(&mut tx)
            .await
            .map_err(AppError::from)?
            .ok_or(AppError::JobNotFound(job_id))?;
        Self::validate_job_claim(&job, agent_id)?;
        let node_run = job_source(&job, &mut tx).await?;
        self.validate_output_filename(&node_run, &filename).await?;
        let (key, _) = self.output_location(&node_run, &filename)?;
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        if catalog.key != key {
            return Err(AppError::InvalidRequest(
                "output catalog does not match the job output".into(),
            )
            .into());
        }
        if !catalog.uploaded {
            tx.update_catalog(
                catalog_uuid,
                CatalogOptionalData {
                    uploaded: Some(true),
                    ..Default::default()
                },
            )
            .await
            .map_err(AppError::from)?;
        }
        let file = tx
            .upsert_file(&FileInput::new(node_run.uuid, filename, catalog_uuid))
            .await
            .map_err(AppError::from)?;
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        tx.commit().await.map_err(AppError::from)?;

        Response::ok(v1::CommitOutputResponse {
            file_uuid: file.to_string(),
            catalog: encode::<v1::Catalog>(&catalog)?.into(),
            ..Default::default()
        })
    }

    async fn create_multipart_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::CreateMultipartOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::CreateMultipartOutputResponse> + Send + use<'a, S>> {
        let transfer = self
            .prepare_output_with_operation(
                uuid(request.job_id)?,
                uuid(request.agent_id)?,
                request.filename.to_owned(),
                request.size,
                request.format.map(str::to_owned),
                PresignOperation::CreateMultipart,
            )
            .await?;
        Response::ok(v1::CreateMultipartOutputResponse {
            catalog_uuid: transfer.catalog.uuid.to_string(),
            catalog: encode::<v1::Catalog>(&transfer.catalog)?.into(),
            presigned: encode::<v1::PresignedUrl>(&transfer.presigned)?.into(),
            multipart: transfer.multipart,
            ..Default::default()
        })
    }

    async fn upload_multipart_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::UploadMultipartOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::UploadMultipartOutputResponse> + Send + use<'a, S>> {
        let grant = self
            .presign_multipart_output(
                uuid(request.job_id)?,
                uuid(request.agent_id)?,
                request.filename.to_owned(),
                uuid(request.catalog_uuid)?,
                PresignOperation::UploadPart {
                    upload_id: request.upload_id.to_owned(),
                    part_number: request.part_number,
                },
            )
            .await?;
        reply::<v1::UploadMultipartOutputResponse>(&grant)
    }

    async fn complete_multipart_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::CompleteMultipartOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::CompleteMultipartOutputResponse> + Send + use<'a, S>>
    {
        let grant = self
            .presign_multipart_output(
                uuid(request.job_id)?,
                uuid(request.agent_id)?,
                request.filename.to_owned(),
                uuid(request.catalog_uuid)?,
                PresignOperation::CompleteMultipart {
                    upload_id: request.upload_id.to_owned(),
                },
            )
            .await?;
        reply::<v1::CompleteMultipartOutputResponse>(&grant)
    }

    async fn abort_multipart_output<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::AbortMultipartOutputRequest>,
    ) -> ServiceResult<impl Encodable<v1::AbortMultipartOutputResponse> + Send + use<'a, S>> {
        let grant = self
            .presign_multipart_output(
                uuid(request.job_id)?,
                uuid(request.agent_id)?,
                request.filename.to_owned(),
                uuid(request.catalog_uuid)?,
                PresignOperation::AbortMultipart {
                    upload_id: request.upload_id.to_owned(),
                },
            )
            .await?;
        reply::<v1::AbortMultipartOutputResponse>(&grant)
    }

    async fn presign_input<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, v1::PresignInputRequest>,
    ) -> ServiceResult<impl Encodable<v1::PresignInputResponse> + Send + use<'a, S>> {
        let job_id = uuid(request.job_id)?;
        let agent_id = uuid(request.agent_id)?;
        let filename = request.filename;
        validate_relative_path(filename)
            .map_err(|error| AppError::InvalidRequest(error.to_string()))?;
        let mut db = self.db.clone();
        let job = Job::filter_by_uuid(job_id)
            .first()
            .exec(&mut db)
            .await
            .map_err(AppError::from)?
            .ok_or(AppError::JobNotFound(job_id))?;
        Self::validate_job_claim(&job, agent_id)?;
        let node_run = job_source(&job, &mut db).await?;
        let graph = self
            .read_graph(node_run.graph_id, Some(node_run.version))
            .await?;
        let consumer = graph
            .node(node_run.node_id)
            .ok_or(AppError::NodeNotFound(node_run.node_id))?;
        let (binding, member_suffix) = consumer
            .data
            .inputs
            .iter()
            .filter_map(|binding| {
                let suffix = filename.strip_prefix(binding.output.name.as_str())?;
                if suffix.is_empty() {
                    Some((binding, None))
                } else {
                    suffix
                        .strip_prefix('/')
                        .map(|member| (binding, Some(member)))
                }
            })
            .max_by_key(|(binding, _)| binding.output.name.len())
            .ok_or_else(|| AppError::ArtifactNotFound(filename.to_owned()))?;
        let producer = binding.node_id;
        let output = &binding.output;
        let producer_run = NodeRun::filter_by_run_id(node_run.run_id)
            .filter(NodeRun::fields().node_id().eq(producer))
            .filter(NodeRun::fields().revision().le(node_run.revision))
            .filter(NodeRun::fields().ineffective().eq(0))
            .order_by(NodeRun::fields().revision().desc())
            .first()
            .exec(&mut db)
            .await
            .map_err(AppError::from)?
            .ok_or(AppError::NodeNotFound(producer))?;
        if producer_run.status != "Succeeded" {
            return Err(AppError::ArtifactNotFound(filename.to_owned()).into());
        }
        let filename = match member_suffix {
            Some(suffix) if output.kind == Kind::Directory => {
                format!("{}/{suffix}", output.name).into()
            }
            Some(_) => return Err(AppError::ArtifactNotFound(filename.to_owned()).into()),
            None => output_catalog_filename(output),
        };
        let file = db
            .get_file_by_node_run_filename(producer_run.uuid, &filename)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(filename.to_string()))?;
        let catalog = file
            .catalog
            .ok_or_else(|| AppError::ArtifactNotFound(filename.into_owned()))?;
        if !catalog.uploaded {
            return Err(AppError::ArtifactNotFound(catalog.uuid.to_string()).into());
        }
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config
            .object_storage(self.db.clone())
            .map_err(AppError::from)?;
        let presigned = storage
            .presign_catalog(&catalog, PresignOperation::Download, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        reply::<v1::PresignInputResponse>(&Transfer {
            catalog,
            presigned,
            multipart: self
                .config
                .storage
                .as_ref()
                .is_some_and(|config| config.multipart_enabled && storage.supports_multipart()),
        })
    }
}

pub(super) fn artifact_name(filename: Option<&str>) -> Result<JobArtifactName, ConnectError> {
    filename
        .map(str::parse)
        .transpose()
        .map(Option::unwrap_or_default)
        .map_err(ConnectError::invalid_argument)
}

fn parse_enum<'de, T: Deserialize<'de>>(value: &'de str) -> Result<T, ConnectError> {
    T::deserialize(StrDeserializer::<serde::de::value::Error>::new(value))
        .map_err(|error| ConnectError::invalid_argument(error.to_string()))
}

fn poll_wait(wait_ms: Option<u64>, timeout: Duration) -> Duration {
    wait_ms.map(Duration::from_millis).unwrap_or_else(|| {
        let nanos = fastrand::u128(timeout.as_nanos().div_ceil(2)..timeout.as_nanos());
        Duration::new(
            (nanos / 1_000_000_000) as u64,
            (nanos % 1_000_000_000) as u32,
        )
    })
}
