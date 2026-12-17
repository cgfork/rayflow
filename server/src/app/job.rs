//! Job delivery and conversion of agent status reports into task events.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use catalog::directory::DIRECTORY_MANIFEST;
use catalog::path::validate_relative_path;
use catalog::{
    CatalogOptionalData, CatalogSystem, FileInput, FileSystem, ObjectStorage, PresignOperation,
    model::Catalog,
};
use rayflow_api::{agent::ResourceCapacity, job::JobView, run::Transfer};
use rayflow_core::{
    execution::db::{NodeRun, Task},
    graph::{Graph, GraphStore, Kind, Output, domain::dag::DAG},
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
use toasty::{Executor, stmt::Type};
use uuid::Uuid;

use super::{App, AppError, Page, PageQuery};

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

    pub async fn prepare_output(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
        size: Option<u64>,
        format: Option<String>,
    ) -> Result<Transfer, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
        self.prepare_output_with_operation(
            job_id,
            agent_id,
            filename,
            size,
            format,
            PresignOperation::Upload,
        )
        .await
    }

    pub async fn create_multipart_output(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
        size: Option<u64>,
        format: Option<String>,
    ) -> Result<Transfer, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
        self.prepare_output_with_operation(
            job_id,
            agent_id,
            filename,
            size,
            format,
            PresignOperation::CreateMultipart,
        )
        .await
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

    pub async fn commit_output(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
        catalog_uuid: Uuid,
    ) -> Result<(Uuid, Catalog), AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::load(..): Send,
        S::Err: Send + Sync + 'static,
    {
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
        let (key, _) = self.output_location(&node_run, &filename)?;
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        if catalog.key != key {
            return Err(AppError::InvalidRequest(
                "output catalog does not match the job output".into(),
            ));
        }
        if !catalog.uploaded {
            tx.update_catalog(
                catalog_uuid,
                CatalogOptionalData {
                    uploaded: Some(true),
                    ..Default::default()
                },
            )
            .await?;
        }
        let file = tx
            .upsert_file(&FileInput::new(node_run.uuid, filename, catalog_uuid))
            .await?;
        let catalog = tx
            .get_catalog(catalog_uuid)
            .await?
            .ok_or_else(|| AppError::ArtifactNotFound(catalog_uuid.to_string()))?;
        tx.commit().await?;
        Ok((file, catalog))
    }

    pub async fn presign_input(
        &self,
        job_id: Uuid,
        agent_id: Uuid,
        filename: String,
    ) -> Result<Transfer, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::Err: Send + Sync + 'static,
    {
        validate_relative_path(&filename)
            .map_err(|error| AppError::InvalidRequest(error.to_string()))?;
        let mut db = self.db.clone();
        let job = Job::filter_by_uuid(job_id)
            .first()
            .exec(&mut db)
            .await?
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
            .ok_or_else(|| AppError::ArtifactNotFound(filename.clone()))?;
        let producer = binding.node_id;
        let output = &binding.output;
        let producer_run = NodeRun::filter_by_run_id(node_run.run_id)
            .filter(NodeRun::fields().node_id().eq(producer))
            .filter(NodeRun::fields().revision().le(node_run.revision))
            .filter(NodeRun::fields().ineffective().eq(0))
            .order_by(NodeRun::fields().revision().desc())
            .first()
            .exec(&mut db)
            .await?
            .ok_or(AppError::NodeNotFound(producer))?;
        if producer_run.status != "Succeeded" {
            return Err(AppError::ArtifactNotFound(filename));
        }
        let filename = match member_suffix {
            Some(suffix) if output.kind == Kind::Directory => {
                format!("{}/{suffix}", output.name).into()
            }
            Some(_) => return Err(AppError::ArtifactNotFound(filename)),
            None => output_catalog_filename(output),
        };
        let file = db
            .get_file_by_node_run_filename(producer_run.uuid, &filename)
            .await?
            .ok_or_else(|| AppError::ArtifactNotFound(filename.to_string()))?;
        let catalog = file
            .catalog
            .ok_or_else(|| AppError::ArtifactNotFound(filename.into_owned()))?;
        if !catalog.uploaded {
            return Err(AppError::ArtifactNotFound(catalog.uuid.to_string()));
        }
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config.object_storage(self.db.clone())?;
        let presigned = storage
            .presign_catalog(&catalog, PresignOperation::Download, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        Ok(Transfer {
            catalog,
            presigned,
            multipart: self
                .config
                .storage
                .as_ref()
                .is_some_and(|config| config.multipart_enabled && storage.supports_multipart()),
        })
    }

    pub async fn list_jobs(
        &self,
        page: PageQuery,
        status: Option<Status>,
        agent_id: Option<Uuid>,
        run_id: Option<Uuid>,
    ) -> Result<Page<JobView>, AppError> {
        let limit = page.limit()?;
        let mut db = self.db.clone();
        let mut select = Job::all();
        let fields = Job::fields();
        if let Some(before) = page.before {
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
            .await?;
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
        Ok(Page {
            items,
            next_cursor: page.next_cursor,
        })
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

    pub async fn cancel_job(&self, job_id: Uuid, agent_id: Uuid) -> Result<(), AppError> {
        self.record_outcome(job_id, Some(agent_id), TaskAction::Cancel)
            .await
            .map(drop)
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
    pub async fn terminate_job(&self, job_id: Uuid, agent_id: Uuid) -> Result<(), AppError> {
        self.record_outcome(job_id, Some(agent_id), TaskAction::Terminate)
            .await
            .map(drop)
    }
}
