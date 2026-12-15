use std::{collections::HashMap, time::Duration};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use toasty::{
    Deferred, Executor, Json,
    schema::{Load, Model},
    stmt::{Type, Value},
};
use uuid::Uuid;

use crate::{
    Lock,
    errors::{Error, GraphError, JobError},
    execution::db::{NodeRun, RunConfig, Task},
    graph::{cel, domain::DockerSettings},
    scheduler::domain,
    scheduler::{JobDispatcher, JobScheduler, ResourceSpec, domain::Agent},
    update_if,
};

#[cfg(all(feature = "mysql", not(feature = "pg")))]
mod mysql;
#[cfg(feature = "pg")]
mod postgresql;

#[cfg(all(feature = "mysql", not(feature = "pg")))]
use mysql as backend;
#[cfg(feature = "pg")]
use postgresql as backend;

/// Lifecycle of a job, independent of its node's runtime status.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, toasty::Embed,
)]
#[column(rename_all = "PascalCase", type = varchar(16))]
pub enum Status {
    Scheduled,
    Polled,
    Yielded,
    Succeeded,
    Failed,
    Terminated,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "Scheduled",
            Self::Polled => "Polled",
            Self::Yielded => "Yielded",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Terminated => "Terminated",
        }
    }
}

/// A named configuration for a node at a given version.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "node_config"]
#[unique(node_id, version, name)]
pub struct NodeConfig {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    #[index]
    pub node_id: Uuid,
    pub version: u64,
    #[column(type = varchar(255))]
    pub name: String,
    #[column(type = varchar(255))]
    pub annotation_match: String,
    #[column(type = json)]
    pub config: serde_json::Value,
    /// Required job lifetime in milliseconds, reset when delivered to an agent.
    #[serde(default)]
    pub lease: Option<u64>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[column(type = varchar(64))]
    pub created_by: String,
    #[column(type = varchar(64))]
    pub updated_by: String,
}

/// An execution instance created from a logical task and its effective configuration.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "job"]
pub struct Job {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    #[index]
    pub task_id: Uuid,
    /// Canonical resource tier captured at dispatch.
    #[column(type = varchar(64))]
    pub spec: String,
    #[default(0)]
    #[serde(default)]
    pub priority: i32,
    #[index]
    pub status: Status,
    /// Effective node configuration captured at dispatch.
    #[column(type = json)]
    #[serde(default)]
    pub config: serde_json::Value,
    /// Pinned lifetime for each delivery. The expiry clock starts at claim time.
    pub lease_ms: u64,
    /// Exact CPU request, in millicores.
    pub required_cpu_millicores: u64,
    /// Exact host memory request, in bytes.
    pub required_memory_bytes: u64,
    /// Exact GPU memory request on one device, in bytes.
    #[default(0)]
    #[serde(default)]
    pub required_gpu_memory_bytes: u64,
    /// CDI device chosen by the agent for this claim.
    #[column(type = varchar(255))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_gpu_cdi_device: Option<String>,
    /// Agent currently holding the polling lease, if any.
    #[index]
    #[cfg_attr(not(feature = "pg"), column(type = "CHAR(36)"))]
    pub agent_id: Option<Uuid>,
    /// Most recent delivery to the agent, including redelivery.
    #[index]
    pub polled_at: Option<Timestamp>,
    /// Runtime expiry set on delivery and preserved after completion.
    #[index]
    pub expired_at: Option<Timestamp>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[belongs_to(key = task_id, references = id)]
    #[serde(skip)]
    pub task: toasty::Deferred<Task>,
}

impl<E: Executor> JobDispatcher<Task> for E {
    type Err = Error;

    async fn dispatch(&mut self, mut task: Task) -> Result<(), Self::Err> {
        if task.node_run.is_unloaded() {
            let node_run = NodeRun::get_by_id(self, task.node_run_id).await?;
            task.node_run = Deferred::from(node_run);
        }

        let node_run = task.node_run.get();
        let node_configs =
            NodeConfig::filter_by_node_id_and_version(node_run.node_id, node_run.version)
                .order_by(NodeConfig::fields().name().asc())
                .exec(self)
                .await?;
        let run_config = RunConfig::filter_by_run_id(node_run.run_id)
            .first()
            .exec(self)
            .await?;
        let annotations = if let Some(rc) = &run_config {
            rc.annotation.as_ref()
        } else {
            &HashMap::new()
        };
        let invalid_settings = |reason| Error::Graph {
            graph_id: node_run.graph_id,
            version: Some(node_run.version),
            kind: GraphError::InvalidSettings {
                node_id: node_run.node_id,
                reason,
            },
        };
        let node_config = node_configs
            .iter()
            .find(|config| {
                if config.annotation_match.is_empty() {
                    false
                } else if let Ok(Some(expr)) = cel::Expr::compile(&config.annotation_match) {
                    expr.matches(annotations)
                } else {
                    false
                }
            })
            .or_else(|| node_configs.iter().find(|config| config.name.eq("default")))
            .ok_or_else(|| invalid_settings("no matching or default configuration".into()))?;

        let settings = DockerSettings::deserialize(&node_config.config)
            .map_err(|err| invalid_settings(format!("config({}) {err}", node_config.uuid)))?;
        let now = Timestamp::now();
        let lease_ms = node_config.lease.ok_or_else(|| {
            invalid_settings(format!("config({}) missing lease", node_config.uuid))
        })?;
        if lease_ms == 0 || now.checked_add(Duration::from_millis(lease_ms)).is_err() {
            return Err(invalid_settings(format!(
                "config({}) invalid lease of {lease_ms} ms",
                node_config.uuid
            )));
        }
        let spec = ResourceSpec::new(
            settings.cpu_millicores,
            settings.memory_bytes,
            settings.gpu_memory_bytes,
        );
        Job::create()
            .uuid(Uuid::new_v4())
            .task_id(task.id)
            .spec(spec.to_string())
            .status(Status::Scheduled)
            .config(node_config.config.clone())
            .lease_ms(lease_ms)
            .required_cpu_millicores(settings.cpu_millicores)
            .required_memory_bytes(settings.memory_bytes)
            .required_gpu_memory_bytes(settings.gpu_memory_bytes)
            .created_at(now)
            .updated_at(now)
            .exec(self)
            .await?;
        Ok(())
    }
}

/// A single CDI device and its usable GPU memory budget in bytes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GpuDevice {
    pub cdi_device: String,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone, Serialize, toasty::Model)]
#[table = "agent_instance"]
pub struct Instance {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    pub cpu_cores: u32,
    pub memory_bytes: u64,
    #[default(0)]
    pub gpu_memory_bytes: u64,
    #[column(type = json)]
    pub gpu_devices: Option<Json<Vec<GpuDevice>>>,
    pub active_jobs: u32,
    pub first_seen_at: Timestamp,
    pub last_seen_at: Timestamp,
    #[index]
    pub online_until: Timestamp,
}

/// The event a task run reports, driving its node's status.
///
/// Each event maps to the [`Command`] that applies it, so recording an event and
/// replaying it are enough to drive a run forward.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, toasty::Embed,
)]
#[column(rename_all = "PascalCase", type = varchar(16))]
pub enum TaskAction {
    /// Defers the task, driving `Ready`/`Running -> Pending`.
    Yield,
    /// Marks the node `Succeeded`.
    Succeed,
    /// Marks the node `Failed`.
    Fail,
    /// Marks the node `Terminated`.
    Terminate,
    /// Marks the node `Terminated`.
    Cancel,
}

/// A task event recorded in the event log.
///
/// Events are stored append-only and consumed in offset order, so the outcome of
/// a run can be reconstructed from — and driven by — the events recorded for it.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "job_result"]
pub struct JobResult {
    /// Monotonic offset assigned when the event is appended.
    #[key]
    #[auto]
    #[column("id")]
    pub event_offset: u64,
    /// Unique event identifier.
    #[unique]
    #[column("uuid")]
    pub id: Uuid,
    /// Identifier of the task whose run produced the event.
    #[index]
    pub job_id: Uuid,
    /// Event the run reported.
    pub action: TaskAction,
    /// Time at which the event was created.
    pub created_at: Timestamp,
    #[belongs_to(key = job_id, references = uuid)]
    #[serde(default)]
    pub job: toasty::Deferred<Job>,
}

impl<E: Executor> JobScheduler<Agent> for E {
    type JobId = Uuid;

    type JobData<'a>
        = domain::Job
    where
        Self: 'a;

    type Err = Error;

    async fn reclaim(
        &mut self,
        target: &Agent,
    ) -> Result<HashMap<Self::JobId, super::Job<Self::JobId, Self::JobData<'_>>>, Self::Err> {
        let jobs = Job::filter(
            Job::fields()
                .agent_id()
                .eq(target.id)
                .and(Job::fields().status().eq(Status::Polled)),
        )
        .include(Job::fields().task())
        .exec(self)
        .await?;
        let mut reclaim_jobs = HashMap::new();
        for job in jobs {
            let task = job.task.get();
            let node_run = NodeRun::get_by_id(self, task.node_run_id).await?;
            let j = domain::Job {
                id: job.uuid,
                graph_id: task.graph_id,
                version: node_run.version,
                node_id: node_run.node_id,
                task_id: task.id,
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
            };
            reclaim_jobs.insert(
                job.uuid,
                super::Job {
                    id: job.uuid,
                    job: j,
                },
            );
        }
        Ok(reclaim_jobs)
    }

    async fn schedule(
        &mut self,
        target: &Agent,
    ) -> Result<impl Iterator<Item = super::Job<Self::JobId, Self::JobData<'_>>>, Self::Err> {
        Ok(schedule_jobs(self, target).await?.into_iter())
    }

    async fn succeed(&mut self, job_id: Self::JobId, target: &Agent) -> Result<(), Self::Err> {
        update_job(
            self,
            job_id,
            target.id,
            Status::Succeeded,
            TaskAction::Succeed,
        )
        .await
    }

    async fn cancel(&mut self, job_id: Self::JobId, target: &Agent) -> Result<(), Self::Err> {
        update_job(
            self,
            job_id,
            target.id,
            Status::Succeeded,
            TaskAction::Succeed,
        )
        .await
    }

    async fn fail(&mut self, job_id: Self::JobId, target: &Agent) -> Result<(), Self::Err> {
        update_job(self, job_id, target.id, Status::Failed, TaskAction::Fail).await
    }

    async fn terminate(&mut self, job_id: Self::JobId, target: &Agent) -> Result<(), Self::Err> {
        update_job(
            self,
            job_id,
            target.id,
            Status::Terminated,
            TaskAction::Terminate,
        )
        .await
    }

    async fn r#yield(&mut self, job_id: Self::JobId, target: &Agent) -> Result<(), Self::Err> {
        update_job(self, job_id, target.id, Status::Yielded, TaskAction::Yield).await
    }
}

async fn update_job(
    executor: &mut impl Executor,
    job_id: Uuid,
    agent_id: Uuid,
    status: Status,
    action: TaskAction,
) -> Result<(), Error> {
    let updated = update_if(
        executor,
        Job::filter_by_uuid(job_id)
            .update()
            .status(status)
            .updated_at(Timestamp::now()),
        Job::fields()
            .status()
            .eq(Status::Polled)
            .and(Job::fields().agent_id().eq(agent_id)),
    )
    .await?;
    if updated == 0 {
        return Err(Error::Job {
            id: job_id,
            kind: JobError::Conflict,
        });
    }
    JobResult::create()
        .job_id(job_id)
        .action(action)
        .created_at(Timestamp::now())
        .exec(executor)
        .await?;
    Ok(())
}

const MAX_CLAIMS: u64 = 64;

struct Capacity {
    cpu: u64,
    memory: u64,
    gpu_memory: u64,
    devices: Vec<GpuDevice>,
}

impl Capacity {
    fn batch_size(&self, bucket: &QueuedGroup) -> u64 {
        let gpu_memory = bucket.resources.gpu_memory_bytes();
        let mut slots = bucket
            .count
            .min(MAX_CLAIMS)
            .min(self.cpu / bucket.resources.cpu_millicores())
            .min(self.memory / bucket.resources.memory_bytes());
        if let Some(gpu_slots) = self.gpu_memory.checked_div(gpu_memory) {
            slots = slots.min(gpu_slots);
            let device_slots: u64 = self
                .devices
                .iter()
                .map(|gpu| (gpu.memory_bytes / gpu_memory).min(slots))
                .fold(0, u64::saturating_add);
            slots = slots.min(device_slots);
        }
        slots
    }

    fn utilization(&self, bucket: &QueuedGroup, count: u64) -> f64 {
        let resources = bucket.resources;
        count as f64
            * (resources.cpu_millicores() as f64 / self.cpu as f64
                + resources.memory_bytes() as f64 / self.memory as f64
                + resources.gpu_memory_bytes() as f64 / self.gpu_memory.max(1) as f64)
    }

    fn reserve_device(&mut self, gpu_memory: u64) -> Option<String> {
        let device = self
            .devices
            .iter_mut()
            .filter(|gpu| gpu.memory_bytes >= gpu_memory)
            .min_by(|a, b| {
                (a.memory_bytes, a.cdi_device.as_str())
                    .cmp(&(b.memory_bytes, b.cdi_device.as_str()))
            })?;
        device.memory_bytes -= gpu_memory;
        Some(device.cdi_device.clone())
    }
}

struct QueuedGroup {
    spec: String,
    resources: ResourceSpec,
    count: u64,
    priority: i32,
    oldest: u64,
}

async fn schedule_jobs(
    db: &mut impl Executor,
    target: &Agent,
) -> Result<Vec<super::Job<Uuid, domain::Job>>, Error> {
    let (cpu, memory, gpu_memory, mut devices) = target.available_resources();
    if cpu == 0 || memory == 0 {
        return Ok(Vec::new());
    }
    devices.sort_unstable_by(|a, b| {
        a.cdi_device
            .cmp(&b.cdi_device)
            .then_with(|| a.memory_bytes.cmp(&b.memory_bytes))
    });
    devices.dedup_by(|a, b| a.cdi_device == b.cdi_device);
    let capacity = Capacity {
        cpu,
        memory,
        gpu_memory,
        devices,
    };
    let mut tx = db.transaction().await?;
    let mut assignments = Vec::new();
    let mut buckets = queued_groups(&mut tx)
        .await?
        .into_iter()
        .filter_map(|bucket| {
            let count = capacity.batch_size(&bucket);
            (count > 0).then(|| {
                let utilization = capacity.utilization(&bucket, count);
                (bucket, count, utilization)
            })
        })
        .collect::<Vec<_>>();
    buckets.sort_unstable_by(|(a, _, a_utilization), (b, _, b_utilization)| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| b_utilization.total_cmp(a_utilization))
            .then_with(|| a.oldest.cmp(&b.oldest))
            .then_with(|| a.spec.cmp(&b.spec))
    });

    for (bucket, limit, _) in buckets {
        let jobs = Lock::<Job>::lock_all(
            &mut tx,
            (bucket.priority, bucket.spec.as_str(), Status::Scheduled),
            limit as usize,
        )
        .await?;
        if !jobs.is_empty() {
            assignments = claim_jobs(&mut tx, target.id, &bucket, capacity, jobs).await?;
            break;
        }
    }
    tx.commit().await?;
    Ok(assignments)
}

async fn queued_groups(db: &mut impl Executor) -> toasty::Result<Vec<QueuedGroup>> {
    let jobs = table_name::<Job>(db);
    // Toasty's query builders do not expose grouped aggregate queries.
    toasty::sql::query(format!(
        "SELECT spec, priority, COUNT(*), MIN(id) \
         FROM {jobs} WHERE status = 'Scheduled' GROUP BY spec, priority ORDER BY priority DESC"
    ))
    .column_types([Type::String, Type::I32, Type::I64, Type::U64])
    .exec(db)
    .await?
    .into_iter()
    .map(|row| {
        let [spec, priority, count, oldest] = columns(row)?;
        let spec = String::try_from(spec)?;
        let resources = ResourceSpec::parse(&spec).ok_or_else(|| {
            toasty::Error::from_args(format_args!("invalid job resource spec {spec:?}"))
        })?;
        Ok(QueuedGroup {
            spec,
            resources,
            count: i64::try_from(count)? as u64,
            priority: priority.try_into()?,
            oldest: oldest.try_into()?,
        })
    })
    .collect()
}

fn locking_select(db: &mut impl Executor, jobs: &str) -> String {
    let tasks = table_name::<Task>(db);
    let nodes = table_name::<NodeRun>(db);
    format!(
        "SELECT j.id, j.uuid, j.task_id, j.spec, j.priority, j.status, j.config, j.lease_ms, \
         j.required_cpu_millicores, j.required_memory_bytes, j.required_gpu_memory_bytes, \
         j.assigned_gpu_cdi_device, j.agent_id, j.polled_at, j.expired_at, j.created_at, j.updated_at \
         FROM {jobs} JOIN {tasks} t ON t.uuid = j.task_id JOIN {nodes} n ON n.id = t.node_run_id"
    )
}

async fn load_locked_rows(
    db: &mut impl Executor,
    query: toasty::sql::Query,
) -> toasty::Result<Vec<Job>> {
    query
        .column_types([
            Type::U64,
            Type::Uuid,
            Type::Uuid,
            Type::String,
            Type::I32,
            Type::String,
            Type::String,
            Type::U64,
            Type::U64,
            Type::U64,
            Type::U64,
            Type::String,
            Type::Uuid,
            Type::Timestamp,
            Type::Timestamp,
            Type::Timestamp,
            Type::Timestamp,
        ])
        .exec(db)
        .await?
        .into_iter()
        .map(|row| {
            let mut record = row.into_record();
            // Toasty's model loader expects entries for the deferred relations.
            record.fields.push(Value::Null);
            Job::load(Value::Record(record))
        })
        .collect()
}

async fn claim_jobs(
    db: &mut impl Executor,
    agent: Uuid,
    bucket: &QueuedGroup,
    mut capacity: Capacity,
    jobs: Vec<Job>,
) -> Result<Vec<super::Job<Uuid, domain::Job>>, Error> {
    let mut assignments = Vec::with_capacity(jobs.len());
    let now =
        Timestamp::from_microsecond(Timestamp::now().as_microsecond()).expect("current timestamp");
    let tasks = Task::filter(
        Task::fields()
            .id()
            .in_list(jobs.iter().map(|job| job.task_id).collect::<Vec<_>>()),
    )
    .include(Task::fields().node_run())
    .exec(db)
    .await?
    .into_iter()
    .map(|task| (task.id, task))
    .collect::<HashMap<_, _>>();
    for job in jobs {
        let error = |kind| Error::Job { id: job.uuid, kind };
        let task = tasks.get(&job.task_id).ok_or_else(|| {
            toasty::Error::from_args(format_args!("missing task {}", job.task_id))
        })?;
        if task.node_run.is_unloaded() {
            return Err(toasty::Error::from_args(format_args!(
                "missing node run {}",
                task.node_run_id
            ))
            .into());
        }
        let node_run = task.node_run.get();
        let lease_ms = job.lease_ms;
        if job.required_cpu_millicores == 0
            || job.required_memory_bytes == 0
            || ResourceSpec::new(
                job.required_cpu_millicores,
                job.required_memory_bytes,
                job.required_gpu_memory_bytes,
            ) != bucket.resources
        {
            return Err(error(JobError::SpecMismatch(bucket.spec.clone())));
        }
        let assigned_gpu = if job.required_gpu_memory_bytes == 0 {
            None
        } else {
            Some(
                capacity
                    .reserve_device(job.required_gpu_memory_bytes)
                    .expect("the batch fits the advertised GPU devices"),
            )
        };
        let expires = now
            .checked_add(Duration::from_millis(lease_ms))
            .ok()
            .filter(|_| lease_ms != 0)
            .ok_or_else(|| error(JobError::InvalidLease(lease_ms)))?;
        Job::filter_by_id(job.id)
            .update()
            .status(Status::Polled)
            .agent_id(Some(agent))
            .assigned_gpu_cdi_device(assigned_gpu.clone())
            .polled_at(Some(now))
            .expired_at(Some(expires))
            .updated_at(now)
            .exec(db)
            .await?;

        assignments.push(super::Job {
            id: job.uuid,
            job: domain::Job {
                id: job.uuid,
                graph_id: task.graph_id,
                version: node_run.version,
                node_id: node_run.node_id,
                task_id: task.id,
                spec: job.spec,
                priority: job.priority,
                status: Status::Polled,
                config: Some(job.config),
                required_cpu_millicores: job.required_cpu_millicores,
                required_memory_bytes: job.required_memory_bytes,
                required_gpu_memory_bytes: job.required_gpu_memory_bytes,
                assigned_gpu_cde_device: assigned_gpu,
                expired_at: Some(expires),
                created_at: job.created_at,
                updated_at: now,
            },
        });
    }
    Ok(assignments)
}

fn table_name<M: Model>(db: &mut impl Executor) -> String {
    let quote = backend::IDENTIFIER_QUOTE;
    let name = &db.schema().table_for(M::id()).name;
    let escaped = name.replace(quote, &quote.to_string().repeat(2));
    format!("{quote}{escaped}{quote}")
}

fn columns<const N: usize>(row: toasty::stmt::Value) -> toasty::Result<[toasty::stmt::Value; N]> {
    row.into_record().fields.try_into().map_err(|_| {
        toasty::Error::from_args(format_args!("expected {N} columns from scheduler query"))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn job_config_defaults_to_null_and_preserves_json() {
        let mut payload = json!({
            "id": 1,
            "uuid": Uuid::from_u128(1),
            "task_id": Uuid::from_u128(2),
            "spec": "1c256m",
            "status": "Scheduled",
            "lease_ms": 30000,
            "required_cpu_millicores": 1000,
            "required_memory_bytes": 268435456,
            "created_at": Timestamp::UNIX_EPOCH,
            "updated_at": Timestamp::UNIX_EPOCH,
        });
        let job: Job = serde_json::from_value(payload.clone()).unwrap();
        assert!(job.config.is_null());
        assert_eq!(job.priority, 0);

        let config = json!({"image": "worker:1", "args": ["run"], "env": {"MODE": "batch"}});
        payload["config"] = config.clone();
        let job: Job = serde_json::from_value(payload).unwrap();
        assert_eq!(job.config, config);
        assert_eq!(serde_json::to_value(job).unwrap()["config"], config);
    }
}
