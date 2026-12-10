use std::collections::HashMap;

use jiff::Timestamp;
use toasty::{Deferred, Executor};
use uuid::Uuid;

use crate::{
    errors::Error,
    execution::mysql::{NodeRun, RunConfig, Task},
    graph::cel,
    scheduler::JobDispatcher,
};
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
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "job"]
pub struct Job {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    #[index]
    pub task_id: Uuid,
    #[index]
    pub status: Status,
    /// Effective node configuration captured at dispatch.
    #[column(type = json)]
    #[serde(default)]
    pub config: serde_json::Value,
    /// Minimum CPU capacity required to run this job.
    pub required_cpu_cores: u32,
    /// Minimum memory capacity required to run this job.
    pub required_memory_bytes: u64,
    /// Minimum GPU memory capacity in bytes required to run this job.
    #[default(0)]
    #[serde(default)]
    pub required_gpu_memory_bytes: u64,
    /// CDI device chosen by the agent for this claim.
    #[column(type = varchar(255))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_gpu_cdi_device: Option<String>,
    /// Agent currently holding the polling lease, if any.
    #[index]
    #[column(type = "CHAR(36)")]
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
            .map(|c| c.config.clone());

        let now = Timestamp::now();
        Job::create()
            .uuid(Uuid::new_v4())
            .task_id(task.id)
            .status(Status::Scheduled)
            .config(node_config.unwrap_or_default())
            .created_at(now)
            .updated_at(now)
            .exec(self)
            .await?;
        Ok(())
    }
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
            "status": "Scheduled",
            "required_cpu_cores": 1,
            "required_memory_bytes": 1024,
            "created_at": Timestamp::UNIX_EPOCH,
            "updated_at": Timestamp::UNIX_EPOCH,
        });
        let job: Job = serde_json::from_value(payload.clone()).unwrap();
        assert!(job.config.is_null());

        let config = json!({"image": "worker:1", "args": ["run"], "env": {"MODE": "batch"}});
        payload["config"] = config.clone();
        let job: Job = serde_json::from_value(payload).unwrap();
        assert_eq!(job.config, config);
        assert_eq!(serde_json::to_value(job).unwrap()["config"], config);
    }
}
