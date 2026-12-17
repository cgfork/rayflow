//! Job polling, outcomes, and claim-scoped file transfers.

use catalog::model::Catalog;
use rayflow_core::scheduler::{
    db::{Job, Status, TaskAction},
    domain::Job as AgentJob,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    agent::{GpuDevice, ResourceCapacity},
    run::Transfer,
};

/// Agent-owned job metadata that can be archived separately from graph outputs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobArtifactName {
    #[default]
    #[serde(rename = "result.json")]
    Result,
    #[serde(rename = "usage.json")]
    Usage,
}

impl JobArtifactName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Result => "result.json",
            Self::Usage => "usage.json",
        }
    }
}

/// Claim jobs within this agent's CPU, memory, and per-device GPU budgets.
/// Existing claims reserve part of that budget. Poll once at a time per agent ID.
#[derive(Debug, Deserialize, Serialize)]
pub struct PollJobsRequest {
    pub agent_id: Uuid,
    pub batch: usize,
    pub resources: ResourceCapacity,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_devices: Vec<GpuDevice>,
    #[serde(default)]
    pub active_jobs: Vec<Uuid>,
    /// Idle wait in milliseconds; defaults to a random half-to-full configured timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct JobActionRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PrepareJobArtifactRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    #[serde(default)]
    pub filename: JobArtifactName,
    pub size: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommitJobArtifactRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    #[serde(default)]
    pub filename: JobArtifactName,
    pub catalog_uuid: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CommitJobArtifactResponse {
    pub catalog_uuid: Uuid,
    pub catalog: Catalog,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PrepareOutputRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
    pub size: Option<u64>,
    pub format: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PrepareOutputResponse {
    pub catalog_uuid: Uuid,
    #[serde(flatten)]
    pub transfer: Transfer,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommitOutputRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
    pub catalog_uuid: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CommitOutputResponse {
    pub file_uuid: Uuid,
    pub catalog: Catalog,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PresignInputRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateMultipartOutputRequest {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
    pub size: Option<u64>,
    pub format: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MultipartOutputContext {
    pub job_id: Uuid,
    pub agent_id: Uuid,
    pub filename: String,
    pub catalog_uuid: Uuid,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct UploadMultipartOutputRequest {
    #[serde(flatten)]
    pub context: MultipartOutputContext,
    pub upload_id: String,
    pub part_number: u32,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SessionMultipartOutputRequest {
    #[serde(flatten)]
    pub context: MultipartOutputContext,
    pub upload_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PollJobsResponse {
    pub jobs: Vec<AgentJob>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ListJobsQuery {
    pub status: Option<Status>,
    pub agent_id: Option<Uuid>,
    pub run_id: Option<Uuid>,
}

/// Request body for `POST /task_events`.
#[derive(Debug, Deserialize, Serialize)]
pub struct EmitTaskEventRequest {
    /// Task whose run produced the event.
    pub task_id: Uuid,
    /// Event to record.
    pub event: TaskAction,
}

/// Response returned by `POST /task_events`.
#[derive(Debug, Serialize, Deserialize)]
pub struct EmitTaskEventResponse {
    /// Identifier of the emitted task event.
    pub id: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobView {
    #[serde(flatten)]
    pub job: Job,
    pub run_id: Uuid,
    pub node_run_id: Uuid,
    pub required_cpu_cores: f64,
}
