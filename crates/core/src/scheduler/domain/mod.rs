use jiff::Timestamp;
use serde_json::Value;
use uuid::Uuid;

use crate::scheduler::mysql::Status;

/// Agent Job
pub struct Job {
    pub id: Uuid,
    pub graph_id: Uuid,
    pub version: u64,
    pub node_id: Uuid,
    pub task_id: Uuid,
    pub status: Status,
    /// Effective node configuration captured at dispatch.
    pub config: Value,
    pub image: String,
    pub required_cpu_cores: u32,
    pub required_memory_bytes: u64,
    pub required_gpu_memory_bytes: u64,
    pub assigned_gpu_cde_device: Option<String>,
    pub expired_at: Timestamp,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
