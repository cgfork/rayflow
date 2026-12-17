//! Agent inventory and capacity.

use rayflow_core::scheduler::db::Instance;
use serde::{Deserialize, Serialize};

pub use rayflow_core::scheduler::db::GpuDevice;

/// Total CPU and RAM budget for this agent's jobs, including existing claims.
/// Each agent identity must poll sequentially to avoid overlapping budgets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceCapacity {
    pub cpu_cores: u32,
    pub memory_bytes: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ListAgentsQuery {
    pub online: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct AgentView {
    #[serde(flatten)]
    pub agent: Instance,
    pub online: bool,
}
