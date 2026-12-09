use std::collections::HashMap;

use event::{Emit, task::Task};
use jiff::Timestamp;
use toasty::{Executor, Json};
use uuid::Uuid;

use crate::{
    errors::Error,
    execution::{GraphExecution, Status},
    graph::{Graph, GraphStore},
};

/// A run of a graph version for a `(data_id, graph_id)`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "run"]
#[unique(data_id, graph_id)]
pub struct Run {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    pub version: u64,
    pub revision: u64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// An annotation snapshot created before a run starts and referenced by its jobs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "run_config"]
pub struct RunConfig {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    /// The owning run, assigned when Start applies the config.
    #[unique]
    pub run_id: Option<Uuid>,
    #[column(type = json)]
    pub annotation: Json<HashMap<String, String>>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[column(type = varchar(64))]
    pub created_by: String,
    #[column(type = varchar(64))]
    pub updated_by: String,
    #[belongs_to(key = run_id, references = uuid)]
    #[serde(skip)]
    pub run: toasty::Deferred<Option<Run>>,
}

/// A node's status within a run, one row per revision.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "node_run"]
#[unique(run_id, node_id, revision)]
#[index(data_id, graph_id)]
pub struct NodeRun {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    pub run_id: Uuid,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    /// Graph version recorded when this node run was created.
    pub version: u64,
    pub node_id: Uuid,
    pub revision: u64,
    #[column(type = varchar(16))]
    pub status: String,
    #[default(0)]
    #[serde(default)]
    pub ineffective: u32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[belongs_to(key = run_id, references = uuid)]
    #[serde(skip)]
    pub run: toasty::Deferred<Run>,
}

/// A permanently failed command that the consumer may acknowledge.
#[derive(Debug, Clone, toasty::Model)]
#[table = "command_result"]
#[unique(command_id)]
pub struct CommandResult {
    /// Database row identifier.
    #[key]
    #[auto]
    pub id: u64,
    /// UUID of the failed command entry.
    pub command_id: Uuid,
    /// Monotonic command log offset.
    pub command_offset: u64,
    /// Data identifier associated with the command.
    pub data_id: Uuid,
    /// Graph identifier associated with the command.
    pub graph_id: Uuid,
    /// Stable Rayflow error code.
    #[column(type = varchar(64))]
    pub error_code: String,
    /// Human-readable error message.
    #[column(type = text)]
    pub error_message: String,
    /// Time when the failure was recorded.
    pub created_at: Timestamp,
}
