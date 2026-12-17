//! Run commands, run state, and file downloads.

use std::collections::HashMap;

use catalog::{PresignedUrl, model::Catalog};
use rayflow_core::{
    execution::db::{NodeRun, Run},
    graph::domain::{dag::DAG, node::Node},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize)]
pub struct ListRunsQuery {
    pub graph_id: Option<Uuid>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct InspectRunQuery {
    pub revision: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobArtifactDownload {
    pub catalog: Catalog,
    #[serde(flatten)]
    pub presigned: PresignedUrl,
}

/// Request body for `POST /runs/start`.
#[derive(Debug, Deserialize, Serialize)]
pub struct StartRunRequest {
    /// Data identifier of the run.
    pub data_id: Uuid,
    /// Graph identifier of the run.
    pub graph_id: Uuid,
    /// Nodes to start; empty means the graph's roots.
    #[serde(default)]
    pub nodes: Vec<Uuid>,
    /// Optional annotation key/value pairs to pin to the run.
    pub annotations: Option<HashMap<String, String>>,
}

/// Response returned by `POST /runs/start`.
#[derive(Debug, Serialize, Deserialize)]
pub struct CommandResponse {
    /// Identifier of the emitted command entry.
    pub id: Uuid,
}

pub type StartRunResponse = CommandResponse;

/// Request body for `POST /runs/rerun`.
#[derive(Debug, Deserialize, Serialize)]
pub struct RerunRunRequest {
    /// Data identifier of the run.
    pub data_id: Uuid,
    /// Graph identifier of the run.
    pub graph_id: Uuid,
    /// Node to rerun.
    pub node: Uuid,
}

/// Response returned by `POST /runs/rerun`.
pub type RerunRunResponse = CommandResponse;

#[derive(Debug, Deserialize, Serialize)]
pub struct UpgradeRunRequest {
    pub data_id: Uuid,
    pub graph_id: Uuid,
    pub version: u64,
    pub node: Uuid,
}

pub type UpgradeRunResponse = CommandResponse;

#[derive(Debug, Deserialize, Serialize)]
pub struct ResumeRunRequest {
    pub data_id: Uuid,
    pub graph_id: Uuid,
    pub node: Uuid,
}

pub type ResumeRunResponse = CommandResponse;

#[derive(Debug, Deserialize, Serialize)]
pub struct GetGraphStateRequest {
    /// Data identifier of the run.
    pub data_id: Uuid,
    /// Graph identifier of the run.
    pub graph_id: Uuid,
}

/// Response returned by `GET /runs/graph_state`.
pub type GetGraphStateResponse = Vec<(NodeRun, Node)>;

/// A declared input or output in a revision of a run.
#[derive(Debug, Deserialize, Serialize)]
pub struct RunFileDownloadRequest {
    pub node_id: Uuid,
    pub file_name: String,
    pub direction: FileDirection,
    pub revision: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Transfer {
    pub catalog: Catalog,
    pub presigned: PresignedUrl,
    #[serde(default)]
    pub multipart: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileDirection {
    Input,
    Output,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunView {
    pub run: Run,
    pub graph: DAG,
    pub node_runs: Vec<(NodeRun, Node)>,
}
