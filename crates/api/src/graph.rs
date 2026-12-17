//! Graph requests and responses using core DAGs.

use std::collections::HashMap;

use rayflow_core::graph::domain::dag::{DAG, DagDiff};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize)]
pub struct SharedNodesQuery {
    pub from_version: u64,
    pub version: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct GraphDiffQuery {
    pub from_graph_id: Option<Uuid>,
    pub from_version: u64,
    pub version: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ListGraphsQuery {
    pub graph_id: Option<Uuid>,
}

/// Optional version selector for a published graph read.
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct ReadGraphQuery {
    /// Loads this exact graph version. When omitted, the store loads its latest
    /// published version.
    pub version: Option<u64>,
}

/// Request body for writing a graph draft.
#[derive(Debug, Deserialize, Serialize)]
pub struct WriteGraphDraftRequest {
    /// Complete graph definition to store as the draft.
    pub graph: DAG,
    /// Actor recorded in `updated_by` or `created_by`.
    #[serde(default)]
    pub actor: String,
}

/// Request body for publishing a graph draft.
#[derive(Debug, Deserialize, Serialize)]
pub struct PublishGraphDraftRequest {
    /// Actor recorded in the published graph audit fields.
    #[serde(default)]
    pub actor: String,
}

#[derive(Debug, Serialize)]
pub struct GraphComparison {
    pub changes: Vec<DagDiff>,
    pub before_node_names: HashMap<Uuid, String>,
    pub after_node_names: HashMap<Uuid, String>,
}
