//! Commands and node status transitions for a graph run.
pub mod mysql;

use jiff::Timestamp;
use uuid::Uuid;

use crate::{Id, graph::Graph};

/// A request to start a graph run or change the execution state of its nodes.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Command {
    /// Starts a run at the selected nodes. An empty list selects all roots.
    Start {
        nodes: Vec<Uuid>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_config_id: Option<Uuid>,
    },
    /// Starts a new run revision at the given node.
    Rerun { node: Uuid },
    /// Moves the run to the requested graph version at the given node.
    Upgrade { version: u64, node: Uuid },
    /// Moves a ready node to running when its task is picked up.
    Run { node: Uuid },
    /// Pauses execution by moving the node to pending.
    Pend { node: Uuid },
    /// Returns a pending node to ready and creates a task for the same node run.
    Resume { node: Uuid },
    /// Records success and checks whether successors can now run.
    Succeed { node: Uuid },
    /// Records that execution of the node failed.
    Fail { node: Uuid },
    /// Cancels the node run, leaving it terminated.
    Cancel { node: Uuid },
    /// Records that the node run was terminated.
    Terminate { node: Uuid },
}

/// A timestamped command targeting the run identified by `(data_id, graph_id)`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GraphCommand<I: Id> {
    /// Identifies this command within the run's command history.
    pub id: I,
    pub data_id: I,
    pub graph_id: I,
    pub command: Command,
    pub timestamp: Timestamp,
}

/// The node status.
/// Creating a node run or transitioning it to Ready creates its task.
/// Moving to Running does not create another task.
/// 1. Ready -> Running -> Succeeded/Failed/Terminated
/// 2. Ready -> Running -> Pending -> Ready -> Running (Resume creates a new task)
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Status {
    Ready,
    Running,
    Pending,
    Succeeded,
    Failed,
    Terminated,
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Status::Ready => "Ready",
            Status::Running => "Running",
            Status::Pending => "Pending",
            Status::Succeeded => "Succeeded",
            Status::Failed => "Failed",
            Status::Terminated => "Terminated",
        })
    }
}

impl std::str::FromStr for Status {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Ready" => Ok(Status::Ready),
            "Running" => Ok(Status::Running),
            "Pending" => Ok(Status::Pending),
            "Succeeded" => Ok(Status::Succeeded),
            "Failed" => Ok(Status::Failed),
            "Terminated" => Ok(Status::Terminated),
            _ => Err(()),
        }
    }
}
