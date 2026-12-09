//! Errors defined by Rayflow's core crate.

use uuid::Uuid;

/// Page sizes must be bounded and nonzero.
#[derive(Debug, thiserror::Error)]
#[error("limit must be 1 to 200")]
pub struct InvalidPage;

/// Error returned by the MySQL graph store.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Toasty(#[from] toasty::Error),
    #[error(transparent)]
    Event(#[from] event::Error),
    #[error("invalid graph JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("graph not found: {graph_id}, requested version: {version:?}")]
    GraphNotFound {
        graph_id: Uuid,
        version: Option<u64>,
    },
    #[error("graph draft not found: {0}")]
    DraftNotFound(Uuid),
    #[error("graph version overflow: {0}")]
    VersionOverflow(Uuid),
    /// The node is not in a state required by the requested transition.
    #[error("node {node} is not {expected} (status: {status})")]
    InvalidTransition {
        node: Uuid,
        expected: String,
        status: String,
    },
}
