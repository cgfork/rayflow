//! Errors defined by Rayflow's core crate.

use std::fmt::{self, Display};

use uuid::Uuid;

/// Page sizes must be bounded and nonzero.
#[derive(Debug, thiserror::Error)]
#[error("limit must be 1 to 200")]
pub struct InvalidPage;

/// Error returned by the core stores.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Toasty(#[from] toasty::Error),
    #[cfg(feature = "mysql")]
    #[error(transparent)]
    Event(#[from] event::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("graph({graph_id}{}) {kind}", fmt_version(.version))]
    Graph {
        graph_id: Uuid,
        version: Option<u64>,
        kind: GraphError,
    },

    #[error("execution({graph_id}:{data_id}) {kind}")]
    Execution {
        graph_id: Uuid,
        data_id: Uuid,
        kind: ExecutionError,
    },

    #[error("run already started; rerun instead")]
    AlreadyStarted,

    #[error("job({id}) {kind}")]
    Job { id: Uuid, kind: JobError },
}

#[derive(Debug, thiserror::Error)]
pub enum GraphError {
    #[error("not found")]
    NotFound,
    #[error("node({0}) not found")]
    NodeNotFound(Uuid),
    #[error("node({node_id}) has invalid settings: {reason}")]
    InvalidSettings { node_id: Uuid, reason: String },
    #[error("version overflow")]
    VersionOverflow,
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("not found")]
    NotFound,
    #[error("node({0}) not found")]
    NodeNotFound(Uuid),
    #[error("node({node_id}) status unexpected, expected {expected}, but {status}")]
    Unexpected {
        node_id: Uuid,
        expected: String,
        status: String,
    },
    #[error("node({0}) modified concurrently")]
    ConcurrentUpdate(Uuid),
    #[error("node(0) upgrade to {1} failed")]
    Upgrade(Uuid, u64),
}

#[derive(Debug, thiserror::Error)]
pub enum JobError {
    #[error("conflict")]
    Conflict,
    #[error("invalid lease of {0} ms")]
    InvalidLease(u64),
    #[error("requirements differ from resource profile {0}")]
    ProfileMismatch(Uuid),
}

struct OptionFmt<'a, T>(&'static str, &'a Option<T>, &'static str);

impl<'a, T: Display> Display for OptionFmt<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(v) = self.1 {
            write!(f, "{}{}{}", self.0, v, self.2)?;
        }
        Ok(())
    }
}

fn fmt_version(version: &Option<u64>) -> impl Display + '_ {
    OptionFmt("/", version, "")
}
