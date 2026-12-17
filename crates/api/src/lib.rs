//! Rayflow HTTP request and response types.

pub mod agent;
pub mod asset;
pub mod auth;
pub mod graph;
pub mod job;
pub mod run;
pub mod user;

pub use rayflow_core::pagination::Page;
use rayflow_core::pagination::{InvalidPage, PageRequest};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct PageQuery {
    pub before: Option<u64>,
    pub limit: Option<usize>,
}

impl PageQuery {
    pub fn request(&self) -> Result<PageRequest, InvalidPage> {
        PageRequest::new(
            self.before,
            self.limit.unwrap_or_else(|| PageRequest::default().limit()),
        )
    }

    pub fn limit(&self) -> Result<usize, InvalidPage> {
        self.request().map(PageRequest::limit)
    }
}

/// JSON body returned by an application operation that failed.
#[derive(Debug, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Stable business code, independent of the HTTP status and message wording.
    pub error_code: String,
    /// Human-readable error message.
    #[serde(default)]
    pub error: String,
}
