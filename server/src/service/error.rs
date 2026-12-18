//! Application errors and their HTTP status, business code, and message.

use axum::http::{HeaderValue, StatusCode};
use connectrpc::{ConnectError, ErrorCode};
use rayflow_core::pagination::InvalidPage;
use uuid::Uuid;

/// Error returned by an app operation.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("object storage is not configured")]
    StorageUnavailable,
    #[error("artifact not found: {0}")]
    ArtifactNotFound(String),
    #[error("asset version is not published: {0}")]
    AssetNotFound(Uuid),
    #[error("asset version is already reserved or the upload ID does not match")]
    AssetConflict,
    #[error("asset upload belongs to another user")]
    AssetUploadForbidden,
    #[error("asset upload is not available in storage")]
    AssetUploadIncomplete,
    #[error("asset size or SHA-256 digest does not match its expected value")]
    AssetIntegrity,
    #[error(transparent)]
    Catalog(#[from] ::catalog::Error),
    #[error(transparent)]
    Storage(Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    StorageConfiguration(#[from] crate::config::StorageConfigError),
    #[error(transparent)]
    ArtifactPath(#[from] ::catalog::path::PathError),
    #[error("{0}")]
    InvalidRequest(String),
    #[error("run not found: {0}")]
    RunIdNotFound(Uuid),
    /// The requested run does not exist.
    #[error("run not found: data {data_id}, graph {graph_id}")]
    RunNotFound {
        /// Data identifier of the run.
        data_id: Uuid,
        /// Graph identifier of the run.
        graph_id: Uuid,
    },
    /// The requested node has no run at the run's current revision.
    #[error("node run not found: {0}")]
    NodeRunNotFound(Uuid),
    /// The requested task does not exist.
    #[error("task not found: {0}")]
    TaskNotFound(Uuid),
    #[error("job not found: {0}")]
    JobNotFound(Uuid),
    #[error("job claim expired, changed owner, or no longer accepts this status: {0}")]
    JobConflict(Uuid),
    #[error("terminal job has no recorded result owner: {0}")]
    JobResultOwnerUnknown(Uuid),
    /// The requested node is not part of the graph.
    #[error("node not found in graph: {0}")]
    NodeNotFound(Uuid),
    /// The graph identifier in a draft request does not match the graph JSON.
    #[error("graph id mismatch: expected {expected}, got {actual}")]
    GraphIdMismatch { expected: Uuid, actual: Uuid },
    /// The requested graph draft does not exist.
    #[error("graph draft not found: {0}")]
    GraphDraftNotFound(Uuid),
    /// The draft cannot be published because it is not a valid graph.
    #[error("invalid graph: {0}")]
    InvalidGraph(String),
    /// The graph store returned an error.
    #[error("graph: {0}")]
    Graph(Box<dyn std::error::Error + Send + Sync>),
    /// The backend returned an error.
    #[error(transparent)]
    Backend(#[from] rayflow_core::errors::Error),
}

impl From<InvalidPage> for AppError {
    fn from(error: InvalidPage) -> Self {
        Self::InvalidRequest(error.to_string())
    }
}

impl From<toasty::Error> for AppError {
    fn from(error: toasty::Error) -> Self {
        Self::Backend(error.into())
    }
}

impl AppError {
    /// HTTP status for this error, including errors wrapped by backend adapters.
    pub fn status_code(&self) -> StatusCode {
        self.http_error().0
    }

    /// Stable business error code. Clients should branch on this instead of the message.
    pub fn code(&self) -> &'static str {
        self.http_error().1
    }

    fn http_error(&self) -> (StatusCode, &'static str) {
        use StatusCode as Status;

        match self {
            Self::StorageUnavailable => {
                (Status::SERVICE_UNAVAILABLE, "RAYFLOW_STORAGE_UNAVAILABLE")
            }
            Self::ArtifactNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_ARTIFACT_NOT_FOUND"),
            Self::AssetNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_ASSET_NOT_FOUND"),
            Self::AssetConflict => (Status::CONFLICT, "RAYFLOW_ASSET_CONFLICT"),
            Self::AssetUploadForbidden => (Status::FORBIDDEN, "RAYFLOW_ASSET_UPLOAD_FORBIDDEN"),
            Self::AssetUploadIncomplete => (Status::CONFLICT, "RAYFLOW_ASSET_UPLOAD_INCOMPLETE"),
            Self::AssetIntegrity => (Status::UNPROCESSABLE_ENTITY, "RAYFLOW_ASSET_INTEGRITY"),
            Self::Catalog(error) => catalog_error(error),
            Self::Storage(error) => storage_error(error.as_ref()),
            Self::StorageConfiguration(_) => {
                (Status::BAD_REQUEST, "RAYFLOW_INVALID_STORAGE_CONFIGURATION")
            }
            Self::ArtifactPath(_) => (Status::BAD_REQUEST, "RAYFLOW_INVALID_ARTIFACT_PATH"),
            Self::InvalidRequest(_) => (Status::BAD_REQUEST, "RAYFLOW_INVALID_REQUEST"),
            Self::RunIdNotFound(_) | Self::RunNotFound { .. } => {
                (Status::NOT_FOUND, "RAYFLOW_RUN_NOT_FOUND")
            }
            Self::NodeRunNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_NODE_RUN_NOT_FOUND"),
            Self::TaskNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_TASK_NOT_FOUND"),
            Self::JobNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_JOB_NOT_FOUND"),
            Self::JobConflict(_) => (Status::CONFLICT, "RAYFLOW_JOB_CONFLICT"),
            Self::JobResultOwnerUnknown(_) => {
                (Status::CONFLICT, "RAYFLOW_JOB_RESULT_OWNER_UNKNOWN")
            }
            Self::NodeNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_NODE_NOT_FOUND"),
            Self::GraphIdMismatch { .. } => (Status::BAD_REQUEST, "RAYFLOW_GRAPH_ID_MISMATCH"),
            Self::GraphDraftNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_GRAPH_DRAFT_NOT_FOUND"),
            Self::InvalidGraph(_) => (Status::BAD_REQUEST, "RAYFLOW_INVALID_GRAPH"),
            Self::Graph(error) => graph_error(error.as_ref()),
            Self::Backend(error) => runtime_error(error),
        }
    }
}

impl From<AppError> for ConnectError {
    fn from(error: AppError) -> Self {
        let (status, business_code) = error.http_error();
        let code = match status {
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                ErrorCode::InvalidArgument
            }
            StatusCode::FORBIDDEN => ErrorCode::PermissionDenied,
            StatusCode::NOT_FOUND => ErrorCode::NotFound,
            StatusCode::CONFLICT => ErrorCode::Aborted,
            StatusCode::SERVICE_UNAVAILABLE => ErrorCode::Unavailable,
            _ => ErrorCode::Internal,
        };
        let mut response = Self::new(code, error.to_string());
        response.response_headers_mut().insert(
            "rayflow-error-code",
            HeaderValue::from_static(business_code),
        );
        response
    }
}

fn catalog_error(error: &::catalog::Error) -> (StatusCode, &'static str) {
    use ::catalog::Error;
    use StatusCode as Status;

    match error {
        Error::InvalidUrl => (Status::BAD_REQUEST, "RAYFLOW_INVALID_CATALOG_URL"),
        Error::InvalidField(_) => (Status::BAD_REQUEST, "RAYFLOW_INVALID_CATALOG_FIELD"),
        Error::MissingField(_) => (Status::BAD_REQUEST, "RAYFLOW_MISSING_CATALOG_FIELD"),
        Error::CatalogNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_CATALOG_NOT_FOUND"),
        Error::FileNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_FILE_NOT_FOUND"),
        Error::Database(_) => (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_DATABASE_ERROR"),
    }
}

fn storage_error(error: &(dyn std::error::Error + 'static)) -> (StatusCode, &'static str) {
    use ::catalog::s3::Error;
    use StatusCode as Status;

    let Some(error) = error.downcast_ref::<Error<::catalog::Error>>() else {
        return (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_STORAGE_ERROR");
    };
    match error {
        Error::FileSystem(error) => catalog_error(error),
        Error::CatalogNotFound(_) => (Status::NOT_FOUND, "RAYFLOW_CATALOG_NOT_FOUND"),
        Error::InvalidObjectUrl => (Status::BAD_REQUEST, "RAYFLOW_INVALID_OBJECT_URL"),
        Error::InvalidAttachmentFilename => {
            (Status::BAD_REQUEST, "RAYFLOW_INVALID_ATTACHMENT_FILENAME")
        }
        Error::InvalidExpiry => (Status::BAD_REQUEST, "RAYFLOW_INVALID_PRESIGN_EXPIRY"),
        Error::InvalidMultipart => (Status::BAD_REQUEST, "RAYFLOW_INVALID_MULTIPART_OPERATION"),
        Error::ExpiredCredentials => (
            Status::SERVICE_UNAVAILABLE,
            "RAYFLOW_STORAGE_CREDENTIALS_EXPIRED",
        ),
        Error::SigningParameters(_) | Error::Signing(_) | Error::Http(_) | Error::Timestamp(_) => {
            (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_STORAGE_ERROR")
        }
    }
}

fn graph_error(error: &(dyn std::error::Error + 'static)) -> (StatusCode, &'static str) {
    error.downcast_ref::<rayflow_core::errors::Error>().map_or(
        (StatusCode::INTERNAL_SERVER_ERROR, "RAYFLOW_GRAPH_ERROR"),
        runtime_error,
    )
}

fn runtime_error(error: &rayflow_core::errors::Error) -> (StatusCode, &'static str) {
    use StatusCode as Status;
    use rayflow_core::errors::{Error, ExecutionError, GraphError, JobError};

    match error {
        Error::Graph {
            kind: GraphError::NotFound,
            ..
        } => (Status::NOT_FOUND, "RAYFLOW_GRAPH_NOT_FOUND"),
        Error::Graph {
            kind: GraphError::NodeNotFound(_),
            ..
        } => (Status::NOT_FOUND, "RAYFLOW_NODE_NOT_FOUND"),
        Error::Graph {
            kind: GraphError::InvalidSettings { .. },
            ..
        } => (Status::BAD_REQUEST, "RAYFLOW_INVALID_GRAPH"),
        Error::Graph {
            kind: GraphError::VersionOverflow,
            ..
        } => (
            Status::INTERNAL_SERVER_ERROR,
            "RAYFLOW_GRAPH_VERSION_OVERFLOW",
        ),
        Error::Execution {
            kind: ExecutionError::NotFound,
            ..
        } => (Status::NOT_FOUND, "RAYFLOW_RUN_NOT_FOUND"),
        Error::Execution {
            kind: ExecutionError::NodeNotFound(_),
            ..
        } => (Status::NOT_FOUND, "RAYFLOW_NODE_RUN_NOT_FOUND"),
        Error::Execution {
            kind: ExecutionError::Upgrade(..),
            ..
        } => (Status::BAD_REQUEST, "RAYFLOW_INVALID_UPGRADE_NODE"),
        Error::Execution {
            kind: ExecutionError::Unexpected { .. },
            ..
        } => (Status::CONFLICT, "RAYFLOW_INVALID_TRANSITION"),
        Error::Execution {
            kind: ExecutionError::ConcurrentUpdate(_),
            ..
        } => (Status::CONFLICT, "RAYFLOW_CONCURRENT_UPDATE"),
        Error::Job {
            kind: JobError::Conflict,
            ..
        } => (Status::CONFLICT, "RAYFLOW_JOB_CONFLICT"),
        Error::Job { .. } => (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_JOB_ERROR"),
        Error::AlreadyStarted => (Status::CONFLICT, "RAYFLOW_RUN_ALREADY_STARTED"),
        Error::Json(_) => (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_GRAPH_ERROR"),
        Error::Toasty(_) => (Status::INTERNAL_SERVER_ERROR, "RAYFLOW_DATABASE_ERROR"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_job_claim_conflicts_to_http_conflict() {
        let error = AppError::JobConflict(Uuid::new_v4());
        assert_eq!(error.status_code(), StatusCode::CONFLICT);
        assert_eq!(error.code(), "RAYFLOW_JOB_CONFLICT");
    }

    #[test]
    fn maps_invalid_requests_to_bad_request() {
        let error = AppError::InvalidRequest("invalid node".into());
        assert_eq!(error.status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(error.code(), "RAYFLOW_INVALID_REQUEST");
    }

    #[test]
    fn maps_runtime_invalid_transitions_to_conflict() {
        let error = AppError::Backend(rayflow_core::errors::Error::AlreadyStarted);
        assert_eq!(error.status_code(), StatusCode::CONFLICT);
        assert_eq!(error.code(), "RAYFLOW_RUN_ALREADY_STARTED");
    }
}
