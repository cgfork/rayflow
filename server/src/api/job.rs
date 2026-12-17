//! Job polling, agent reports, and task-event emission.

pub use rayflow_api::job::{
    CommitJobArtifactRequest, CommitJobArtifactResponse, CommitOutputRequest, CommitOutputResponse,
    CreateMultipartOutputRequest, EmitTaskEventRequest, EmitTaskEventResponse, JobActionRequest,
    ListJobsQuery, MultipartOutputContext, PollJobsRequest, PollJobsResponse,
    PrepareJobArtifactRequest, PrepareOutputRequest, PrepareOutputResponse, PresignInputRequest,
    SessionMultipartOutputRequest, UploadMultipartOutputRequest,
};

use crate::app::{App, AppError, Page, PageQuery};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use catalog::PresignedUrl;
use rayflow_core::graph::{GraphStore, domain::dag::DAG};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

fn poll_wait(wait_ms: Option<u64>, timeout: Duration) -> Duration {
    wait_ms.map(Duration::from_millis).unwrap_or_else(|| {
        let nanos = fastrand::u128(timeout.as_nanos().div_ceil(2)..timeout.as_nanos());
        Duration::new(
            (nanos / 1_000_000_000) as u64,
            (nanos % 1_000_000_000) as u32,
        )
    })
}

pub(super) fn routes<S>() -> Router<App<S>>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    Router::new()
        .route("/jobs", get(list_jobs::<S>))
        .route("/task_events", post(emit_task_event::<S>))
        .route("/jobs/poll", post(poll::<S>))
        .route("/job/cancel", post(cancel_job::<S>))
        .route("/job/yield", post(yield_job::<S>))
        .route("/job/succeed", post(succeed_job::<S>))
        .route("/job/fail", post(fail_job::<S>))
        .route("/job/terminate", post(terminate_job::<S>))
        .route("/job/result/prepare", post(prepare_job_artifact::<S>))
        .route("/job/result/commit", post(commit_job_artifact::<S>))
        .route("/job/output/prepare", post(prepare_output::<S>))
        .route("/job/output/commit", post(commit_output::<S>))
        .route(
            "/job/output/multipart/create",
            post(create_multipart_output::<S>),
        )
        .route(
            "/job/output/multipart/upload",
            post(upload_multipart_output::<S>),
        )
        .route(
            "/job/output/multipart/complete",
            post(complete_multipart_output::<S>),
        )
        .route(
            "/job/output/multipart/abort",
            post(abort_multipart_output::<S>),
        )
        .route("/job/input/presign", post(presign_input::<S>))
}

async fn prepare_job_artifact<S>(
    State(app): State<App<S>>,
    Json(request): Json<PrepareJobArtifactRequest>,
) -> Result<Json<PrepareOutputResponse>, AppError> {
    let transfer = app
        .prepare_job_artifact(
            request.job_id,
            request.agent_id,
            request.filename,
            request.size,
        )
        .await?;
    Ok(Json(PrepareOutputResponse {
        catalog_uuid: transfer.catalog.uuid,
        transfer,
    }))
}

async fn commit_job_artifact<S>(
    State(app): State<App<S>>,
    Json(request): Json<CommitJobArtifactRequest>,
) -> Result<Json<CommitJobArtifactResponse>, AppError> {
    let catalog = app
        .commit_job_artifact(
            request.job_id,
            request.agent_id,
            request.filename,
            request.catalog_uuid,
        )
        .await?;
    Ok(Json(CommitJobArtifactResponse {
        catalog_uuid: catalog.uuid,
        catalog,
    }))
}

async fn prepare_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<PrepareOutputRequest>,
) -> Result<Json<PrepareOutputResponse>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.prepare_output(
        request.job_id,
        request.agent_id,
        request.filename,
        request.size,
        request.format,
    )
    .await
    .map(|transfer| {
        Json(PrepareOutputResponse {
            catalog_uuid: transfer.catalog.uuid,
            transfer,
        })
    })
}

async fn commit_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<CommitOutputRequest>,
) -> Result<Json<CommitOutputResponse>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    let (file_uuid, catalog) = app
        .commit_output(
            request.job_id,
            request.agent_id,
            request.filename,
            request.catalog_uuid,
        )
        .await?;
    Ok(Json(CommitOutputResponse { file_uuid, catalog }))
}

async fn presign_input<S>(
    State(app): State<App<S>>,
    Json(request): Json<PresignInputRequest>,
) -> Result<Json<crate::api::run::Transfer>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.presign_input(request.job_id, request.agent_id, request.filename)
        .await
        .map(Json)
}

async fn create_multipart_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<CreateMultipartOutputRequest>,
) -> Result<Json<PrepareOutputResponse>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.create_multipart_output(
        request.job_id,
        request.agent_id,
        request.filename,
        request.size,
        request.format,
    )
    .await
    .map(|transfer| {
        Json(PrepareOutputResponse {
            catalog_uuid: transfer.catalog.uuid,
            transfer,
        })
    })
}

async fn upload_multipart_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<UploadMultipartOutputRequest>,
) -> Result<Json<PresignedUrl>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.presign_multipart_output(
        request.context.job_id,
        request.context.agent_id,
        request.context.filename,
        request.context.catalog_uuid,
        catalog::PresignOperation::UploadPart {
            upload_id: request.upload_id,
            part_number: request.part_number,
        },
    )
    .await
    .map(Json)
}

async fn complete_multipart_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<SessionMultipartOutputRequest>,
) -> Result<Json<PresignedUrl>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.presign_multipart_output(
        request.context.job_id,
        request.context.agent_id,
        request.context.filename,
        request.context.catalog_uuid,
        catalog::PresignOperation::CompleteMultipart {
            upload_id: request.upload_id,
        },
    )
    .await
    .map(Json)
}

async fn abort_multipart_output<S>(
    State(app): State<App<S>>,
    Json(request): Json<SessionMultipartOutputRequest>,
) -> Result<Json<PresignedUrl>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.presign_multipart_output(
        request.context.job_id,
        request.context.agent_id,
        request.context.filename,
        request.context.catalog_uuid,
        catalog::PresignOperation::AbortMultipart {
            upload_id: request.upload_id,
        },
    )
    .await
    .map(Json)
}

async fn list_jobs<S>(
    State(app): State<App<S>>,
    Query(page): Query<PageQuery>,
    Query(query): Query<ListJobsQuery>,
) -> Result<Json<Page<crate::app::JobView>>, AppError> {
    app.list_jobs(page, query.status, query.agent_id, query.run_id)
        .await
        .map(Json)
}

async fn cancel_job<S>(
    State(app): State<App<S>>,
    Json(request): Json<JobActionRequest>,
) -> Result<StatusCode, AppError> {
    app.cancel_job(request.job_id, request.agent_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn yield_job<S>(
    State(app): State<App<S>>,
    Json(request): Json<JobActionRequest>,
) -> Result<StatusCode, AppError> {
    app.yield_job(request.job_id, request.agent_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn succeed_job<S>(
    State(app): State<App<S>>,
    Json(request): Json<JobActionRequest>,
) -> Result<StatusCode, AppError> {
    app.succeed_job(request.job_id, request.agent_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn fail_job<S>(
    State(app): State<App<S>>,
    Json(request): Json<JobActionRequest>,
) -> Result<StatusCode, AppError> {
    app.fail_job(request.job_id, request.agent_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn terminate_job<S>(
    State(app): State<App<S>>,
    Json(request): Json<JobActionRequest>,
) -> Result<StatusCode, AppError> {
    app.terminate_job(request.job_id, request.agent_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn poll<S>(
    State(app): State<App<S>>,
    Json(request): Json<PollJobsRequest>,
) -> Result<Json<PollJobsResponse>, AppError> {
    if !(1..=1000).contains(&request.batch) {
        return Err(AppError::InvalidRequest("batch must be 1 to 1000".into()));
    }
    if request
        .wait_ms
        .is_some_and(|wait_ms| Duration::from_millis(wait_ms) > app.config.poll_timeout)
    {
        return Err(AppError::InvalidRequest(format!(
            "wait_ms must be 0 to {}",
            app.config.poll_timeout.as_millis()
        )));
    }
    let deadline = Instant::now() + poll_wait(request.wait_ms, app.config.poll_timeout);
    loop {
        let jobs = app
            .poll(
                request.agent_id,
                request.resources,
                &request.gpu_devices,
                &request.active_jobs,
                request.batch,
            )
            .await?;
        let response = PollJobsResponse { jobs };
        if !response.jobs.is_empty()
            || !request.active_jobs.is_empty()
            || Instant::now() >= deadline
        {
            return Ok(Json(response));
        }
        sleep_until(deadline.min(Instant::now() + app.config.poll_retry_interval)).await;
        if Instant::now() >= deadline {
            return Ok(Json(response));
        }
    }
}

/// Emits a task event for an existing task.
async fn emit_task_event<S>(
    State(state): State<App<S>>,
    Json(request): Json<EmitTaskEventRequest>,
) -> Result<impl IntoResponse, AppError> {
    let id = state
        .emit_task_event(request.task_id, request.event)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(EmitTaskEventResponse { id })))
}
