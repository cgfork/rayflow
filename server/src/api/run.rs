//! Run commands and state endpoints.

pub use rayflow_api::run::{
    CommandResponse, FileDirection, GetGraphStateRequest, GetGraphStateResponse, InspectRunQuery,
    JobArtifactDownload, ListRunsQuery, RerunRunRequest, RerunRunResponse, ResumeRunRequest,
    ResumeRunResponse, RunFileDownloadRequest, StartRunRequest, StartRunResponse, Transfer,
    UpgradeRunRequest, UpgradeRunResponse,
};

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use rayflow_api::job::JobArtifactName;
use rayflow_core::graph::GraphStore;
use rayflow_core::graph::domain::dag::DAG;
use uuid::Uuid;

use crate::app::{App, AppError, Page, PageQuery, RunView};
use crate::auth::User;

/// Builds the run routes.
pub(super) fn routes<S>() -> Router<App<S>>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    <S as GraphStore<Uuid>>::Err: Send + Sync + 'static,
{
    Router::new()
        .route("/runs", get(list_runs::<S>))
        .route("/runs/{run_id}", get(inspect_run::<S>))
        .route(
            "/runs/{run_id}/node-runs/{node_run_id}/artifacts/{filename}",
            get(presign_job_artifact::<S>),
        )
        .route("/runs/start", post(start_run::<S>))
        .route("/runs/rerun", post(rerun_run::<S>))
        .route("/runs/upgrade", post(upgrade_run::<S>))
        .route("/runs/resume", post(resume_run::<S>))
        .route("/runs/graph_state", get(get_graph_state::<S>))
        .route("/runs/{run_id}/files/download", post(download_file::<S>))
}

async fn list_runs<S>(
    State(app): State<App<S>>,
    Query(page): Query<PageQuery>,
    Query(query): Query<ListRunsQuery>,
) -> Result<Json<Page<rayflow_core::execution::db::Run>>, AppError> {
    app.list_runs(page, query.graph_id).await.map(Json)
}

async fn inspect_run<S>(
    State(app): State<App<S>>,
    Path(id): Path<Uuid>,
    Query(query): Query<InspectRunQuery>,
) -> Result<Json<RunView>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.inspect_run_at(id, query.revision).await.map(Json)
}

async fn presign_job_artifact<S>(
    State(app): State<App<S>>,
    Path((run_id, node_run_id, filename)): Path<(Uuid, Uuid, JobArtifactName)>,
) -> Result<impl IntoResponse, AppError> {
    let download = app
        .presign_run_job_artifact(run_id, node_run_id, filename)
        .await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(download)))
}

/// Emits `Command::Start`, beginning a run.
async fn start_run<S: Clone>(
    State(state): State<App<S>>,
    user: Option<Extension<User>>,
    Json(request): Json<StartRunRequest>,
) -> Result<impl IntoResponse, AppError> {
    let mut run = state.run_with(request.data_id, request.graph_id);
    let entry = match request.annotations {
        Some(annotations) => {
            let actor = user
                .as_ref()
                .map(|user| user.id.as_str())
                .unwrap_or_default();
            run.start_with_annotations(request.nodes, annotations, actor)
                .await?
        }
        None => run.start(request.nodes).await?,
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(StartRunResponse { id: entry.id }),
    ))
}

/// Emits `Command::Rerun`, resetting one node to `Ready`.
async fn rerun_run<S: Clone>(
    State(state): State<App<S>>,
    Json(request): Json<RerunRunRequest>,
) -> Result<impl IntoResponse, AppError> {
    let mut run = state.run_with(request.data_id, request.graph_id);
    let entry = run.rerun(request.node).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(RerunRunResponse { id: entry.id }),
    ))
}

async fn upgrade_run<S: Clone>(
    State(state): State<App<S>>,
    Json(request): Json<UpgradeRunRequest>,
) -> Result<impl IntoResponse, AppError> {
    let entry = state
        .run_with(request.data_id, request.graph_id)
        .upgrade(request.version, request.node)
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(UpgradeRunResponse { id: entry.id }),
    ))
}

async fn resume_run<S: Clone>(
    State(state): State<App<S>>,
    Json(request): Json<ResumeRunRequest>,
) -> Result<impl IntoResponse, AppError> {
    let mut run = state.run_with(request.data_id, request.graph_id);
    let entry = run.resume(request.node).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(ResumeRunResponse { id: entry.id }),
    ))
}

/// Reads the current state of a run's graph.
async fn get_graph_state<S>(
    State(state): State<App<S>>,
    Query(request): Query<GetGraphStateRequest>,
) -> Result<Json<GetGraphStateResponse>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    <S as GraphStore<Uuid>>::Err: Send + Sync + 'static,
{
    let response = state
        .run_with(request.data_id, request.graph_id)
        .graph_state()
        .await?;
    Ok(Json(response))
}

async fn download_file<S>(
    State(app): State<App<S>>,
    Path(run_id): Path<Uuid>,
    Json(request): Json<RunFileDownloadRequest>,
) -> Result<Json<Transfer>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.download_run_file(run_id, request).await.map(Json)
}
