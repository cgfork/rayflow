//! Published graphs, editable drafts, and publication endpoints.

pub use rayflow_api::graph::{
    GraphDiffQuery, ListGraphsQuery, PublishGraphDraftRequest, ReadGraphQuery, SharedNodesQuery,
    WriteGraphDraftRequest,
};

use axum::extract::{Path, Query, State};
use axum::{
    Extension, Json, Router,
    routing::{get, post},
};
use axum::{http::StatusCode, response::IntoResponse};
use rayflow_api::graph::GraphComparison;
use rayflow_core::graph::GraphStore;
use rayflow_core::graph::domain::dag::DAG;
use uuid::Uuid;

use crate::app::{App, AppError, Page, PageQuery};

/// Builds graph read, draft, and publish routes.
pub(super) fn routes<S>() -> Router<App<S>>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::graphs(..): Send,
    S::Err: Send + Sync + 'static,
{
    Router::new()
        .route("/graphs", get(list_graphs::<S>))
        .route("/graph_drafts", get(list_drafts::<S>))
        .route(
            "/graphs/{graph_id}/draft",
            get(read_graph_draft::<S>)
                .put(write_graph_draft::<S>)
                .post(write_graph_draft::<S>),
        )
        .route("/graphs/{graph_id}/publish", post(publish_graph_draft::<S>))
        .route("/graphs/{graph_id}", get(read_graph::<S>))
        .route("/graphs/{graph_id}/shared-nodes", get(shared_nodes::<S>))
        .route("/graphs/{graph_id}/diff", get(compare_graphs::<S>))
}

async fn shared_nodes<S>(
    Path(graph_id): Path<Uuid>,
    Query(query): Query<SharedNodesQuery>,
    State(app): State<App<S>>,
) -> Result<Json<Vec<Uuid>>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.shared_graph_nodes(graph_id, query.from_version, query.version)
        .await
        .map(Json)
}

async fn compare_graphs<S>(
    Path(graph_id): Path<Uuid>,
    Query(query): Query<GraphDiffQuery>,
    State(app): State<App<S>>,
) -> Result<Json<GraphComparison>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.compare_graphs(
        query.from_graph_id.unwrap_or(graph_id),
        query.from_version,
        graph_id,
        query.version,
    )
    .await
    .map(Json)
}

async fn list_graphs<S>(
    State(app): State<App<S>>,
    Query(page): Query<PageQuery>,
    Query(query): Query<ListGraphsQuery>,
) -> Result<Json<Page<DAG>>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::graphs(..): Send,
    S::Err: Send + Sync + 'static,
{
    app.list_graphs(page, query.graph_id).await.map(Json)
}

async fn read_graph<S>(
    Path(graph_id): Path<Uuid>,
    Query(query): Query<ReadGraphQuery>,
    State(state): State<App<S>>,
) -> Result<Json<DAG>, AppError>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    state.read_graph(graph_id, query.version).await.map(Json)
}

async fn list_drafts<S>(
    State(app): State<App<S>>,
    Query(page): Query<PageQuery>,
) -> Result<Json<Page<DAG>>, AppError> {
    app.list_drafts(page).await.map(Json)
}

async fn read_graph_draft<S>(
    Path(graph_id): Path<Uuid>,
    State(state): State<App<S>>,
) -> Result<Json<DAG>, AppError> {
    state.read_graph_draft(graph_id).await.map(Json)
}

async fn write_graph_draft<S>(
    Path(graph_id): Path<Uuid>,
    State(state): State<App<S>>,
    user: Option<Extension<crate::auth::User>>,
    Json(request): Json<WriteGraphDraftRequest>,
) -> Result<impl IntoResponse, AppError> {
    let graph = state
        .write_graph_draft(
            graph_id,
            request.graph,
            user.as_ref()
                .map(|user| user.id.as_str())
                .unwrap_or(&request.actor),
        )
        .await?;
    Ok((StatusCode::OK, Json(graph)))
}

async fn publish_graph_draft<S>(
    Path(graph_id): Path<Uuid>,
    State(state): State<App<S>>,
    user: Option<Extension<crate::auth::User>>,
    Json(request): Json<PublishGraphDraftRequest>,
) -> Result<impl IntoResponse, AppError> {
    let graph = state
        .publish_graph_draft(
            graph_id,
            user.as_ref()
                .map(|user| user.id.as_str())
                .unwrap_or(&request.actor),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(graph)))
}
