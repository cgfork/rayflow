//! Published graphs, editable drafts, and graph comparison.

use std::collections::HashMap;

use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use rayflow_api::connect::{to_domain, v1};
use rayflow_core::graph::domain::{
    self,
    dag::{DAG, DagDiff},
};
use rayflow_core::graph::{Diff, DraftGraphStore, ForkPoint, GraphStore};
use uuid::Uuid;

use super::connect::{actor, optional_uuid, page, reply, uuid};
use super::{App, AppError};

#[derive(Debug, serde::Serialize)]
struct GraphComparison {
    changes: Vec<DagDiff>,
    before_node_names: HashMap<Uuid, String>,
    after_node_names: HashMap<Uuid, String>,
}

impl<S> App<S> {
    /// Loads a published graph through the configured graph store.
    pub async fn read_graph(&self, graph_id: Uuid, version: Option<u64>) -> Result<DAG, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::Err: Send + Sync + 'static,
    {
        self.graph_store
            .clone()
            .load(graph_id, version)
            .await
            .map_err(|error| AppError::Graph(Box::new(error)))
    }
}

impl<S> v1::GraphService for App<S>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::graphs(..): Send,
    S::Err: Send + Sync + 'static,
{
    async fn list_graphs<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ListGraphsRequest>,
    ) -> ServiceResult<impl Encodable<v1::ListGraphsResponse> + Send + use<'a, S>> {
        let page = page(request.before, request.limit)?;
        let graph_id = optional_uuid(request.graph_id)?;
        let graphs = self
            .graph_store
            .clone()
            .graphs(page, graph_id)
            .await
            .map_err(|error| AppError::Graph(Box::new(error)))?;
        reply::<v1::ListGraphsResponse>(&graphs)
    }

    async fn list_drafts<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ListDraftsRequest>,
    ) -> ServiceResult<impl Encodable<v1::ListDraftsResponse> + Send + use<'a, S>> {
        let page = page(request.before, request.limit)?;
        let drafts = self.db.clone().list(page).await.map_err(AppError::from)?;
        reply::<v1::ListDraftsResponse>(&drafts)
    }

    async fn read_graph_draft<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ReadGraphDraftRequest>,
    ) -> ServiceResult<impl Encodable<v1::ReadGraphDraftResponse> + Send + use<'a, S>> {
        let graph_id = uuid(request.graph_id)?;
        let graph = self
            .db
            .clone()
            .read(graph_id)
            .await
            .map_err(|error| match error {
                rayflow_core::errors::Error::Graph {
                    kind: rayflow_core::errors::GraphError::NotFound,
                    ..
                } => AppError::GraphDraftNotFound(graph_id),
                other => other.into(),
            })?;
        reply::<v1::ReadGraphDraftResponse>(&graph)
    }

    async fn write_graph_draft<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, v1::WriteGraphDraftRequest>,
    ) -> ServiceResult<impl Encodable<v1::WriteGraphDraftResponse> + Send + use<'a, S>> {
        let request = request.to_owned_message();
        let graph_id = uuid(&request.graph_id)?;
        let graph = request
            .graph
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing graph"))?;
        let graph: DAG =
            to_domain(graph).map_err(|error| ConnectError::invalid_argument(error.to_string()))?;
        let actor = actor(&context, request.actor.as_deref().unwrap_or_default());
        if graph.id != graph_id {
            return Err(AppError::GraphIdMismatch {
                expected: graph_id,
                actual: graph.id,
            }
            .into());
        }
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        tx.write(&graph, actor).await.map_err(AppError::from)?;
        let graph = tx.read(graph_id).await.map_err(AppError::from)?;
        tx.commit().await.map_err(AppError::from)?;
        reply::<v1::WriteGraphDraftResponse>(&graph)
    }

    async fn publish_graph_draft<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, v1::PublishGraphDraftRequest>,
    ) -> ServiceResult<impl Encodable<v1::PublishGraphDraftResponse> + Send + use<'a, S>> {
        let graph_id = uuid(request.graph_id)?;
        let actor = actor(&context, request.actor.unwrap_or_default());
        let mut db = self.db.clone();
        let mut tx = db.transaction().await.map_err(AppError::from)?;
        let draft = tx.read(graph_id).await.map_err(AppError::from)?;
        domain::validate(&draft).map_err(AppError::InvalidGraph)?;
        super::asset::validate_graph_assets(&mut tx, &draft).await?;
        tx.publish(graph_id, actor).await.map_err(AppError::from)?;
        let graph = tx.load(graph_id, None).await.map_err(AppError::from)?;
        tx.commit().await.map_err(AppError::from)?;
        reply::<v1::PublishGraphDraftResponse>(&graph)
    }

    async fn read_graph<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ReadGraphRequest>,
    ) -> ServiceResult<impl Encodable<v1::ReadGraphResponse> + Send + use<'a, S>> {
        let graph_id = uuid(request.graph_id)?;
        reply::<v1::ReadGraphResponse>(&self.read_graph(graph_id, request.version).await?)
    }

    async fn shared_graph_nodes<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::SharedGraphNodesRequest>,
    ) -> ServiceResult<impl Encodable<v1::SharedGraphNodesResponse> + Send + use<'a, S>> {
        let graph_id = uuid(request.graph_id)?;
        if request.version <= request.from_version {
            return Err(AppError::InvalidRequest(
                "the target version must be newer than the current version".into(),
            )
            .into());
        }
        let previous = self
            .read_graph(graph_id, Some(request.from_version))
            .await?;
        let target = self.read_graph(graph_id, Some(request.version)).await?;
        Response::ok(v1::SharedGraphNodesResponse {
            node_ids: target
                .shared_nodes(&previous)
                .map(|node| node.id.to_string())
                .collect(),
            ..Default::default()
        })
    }

    async fn compare_graphs<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::CompareGraphsRequest>,
    ) -> ServiceResult<impl Encodable<v1::CompareGraphsResponse> + Send + use<'a, S>> {
        let graph_id = uuid(request.graph_id)?;
        let from_graph_id = optional_uuid(request.from_graph_id)?.unwrap_or(graph_id);
        let before = self
            .read_graph(from_graph_id, Some(request.from_version))
            .await?;
        let after = self.read_graph(graph_id, Some(request.version)).await?;
        reply::<v1::CompareGraphsResponse>(&GraphComparison {
            changes: before.diff(&after).unwrap_or_default(),
            before_node_names: before
                .nodes
                .into_iter()
                .map(|node| (node.id, node.name))
                .collect(),
            after_node_names: after
                .nodes
                .into_iter()
                .map(|node| (node.id, node.name))
                .collect(),
        })
    }
}
