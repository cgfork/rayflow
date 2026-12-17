//! Published graph read operations.

use rayflow_api::graph::GraphComparison;
use rayflow_core::graph::domain::dag::DAG;
use rayflow_core::graph::{Diff, DraftGraphStore, ForkPoint, GraphStore};
use uuid::Uuid;

use super::{App, AppError, Page, PageQuery};

impl<S> App<S> {
    pub async fn shared_graph_nodes(
        &self,
        graph_id: Uuid,
        from_version: u64,
        version: u64,
    ) -> Result<Vec<Uuid>, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::Err: Send + Sync + 'static,
    {
        if version <= from_version {
            return Err(AppError::InvalidRequest(
                "the target version must be newer than the current version".into(),
            ));
        }
        let previous = self.read_graph(graph_id, Some(from_version)).await?;
        let target = self.read_graph(graph_id, Some(version)).await?;
        Ok(target.shared_nodes(&previous).map(|node| node.id).collect())
    }

    /// Compares two exact published versions from the baseline to the target.
    pub(crate) async fn compare_graphs(
        &self,
        from_graph_id: Uuid,
        from_version: u64,
        graph_id: Uuid,
        version: u64,
    ) -> Result<GraphComparison, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::Err: Send + Sync + 'static,
    {
        let before = self.read_graph(from_graph_id, Some(from_version)).await?;
        let after = self.read_graph(graph_id, Some(version)).await?;
        Ok(GraphComparison {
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

    pub async fn list_graphs(
        &self,
        page: PageQuery,
        graph_id: Option<Uuid>,
    ) -> Result<Page<DAG>, AppError>
    where
        S: GraphStore<Uuid, G = DAG> + Clone,
        S::Err: Send + Sync + 'static,
    {
        let page = page.request()?;
        self.graph_store
            .clone()
            .graphs(page, graph_id)
            .await
            .map_err(|error| AppError::Graph(Box::new(error)))
    }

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

    pub async fn list_drafts(&self, page: PageQuery) -> Result<Page<DAG>, AppError> {
        let page = page.request()?;
        Ok(self.db.clone().list(page).await?)
    }

    pub async fn read_graph_draft(&self, graph_id: Uuid) -> Result<DAG, AppError> {
        self.db
            .clone()
            .read(graph_id)
            .await
            .map_err(|error| match error {
                rayflow_core::errors::Error::Graph {
                    kind: rayflow_core::errors::GraphError::NotFound,
                    ..
                } => AppError::GraphDraftNotFound(graph_id),
                other => other.into(),
            })
    }

    pub async fn write_graph_draft(
        &self,
        graph_id: Uuid,
        graph: DAG,
        actor: &str,
    ) -> Result<DAG, AppError> {
        if graph.id != graph_id {
            return Err(AppError::GraphIdMismatch {
                expected: graph_id,
                actual: graph.id,
            });
        }
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        tx.write(&graph, actor).await?;
        let graph = tx.read(graph_id).await?;
        tx.commit().await?;
        Ok(graph)
    }

    pub async fn publish_graph_draft(&self, graph_id: Uuid, actor: &str) -> Result<DAG, AppError> {
        let mut db = self.db.clone();
        let mut tx = db.transaction().await?;
        let draft = tx.read(graph_id).await?;
        workflow::graph::validate(&draft).map_err(AppError::InvalidGraph)?;
        super::asset::validate_graph_assets(&mut tx, &draft).await?;
        tx.publish(graph_id, actor).await?;
        let graph = tx.load(graph_id, None).await?;
        tx.commit().await?;
        Ok(graph)
    }
}
