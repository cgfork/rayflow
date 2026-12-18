//! Run state, commands, and file downloads.

use axum::http::header;
use catalog::{CatalogSystem, FileSystem, ObjectStorage, PresignOperation, Transfer};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use rayflow_api::connect::v1;
use rayflow_core::{
    execution::db::{NodeRun, Run, Task},
    graph::{
        Graph, GraphStore,
        domain::{dag::DAG, node::Node},
    },
    pagination::Page,
    scheduler::db::Job,
};
use uuid::Uuid;

use super::{
    App, AppError, RunApp,
    connect::{actor, optional_uuid, page, reply, uuid},
    job::{artifact_name, output_catalog_filename},
    job_artifact::{JobArtifact, JobArtifactDownload},
};

/// Selects an artifact consumed or produced by a node.
#[derive(Debug, Clone, Copy)]
pub enum FileDirection {
    Input,
    Output,
}

/// A run with its pinned graph and effective node states.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct RunView {
    pub run: Run,
    pub graph: DAG,
    pub node_runs: Vec<(NodeRun, Node)>,
}

impl<S> App<S> {
    async fn read_run_at(&self, id: Uuid, revision: Option<u64>) -> Result<Run, AppError> {
        let mut run = Run::filter_by_uuid(id)
            .first()
            .exec(&mut self.db.clone())
            .await?
            .ok_or(AppError::RunIdNotFound(id))?;
        if let Some(revision) = revision {
            if revision > run.revision {
                return Err(AppError::InvalidRequest(
                    "revision exceeds the current run revision".into(),
                ));
            }
            run.revision = revision;
        }
        Ok(run)
    }
}

impl<S> RunApp<S>
where
    S: GraphStore<Uuid, G = DAG> + Clone,
    <S as GraphStore<Uuid>>::Err: Send + Sync + 'static,
{
    /// Returns the state of `node_id`: its node run combined with the graph node.
    pub async fn node_state(&self, node_id: Uuid) -> Result<(NodeRun, Node), AppError> {
        let run = self.run().await?;
        // Load the graph before the node run so no node run row is held across an
        // await (it keeps this future `Send`, so it can be used as a handler).
        let graph = self.graph(run.version).await?;
        let mut db = self.db.clone();
        // A node may have a node run per revision; its live state is the row
        // with the greatest revision at or before the run's current revision.
        let node_run = node_run_at(&mut db, run.uuid, node_id, run.revision)
            .await?
            .ok_or(AppError::NodeRunNotFound(node_id))?;

        let node_info = graph
            .node(node_id)
            .map(|node| node.data.clone())
            .ok_or(AppError::NodeNotFound(node_id))?;

        Ok((node_run, node_info))
    }

    /// Returns effective node states at or before the run's current revision.
    pub async fn graph_state(&self) -> Result<Vec<(NodeRun, Node)>, AppError> {
        let run = self.run().await?;
        // Load the graph before the node runs so no node run row is held across
        // an await (it keeps this future `Send`, so it can be used as a handler).
        let graph = self.graph(run.version).await?;
        self.graph_state_at(run, &graph).await
    }

    async fn graph_state_at(
        &self,
        run: Run,
        graph: &DAG,
    ) -> Result<Vec<(NodeRun, Node)>, AppError> {
        let mut db = self.db.clone();
        let rows = NodeRun::filter_by_run_id(run.uuid)
            .filter(NodeRun::fields().revision().le(run.revision))
            .filter(NodeRun::fields().ineffective().eq(0))
            .exec(&mut db)
            .await?;

        // A node may have a node run per revision; its live state is the row
        // with the greatest revision at or before the run's current revision.
        let mut live: std::collections::HashMap<Uuid, NodeRun> = std::collections::HashMap::new();
        for row in rows {
            let replace = live
                .get(&row.node_id)
                .is_none_or(|current| row.revision > current.revision);
            if replace {
                live.insert(row.node_id, row);
            }
        }

        let nodes = live
            .into_values()
            .filter_map(|node_run| {
                graph
                    .node(node_run.node_id)
                    .map(|node| (node_run, node.data.clone()))
            })
            .collect();

        Ok(nodes)
    }

    /// Loads this run, or fails with [`AppError::RunNotFound`].
    async fn run(&self) -> Result<Run, AppError> {
        let mut db = self.db.clone();
        Run::filter_by_data_id_and_graph_id(self.data_id, self.graph_id)
            .first()
            .exec(&mut db)
            .await?
            .ok_or(AppError::RunNotFound {
                data_id: self.data_id,
                graph_id: self.graph_id,
            })
    }

    /// Loads the graph at `version` from the graph store.
    async fn graph(&self, version: u64) -> Result<DAG, AppError> {
        self.graph_store
            .clone()
            .load(self.graph_id, Some(version))
            .await
            .map_err(|error| AppError::Graph(Box::new(error)))
    }
}

/// Latest effective state at a revision; shared by node inspection and file resolution.
pub(super) async fn node_run_at(
    db: &mut toasty::Db,
    run_id: Uuid,
    node_id: Uuid,
    revision: u64,
) -> Result<Option<NodeRun>, AppError> {
    Ok(NodeRun::filter_by_run_id(run_id)
        .filter(NodeRun::fields().node_id().eq(node_id))
        .filter(NodeRun::fields().revision().le(revision))
        .filter(NodeRun::fields().ineffective().eq(0))
        .order_by(NodeRun::fields().revision().desc())
        .first()
        .exec(db)
        .await?)
}

impl<S> v1::RunService for App<S>
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::Err: Send + Sync + 'static,
{
    async fn list_runs<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ListRunsRequest>,
    ) -> ServiceResult<impl Encodable<v1::ListRunsResponse> + Send + use<'a, S>> {
        let page = page(request.before, request.limit)?;
        let graph_id = optional_uuid(request.graph_id)?;
        let limit = page.limit();
        let mut select = Run::all();
        if let Some(before) = page.before() {
            select = select.filter(Run::fields().id().lt(before));
        }
        if let Some(graph_id) = graph_id {
            select = select.filter(Run::fields().graph_id().eq(graph_id));
        }
        let items = select
            .order_by(Run::fields().id().desc())
            .limit(limit + 1)
            .exec(&mut self.db.clone())
            .await
            .map_err(AppError::from)?;
        reply::<v1::ListRunsResponse>(&Page::new(items, limit, |row| row.id))
    }

    async fn inspect_run<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::InspectRunRequest>,
    ) -> ServiceResult<impl Encodable<v1::InspectRunResponse> + Send + use<'a, S>> {
        let run = self
            .read_run_at(uuid(request.run_id)?, request.revision)
            .await?;
        let graph = self.read_graph(run.graph_id, Some(run.version)).await?;
        let node_runs = self
            .run_with(run.data_id, run.graph_id)
            .graph_state_at(run.clone(), &graph)
            .await?;
        reply::<v1::InspectRunResponse>(&RunView {
            run,
            graph,
            node_runs,
        })
    }

    async fn presign_job_artifact<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::PresignJobArtifactRequest>,
    ) -> ServiceResult<impl Encodable<v1::PresignJobArtifactResponse> + Send + use<'a, S>> {
        let run_id = uuid(request.run_id)?;
        let node_run_id = uuid(request.node_run_id)?;
        let filename = artifact_name(Some(request.filename))?;
        let empty = || {
            Ok(Response::new(v1::PresignJobArtifactResponse::default())
                .with_header(header::CACHE_CONTROL, "no-store"))
        };
        let mut db = self.db.clone();
        let nodes = NodeRun::filter_by_uuid(node_run_id)
            .filter(NodeRun::fields().run_id().eq(run_id))
            .select(NodeRun::fields().id());
        let tasks =
            Task::filter(Task::fields().node_run_id().in_query(nodes)).select(Task::fields().id());
        let Some(job) = Job::filter(Job::fields().task_id().in_query(tasks))
            .order_by(Job::fields().id().desc())
            .first()
            .exec(&mut db)
            .await
            .map_err(AppError::from)?
        else {
            return empty();
        };
        let artifact = JobArtifact::filter_by_job_uuid_and_filename(job.uuid, filename.as_str())
            .first()
            .exec(&mut db)
            .await
            .map_err(AppError::from)?;
        let Some(catalog_uuid) = artifact.and_then(|artifact| artifact.catalog_uuid) else {
            return empty();
        };
        let Some(catalog) = db
            .get_catalog(catalog_uuid)
            .await
            .map_err(AppError::from)?
            .filter(|catalog| catalog.uploaded)
        else {
            return empty();
        };
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config
            .object_storage(self.db.clone())
            .map_err(AppError::from)?;
        let presigned = storage
            .presign_catalog(&catalog, PresignOperation::Download, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        reply::<v1::PresignJobArtifactResponse>(&Some(JobArtifactDownload { catalog, presigned }))
            .map(|response| response.with_header(header::CACHE_CONTROL, "no-store"))
    }

    async fn start_run<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, v1::StartRunRequest>,
    ) -> ServiceResult<impl Encodable<v1::StartRunResponse> + Send + use<'a, S>> {
        let request = request.to_owned_message();
        let data_id = uuid(&request.data_id)?;
        let graph_id = uuid(&request.graph_id)?;
        let nodes = request
            .nodes
            .iter()
            .map(|node| uuid(node))
            .collect::<Result<_, _>>()?;
        let mut run = self.run_with(data_id, graph_id);
        let entry = match request.annotations.into_option() {
            Some(annotations) => {
                run.start_with_annotations(
                    nodes,
                    annotations.values.into_iter().collect(),
                    actor(&context, ""),
                )
                .await?
            }
            None => run.start(nodes).await?,
        };
        Response::ok(v1::StartRunResponse {
            id: entry.id.to_string(),
            ..Default::default()
        })
    }

    async fn rerun_run<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::RerunRunRequest>,
    ) -> ServiceResult<impl Encodable<v1::RerunRunResponse> + Send + use<'a, S>> {
        let data_id = uuid(request.data_id)?;
        let graph_id = uuid(request.graph_id)?;
        let node = uuid(request.node)?;
        let entry = self.run_with(data_id, graph_id).rerun(node).await?;
        Response::ok(v1::RerunRunResponse {
            id: entry.id.to_string(),
            ..Default::default()
        })
    }

    async fn upgrade_run<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::UpgradeRunRequest>,
    ) -> ServiceResult<impl Encodable<v1::UpgradeRunResponse> + Send + use<'a, S>> {
        let data_id = uuid(request.data_id)?;
        let graph_id = uuid(request.graph_id)?;
        let node = uuid(request.node)?;
        let entry = self
            .run_with(data_id, graph_id)
            .upgrade(request.version, node)
            .await?;
        Response::ok(v1::UpgradeRunResponse {
            id: entry.id.to_string(),
            ..Default::default()
        })
    }

    async fn resume_run<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::ResumeRunRequest>,
    ) -> ServiceResult<impl Encodable<v1::ResumeRunResponse> + Send + use<'a, S>> {
        let data_id = uuid(request.data_id)?;
        let graph_id = uuid(request.graph_id)?;
        let node = uuid(request.node)?;
        let entry = self.run_with(data_id, graph_id).resume(node).await?;
        Response::ok(v1::ResumeRunResponse {
            id: entry.id.to_string(),
            ..Default::default()
        })
    }

    async fn get_graph_state<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::GetGraphStateRequest>,
    ) -> ServiceResult<impl Encodable<v1::GetGraphStateResponse> + Send + use<'a, S>> {
        let data_id = uuid(request.data_id)?;
        let graph_id = uuid(request.graph_id)?;
        let nodes = self.run_with(data_id, graph_id).graph_state().await?;
        reply::<v1::GetGraphStateResponse>(&nodes)
    }

    async fn download_run_file<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, v1::DownloadRunFileRequest>,
    ) -> ServiceResult<impl Encodable<v1::DownloadRunFileResponse> + Send + use<'a, S>> {
        let run_id = uuid(request.run_id)?;
        let node_id = uuid(request.node_id)?;
        let direction = match request.direction {
            "input" => FileDirection::Input,
            "output" => FileDirection::Output,
            _ => {
                return Err(ConnectError::invalid_argument(
                    "direction must be input or output",
                ));
            }
        };
        let filename = request.file_name;
        let run = self.read_run_at(run_id, request.revision).await?;
        let graph = self.read_graph(run.graph_id, Some(run.version)).await?;
        let node = graph.node(node_id).ok_or(AppError::NodeNotFound(node_id))?;
        let (producer, output) = match direction {
            FileDirection::Output => {
                let output = node
                    .data
                    .outputs
                    .iter()
                    .find(|output| output.name == filename)
                    .ok_or_else(|| {
                        AppError::InvalidRequest("file is not a declared output".into())
                    })?;
                (node_id, output)
            }
            FileDirection::Input => {
                let binding = node
                    .data
                    .inputs
                    .iter()
                    .find(|input| input.output.name == filename)
                    .ok_or_else(|| {
                        AppError::InvalidRequest("file is not a declared input".into())
                    })?;
                (binding.node_id, &binding.output)
            }
        };
        let filename = output_catalog_filename(output);
        let mut db = self.db.clone();
        let node_run = node_run_at(&mut db, run.uuid, producer, run.revision)
            .await?
            .ok_or(AppError::NodeNotFound(producer))?;
        if node_run.status != "Succeeded" {
            return Err(AppError::InvalidRequest("file producer has not succeeded".into()).into());
        }
        let file = db
            .get_file_by_node_run_filename(node_run.uuid, &filename)
            .await
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::ArtifactNotFound(filename.to_string()))?;
        let catalog = file
            .catalog
            .ok_or_else(|| AppError::ArtifactNotFound(filename.into_owned()))?;
        if !catalog.uploaded {
            return Err(AppError::ArtifactNotFound(catalog.uuid.to_string()).into());
        }
        let config = self
            .config
            .storage
            .as_ref()
            .ok_or(AppError::StorageUnavailable)?;
        let storage = config
            .object_storage(self.db.clone())
            .map_err(AppError::from)?;
        let presigned = storage
            .presign_catalog(&catalog, PresignOperation::Download, config.presign_ttl)
            .map_err(|error| AppError::Storage(Box::new(error)))?;
        reply::<v1::DownloadRunFileResponse>(&Transfer {
            catalog,
            presigned,
            multipart: config.multipart_enabled && storage.supports_multipart(),
        })
    }
}
