use std::collections::{BTreeSet, HashMap};

use jiff::Timestamp;
use toasty::{Executor, Json};
use uuid::Uuid;

use crate::{
    Poller,
    errors::{
        Error,
        ExecutionError::{self, NotFound},
        GraphError,
    },
    execution::Status,
    graph::{ForkPoint, Graph, GraphStore},
    poll, update_if,
};

/// A run of a graph version for a `(data_id, graph_id)`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "run"]
#[unique(data_id, graph_id)]
pub struct Run {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    pub version: u64,
    pub revision: u64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// An annotation snapshot created before a run starts and referenced by its jobs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "run_config"]
pub struct RunConfig {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    /// The owning run, assigned when Start applies the config.
    #[unique]
    pub run_id: Option<Uuid>,
    #[column(type = json)]
    pub annotation: Json<HashMap<String, String>>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[column(type = varchar(64))]
    pub created_by: String,
    #[column(type = varchar(64))]
    pub updated_by: String,
    #[belongs_to(key = run_id, references = uuid)]
    #[serde(skip)]
    pub run: toasty::Deferred<Option<Run>>,
}

/// A node's status within a run, one row per revision.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "node_run"]
#[unique(run_id, node_id, revision)]
#[index(data_id, graph_id)]
pub struct NodeRun {
    #[key]
    #[auto]
    pub id: u64,
    #[unique]
    pub uuid: Uuid,
    pub run_id: Uuid,
    pub data_id: Uuid,
    pub graph_id: Uuid,
    /// Graph version recorded when this node run was created.
    pub version: u64,
    pub node_id: Uuid,
    pub revision: u64,
    #[column(type = varchar(16))]
    pub status: String,
    #[default(0)]
    #[serde(default)]
    pub ineffective: u32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    #[belongs_to(key = run_id, references = uuid)]
    #[serde(skip)]
    pub run: toasty::Deferred<Run>,
}

/// A task recorded in the append-only log.
///
/// Tasks are consumed in offset order and remain readable after acknowledgement.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "task"]
pub struct Task {
    /// Monotonic offset assigned when the entry is appended.
    #[key]
    #[auto]
    #[column("id")]
    pub task_offset: u64,
    /// Unique entry identifier.
    #[unique]
    #[column("uuid")]
    pub id: Uuid,
    /// Data identifier the task applies to.
    pub data_id: Uuid,
    /// Graph identifier that owns the entry.
    pub graph_id: Uuid,
    /// Node that owns this task.
    pub node_id: Uuid,
    /// Owning node-run identifier; no runtime model dependency is required.
    #[index]
    pub node_run_id: u64,
    /// Time at which the entry was created.
    #[default(Timestamp::now())]
    pub created_at: Timestamp,
    #[belongs_to(key = node_run_id, references = id)]
    #[serde(default, skip_serializing_if = "toasty::Deferred::is_unloaded")]
    pub node_run: toasty::Deferred<NodeRun>,
}

/// Drives the node state machine for a run identified by `(data_id, graph_id)`.
///
/// Node operations target the run's current revision and return the owning
/// [`Run`] on success. The Toasty implementation uses the supplied executor.
/// Use a caller-owned transaction to commit run changes, node updates, and task
/// appends together when invoking [`start`](Self::start), [`resume`](Self::resume),
/// [`succeed`](Self::succeed), [`rerun`](Self::rerun), or [`upgrade`](Self::upgrade).
#[allow(async_fn_in_trait)]
pub trait RunExecutor {
    /// Updates a node's status and timestamp in the current run revision.
    ///
    /// The stored status must be in `from`. An empty `from` allows no transitions.
    /// Missing runs return [`ExecutionError::NotFound`] and missing node runs
    /// return [`ExecutionError::NodeNotFound`].
    /// A disallowed status returns [`ExecutionError::Unexpected`]. If the
    /// guarded update finds that the row is gone or its status or revision has
    /// changed, it returns [`ExecutionError::ConcurrentUpdate`].
    async fn transition(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        from: &[Status],
        to: Status,
    ) -> Result<Run, Error>;

    /// Moves a `Ready` node to `Running` when its existing task is picked up.
    async fn run(&mut self, data_id: Uuid, graph_id: Uuid, node_id: Uuid) -> Result<Run, Error> {
        self.transition(
            data_id,
            graph_id,
            node_id,
            &[Status::Ready],
            Status::Running,
        )
        .await
    }

    /// Pauses a `Ready` or `Running` node by moving it to `Pending`.
    /// Use [`resume`](Self::resume) to make the same node run eligible again.
    async fn pend(&mut self, data_id: Uuid, graph_id: Uuid, node_id: Uuid) -> Result<Run, Error> {
        self.transition(
            data_id,
            graph_id,
            node_id,
            &[Status::Ready, Status::Running],
            Status::Pending,
        )
        .await
    }

    /// Moves a `Pending` node to `Ready` and appends a task for the same node run.
    /// The new task keeps the node run's identity and revision.
    async fn resume(&mut self, data_id: Uuid, graph_id: Uuid, node_id: Uuid) -> Result<Run, Error>;

    /// Marks a `Pending` or `Running` node `Succeeded` and checks its direct successors.
    ///
    /// Loads the graph version pinned by the run from `store`. Each successor
    /// becomes eligible when every predecessor's latest effective node run at
    /// or before the current revision has succeeded. For each eligible successor
    /// without an effective `Ready` row in the current revision, this operation
    /// creates or updates its row to `Ready` and appends a task for it.
    async fn succeed<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>;

    /// Records an execution failure by moving a `Pending` or `Running` node to `Failed`.
    async fn fail(&mut self, data_id: Uuid, graph_id: Uuid, node_id: Uuid) -> Result<Run, Error> {
        self.transition(
            data_id,
            graph_id,
            node_id,
            &[Status::Pending, Status::Running],
            Status::Failed,
        )
        .await
    }

    /// Records a stop by moving a `Pending` or `Running` node to `Terminated`.
    async fn terminate(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
    ) -> Result<Run, Error> {
        self.transition(
            data_id,
            graph_id,
            node_id,
            &[Status::Pending, Status::Running],
            Status::Terminated,
        )
        .await
    }

    /// Starts a new run of the latest published graph version at revision zero.
    ///
    /// Loads the graph from `store`. An empty `node_ids` slice selects every root.
    /// A nonempty slice selects the listed IDs that exist in the graph. Creates
    /// a `Ready` node run and appends a task for each selected node. If
    /// `run_config_id` identifies an unattached config, it is bound before any
    /// tasks are appended.
    ///
    /// Returns [`Error::AlreadyStarted`] if `(data_id, graph_id)` already has a
    /// run, even if a newer version of the graph has been published.
    async fn start<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_ids: &[Uuid],
        run_config_id: Option<Uuid>,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>;

    /// Reruns `node_id` in a new revision and returns the updated run.
    ///
    /// The run must exist and the node's latest node run at or before the current
    /// revision must be `Ready`, `Succeeded`, `Failed`, or `Terminated`.
    /// A `Running` or `Pending` node yields [`ExecutionError::Unexpected`].
    ///
    /// Marks prior executions of the node and its descendants ineffective,
    /// preserving their history. Creates a fresh `Ready` node run and appends
    /// its task.
    async fn rerun<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>;

    /// Switches the run to a published version and reruns `node_id` there.
    ///
    /// Loads the current and requested versions from `store`. The node must be
    /// among the graph's [`shared_nodes`](ForkPoint::shared_nodes), or this
    /// returns [`ExecutionError::Upgrade`]. The rerun advances the revision and
    /// returns the updated run.
    async fn upgrade<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        version: u64,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: ForkPoint<GraphId = Uuid, NodeId = Uuid>;
}

impl<E> RunExecutor for E
where
    E: Executor,
{
    async fn transition(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        from: &[Status],
        to: Status,
    ) -> Result<Run, Error> {
        let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
            .one()
            .exec(self)
            .await
            .map_err(|error| {
                if error.is_record_not_found() {
                    Error::Execution {
                        graph_id,
                        data_id,
                        kind: ExecutionError::NotFound,
                    }
                } else {
                    error.into()
                }
            })?;
        let node_run =
            NodeRun::filter_by_run_id_and_node_id_and_revision(run.uuid, node_id, run.revision)
                .one()
                .exec(self)
                .await
                .map_err(|error| {
                    if error.is_record_not_found() {
                        Error::Execution {
                            graph_id,
                            data_id,
                            kind: ExecutionError::NodeNotFound(node_id),
                        }
                    } else {
                        error.into()
                    }
                })?;

        let current_status = node_run.status.parse::<Status>();
        if !current_status.is_ok_and(|status| from.contains(&status)) {
            return Err(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::Unexpected {
                    node_id,
                    expected: from
                        .iter()
                        .map(Status::to_string)
                        .collect::<Vec<_>>()
                        .join(" or "),
                    status: node_run.status,
                },
            });
        }

        let fields = NodeRun::fields();
        let updated = update_if(
            self,
            NodeRun::filter_by_id(node_run.id)
                .update()
                .status(to.to_string())
                .updated_at(Timestamp::now()),
            fields
                .status()
                .eq(node_run.status)
                .and(fields.revision().eq(node_run.revision)),
        )
        .await?;
        if updated == 0 {
            return Err(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::ConcurrentUpdate(node_id),
            });
        }

        Ok(run)
    }

    async fn resume(&mut self, data_id: Uuid, graph_id: Uuid, node_id: Uuid) -> Result<Run, Error> {
        let run = self
            .transition(
                data_id,
                graph_id,
                node_id,
                &[Status::Pending],
                Status::Ready,
            )
            .await?;
        let node_run =
            NodeRun::filter_by_run_id_and_node_id_and_revision(run.uuid, node_id, run.revision)
                .get(self)
                .await?;
        Task::create()
            .id(Uuid::new_v4())
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .node_run_id(node_run.id)
            .created_at(Timestamp::now())
            .exec(self)
            .await?;
        Ok(run)
    }

    async fn succeed<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>,
    {
        let run = self
            .transition(
                data_id,
                graph_id,
                node_id,
                &[Status::Pending, Status::Running],
                Status::Succeeded,
            )
            .await?;
        let graph = store.load(graph_id, Some(run.version)).await?;
        let succeeded = Status::Succeeded.to_string();
        for successor in graph.successors(node_id).map(|node| node.id) {
            let mut ready = true;
            for predecessor in graph.incoming_edges(successor) {
                let status = NodeRun::filter_by_run_id_and_node_id(run.uuid, predecessor)
                    .filter(NodeRun::fields().revision().le(run.revision))
                    .filter(NodeRun::fields().ineffective().eq(0))
                    .order_by(NodeRun::fields().revision().desc())
                    .first()
                    .exec(self)
                    .await?
                    .map(|row| row.status);
                if status.as_deref() != Some(succeeded.as_str()) {
                    ready = false;
                    break;
                }
            }

            if !ready {
                continue;
            }

            let now = Timestamp::now();
            let successor_run_id = match NodeRun::filter_by_run_id_and_node_id_and_revision(
                run.uuid,
                successor,
                run.revision,
            )
            .first()
            .exec(self)
            .await?
            {
                Some(row) if row.ineffective == 0 && row.status == Status::Ready.to_string() => {
                    continue;
                }
                Some(row) => {
                    NodeRun::filter_by_id(row.id)
                        .update()
                        .status(Status::Ready.to_string())
                        .ineffective(0)
                        .updated_at(now)
                        .exec(self)
                        .await?;
                    row.id
                }
                None => {
                    NodeRun::create()
                        .uuid(Uuid::new_v4())
                        .run_id(run.uuid)
                        .data_id(data_id)
                        .graph_id(graph_id)
                        .version(run.version)
                        .node_id(successor)
                        .revision(run.revision)
                        .status(Status::Ready.to_string())
                        .created_at(now)
                        .updated_at(now)
                        .exec(self)
                        .await?
                        .id
                }
            };

            Task::create()
                .id(Uuid::new_v4())
                .data_id(data_id)
                .graph_id(graph_id)
                .node_id(successor)
                .node_run_id(successor_run_id)
                .exec(self)
                .await?;
        }

        Ok(run)
    }

    async fn start<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_ids: &[Uuid],
        run_config_id: Option<Uuid>,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>,
    {
        let graph = store.load(graph_id, None).await?;
        let version = graph.version();

        let targets: Vec<_> = if node_ids.is_empty() {
            graph.root_nodes().map(|node| node.id).collect()
        } else {
            node_ids
                .iter()
                .filter_map(|id| graph.node(*id).map(|node| node.id))
                .collect()
        };

        let started = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
            .first()
            .exec(self)
            .await?;
        if started.is_some() {
            return Err(Error::AlreadyStarted);
        }

        let now = Timestamp::now();
        let run = Run::create()
            .uuid(Uuid::new_v4())
            .data_id(data_id)
            .graph_id(graph_id)
            .version(version)
            .revision(0)
            .created_at(now)
            .updated_at(now)
            .exec(self)
            .await?;
        if let Some(config_id) = run_config_id {
            // Only an unattached config can be claimed, even if two starts race.
            RunConfig::filter_by_uuid(config_id)
                .filter(RunConfig::fields().run_id().is_none())
                .update()
                .run_id(run.uuid)
                .updated_at(now)
                .exec(self)
                .await?;
        }

        for node_id in &targets {
            let node_run = NodeRun::create()
                .uuid(Uuid::new_v4())
                .run_id(run.uuid)
                .data_id(data_id)
                .graph_id(graph_id)
                .version(version)
                .node_id(node_id)
                .revision(0)
                .status(Status::Ready.to_string())
                .created_at(now)
                .updated_at(now)
                .exec(self)
                .await?;
            Task::create()
                .id(Uuid::new_v4())
                .data_id(data_id)
                .graph_id(graph_id)
                .node_id(node_id)
                .node_run_id(node_run.id)
                .exec(self)
                .await?;
        }
        Ok(run)
    }

    async fn rerun<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: Graph<GraphId = Uuid, NodeId = Uuid>,
    {
        let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
            .order_by(Run::fields().version().desc())
            .first()
            .exec(self)
            .await?
            .ok_or(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::NotFound,
            })?;
        let revision = run.revision;

        // The node run must exist and be in a status that can be rerun; a node
        // that is still running or pending cannot be restarted.
        let node_run = NodeRun::filter_by_run_id_and_node_id(run.uuid, node_id)
            .filter(NodeRun::fields().revision().le(revision))
            .order_by(NodeRun::fields().revision().desc())
            .first()
            .exec(self)
            .await?
            .ok_or(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::NodeNotFound(node_id),
            })?;

        let allowed: Vec<String> = [
            Status::Ready,
            Status::Succeeded,
            Status::Failed,
            Status::Terminated,
        ]
        .iter()
        .map(Status::to_string)
        .collect();
        if !allowed.contains(&node_run.status) {
            return Err(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::Unexpected {
                    node_id,
                    expected: allowed.join(" or "),
                    status: node_run.status,
                },
            });
        }

        let graph = store.load(graph_id, Some(run.version)).await?;
        if graph.node(node_id).is_none() {
            return Err(Error::Graph {
                graph_id,
                version: Some(graph.version()),
                kind: GraphError::NodeNotFound(node_id),
            });
        }
        let mut descendants = BTreeSet::new();
        let mut pending = vec![node_id];
        while let Some(current) = pending.pop() {
            for successor in graph.outgoing_edges(current) {
                if successor != node_id && descendants.insert(successor) {
                    pending.push(successor);
                }
            }
        }

        // Advance the run revision; a fresh node run is written `Ready` at the new
        // revision. The run is versioned by its revision, so the update only
        // applies when no concurrent transaction has advanced it first.
        let revision = revision + 1;
        let now = Timestamp::now();
        Run::filter_by_id(run.id)
            .filter(Run::fields().revision().eq(revision - 1))
            .update()
            .revision(revision)
            .updated_at(now)
            .exec(self)
            .await?;

        NodeRun::filter_by_run_id(run.uuid)
            .filter(
                NodeRun::fields()
                    .node_id()
                    .in_list(descendants.into_iter().collect::<Vec<_>>())
                    .or(NodeRun::fields()
                        .node_id()
                        .eq(node_id)
                        .and(NodeRun::fields().revision().lt(revision))),
            )
            .filter(NodeRun::fields().ineffective().eq(0))
            .update()
            .ineffective(1)
            .updated_at(now)
            .exec(self)
            .await?;

        let run = Run { revision, ..run };
        let now = Timestamp::now();
        let node_run = NodeRun::create()
            .uuid(Uuid::new_v4())
            .run_id(run.uuid)
            .data_id(run.data_id)
            .graph_id(run.graph_id)
            .version(run.version)
            .node_id(node_id)
            .revision(run.revision)
            .status(Status::Ready.to_string())
            .created_at(now)
            .updated_at(now)
            .exec(self)
            .await?;
        Task::create()
            .id(Uuid::new_v4())
            .data_id(data_id)
            .graph_id(graph_id)
            .node_id(node_id)
            .node_run_id(node_run.id)
            .exec(self)
            .await?;
        Ok(run)
    }

    async fn upgrade<S>(
        &mut self,
        data_id: Uuid,
        graph_id: Uuid,
        version: u64,
        node_id: Uuid,
        store: &mut S,
    ) -> Result<Run, Error>
    where
        S: GraphStore<Uuid, Err = Error>,
        S::G: ForkPoint<GraphId = Uuid, NodeId = Uuid>,
    {
        let run = Run::filter_by_data_id_and_graph_id(data_id, graph_id)
            .first()
            .exec(self)
            .await?
            .ok_or(Error::Execution {
                graph_id,
                data_id,
                kind: NotFound,
            })?;
        let previous = store.load(graph_id, Some(run.version)).await?;
        let graph = store.load(graph_id, Some(version)).await?;
        if !graph
            .shared_nodes(&previous)
            .any(|shared| shared.id == node_id)
        {
            return Err(Error::Execution {
                graph_id,
                data_id,
                kind: ExecutionError::Upgrade(node_id, version),
            });
        }
        Run::filter_by_id(run.id)
            .filter(Run::fields().version().eq(run.version))
            .filter(Run::fields().revision().eq(run.revision))
            .update()
            .version(version)
            .exec(self)
            .await?;
        self.rerun(data_id, graph_id, node_id, store).await
    }
}

impl<E: Executor> Poller<Task> for E {
    const EVENT_NAME: &'static str = "task";
    type Err = Error;

    async fn poll(
        &mut self,
        maximum: usize,
        config: crate::poll::Config,
    ) -> Result<impl Iterator<Item = Task>, Self::Err> {
        let state = poll::load(self, Self::EVENT_NAME).await?;
        let fields = Task::fields();
        let rows = Task::all()
            .filter(fields.task_offset().gt(state.offset))
            .order_by(fields.task_offset().asc())
            .limit(maximum)
            .exec(self)
            .await?;

        let plan = poll::plan(rows, state, Timestamp::now(), |row| row.task_offset, config);
        if plan.changed {
            poll::save(self, Self::EVENT_NAME, plan.state).await?;
        }

        Ok(plan.rows.into_iter())
    }

    async fn ack(&mut self, offset: u64, config: crate::poll::Config) -> Result<(), Self::Err> {
        poll::ack(self, Self::EVENT_NAME, offset, config).await?;
        Ok(())
    }
}
