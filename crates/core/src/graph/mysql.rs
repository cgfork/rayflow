//! MySQL persistence for versioned graph definitions.
//!
//! Register [`models`] when constructing a database handle. [`Db`](toasty::Db)
//! and [`Transaction`](toasty::Transaction) implement the graph store traits
//! directly through [`Executor`]. The table layout matches `rayflow.sql`.
//! Use one graph model set per database handle. Graph JSON uses the core
//! [`DAG`] format.

use jiff::Timestamp;
use serde::Deserialize;
use serde_json::Value;
use toasty::{Executor, Json};
use uuid::Uuid;

use super::{DraftGraphStore, GraphStore, domain::dag::DAG};
pub use crate::errors::Error;
use crate::{
    ValueSignedDurationExt,
    errors::GraphError,
    pagination::{Page, PageRequest},
    scheduler::mysql::NodeConfig,
};

/// One version of a graph, including audit metadata.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "graph"]
#[unique(uuid, version)]
pub struct Graph {
    #[key]
    #[auto]
    pub id: u64,
    #[index]
    pub uuid: Uuid,
    #[column(type = varchar(255))]
    pub name: String,
    pub version: u64,
    #[column(type = json)]
    pub graph: Json<Value>,
    pub updated_at: Timestamp,
    #[column(type = varchar(64))]
    pub updated_by: String,
    pub created_at: Timestamp,
    #[column(type = varchar(64))]
    pub created_by: String,
}

/// The editable draft of a graph, including audit metadata.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, toasty::Model)]
#[table = "graph_draft"]
#[unique(uuid)]
pub struct DraftGraph {
    #[key]
    #[auto]
    pub id: u64,
    pub uuid: Uuid,
    #[column(type = varchar(255))]
    pub name: String,
    #[column(type = json)]
    pub graph: Json<Value>,
    pub updated_at: Timestamp,
    #[column(type = varchar(64))]
    pub updated_by: String,
    pub created_at: Timestamp,
    #[column(type = varchar(64))]
    pub created_by: String,
}

/// Models required by the graph store.
pub fn models() -> toasty::ModelSet {
    toasty::models!(Graph, DraftGraph)
}

fn audit_timestamp() -> Timestamp {
    // Match the DATETIME(6) columns so the audit timestamps also match in JSON.
    Timestamp::from_microsecond(Timestamp::now().as_microsecond())
        .expect("the current timestamp fits in microsecond precision")
}

fn decode_graph(record: Graph) -> Result<DAG, Error> {
    let mut graph = DAG::deserialize(&record.graph.0)?;
    graph.id = record.uuid;
    graph.name = record.name;
    graph.version = record.version;
    graph.updated_at = record.updated_at;
    graph.updated_by = record.updated_by;
    graph.created_at = record.created_at;
    graph.created_by = record.created_by;
    Ok(graph)
}

fn decode_draft(record: &DraftGraph) -> Result<DAG, Error> {
    let mut graph = DAG::deserialize(&record.graph.0)?;
    graph.id = record.uuid;
    graph.name.clone_from(&record.name);
    graph.updated_at = record.updated_at;
    graph.updated_by.clone_from(&record.updated_by);
    graph.created_at = record.created_at;
    graph.created_by.clone_from(&record.created_by);
    Ok(graph)
}

impl<B: Executor> DraftGraphStore<Uuid> for B {
    async fn list(&mut self, page: PageRequest) -> Result<Page<Self::G>, Error> {
        let mut query = DraftGraph::all();
        if let Some(before) = page.before() {
            query = query.filter(DraftGraph::fields().id().lt(before));
        }
        let rows = query
            .order_by(DraftGraph::fields().id().desc())
            .limit(page.limit() + 1)
            .exec(self)
            .await?;
        let page = Page::new(rows, page.limit(), |row| row.id);
        Ok(Page {
            items: page
                .items
                .into_iter()
                .map(|row| decode_draft(&row))
                .collect::<Result<_, _>>()?,
            next_cursor: page.next_cursor,
        })
    }

    async fn read(&mut self, graph_id: Uuid) -> Result<DAG, Error> {
        let draft = DraftGraph::filter_by_uuid(graph_id)
            .first()
            .exec(self)
            .await?
            .ok_or(Error::Graph {
                graph_id,
                version: None,
                kind: GraphError::NotFound,
            })?;

        decode_draft(&draft)
    }

    async fn write(&mut self, graph: &DAG, actor: &str) -> Result<(), Error> {
        let mut graph = graph.clone();
        graph.updated_at = audit_timestamp();
        graph.updated_by = actor.to_owned();
        let existing = DraftGraph::filter_by_uuid(graph.id)
            .first()
            .exec(&mut *self)
            .await?;

        if let Some(record) = existing {
            graph.created_at = record.created_at;
            graph.created_by = record.created_by;
            DraftGraph::filter_by_id(record.id)
                .update()
                .name(graph.name.clone())
                .updated_at(graph.updated_at)
                .updated_by(graph.updated_by.clone())
                .graph(Json(serde_json::to_value(graph)?))
                .exec(self)
                .await?;
        } else {
            graph.created_at = graph.updated_at;
            graph.created_by = graph.updated_by.clone();
            DraftGraph::create()
                .uuid(graph.id)
                .name(graph.name.clone())
                .updated_at(graph.updated_at)
                .updated_by(graph.updated_by.clone())
                .created_at(graph.created_at)
                .created_by(graph.created_by.clone())
                .graph(Json(serde_json::to_value(graph)?))
                .exec(self)
                .await?;
        }
        Ok(())
    }

    /// Starts a transaction or savepoint, leaving any outer transaction to the caller.
    async fn publish(&mut self, graph_id: Uuid, actor: &str) -> Result<(), Error> {
        let mut graph = self.read(graph_id).await?;
        let latest = Graph::filter_by_uuid(graph_id)
            .order_by(Graph::fields().version().desc())
            .first()
            .exec(self)
            .await?;
        graph.version = latest
            .map_or(0, |record| record.version)
            .checked_add(1)
            .ok_or(Error::Graph {
                graph_id,
                version: None,
                kind: GraphError::VersionOverflow,
            })?;

        graph.updated_at = audit_timestamp();
        graph.updated_by = actor.to_owned();
        graph.created_at = graph.updated_at;
        graph.created_by = graph.updated_by.clone();
        let payload = serde_json::to_value(&graph)?;
        Graph::create()
            .uuid(graph.id)
            .name(graph.name.clone())
            .version(graph.version)
            .updated_at(graph.updated_at)
            .updated_by(graph.updated_by.clone())
            .created_at(graph.created_at)
            .created_by(graph.created_by.clone())
            .graph(Json(payload))
            .exec(self)
            .await?;

        for node in graph.nodes {
            let lease = node.settings.config["timeout"].as_millis();
            NodeConfig::create()
                .uuid(Uuid::new_v4())
                .node_id(node.id)
                .version(graph.version)
                .name("default")
                .annotation_match("")
                .config(node.settings.config.clone())
                .lease(lease)
                .created_at(graph.created_at)
                .updated_at(graph.updated_at)
                .created_by(actor.to_owned())
                .updated_by(actor.to_owned())
                .exec(self)
                .await?;
            let config = node.settings.config.clone();
            for (name, settings) in node.settings.overrides {
                let mut named_config = config.clone();
                merge(&mut named_config, settings);
                let lease = named_config["timeout"].as_millis();
                if let Some(annotation_match) = named_config["annotation_match"].as_str() {
                    NodeConfig::create()
                        .uuid(Uuid::new_v4())
                        .node_id(node.id)
                        .version(graph.version)
                        .name(name)
                        .annotation_match(annotation_match)
                        .config(named_config)
                        .lease(lease)
                        .created_at(graph.created_at)
                        .updated_at(graph.updated_at)
                        .created_by(actor.to_owned())
                        .updated_by(actor.to_owned())
                        .exec(self)
                        .await?;
                }
            }
        }
        Ok(())
    }
}

pub fn merge(a: &mut Value, b: Value) {
    match (a, b) {
        (Value::Object(a_map), Value::Object(b_map)) => {
            for (k, v) in b_map {
                merge(a_map.entry(k).or_insert(Value::Null), v);
            }
        }
        (a_val, b_val) => *a_val = b_val,
    }
}

impl<B: Executor> GraphStore<Uuid> for B {
    type G = DAG;
    type Err = Error;

    async fn graphs(
        &mut self,
        page: PageRequest,
        graph_id: Option<Uuid>,
    ) -> Result<Page<Self::G>, Error> {
        let mut query = Graph::all();
        if let Some(before) = page.before() {
            query = query.filter(Graph::fields().id().lt(before));
        }
        if let Some(graph_id) = graph_id {
            query = query.filter(Graph::fields().uuid().eq(graph_id));
        }
        let rows = query
            .order_by(Graph::fields().id().desc())
            .limit(page.limit() + 1)
            .exec(self)
            .await?;
        let page = Page::new(rows, page.limit(), |row| row.id);
        Ok(Page {
            items: page
                .items
                .into_iter()
                .map(decode_graph)
                .collect::<Result<_, _>>()?,
            next_cursor: page.next_cursor,
        })
    }

    /// Loads an exact version, or the highest version when none is specified.
    async fn load(&mut self, graph_id: Uuid, version: Option<u64>) -> Result<DAG, Error> {
        let mut query = Graph::filter_by_uuid(graph_id);
        if let Some(version) = version {
            query = query.filter(Graph::fields().version().eq(version));
        }
        let record = query
            .order_by(Graph::fields().version().desc())
            .first()
            .exec(self)
            .await?
            .ok_or(Error::Graph {
                graph_id,
                version,
                kind: GraphError::NotFound,
            })?;
        decode_graph(record)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::graph::{Input, Kind, Output};

    #[test]
    fn stored_graphs_decode_core_json_and_use_row_metadata() {
        let [id, producer, consumer] = [1, 2, 3].map(Uuid::from_u128);
        let payload = json!({
            "id": Uuid::nil(),
            "name": "payload name",
            "version": 1,
            // Older stored graphs may contain a stale node count.
            "node_count": 0,
            "nodes": [
                {
                    "id": producer,
                    "name": "build.release",
                    "node_type": "docker",
                    "inputs": [],
                    "outputs": [{"name": "archive.tar", "kind": "Directory"}]
                },
                {
                    "id": consumer,
                    "name": "consume",
                    "node_type": "docker",
                    "inputs": [{
                        "node_id": producer,
                        "output": {"name": "archive.tar", "kind": "Directory"}
                    }],
                    "outputs": [],
                    "assets": [{"asset_name": "config.json", "asset_id": id}]
                }
            ],
            "edges": [[producer, consumer]]
        });
        let record = Graph {
            id: 1,
            uuid: id,
            name: "workflow".into(),
            version: 2,
            graph: Json(payload.clone()),
            created_at: Timestamp::from_second(1).unwrap(),
            created_by: "creator".into(),
            updated_at: Timestamp::from_second(2).unwrap(),
            updated_by: "editor".into(),
        };
        let mut draft = DraftGraph {
            id: record.id,
            uuid: record.uuid,
            name: record.name.clone(),
            graph: Json(payload),
            created_at: record.created_at,
            created_by: record.created_by.clone(),
            updated_at: record.updated_at,
            updated_by: record.updated_by.clone(),
        };

        let graph = decode_graph(record).unwrap();
        assert_eq!(graph.id, id);
        assert_eq!(graph.name, "workflow");
        assert_eq!(graph.version, 2);
        assert_eq!(
            decode_draft(&draft).unwrap(),
            DAG {
                version: 1,
                ..graph.clone()
            }
        );
        assert_eq!(graph.nodes.len(), 2);
        assert!(
            serde_json::to_value(&graph)
                .unwrap()
                .get("node_count")
                .is_none()
        );
        assert_eq!(graph.created_by, "creator");
        assert_eq!(graph.updated_by, "editor");
        assert_eq!(graph.created_at.as_second(), 1);
        assert_eq!(graph.updated_at.as_second(), 2);
        assert_eq!(
            graph.nodes[1].inputs,
            [Input {
                node_id: producer,
                output: Output {
                    name: "archive.tar".into(),
                    kind: Kind::Directory,
                },
            }]
        );
        assert_eq!(graph.nodes[1].assets[0].asset_name, "config.json");

        draft.graph.0["nodes"][1]["inputs"] = json!([{"source": "build.release.archive.tar"}]);
        assert!(matches!(decode_draft(&draft), Err(Error::Json(_))));
    }
}
