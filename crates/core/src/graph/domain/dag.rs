use std::collections::{HashMap, HashSet};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::node::{Node, NodeDiff};
use crate::graph::{
    self, Diff, ForkPoint, Graph, NodeMut, NodeRef,
    diff::{GraphDiff, field_diffs, value_diff},
};

/// A versioned graph and its creation and update metadata.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DAG {
    pub id: Uuid,
    pub name: String,
    pub version: u64,
    #[serde(default)]
    pub node_count: usize,
    #[serde(default)]
    pub updated_at: Timestamp,
    #[serde(default)]
    pub updated_by: String,
    #[serde(default)]
    pub created_at: Timestamp,
    #[serde(default)]
    pub created_by: String,
    pub nodes: Vec<Node>,
    /// Directed edges as `(from, to)` node-id pairs.
    pub edges: Vec<(Uuid, Uuid)>,
}

impl Graph for DAG {
    type GraphId = Uuid;
    type NodeId = Uuid;
    type NodeData<'graph> = Node;
    type NodeDataRef<'graph> = &'graph Node;
    type NodeDataMut<'graph> = &'graph mut Node;

    fn graph_id(&self) -> Self::GraphId {
        self.id
    }

    fn version(&self) -> u64 {
        self.version
    }

    fn nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.nodes.iter().map(|node| graph::Node {
            id: node.id,
            data: node,
        })
    }

    fn nodes_mut(&mut self) -> impl Iterator<Item = NodeMut<'_, Self>> {
        self.nodes.iter_mut().map(|node| graph::Node {
            id: node.id,
            data: node,
        })
    }

    fn edges(&self) -> impl Iterator<Item = (Self::NodeId, Self::NodeId)> {
        self.edges.iter().copied()
    }

    fn delete_edge(&mut self, from: Self::NodeId, to: Self::NodeId) {
        self.edges.retain(|&edge| edge != (from, to));
    }

    fn add_edge(&mut self, from: Self::NodeId, to: Self::NodeId) {
        self.edges.push((from, to));
    }

    fn delete_node(&mut self, node_id: Self::NodeId) {
        self.nodes.retain(|node| node.id != node_id);
        self.node_count = self.nodes.len();
        self.edges
            .retain(|&(from, to)| from != node_id && to != node_id);
    }

    fn add_node<'graph>(&mut self, node: Self::NodeData<'graph>)
    where
        Self: 'graph,
    {
        self.nodes.push(node);
        self.node_count = self.nodes.len();
    }
}

/// A changed field or structural change in a DAG, from `self` to `other`.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum DagDiff {
    Id((Uuid, Uuid)),
    Name((String, String)),
    Version((u64, u64)),
    NodeCount((usize, usize)),
    UpdatedAt((Timestamp, Timestamp)),
    UpdatedBy((String, String)),
    CreatedAt((Timestamp, Timestamp)),
    CreatedBy((String, String)),
    Structure(GraphDiff<Vec<NodeDiff>, Uuid>),
}

impl Diff for DAG {
    type Item = Vec<DagDiff>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        field_diffs([
            self.id.diff(&other.id).map(DagDiff::Id),
            self.name.diff(&other.name).map(DagDiff::Name),
            value_diff(&self.version, &other.version).map(DagDiff::Version),
            value_diff(&self.node_count, &other.node_count).map(DagDiff::NodeCount),
            value_diff(&self.updated_at, &other.updated_at).map(DagDiff::UpdatedAt),
            self.updated_by
                .diff(&other.updated_by)
                .map(DagDiff::UpdatedBy),
            value_diff(&self.created_at, &other.created_at).map(DagDiff::CreatedAt),
            self.created_by
                .diff(&other.created_by)
                .map(DagDiff::CreatedBy),
            GraphDiff::between(self, other).map(DagDiff::Structure),
        ])
    }
}

fn execution_changes(previous: &DAG, current: &DAG) -> Option<GraphDiff<(), Uuid>> {
    GraphDiff::between_by(previous, current, |before, after| {
        // A node can reuse prior execution when only its settings changed.
        (before.name != after.name
            || before.node_type != after.node_type
            || before.inputs != after.inputs
            || before.outputs != after.outputs
            || before.assets != after.assets)
            .then_some(())
    })
}

impl ForkPoint for DAG {
    fn same_structure(&self, previous: &Self) -> bool {
        execution_changes(previous, self).is_none()
    }

    fn fork_point(&self, previous: &Self) -> Option<Uuid> {
        let changes = execution_changes(previous, self)?;
        let current_ids: HashSet<_> = self.nodes.iter().map(|node| node.id).collect();
        let mut candidates: HashSet<_> = changes.node_miss.into_iter().collect();
        candidates.extend(changes.node_diffs.into_iter().map(|(id, ())| id));
        for (_, target) in changes.edge_miss.into_iter().chain(changes.edge_over) {
            if current_ids.contains(&target) {
                candidates.insert(target);
            }
        }
        if candidates.len() <= 1 {
            return candidates.into_iter().next();
        }

        // Walk downstream from every candidate. A reachable candidate already
        // has an earlier change, even if the path passes through unchanged nodes.
        let mut successors: HashMap<_, Vec<_>> = HashMap::new();
        for &(source, target) in &self.edges {
            successors.entry(source).or_default().push(target);
        }
        let mut pending: Vec<_> = candidates.iter().copied().collect();
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if visited.insert(id)
                && let Some(targets) = successors.get(&id)
            {
                for target in targets {
                    candidates.remove(target);
                    pending.push(*target);
                }
            }
        }
        let mut earliest = candidates.into_iter();
        let first = earliest.next()?;
        earliest.next().is_none().then_some(first)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{AsGraph, Asset, AssetRef, GraphNode, Input, Kind, Output};
    use serde_json::json;

    #[test]
    fn graph_round_trips_uuid_inputs_and_borrowed_artifacts() {
        let [producer, consumer, asset_id] = [1, 2, 3].map(Uuid::from_u128);
        let output = json!({"name": "results", "kind": "Directory"});
        let input = json!({"node_id": producer, "output": output});
        let asset = json!({"asset_name": "config.toml", "asset_id": asset_id});
        let mut graph = DAG::default();
        for node in [
            json!({
                "id": producer, "name": "build", "node_type": "docker",
                "inputs": [], "outputs": [output]
            }),
            json!({
                "id": consumer, "name": "report", "node_type": "docker",
                "inputs": [input], "outputs": [], "assets": [asset]
            }),
        ] {
            graph.add_node(serde_json::from_value(node).unwrap());
        }
        graph.add_edge(producer, consumer);
        assert_eq!(graph.node_count, 2);
        assert_eq!(
            graph.incoming_edges(consumer).collect::<Vec<_>>(),
            [producer]
        );

        let encoded = serde_json::to_value(&graph).unwrap();
        assert_eq!(encoded["nodes"][1]["inputs"][0], input);
        assert_eq!(encoded["nodes"][1]["assets"][0], asset);
        let mut decoded: DAG = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, graph);

        let node = decoded.node(consumer).unwrap().data;
        let source = node.inputs().next().unwrap();
        assert_eq!(source.node_id, producer);
        assert_eq!(
            Some(source.output),
            decoded.node(producer).unwrap().data.outputs().next()
        );
        assert_eq!(
            node.assets().next().unwrap(),
            AssetRef {
                asset_name: "config.toml",
                asset_id
            }
        );

        decoded.delete_node(producer);
        assert_eq!(decoded.node_count, 1);
        assert_eq!(decoded.edges().count(), 0);
    }

    #[test]
    fn dag_diff_reports_metadata_and_all_structural_changes() {
        let [matched, removed, added, extra] = [1, 2, 3, 4].map(Uuid::from_u128);
        let make_node = |id: Uuid| Node {
            id,
            name: format!("node-{}", id.as_u128()),
            node_type: "docker".into(),
            assets: vec![],
            settings: Default::default(),
            inputs: vec![],
            outputs: vec![],
        };
        let before = DAG {
            id: Uuid::from_u128(100),
            name: "previous".into(),
            version: 2,
            node_count: 2,
            updated_at: Timestamp::from_second(2).unwrap(),
            updated_by: "previous editor".into(),
            created_at: Timestamp::from_second(1).unwrap(),
            created_by: "previous author".into(),
            nodes: vec![make_node(matched), make_node(removed)],
            edges: vec![(matched, removed)],
        };
        let mut after = DAG {
            id: Uuid::from_u128(101),
            name: "current".into(),
            version: 3,
            node_count: 3,
            updated_at: Timestamp::from_second(4).unwrap(),
            updated_by: "current editor".into(),
            created_at: Timestamp::from_second(3).unwrap(),
            created_by: "current author".into(),
            nodes: vec![make_node(added), make_node(matched), make_node(extra)],
            edges: vec![(matched, added), (added, extra)],
        };
        after.nodes[1].name = "renamed".into();

        let mut reordered = after.clone();
        reordered.nodes.reverse();
        reordered.edges.reverse();
        assert_eq!(after.diff(&reordered), None);
        assert_eq!(
            before.diff(&after),
            Some(vec![
                DagDiff::Id((before.id, after.id)),
                DagDiff::Name(("previous".into(), "current".into())),
                DagDiff::Version((2, 3)),
                DagDiff::NodeCount((2, 3)),
                DagDiff::UpdatedAt((before.updated_at, after.updated_at)),
                DagDiff::UpdatedBy(("previous editor".into(), "current editor".into())),
                DagDiff::CreatedAt((before.created_at, after.created_at)),
                DagDiff::CreatedBy(("previous author".into(), "current author".into())),
                DagDiff::Structure(GraphDiff {
                    node_diffs: vec![(
                        matched,
                        vec![NodeDiff::Name(("node-1".into(), "renamed".into()))],
                    )],
                    node_miss: vec![added, extra],
                    node_over: vec![removed],
                    edge_miss: vec![(matched, added), (added, extra)],
                    edge_over: vec![(matched, removed)],
                }),
            ])
        );
    }

    fn dag(ids: &[Uuid], edges: &[(Uuid, Uuid)]) -> DAG {
        DAG {
            nodes: ids
                .iter()
                .map(|&id| Node {
                    id,
                    name: id.to_string(),
                    node_type: "docker".into(),
                    settings: Default::default(),
                    inputs: vec![],
                    outputs: vec![],
                    assets: vec![],
                })
                .collect(),
            node_count: ids.len(),
            edges: edges.to_vec(),
            ..Default::default()
        }
    }

    #[test]
    fn graph_wrapper_forwards_reads_and_mutations() {
        struct Wrapper<'a>(&'a mut DAG);

        impl AsRef<DAG> for Wrapper<'_> {
            fn as_ref(&self) -> &DAG {
                self.0
            }
        }

        impl AsMut<DAG> for Wrapper<'_> {
            fn as_mut(&mut self) -> &mut DAG {
                self.0
            }
        }

        impl AsGraph for Wrapper<'_> {
            type Target = DAG;
        }

        let [id, first, second] = [1, 2, 3].map(Uuid::from_u128);
        let mut graph = dag(&[first], &[]);
        graph.id = id;
        graph.version = 2;
        let mut wrapped = Wrapper(&mut graph);

        assert_eq!(wrapped.graph_id(), id);
        assert_eq!(wrapped.version(), 2);
        wrapped.add_node(dag(&[second], &[]).nodes.pop().unwrap());
        wrapped.add_edge(first, second);
        wrapped.nodes_mut().last().unwrap().data.name = "renamed".into();
        assert_eq!(wrapped.node(second).unwrap().data.name, "renamed");
        assert_eq!(wrapped.edges().collect::<Vec<_>>(), [(first, second)]);

        wrapped.delete_edge(first, second);
        wrapped.delete_node(first);
        assert_eq!(graph.node_count, 1);
        assert!(graph.edges.is_empty());
        assert_eq!(graph.nodes[0].id, second);
    }

    #[test]
    fn cycle_check_covers_disconnected_components_and_self_loops() {
        let [a, b, c, d, isolated] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        assert!(DAG::default().is_acyclic());
        let mut graph = dag(&[a, b, c, d, isolated], &[(a, b), (a, b), (c, d)]);
        assert!(graph.is_acyclic());

        graph.add_edge(d, c);
        assert!(!graph.is_acyclic());
        graph.delete_edge(d, c);
        graph.add_edge(isolated, isolated);
        assert!(!graph.is_acyclic());
    }

    #[test]
    fn unreferenced_outputs_match_producer_and_output_in_declaration_order() {
        let [producer, consumer] = [1, 2].map(Uuid::from_u128);
        let mut graph = dag(&[producer, consumer], &[(producer, consumer)]);
        let report = Output {
            name: "report".into(),
            kind: Kind::File,
        };
        let archive = Output {
            name: "archive".into(),
            kind: Kind::Directory,
        };
        graph.nodes[0].outputs = vec![report.clone(), archive.clone()];
        graph.nodes[1].outputs = vec![report.clone()];
        graph.nodes[1].inputs = vec![
            Input {
                node_id: producer,
                output: report,
            },
            Input {
                node_id: producer,
                output: Output {
                    kind: Kind::File,
                    ..archive
                },
            },
        ];

        let unused: Vec<_> = graph.unreferenced_outputs().collect();
        assert_eq!(
            unused,
            [&graph.nodes[0].outputs[1], &graph.nodes[1].outputs[0]]
        );
        assert!(std::ptr::eq(unused[1], &graph.nodes[1].outputs[0]));
    }

    #[test]
    fn settings_metadata_and_order_preserve_shared_nodes() {
        let [a, b, c] = [1, 2, 3].map(Uuid::from_u128);
        let previous = dag(&[a, b, c], &[(a, b), (b, c)]);
        let mut current = previous.clone();
        current.nodes[1].settings.config = json!({"image": "new"});
        current.nodes[1]
            .settings
            .overrides
            .insert("large".into(), json!(true));
        current.version += 1;
        current.nodes.reverse();
        current.edges.reverse();

        assert!(current.same_structure(&previous));
        assert_eq!(current.fork_point(&previous), None);
        assert_eq!(
            current
                .shared_nodes(&previous)
                .map(|n| n.id)
                .collect::<Vec<_>>(),
            [c, b, a]
        );
    }

    #[test]
    fn changed_incoming_edges_fork_at_the_existing_target() {
        let [a, b, c] = [1, 2, 3].map(Uuid::from_u128);
        let previous = dag(&[b, a, c], &[(a, b), (b, c)]);
        let mut current = previous.clone();
        current.add_edge(a, c);

        assert!(!current.same_structure(&previous));
        assert_eq!(current.fork_point(&previous), Some(c));
        assert_eq!(previous.fork_point(&current), Some(c));
        assert_eq!(
            current
                .shared_nodes(&previous)
                .map(|n| n.id)
                .collect::<Vec<_>>(),
            [b, a]
        );

        current.delete_node(c);
        assert!(!current.same_structure(&previous));
        assert_eq!(current.fork_point(&previous), None);
        assert!(current.shared_nodes(&previous).next().is_none());
        assert_eq!(previous.fork_point(&current), Some(c));
    }

    #[test]
    fn only_changed_nodes_without_changed_ancestors_can_be_the_fork() {
        let [root, left, middle, leaf, right] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        let previous = dag(
            &[leaf, left, middle, root, right],
            &[
                (root, left),
                (left, middle),
                (middle, leaf),
                (root, right),
                (right, leaf),
            ],
        );
        let mut current = previous.clone();
        current.nodes[0].node_type = "shell".into();
        current.nodes[1].assets.push(Asset {
            asset_name: "config".into(),
            asset_id: root,
        });
        assert_eq!(current.fork_point(&previous), Some(left));
        assert_eq!(
            current
                .shared_nodes(&previous)
                .map(|n| n.id)
                .collect::<Vec<_>>(),
            [root]
        );

        current.nodes[4].name = "changed-right".into();
        assert_eq!(current.fork_point(&previous), None);
        assert!(current.shared_nodes(&previous).next().is_none());
    }
}
