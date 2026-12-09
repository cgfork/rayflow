//! Field and collection changes used when comparing graph versions.

use std::{
    borrow::Borrow,
    collections::{HashMap, HashSet},
};

use uuid::Uuid;

use super::{Asset, Diff, Graph, Input, Kind, Output};
use crate::Id;

pub(crate) fn value_diff<T: Clone + PartialEq>(before: &T, after: &T) -> Option<(T, T)> {
    (before != after).then(|| (before.clone(), after.clone()))
}

pub(crate) fn field_diffs<T, const N: usize>(fields: [Option<T>; N]) -> Option<Vec<T>> {
    let changes: Vec<_> = fields.into_iter().flatten().collect();
    (!changes.is_empty()).then_some(changes)
}

impl Diff for Uuid {
    type Item = (Self, Self);

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        value_diff(self, other)
    }
}

impl Diff for String {
    type Item = (Self, Self);

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        value_diff(self, other)
    }
}

impl Diff for Kind {
    type Item = (Self, Self);

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        value_diff(self, other)
    }
}

/// Changes to the name or artifact kind of an output.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum OutputDiff {
    Name((String, String)),
    Kind((Kind, Kind)),
}

impl Diff for Output {
    type Item = Vec<OutputDiff>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        field_diffs([
            self.name.diff(&other.name).map(OutputDiff::Name),
            self.kind.diff(&other.kind).map(OutputDiff::Kind),
        ])
    }
}

/// Changes to an input's producing node or its referenced output.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum InputDiff<I> {
    NodeId((I, I)),
    Output(Vec<OutputDiff>),
}

impl<I: Id> Diff for Input<I> {
    type Item = Vec<InputDiff<I>>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        field_diffs([
            value_diff(&self.node_id, &other.node_id).map(InputDiff::NodeId),
            self.output.diff(&other.output).map(InputDiff::Output),
        ])
    }
}

/// Changes to an asset's mount name or pinned UUID.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum AssetDiff {
    AssetName((String, String)),
    AssetId((Uuid, Uuid)),
}

impl Diff for Asset {
    type Item = Vec<AssetDiff>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        field_diffs([
            self.asset_name
                .diff(&other.asset_name)
                .map(AssetDiff::AssetName),
            self.asset_id.diff(&other.asset_id).map(AssetDiff::AssetId),
        ])
    }
}

/// An item change in an ordered vector. Items are compared at matching indices.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum VecDiff<T, D> {
    Changed { index: usize, changes: D },
    Added { index: usize, value: T },
    Removed { index: usize, value: T },
}

impl<T: Clone + Diff> Diff for Vec<T> {
    type Item = Vec<VecDiff<T, T::Item>>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        let mut changes: Vec<_> = self
            .iter()
            .zip(other)
            .enumerate()
            .filter_map(|(index, (before, after))| {
                before
                    .diff(after)
                    .map(|changes| VecDiff::Changed { index, changes })
            })
            .collect();
        let shared_len = self.len().min(other.len());
        changes.extend(
            self.iter()
                .enumerate()
                .skip(shared_len)
                .map(|(index, value)| VecDiff::Removed {
                    index,
                    value: value.clone(),
                }),
        );
        changes.extend(
            other
                .iter()
                .enumerate()
                .skip(shared_len)
                .map(|(index, value)| VecDiff::Added {
                    index,
                    value: value.clone(),
                }),
        );
        (!changes.is_empty()).then_some(changes)
    }
}

/// Structural differences from `self` to `other`, ignoring graph metadata.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct GraphDiff<NodeDiff, NodeId> {
    /// The stable node ID and payload differences for each modified node.
    pub node_diffs: Vec<(NodeId, NodeDiff)>,
    /// Nodes present in `other` but missing from `self`.
    pub node_miss: Vec<NodeId>,
    /// Nodes present in `self` but absent from `other`.
    pub node_over: Vec<NodeId>,
    /// Edges present in `other` but missing from `self`.
    pub edge_miss: Vec<(NodeId, NodeId)>,
    /// Edges present in `self` but absent from `other`.
    pub edge_over: Vec<(NodeId, NodeId)>,
}

impl<NodeDiff, NodeId: Id> GraphDiff<NodeDiff, NodeId> {
    /// Compares nodes by ID and edges by endpoints.
    pub fn between<'a, G>(before: &'a G, after: &'a G) -> Option<Self>
    where
        G: Graph<NodeId = NodeId>,
        G::NodeData<'a>: Diff<Item = NodeDiff>,
    {
        Self::between_by(before, after, Diff::diff)
    }

    pub(super) fn between_by<'a, G>(
        before: &'a G,
        after: &'a G,
        compare_nodes: impl Fn(&G::NodeData<'a>, &G::NodeData<'a>) -> Option<NodeDiff>,
    ) -> Option<Self>
    where
        G: Graph<NodeId = NodeId>,
    {
        let nodes: Vec<_> = before.nodes().collect();
        let other_nodes: Vec<_> = after.nodes().collect();
        let edges: Vec<_> = before.edges().collect();
        let other_edges: Vec<_> = after.edges().collect();
        let mut other_nodes_by_id = HashMap::with_capacity(other_nodes.len());
        for node in &other_nodes {
            other_nodes_by_id.entry(node.id).or_insert(node);
        }
        let node_ids: HashSet<_> = nodes.iter().map(|node| node.id).collect();
        let edge_ids: HashSet<_> = edges.iter().copied().collect();
        let other_edge_ids: HashSet<_> = other_edges.iter().copied().collect();
        let mut diff = Self {
            node_diffs: Vec::new(),
            node_miss: Vec::new(),
            node_over: Vec::new(),
            edge_miss: Vec::new(),
            edge_over: Vec::new(),
        };

        for node in &nodes {
            if let Some(other_node) = other_nodes_by_id.get(&node.id) {
                if let Some(node_diff) = compare_nodes(node.data.borrow(), other_node.data.borrow())
                {
                    diff.node_diffs.push((node.id, node_diff));
                }
            } else {
                diff.node_over.push(node.id);
            }
        }

        diff.node_miss.extend(
            other_nodes
                .iter()
                .filter(|other_node| !node_ids.contains(&other_node.id))
                .map(|node| node.id),
        );
        diff.edge_miss.extend(
            other_edges
                .iter()
                .copied()
                .filter(|edge| !edge_ids.contains(edge)),
        );
        diff.edge_over.extend(
            edges
                .iter()
                .copied()
                .filter(|edge| !other_edge_ids.contains(edge)),
        );

        if diff.node_diffs.is_empty()
            && diff.node_miss.is_empty()
            && diff.node_over.is_empty()
            && diff.edge_miss.is_empty()
            && diff.edge_over.is_empty()
        {
            None
        } else {
            Some(diff)
        }
    }
}
