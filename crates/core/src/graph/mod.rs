//! Node and artifact declarations, DAG traversal, and versioned graph storage.
pub mod cel;
pub mod diff;
pub mod domain;
pub mod mysql;

use std::{
    borrow::{Borrow, BorrowMut},
    collections::{HashMap, HashSet},
};

use uuid::Uuid;

use crate::{
    Id,
    pagination::{Page, PageRequest},
};

/// Pairs a graph's node identifier with its payload.
pub struct Node<I, N> {
    pub id: I,
    pub data: N,
}

/// A node whose payload can be borrowed from the graph for reading.
pub type NodeRef<'g, G> = Node<<G as Graph>::NodeId, <G as Graph>::NodeDataRef<'g>>;
/// A node whose payload can be borrowed from the graph for editing.
pub type NodeMut<'g, G> = Node<<G as Graph>::NodeId, <G as Graph>::NodeDataMut<'g>>;

/// The kind of filesystem artifact a node produces.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Kind {
    File,
    Directory,
}

/// An output produced by a node.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Output {
    /// File name of the output.
    pub name: String,
    /// Whether the output is a file or a directory.
    pub kind: Kind,
}

/// Identifies an input by its producing node and that node's declared output.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Input<I: Id> {
    pub node_id: I,
    pub output: Output,
}

/// An input that borrows the output declaration during graph traversal.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct InputRef<'a, I: Id> {
    pub node_id: I,
    pub output: &'a Output,
}

/// A pinned shared asset mounted under the node's requested file name.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Asset {
    pub asset_name: String,
    pub asset_id: Uuid,
}

/// A pinned asset whose requested file name is borrowed from the node.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct AssetRef<'a> {
    pub asset_name: &'a str,
    pub asset_id: Uuid,
}

/// Exposes a node's artifact declarations and type-specific execution settings.
pub trait GraphNode {
    type NodeId: Id;
    type Settings<'a>
    where
        Self: 'a;
    /// The read handle returned by [`settings`](Self::settings).
    type SettingsRef<'a>: Borrow<Self::Settings<'a>>
    where
        Self: 'a;

    fn name(&self) -> &str;
    fn node_type(&self) -> &str;
    fn outputs(&self) -> impl Iterator<Item = &'_ Output>;
    fn inputs(&self) -> impl Iterator<Item = InputRef<'_, Self::NodeId>>;
    fn assets(&self) -> impl Iterator<Item = AssetRef<'_>>;
    fn settings(&self) -> Self::SettingsRef<'_>;
}

/// A directed acyclic graph.
pub trait Graph {
    /// Graph identifier.
    type GraphId: Id;

    /// Node identifier.
    type NodeId: Id;

    /// Node payload.
    type NodeData<'graph>: GraphNode<NodeId = Self::NodeId>
    where
        Self: 'graph;

    /// Read handle that can yield a node payload reference for the graph's lifetime.
    type NodeDataRef<'graph>: Borrow<Self::NodeData<'graph>> + Into<&'graph Self::NodeData<'graph>>
    where
        Self: 'graph;

    /// Mutable reference to a node's payload.
    type NodeDataMut<'graph>: BorrowMut<Self::NodeData<'graph>>
    where
        Self: 'graph;

    /// Returns the unique identifier of this graph.
    fn graph_id(&self) -> Self::GraphId;
    /// Returns the version of this graph.
    fn version(&self) -> u64;

    /// Iterates over all nodes.
    fn nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>>;
    /// Iterates over all nodes mutably.
    fn nodes_mut(&mut self) -> impl Iterator<Item = NodeMut<'_, Self>>;

    /// Iterates over all edges as `(from, to)` node-id pairs.
    fn edges(&self) -> impl Iterator<Item = (Self::NodeId, Self::NodeId)>;

    /// Iterates over declared outputs and their producer IDs in declaration order.
    /// Output references borrow from the graph.
    fn declared_outputs(&self) -> impl Iterator<Item = (Self::NodeId, &Output)> {
        self.nodes().flat_map(|node| {
            let id = node.id;
            let data: &Self::NodeData<'_> = node.data.into();
            data.outputs().map(move |output| (id, output))
        })
    }

    /// Removes the edge `from -> to`.
    fn delete_edge(&mut self, from: Self::NodeId, to: Self::NodeId);
    /// Adds the edge `from -> to`.
    fn add_edge(&mut self, from: Self::NodeId, to: Self::NodeId);

    /// Removes a node and its incident edges.
    fn delete_node(&mut self, node_id: Self::NodeId);
    /// Adds a node.
    fn add_node<'graph>(&mut self, node: Self::NodeData<'graph>)
    where
        Self: 'graph;

    /// Returns the node with the given id, if present.
    fn node(&self, node_id: Self::NodeId) -> Option<NodeRef<'_, Self>> {
        self.nodes().find(|node| node.id == node_id)
    }

    /// Iterates over nodes with no incoming edges.
    fn root_nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.nodes().filter_map(move |node| {
            if self.in_degree(node.id) == 0 {
                Some(node)
            } else {
                None
            }
        })
    }

    /// Iterates over the predecessors of a node.
    fn predecessors(&self, node_id: Self::NodeId) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.edges().filter_map(
            move |(from, to)| {
                if to == node_id { self.node(from) } else { None }
            },
        )
    }
    /// Iterates over the successors of a node.
    fn successors(&self, node_id: Self::NodeId) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.edges().filter_map(
            move |(from, to)| {
                if from == node_id { self.node(to) } else { None }
            },
        )
    }

    /// Iterates over the ids of a node's predecessors (its incoming edges).
    fn incoming_edges(&self, node_id: Self::NodeId) -> impl Iterator<Item = Self::NodeId> {
        self.edges().filter_map(
            move |(from, to)| {
                if to == node_id { Some(from) } else { None }
            },
        )
    }
    /// Iterates over the ids of a node's successors (its outgoing edges).
    fn outgoing_edges(&self, node_id: Self::NodeId) -> impl Iterator<Item = Self::NodeId> {
        self.edges().filter_map(
            move |(from, to)| {
                if from == node_id { Some(to) } else { None }
            },
        )
    }

    /// Number of incoming edges.
    fn in_degree(&self, node_id: Self::NodeId) -> usize {
        self.incoming_edges(node_id).count()
    }

    /// Number of outgoing edges.
    fn out_degree(&self, node_id: Self::NodeId) -> usize {
        self.outgoing_edges(node_id).count()
    }

    /// Returns whether the directed edges contain no cycle in any component.
    fn is_acyclic(&self) -> bool {
        let mut incoming = HashMap::new();
        let mut successors: HashMap<_, Vec<_>> = HashMap::new();
        for (from, to) in self.edges() {
            incoming.entry(from).or_insert(0usize);
            *incoming.entry(to).or_default() += 1;
            successors.entry(from).or_default().push(to);
        }

        let mut ready: Vec<_> = incoming
            .iter()
            .filter_map(|(&id, &count)| (count == 0).then_some(id))
            .collect();
        let mut visited = 0;
        while let Some(id) = ready.pop() {
            visited += 1;
            if let Some(targets) = successors.get(&id) {
                for target in targets {
                    let count = incoming.get_mut(target).expect("edge target was counted");
                    *count -= 1;
                    if *count == 0 {
                        ready.push(*target);
                    }
                }
            }
        }
        visited == incoming.len()
    }

    /// Iterates over outputs in declaration order that no input references.
    /// A reference matches the producer ID, output name, and artifact kind.
    fn unreferenced_outputs(&self) -> impl Iterator<Item = &'_ Output> {
        let mut referenced: HashMap<_, HashSet<_>> = HashMap::new();
        for node in self.nodes() {
            for input in node.data.borrow().inputs() {
                referenced
                    .entry(input.node_id)
                    .or_default()
                    .insert(input.output.clone());
            }
        }

        self.declared_outputs().filter_map(move |(id, output)| {
            let used = referenced
                .get(&id)
                .is_some_and(|outputs| outputs.contains(output));
            (!used).then_some(output)
        })
    }
}

/// A wrapper that provides shared and mutable access to one graph.
pub trait AsGraph: AsRef<Self::Target> + AsMut<Self::Target> {
    /// The graph to which operations are forwarded.
    type Target: Graph;
}

impl<T: AsGraph> Graph for T {
    type GraphId = <T::Target as Graph>::GraphId;
    type NodeId = <T::Target as Graph>::NodeId;
    type NodeData<'graph>
        = <T::Target as Graph>::NodeData<'graph>
    where
        Self: 'graph;
    type NodeDataRef<'graph>
        = <T::Target as Graph>::NodeDataRef<'graph>
    where
        Self: 'graph;
    type NodeDataMut<'graph>
        = <T::Target as Graph>::NodeDataMut<'graph>
    where
        Self: 'graph;

    fn graph_id(&self) -> Self::GraphId {
        self.as_ref().graph_id()
    }

    fn version(&self) -> u64 {
        self.as_ref().version()
    }

    fn nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.as_ref().nodes()
    }

    fn nodes_mut(&mut self) -> impl Iterator<Item = NodeMut<'_, Self>> {
        self.as_mut().nodes_mut()
    }

    fn edges(&self) -> impl Iterator<Item = (Self::NodeId, Self::NodeId)> {
        self.as_ref().edges()
    }

    fn delete_edge(&mut self, from: Self::NodeId, to: Self::NodeId) {
        self.as_mut().delete_edge(from, to);
    }

    fn add_edge(&mut self, from: Self::NodeId, to: Self::NodeId) {
        self.as_mut().add_edge(from, to);
    }

    fn delete_node(&mut self, node_id: Self::NodeId) {
        self.as_mut().delete_node(node_id);
    }

    fn add_node<'graph>(&mut self, node: Self::NodeData<'graph>)
    where
        Self: 'graph,
    {
        self.as_mut().add_node(node);
    }
}

/// Loads and lists graphs using native async methods.
#[allow(async_fn_in_trait)]
pub trait GraphStore<I: Id> {
    /// The graph type this store loads.
    type G: Graph<GraphId = I>;
    /// Error returned when loading a graph.
    type Err: std::error::Error;
    /// Lists published versions, optionally restricted to one graph.
    /// Cursors are local to the store and must be reused with the same filter.
    async fn graphs(
        &mut self,
        page: PageRequest,
        graph_id: Option<I>,
    ) -> Result<Page<Self::G>, Self::Err>;

    /// Loads the graph with the given id, at `version` when one is given.
    async fn load(&mut self, graph_id: I, version: Option<u64>) -> Result<Self::G, Self::Err>;
}

/// Edits graph drafts and publishes immutable graph versions.
#[allow(async_fn_in_trait)]
pub trait DraftGraphStore<I: Id>: GraphStore<I> {
    /// Lists editable drafts in descending cursor order.
    async fn list(&mut self, page: PageRequest) -> Result<Page<Self::G>, Self::Err>;

    /// Reads the editable draft for a graph.
    async fn read(&mut self, graph_id: I) -> Result<Self::G, Self::Err>;

    /// Creates or replaces a draft, recording the actor responsible.
    async fn write(&mut self, graph: &Self::G, actor: &str) -> Result<(), Self::Err>;

    /// Publishes the draft as the next graph version.
    async fn publish(&mut self, graph_id: I, actor: &str) -> Result<(), Self::Err>;
}

/// Reports all compared changes from `self` to `other`, or `None` if there are none.
pub trait Diff {
    /// The representation of the changes found in one comparison.
    type Item;
    /// Compares this value with `other` and returns the changes, if any.
    fn diff(&self, other: &Self) -> Option<Self::Item>;
}

/// Finds where execution of this graph first differs from another version.
pub trait ForkPoint: Graph {
    /// Returns the unique earliest changed node in `self`.
    /// Returns `None` when no nodes need execution or changes start on separate branches.
    fn fork_point(&self, other: &Self) -> Option<Self::NodeId>;

    /// Returns whether the graphs have the same node payloads and edges for execution.
    fn same_structure(&self, other: &Self) -> bool;

    /// Returns all nodes when the graphs have the same structure.
    /// With a unique fork point, returns each of its ancestors in this graph's node order.
    fn shared_nodes(&self, other: &Self) -> impl Iterator<Item = NodeRef<'_, Self>> {
        let fork_point = self.fork_point(other);
        let same_structure = fork_point.is_none() && self.same_structure(other);
        let mut pending: Vec<_> = fork_point.into_iter().collect();
        let mut ancestors = std::collections::HashSet::new();
        while let Some(node) = pending.pop() {
            for predecessor in self.incoming_edges(node) {
                if Some(predecessor) != fork_point && ancestors.insert(predecessor) {
                    pending.push(predecessor);
                }
            }
        }
        self.nodes()
            .filter(move |node| same_structure || ancestors.contains(&node.id))
    }
}
