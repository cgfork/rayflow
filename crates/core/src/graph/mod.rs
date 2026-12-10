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

/// Describes a graph node's execution type, settings, and artifacts.
///
/// A node declares the outputs it produces, the outputs it consumes from
/// upstream producers, and the pinned assets it mounts by name. Traversal can
/// borrow these declarations and the settings directly from the node payload.
pub trait GraphNode {
    /// Identifies the producer of an input within the enclosing graph.
    type NodeId: Id;

    /// The node's type-specific configuration, which may borrow from the payload.
    type Settings<'a>
    where
        Self: 'a;

    /// Read handle through which callers can borrow the node's configuration.
    type SettingsRef<'a>: Borrow<Self::Settings<'a>>
    where
        Self: 'a;

    /// Returns the node's display name.
    fn name(&self) -> &str;

    /// Returns the execution type used to interpret this node's settings.
    fn node_type(&self) -> &str;

    /// Borrows the node's declared file and directory outputs.
    fn outputs(&self) -> impl Iterator<Item = &'_ Output>;

    /// Borrows input declarations, each naming a producer and one of its outputs.
    fn inputs(&self) -> impl Iterator<Item = InputRef<'_, Self::NodeId>>;

    /// Iterates over pinned asset UUIDs and their requested mount names.
    fn assets(&self) -> impl Iterator<Item = AssetRef<'_>>;

    /// Returns a read handle to the settings for this node's execution type.
    fn settings(&self) -> Self::SettingsRef<'_>;
}

/// Traverses and edits the nodes and directed dependencies of a versioned graph.
///
/// An edge `(from, to)` makes `from` a direct predecessor of `to`. Artifact
/// declarations live in the node payloads and can be inspected through
/// [`GraphNode`]. Use [`is_acyclic`](Self::is_acyclic) to check a graph before
/// using it as a DAG, including after making structural edits.
pub trait Graph {
    /// Logical graph identity shared by its published versions.
    type GraphId: Id;

    /// Node identity used by lookups, dependency edges, and input declarations.
    type NodeId: Id;

    /// Payload exposed for the lifetime of a graph borrow.
    type NodeData<'graph>: GraphNode<NodeId = Self::NodeId>
    where
        Self: 'graph;

    /// Read handle that can be converted into a payload reference tied to the graph borrow.
    type NodeDataRef<'graph>: Borrow<Self::NodeData<'graph>> + Into<&'graph Self::NodeData<'graph>>
    where
        Self: 'graph;

    /// Write handle that can mutably borrow a node payload.
    type NodeDataMut<'graph>: BorrowMut<Self::NodeData<'graph>>
    where
        Self: 'graph;

    /// Returns the logical graph identifier, independent of its version.
    fn graph_id(&self) -> Self::GraphId;

    /// Returns the version number of this graph snapshot.
    fn version(&self) -> u64;

    /// Iterates over node identifiers and read handles in the graph's node order.
    fn nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>>;

    /// Iterates over node identifiers and write handles to their payloads.
    fn nodes_mut(&mut self) -> impl Iterator<Item = NodeMut<'_, Self>>;

    /// Iterates over dependencies as `(predecessor, successor)` node ID pairs.
    fn edges(&self) -> impl Iterator<Item = (Self::NodeId, Self::NodeId)>;

    /// Pairs each declared output with the ID of the node that produces it.
    ///
    /// Visits nodes in [`nodes`](Self::nodes) order and borrows each node's outputs
    /// in the order returned by [`GraphNode::outputs`].
    fn declared_outputs(&self) -> impl Iterator<Item = (Self::NodeId, &Output)> {
        self.nodes().flat_map(|node| {
            let id = node.id;
            let data: &Self::NodeData<'_> = node.data.into();
            data.outputs().map(move |output| (id, output))
        })
    }

    /// Removes the directed dependency from `from` to `to`.
    fn delete_edge(&mut self, from: Self::NodeId, to: Self::NodeId);

    /// Adds a directed dependency with `from` as the predecessor of `to`.
    fn add_edge(&mut self, from: Self::NodeId, to: Self::NodeId);

    /// Removes the node and all dependencies that have it as either endpoint.
    fn delete_node(&mut self, node_id: Self::NodeId);

    /// Inserts a node payload. Add its dependency edges through [`add_edge`](Self::add_edge).
    fn add_node<'graph>(&mut self, node: Self::NodeData<'graph>)
    where
        Self: 'graph;

    /// Finds a node by ID and returns its read handle, or `None` if it is absent.
    fn node(&self, node_id: Self::NodeId) -> Option<NodeRef<'_, Self>> {
        self.nodes().find(|node| node.id == node_id)
    }

    /// Returns nodes with zero incoming edges in the graph's node order.
    fn root_nodes(&self) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.nodes().filter_map(move |node| {
            if self.in_degree(node.id) == 0 {
                Some(node)
            } else {
                None
            }
        })
    }

    /// Follows incoming edges to the existing direct predecessors of `node_id`.
    /// Iteration follows edge order.
    fn predecessors(&self, node_id: Self::NodeId) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.edges().filter_map(
            move |(from, to)| {
                if to == node_id { self.node(from) } else { None }
            },
        )
    }

    /// Follows outgoing edges to the existing direct successors of `node_id`.
    /// Iteration follows edge order.
    fn successors(&self, node_id: Self::NodeId) -> impl Iterator<Item = NodeRef<'_, Self>> {
        self.edges().filter_map(
            move |(from, to)| {
                if from == node_id { self.node(to) } else { None }
            },
        )
    }

    /// Yields the source ID of each edge targeting `node_id`, in edge order.
    fn incoming_edges(&self, node_id: Self::NodeId) -> impl Iterator<Item = Self::NodeId> {
        self.edges().filter_map(
            move |(from, to)| {
                if to == node_id { Some(from) } else { None }
            },
        )
    }

    /// Yields the target ID of each edge leaving `node_id`, in edge order.
    fn outgoing_edges(&self, node_id: Self::NodeId) -> impl Iterator<Item = Self::NodeId> {
        self.edges().filter_map(
            move |(from, to)| {
                if from == node_id { Some(to) } else { None }
            },
        )
    }

    /// Counts the edges whose target is `node_id`.
    fn in_degree(&self, node_id: Self::NodeId) -> usize {
        self.incoming_edges(node_id).count()
    }

    /// Counts the edges whose source is `node_id`.
    fn out_degree(&self, node_id: Self::NodeId) -> usize {
        self.outgoing_edges(node_id).count()
    }

    /// Checks for directed cycles across all components, including self-loops.
    ///
    /// Each endpoint returned by [`edges`](Self::edges) participates in the check.
    /// Empty graphs and isolated nodes are acyclic.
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

    /// Borrows outputs that no node declares as an input.
    ///
    /// A reference matches the producer ID, output name, and artifact kind.
    /// The result preserves the order of [`declared_outputs`](Self::declared_outputs).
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

/// Exposes a wrapped graph through the [`Graph`] trait.
///
/// [`AsRef`] and [`AsMut`] must refer to the same underlying graph. The blanket
/// implementation forwards the required [`Graph`] methods through those borrows.
pub trait AsGraph: AsRef<Self::Target> + AsMut<Self::Target> {
    /// The target graph, which supplies the wrapper's identifiers and payload types.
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

/// Reads published snapshots of versioned graphs.
///
/// `I` identifies the logical graph. Each snapshot is addressed by that ID
/// and a version number. Methods borrow the store mutably so an implementation
/// can use a database executor or another stateful backend.
#[allow(async_fn_in_trait)]
pub trait GraphStore<I: Id> {
    /// The graph snapshot returned by the store, with `I` as its graph ID type.
    type G: Graph<GraphId = I>;

    /// Error returned by store operations, including draft operations when supported.
    type Err: std::error::Error;

    /// Lists published snapshots in descending cursor order.
    ///
    /// Supply `graph_id` to restrict the page to versions of that graph. Pass
    /// [`Page::next_cursor`] as the next request's exclusive `before` cursor,
    /// using the same store and filter for subsequent pages.
    async fn graphs(
        &mut self,
        page: PageRequest,
        graph_id: Option<I>,
    ) -> Result<Page<Self::G>, Self::Err>;

    /// Loads the exact requested version, or the highest published version when
    /// `version` is `None`. Returns an error if the requested snapshot is absent.
    async fn load(&mut self, graph_id: I, version: Option<u64>) -> Result<Self::G, Self::Err>;
}

/// Manages the editable draft for each logical graph.
///
/// Use the graph ID to read or replace the working copy. Publishing stores a
/// snapshot under the next version so it can be loaded through [`GraphStore`].
#[allow(async_fn_in_trait)]
pub trait DraftGraphStore<I: Id>: GraphStore<I> {
    /// Lists editable drafts in descending cursor order.
    /// Pass [`Page::next_cursor`] as the next request's exclusive `before` cursor.
    async fn list(&mut self, page: PageRequest) -> Result<Page<Self::G>, Self::Err>;

    /// Reads the draft by graph ID. Returns an error if that draft is absent.
    async fn read(&mut self, graph_id: I) -> Result<Self::G, Self::Err>;

    /// Stores the supplied graph as the current draft for its graph ID.
    /// Records `actor` as the author of the write.
    async fn write(&mut self, graph: &Self::G, actor: &str) -> Result<(), Self::Err>;

    /// Publishes the current draft as the next immutable version for `graph_id`.
    /// Records `actor` as the publisher and returns an error if the draft is absent.
    async fn publish(&mut self, graph_id: I, actor: &str) -> Result<(), Self::Err>;
}

/// Describes changes between two values of the same type.
///
/// The comparison is directional. `self` is the earlier value and `other`
/// is the later one. Implementations choose the fields to compare and how to
/// represent their differences.
pub trait Diff {
    /// A comparison result, such as a before-and-after pair or a list of changes.
    type Item;

    /// Returns the changes from `self` to `other`, or `None` if the compared data is equal.
    fn diff(&self, other: &Self) -> Option<Self::Item>;
}

/// Compares execution structure across graph versions using stable node IDs.
///
/// `self` is the current graph and `other` is the previous one. Dependency
/// order determines which changed node comes first. For [`domain::dag::DAG`],
/// execution structure consists of node IDs, names, types, artifact declarations,
/// and directed edges.
pub trait ForkPoint: Graph {
    /// Returns the ID of the unique earliest execution change in `self`.
    ///
    /// A change is earliest if it has no changed ancestor. Returns `None` if
    /// there is no candidate in `self` or multiple independent candidates remain.
    fn fork_point(&self, other: &Self) -> Option<Self::NodeId>;

    /// Returns whether both versions have equivalent execution structure.
    fn same_structure(&self, other: &Self) -> bool;

    /// Returns the nodes of `self` whose execution precedes the fork point.
    ///
    /// Equivalent graphs yield every node. With a unique fork point, the
    /// iterator yields its direct and transitive predecessors in node order.
    /// Structural changes without a unique fork point yield an empty iterator.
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
