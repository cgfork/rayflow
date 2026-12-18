//! Owned types and validation for UUID-addressed graphs and their nodes.

pub mod dag;
#[path = "settings/docker.rs"]
pub mod docker;
pub mod node;
pub mod settings;

use std::{collections::HashSet, time::Duration};

use cel_core::CelType;
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::{
    ValueSignedDurationExt,
    graph::{Graph, cel::compile_annotation},
};

use self::{dag::DAG, node::Node};
pub use docker::DockerSettings;

/// Validates the structure, artifact declarations, and settings of a publishable DAG.
pub fn validate(graph: &DAG) -> Result<(), String> {
    let ids: HashSet<_> = graph.nodes.iter().map(|node| node.id).collect();
    let names: HashSet<_> = graph.nodes.iter().map(|node| node.name.as_str()).collect();
    if graph.name.trim().is_empty()
        || ids.len() != graph.nodes.len()
        || names.len() != graph.nodes.len()
        || names.iter().any(|name| name.trim().is_empty())
        || ids.contains(&Uuid::nil())
        || graph
            .nodes
            .iter()
            .any(|node| node.node_type.trim().is_empty())
        || graph
            .edges
            .iter()
            .any(|(from, to)| !ids.contains(from) || !ids.contains(to))
        || graph.edges.iter().copied().collect::<HashSet<_>>().len() != graph.edges.len()
        || !graph.is_acyclic()
        || graph.root_nodes().count() != 1
    {
        return Err("invalid graph identity or dependencies".into());
    }
    for node in &graph.nodes {
        validate_assets(node)?;
        let mut upstream = HashSet::new();
        let mut pending = vec![node.id];
        while let Some(id) = pending.pop() {
            pending.extend(
                graph
                    .incoming_edges(id)
                    .filter(|from| upstream.insert(*from)),
            );
        }
        let mut paths = HashSet::new();
        for binding in &node.inputs {
            let name = &binding.output.name;
            if !paths.insert(name)
                || !is_relative_artifact_path(name)
                || !upstream.contains(&binding.node_id)
                || !graph
                    .node(binding.node_id)
                    .is_some_and(|p| p.data.outputs.contains(&binding.output))
            {
                return Err(format!("{}: invalid input {name}", node.name));
            }
        }
        paths.clear();
        if node
            .outputs
            .iter()
            .any(|port| !is_relative_artifact_path(&port.name) || !paths.insert(&port.name))
        {
            return Err(format!("{}: invalid output path", node.name));
        }
        let validate_config = |config: &Value| {
            let duration = config["timeout"]
                .as_millis()
                .filter(|value| *value > 0)
                .filter(|value| {
                    Timestamp::now()
                        .checked_add(Duration::from_millis(*value))
                        .is_ok()
                });
            if duration.is_none() {
                return Err(format!("{}: invalid timeout", node.name));
            }
            DockerSettings::deserialize(config)
                .map(|_| ())
                .map_err(|error| format!("{}: {error}", node.name))
        };
        validate_config(&node.settings.config)?;
        for (name, config) in &node.settings.overrides {
            let expression = config["annotation_match"].as_str().unwrap_or_default();
            if name == "default" || name.is_empty() || name.len() > 255 || name.ends_with(' ') {
                return Err(format!("{}: invalid override {name}", node.name));
            }
            if expression.len() > 255 {
                return Err(format!(
                    "{}: override {name} expression exceeds 255 bytes",
                    node.name
                ));
            }
            if !expression.trim().is_empty() {
                let ast = compile_annotation(expression.trim())
                    .map_err(|error| format!("{}: invalid override {name}: {error}", node.name))?;
                if ast.result_type() != Some(&CelType::Bool) {
                    return Err(format!(
                        "{}: override {name} expression must return a boolean",
                        node.name
                    ));
                }
            }
            let mut effective = node.settings.config.clone();
            merge(&mut effective, config.clone());
            validate_config(&effective).map_err(|error| format!("override {name}: {error}"))?;
        }
    }
    Ok(())
}

/// Validates the names and IDs of assets mounted by a node.
pub fn validate_assets(node: &Node) -> Result<(), String> {
    let mut names = HashSet::new();
    for asset in &node.assets {
        if !is_relative_artifact_path(&asset.asset_name)
            || asset.asset_id.is_nil()
            || !names.insert(asset.asset_name.as_str())
        {
            return Err(format!("{}: invalid asset {}", node.name, asset.asset_name));
        }
    }
    for &name in &names {
        if name
            .match_indices('/')
            .any(|(index, _)| names.contains(&name[..index]))
        {
            return Err(format!("{}: overlapping asset path {name}", node.name));
        }
    }
    Ok(())
}

fn is_relative_artifact_path(path: &str) -> bool {
    !path.contains('\\')
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != ".." && !part.contains(':'))
}

/// Merges a named settings override into its base configuration.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Input, Kind, Output};
    use serde_json::json;

    fn chain() -> DAG {
        let nodes = ["source", "middle", "target"]
            .into_iter()
            .map(|name| Node {
                id: Uuid::new_v4(),
                name: name.into(),
                node_type: "docker".into(),
                settings: settings::NodeSettings {
                    config: json!({
                        "image": "worker",
                        "cpu_millicores": 1000,
                        "memory_bytes": 1024,
                        "timeout": "1s"
                    }),
                    ..Default::default()
                },
                inputs: vec![],
                outputs: vec![],
                assets: vec![],
            })
            .collect::<Vec<_>>();
        DAG {
            name: "pipeline".into(),
            edges: vec![(nodes[0].id, nodes[1].id), (nodes[1].id, nodes[2].id)],
            nodes,
            ..Default::default()
        }
    }

    #[test]
    fn rejects_invalid_dependencies() {
        let graph = chain();
        assert_eq!(validate(&graph), Ok(()));
        let (source, target) = (graph.nodes[0].id, graph.nodes[2].id);
        for edge in [(target, source), (source, Uuid::nil()), graph.edges[0]] {
            let mut invalid = graph.clone();
            invalid.edges.push(edge);
            assert!(validate(&invalid).is_err());
        }
        let mut invalid = graph;
        invalid.edges.pop();
        assert!(validate(&invalid).is_err());
    }

    #[test]
    fn inputs_must_match_a_declared_upstream_output() {
        let mut graph = chain();
        let output = Output {
            name: "result/data".into(),
            kind: Kind::File,
        };
        graph.nodes[0].outputs.push(output.clone());
        let source = graph.nodes[0].id;
        graph.nodes[2].inputs.push(Input {
            node_id: source,
            output,
        });
        assert_eq!(validate(&graph), Ok(()));
        graph.nodes[2].inputs[0].output.kind = Kind::Directory;
        assert_eq!(
            validate(&graph),
            Err("target: invalid input result/data".into())
        );
    }
}
