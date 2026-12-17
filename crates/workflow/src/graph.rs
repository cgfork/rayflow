//! Publication and asset validation.

use std::{collections::HashSet, sync::LazyLock, time::Duration};

use catalog::path::validate_relative_path;
use cel_core::{CelType, Env};
use jiff::Timestamp;
use rayflow_core::{
    ValueSignedDurationExt,
    graph::{
        self, Graph,
        domain::{DockerSettings, dag::DAG, node::Node},
    },
};
use serde_json::Value;
use uuid::Uuid;

static ANNOTATIONS: LazyLock<Env> = LazyLock::new(|| {
    Env::with_standard_library().with_variable(
        "annotations",
        CelType::map(CelType::String, CelType::String),
    )
});

pub fn validate_assets(node: &Node) -> Result<(), String> {
    let mut names = HashSet::new();
    for asset in &node.assets {
        if validate_relative_path(&asset.asset_name).is_err()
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
                || validate_relative_path(name).is_err()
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
            .any(|port| validate_relative_path(&port.name).is_err() || !paths.insert(&port.name))
        {
            return Err(format!("{}: invalid output path", node.name));
        }
        let validate_config = |config: Value| {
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
            serde_json::from_value::<DockerSettings>(config)
                .map(|_| ())
                .map_err(|error| format!("{}: {error}", node.name))
        };
        validate_config(node.settings.config.clone())?;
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
                let ast = ANNOTATIONS
                    .compile(expression.trim())
                    .map_err(|error| format!("{}: invalid override {name}: {error}", node.name))?;
                if ast.result_type() != Some(&CelType::Bool) {
                    return Err(format!(
                        "{}: override {name} expression must return a boolean",
                        node.name
                    ));
                }
            }
            let mut effective = node.settings.config.clone();
            graph::db::merge(&mut effective, config.clone());
            validate_config(effective).map_err(|error| format!("override {name}: {error}"))?;
        }
    }
    Ok(())
}
