//! Upgrades graph snapshots stored before the core DAG schema.

use std::{collections::HashMap, time::Duration};

use rayflow_core::graph::{
    self, Kind,
    domain::{node::Node, settings::NodeSettings},
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Deserialize)]
struct LegacyNode {
    id: Uuid,
    name: String,
    node_type: String,
    #[serde(default)]
    settings: LegacySettings,
    inputs: Vec<LegacyInput>,
    outputs: Vec<LegacyOutput>,
    #[serde(default)]
    assets: Vec<LegacyAsset>,
}

#[derive(Deserialize)]
struct LegacyInput {
    source: String,
}

#[derive(Deserialize)]
struct LegacyOutput {
    file_name: String,
    kind: Kind,
}

#[derive(Deserialize)]
struct LegacyAsset {
    file_name: String,
    asset_id: Uuid,
}

#[derive(Default, Deserialize)]
struct LegacySettings {
    config: Value,
    resource: LegacyResources,
    #[serde(with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required")]
    timeout: Duration,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    overrides: HashMap<String, LegacyOverride>,
}

#[derive(Default, Deserialize)]
struct LegacyOverride {
    annotation_match: Option<String>,
    config: Option<Value>,
    resource: Option<LegacyResources>,
    #[serde(
        default,
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::optional"
    )]
    timeout: Option<Duration>,
}

#[derive(Default, Deserialize)]
struct LegacyResources {
    cpu_cores: f64,
    memory_bytes: u64,
    gpu_memory_bytes: Option<u64>,
}

fn config_object(value: Value) -> serde_json::Map<String, Value> {
    match value {
        Value::Object(values) => values,
        _ => Default::default(),
    }
}

fn encode_resources(config: &mut serde_json::Map<String, Value>, resource: LegacyResources) {
    let millicores = resource.cpu_cores * 1000.0;
    let millicores = if (1.0..=u32::MAX as f64 * 1000.0).contains(&millicores)
        && (millicores - millicores.round()).abs() < 1e-6
    {
        millicores.round() as u64
    } else {
        0
    };
    config.insert("cpu_millicores".into(), json!(millicores));
    config.insert("memory_bytes".into(), json!(resource.memory_bytes));
    config.insert("gpu_memory_bytes".into(), json!(resource.gpu_memory_bytes));
}

pub(super) fn convert(mut graph: Value) -> Result<Value, serde_json::Error> {
    let nodes: Vec<LegacyNode> = serde_json::from_value(graph["nodes"].take())?;
    let mut producers = HashMap::new();
    for node in &nodes {
        for output in &node.outputs {
            let source = format!("{}.{}", node.name, output.file_name);
            let binding = (
                node.id,
                graph::Output {
                    name: output.file_name.clone(),
                    kind: output.kind.clone(),
                },
            );
            producers
                .entry(source)
                .and_modify(|old| *old = None)
                .or_insert(Some(binding));
        }
    }
    let nodes: Vec<_> = nodes
        .into_iter()
        .map(|node| {
            let inputs = node
                .inputs
                .iter()
                .map(|input| {
                    let (node_id, output) = producers
                        .get(&input.source)
                        .cloned()
                        .flatten()
                        .unwrap_or_else(|| {
                            (
                                Uuid::nil(),
                                graph::Output {
                                    name: input.source.clone(),
                                    kind: Kind::File,
                                },
                            )
                        });
                    graph::Input { node_id, output }
                })
                .collect();
            let mut config = config_object(node.settings.config);
            encode_resources(&mut config, node.settings.resource);
            config.insert(
                "timeout".into(),
                json!(format!("{}ms", node.settings.timeout.as_millis())),
            );

            let overrides = node
                .settings
                .overrides
                .into_iter()
                .map(|(name, settings)| {
                    let mut config = config_object(settings.config.unwrap_or_default());
                    if let Some(resource) = settings.resource {
                        encode_resources(&mut config, resource);
                    }
                    if let Some(timeout) = settings.timeout {
                        config.insert(
                            "timeout".into(),
                            json!(format!("{}ms", timeout.as_millis())),
                        );
                    }
                    config.insert(
                        "annotation_match".into(),
                        json!(settings.annotation_match.unwrap_or_default()),
                    );
                    (name, Value::Object(config))
                })
                .collect();
            Node {
                id: node.id,
                name: node.name,
                node_type: node.node_type,
                settings: NodeSettings {
                    config: Value::Object(config),
                    overrides,
                },
                inputs,
                outputs: node
                    .outputs
                    .into_iter()
                    .map(|port| graph::Output {
                        name: port.file_name,
                        kind: port.kind,
                    })
                    .collect(),
                assets: node
                    .assets
                    .into_iter()
                    .map(|asset| graph::Asset {
                        asset_name: asset.file_name,
                        asset_id: asset.asset_id,
                    })
                    .collect(),
            }
        })
        .collect();
    graph["nodes"] = serde_json::to_value(nodes)?;
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rayflow_core::graph::domain::dag::DAG;

    #[test]
    fn converts_legacy_nodes_into_core_bindings_and_flat_settings() {
        let [id, producer, consumer] = [1, 2, 3].map(Uuid::from_u128);
        let settings = json!({
            "config": {"image": "worker"},
            "resource": {"cpu_cores": 1, "memory_bytes": 512},
            "timeout": "10s",
        });
        let graph = json!({
            "id": id, "name": "workflow", "version": 1,
            "nodes": [
                {"id": producer, "name": "build.v2", "node_type": "docker", "settings": settings,
                 "inputs": [], "outputs": [{"file_name": "result.txt", "kind": "File"}]},
                {"id": consumer, "name": "consume", "node_type": "docker", "settings": settings,
                 "inputs": [{"file_name": "staged.txt", "source": "build.v2.result.txt",
                             "required": false, "format": "text/plain"}], "outputs": []},
            ],
            "edges": [[producer, consumer]],
        });

        let graph: DAG = serde_json::from_value(convert(graph).unwrap()).unwrap();
        let node = &graph.nodes[1];
        assert_eq!(node.inputs[0].node_id, producer);
        assert_eq!(node.inputs[0].output.name, "result.txt");
        assert_eq!(node.settings.config["cpu_millicores"], 1000);
        assert_eq!(node.settings.config["timeout"], "10000ms");
        assert_eq!(node.settings.config.as_object().unwrap().len(), 5);
    }
}
