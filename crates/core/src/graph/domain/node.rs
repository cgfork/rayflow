use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::settings::NodeSettings;
use crate::graph::{Asset, AssetRef, Diff, GraphNode, Input, InputRef, Output, diff::field_diffs};

/// A task in a graph. Each input identifies its producer by node UUID.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Node {
    pub id: Uuid,
    pub name: String,
    pub node_type: String,
    #[serde(default)]
    pub settings: NodeSettings,
    pub inputs: Vec<Input<Uuid>>,
    pub outputs: Vec<Output>,
    #[serde(default)]
    pub assets: Vec<Asset>,
}

impl GraphNode for Node {
    type NodeId = Uuid;
    type Settings<'a> = NodeSettings;
    type SettingsRef<'a> = &'a NodeSettings;

    fn name(&self) -> &str {
        &self.name
    }

    fn node_type(&self) -> &str {
        &self.node_type
    }

    fn outputs(&self) -> impl Iterator<Item = &Output> {
        self.outputs.iter()
    }

    fn inputs(&self) -> impl Iterator<Item = InputRef<'_, Uuid>> {
        self.inputs.iter().map(|input| InputRef {
            node_id: input.node_id,
            output: &input.output,
        })
    }

    fn assets(&self) -> impl Iterator<Item = AssetRef<'_>> {
        self.assets.iter().map(|asset| AssetRef {
            asset_name: &asset.asset_name,
            asset_id: asset.asset_id,
        })
    }

    fn settings(&self) -> &NodeSettings {
        &self.settings
    }
}

impl std::fmt::Display for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({})", self.name, self.id)
    }
}

/// A changed node field, including settings and individual artifact declarations.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum NodeDiff {
    Id((Uuid, Uuid)),
    Name((String, String)),
    NodeType((String, String)),
    Settings(<NodeSettings as Diff>::Item),
    Inputs(<Vec<Input<Uuid>> as Diff>::Item),
    Outputs(<Vec<Output> as Diff>::Item),
    Assets(<Vec<Asset> as Diff>::Item),
}

impl Diff for Node {
    type Item = Vec<NodeDiff>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        field_diffs([
            self.id.diff(&other.id).map(NodeDiff::Id),
            self.name.diff(&other.name).map(NodeDiff::Name),
            self.node_type
                .diff(&other.node_type)
                .map(NodeDiff::NodeType),
            self.settings.diff(&other.settings).map(NodeDiff::Settings),
            self.inputs.diff(&other.inputs).map(NodeDiff::Inputs),
            self.outputs.diff(&other.outputs).map(NodeDiff::Outputs),
            self.assets.diff(&other.assets).map(NodeDiff::Assets),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{
        Kind,
        diff::{AssetDiff, InputDiff, OutputDiff, VecDiff},
        domain::settings::NodeSettingsDiff,
    };
    use serde_json::json;

    #[test]
    fn node_diff_includes_settings_and_indexed_artifact_changes() {
        let [old_id, new_id] = [1, 2].map(Uuid::from_u128);
        let output = Output {
            name: "report".into(),
            kind: Kind::File,
        };
        let asset = Asset {
            asset_name: "params".into(),
            asset_id: old_id,
        };
        let before = Node {
            id: old_id,
            name: "build".into(),
            node_type: "shell".into(),
            settings: NodeSettings::default(),
            inputs: vec![Input {
                node_id: old_id,
                output: output.clone(),
            }],
            outputs: vec![output.clone()],
            assets: vec![asset.clone()],
        };
        let mut after = before.clone();
        after.id = new_id;
        after.name = "publish".into();
        after.node_type = "docker".into();
        after.settings.config = json!({"image": "alpine"});
        after.inputs[0].node_id = new_id;
        after.inputs[0].output.kind = Kind::Directory;
        after.inputs[0].output.name = "archive".into();
        after.outputs.clear();
        after.assets[0].asset_name = "config".into();
        after.assets[0].asset_id = new_id;
        after.assets.push(asset.clone());

        assert_eq!(before.diff(&before), None);
        assert_eq!(
            before.diff(&after),
            Some(vec![
                NodeDiff::Id((old_id, new_id)),
                NodeDiff::Name(("build".into(), "publish".into())),
                NodeDiff::NodeType(("shell".into(), "docker".into())),
                NodeDiff::Settings(vec![NodeSettingsDiff::Config((
                    json!(null),
                    json!({"image": "alpine"})
                ))]),
                NodeDiff::Inputs(vec![VecDiff::Changed {
                    index: 0,
                    changes: vec![
                        InputDiff::NodeId((old_id, new_id)),
                        InputDiff::Output(vec![
                            OutputDiff::Name(("report".into(), "archive".into())),
                            OutputDiff::Kind((Kind::File, Kind::Directory)),
                        ]),
                    ]
                }]),
                NodeDiff::Outputs(vec![VecDiff::Removed {
                    index: 0,
                    value: output
                }]),
                NodeDiff::Assets(vec![
                    VecDiff::Changed {
                        index: 0,
                        changes: vec![
                            AssetDiff::AssetName(("params".into(), "config".into())),
                            AssetDiff::AssetId((old_id, new_id)),
                        ]
                    },
                    VecDiff::Added {
                        index: 1,
                        value: asset
                    },
                ]),
            ])
        );
    }
}
