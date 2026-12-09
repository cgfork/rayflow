use std::collections::{BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::graph::{
    Diff,
    diff::{field_diffs, value_diff},
};

/// Base execution settings and named overrides for a node.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeSettings {
    pub config: Value,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub overrides: HashMap<String, Value>,
}

/// A named override change. An absent field indicates a missing key, while
/// a present JSON null is an explicit override value.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct OverrideDiff {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<Value>,
}

/// Changes to the base configuration and named overrides.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "field", content = "change", rename_all = "snake_case")]
pub enum NodeSettingsDiff {
    Config((Value, Value)),
    Overrides(Vec<OverrideDiff>),
}

impl Diff for NodeSettings {
    type Item = Vec<NodeSettingsDiff>;

    fn diff(&self, other: &Self) -> Option<Self::Item> {
        let names: BTreeSet<_> = self
            .overrides
            .keys()
            .chain(other.overrides.keys())
            .collect();
        let overrides: Vec<_> = names
            .into_iter()
            .filter_map(|name| {
                let before = self.overrides.get(name);
                let after = other.overrides.get(name);
                (before != after).then(|| OverrideDiff {
                    name: name.clone(),
                    before: before.cloned(),
                    after: after.cloned(),
                })
            })
            .collect();

        field_diffs([
            value_diff(&self.config, &other.config).map(NodeSettingsDiff::Config),
            (!overrides.is_empty()).then_some(NodeSettingsDiff::Overrides(overrides)),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn override_changes_are_sorted_and_distinguish_missing_keys_from_json_null() {
        let before = serde_json::from_value::<NodeSettings>(json!({
            "config": {}, "overrides": {"z": null, "same": 1, "b": false}
        }))
        .unwrap();
        let after = serde_json::from_value::<NodeSettings>(json!({
            "config": {}, "overrides": {"same": 1, "b": true, "a": null}
        }))
        .unwrap();
        assert_eq!(before.diff(&before), None);
        assert_eq!(
            serde_json::to_value(before.diff(&after).unwrap()).unwrap(),
            json!([{
                "field": "overrides",
                "change": [
                    {"name": "a", "after": null},
                    {"name": "b", "before": false, "after": true},
                    {"name": "z", "before": null}
                ]
            }])
        );
    }
}
