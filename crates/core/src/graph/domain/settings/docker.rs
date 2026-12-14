//! Docker execution fields in a node's effective configuration.

use std::borrow::Cow;

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;

/// Decoded after merging overrides. The dispatcher retains the original JSON
/// for extension fields and takes the lease from the selected node config.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DockerSettings {
    #[serde(deserialize_with = "image")]
    pub image: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub command: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub env: Option<Vec<String>>,
    #[serde(deserialize_with = "positive")]
    pub cpu_cores: u32,
    #[serde(deserialize_with = "positive")]
    pub memory_bytes: u64,
    /// Zero when the node does not request a GPU.
    #[serde(
        default,
        deserialize_with = "gpu_memory",
        skip_serializing_if = "is_zero"
    )]
    pub gpu_memory_bytes: u64,
}

/// Older published configs nested resource fields. Fill only missing keys,
/// leaving the selected configuration intact for the job snapshot.
pub(crate) fn flatten_legacy_resources(config: &Value) -> Cow<'_, Value> {
    let mut flat = Cow::Borrowed(config);
    if let Some(resource) = config.get("resource") {
        for key in ["cpu_cores", "memory_bytes", "gpu_memory_bytes"] {
            if config.get(key).is_none()
                && let Some(value) = resource.get(key)
            {
                flat.to_mut()[key] = value.clone();
            }
        }
    }
    flat
}

fn positive<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + From<u8> + PartialEq,
{
    let value = T::deserialize(deserializer)?;
    if value == T::from(0) {
        return Err(de::Error::custom("resource requirement must be positive"));
    }
    Ok(value)
}

fn gpu_memory<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    match Option::<u64>::deserialize(deserializer)? {
        Some(0) => Err(de::Error::custom("GPU memory request must be positive")),
        bytes => Ok(bytes.unwrap_or_default()),
    }
}

fn is_zero(bytes: &u64) -> bool {
    *bytes == 0
}

fn image<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let image = String::deserialize(deserializer)?;
    if image.trim().is_empty() {
        return Err(de::Error::custom("Docker image must not be blank"));
    }
    Ok(image)
}

// The agent accepts omitted fields but requires a concrete value when supplied.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decodes_docker_fields_and_resource_reservations() {
        let config = json!({
            "image": "worker:1",
            "command": ["run", "--verbose"],
            "env": ["MODE=batch"],
            "cpu_cores": 2,
            "memory_bytes": 4096,
            "gpu_memory_bytes": 1024
        });
        let settings = DockerSettings::deserialize(&config).unwrap();
        assert_eq!(settings.cpu_cores, 2);
        assert_eq!(settings.memory_bytes, 4096);
        assert_eq!(settings.gpu_memory_bytes, 1024);
        assert_eq!(serde_json::to_value(settings).unwrap(), config);
    }

    #[test]
    fn cpu_only_resources_omit_gpu_memory() {
        let config = json!({"image": "worker", "cpu_cores": 1, "memory_bytes": 1024});
        let settings = DockerSettings::deserialize(&config).unwrap();
        assert_eq!(settings.gpu_memory_bytes, 0);
        assert_eq!(serde_json::to_value(settings).unwrap(), config);
    }

    #[test]
    fn flat_overrides_can_inherit_legacy_resources() {
        let config = json!({
            "image": "worker",
            "resource": {"cpu_cores": 1, "memory_bytes": 4096},
            "cpu_cores": 2,
            "gpu_memory_bytes": 1024,
        });
        let flat = flatten_legacy_resources(&config);
        let settings = DockerSettings::deserialize(flat.as_ref()).unwrap();
        assert_eq!(settings.cpu_cores, 2);
        assert_eq!(settings.memory_bytes, 4096);
        assert_eq!(settings.gpu_memory_bytes, 1024);
        assert!(config.get("memory_bytes").is_none());
    }

    #[test]
    fn rejects_missing_zero_and_malformed_resources() {
        for mut config in [
            json!({}),
            json!({"cpu_cores": 1}),
            json!({"cpu_cores": 0, "memory_bytes": 1}),
            json!({"cpu_cores": 4294967296_u64, "memory_bytes": 1}),
            json!({"cpu_cores": 1, "memory_bytes": 0}),
            json!({"cpu_cores": 1, "memory_bytes": -1}),
            json!({"cpu_cores": 1, "memory_bytes": 1, "gpu_memory_bytes": 0}),
            json!({"cpu_cores": 1, "memory_bytes": 1, "gpu_memory_bytes": "1"}),
        ] {
            config["image"] = json!("worker");
            assert!(DockerSettings::deserialize(&config).is_err(), "{config}");
        }
    }

    #[test]
    fn rejects_invalid_container_fields() {
        let mut config = json!({"cpu_cores": 1, "memory_bytes": 1024});
        assert!(DockerSettings::deserialize(&config).is_err());
        config["image"] = json!("worker");
        assert!(DockerSettings::deserialize(&config).is_ok());
        for (key, value) in [
            ("image", json!("   ")),
            ("command", json!("run")),
            ("command", json!([1])),
            ("env", json!({"MODE": "batch"})),
            ("env", json!(null)),
        ] {
            let mut invalid = config.clone();
            invalid[key] = value;
            assert!(DockerSettings::deserialize(&invalid).is_err(), "{key}");
        }
    }
}
