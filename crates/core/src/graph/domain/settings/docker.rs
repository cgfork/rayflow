//! Docker execution fields in a node's effective configuration.

use serde::{Deserialize, Deserializer, Serialize, de};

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
    pub cpu_millicores: u64,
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
            "cpu_millicores": 250,
            "memory_bytes": 4096,
            "gpu_memory_bytes": 1024
        });
        let settings = DockerSettings::deserialize(&config).unwrap();
        assert_eq!(settings.cpu_millicores, 250);
        assert_eq!(settings.memory_bytes, 4096);
        assert_eq!(settings.gpu_memory_bytes, 1024);
        assert_eq!(serde_json::to_value(settings).unwrap(), config);
    }

    #[test]
    fn cpu_only_resources_omit_gpu_memory() {
        let config = json!({"image": "worker", "cpu_millicores": u64::MAX, "memory_bytes": 1024});
        let settings = DockerSettings::deserialize(&config).unwrap();
        assert_eq!(settings.cpu_millicores, u64::MAX);
        assert_eq!(settings.gpu_memory_bytes, 0);
        assert_eq!(serde_json::to_value(settings).unwrap(), config);
    }

    #[test]
    fn rejects_missing_zero_and_malformed_resources() {
        for mut config in [
            json!({}),
            json!({"cpu_millicores": 1000}),
            json!({"cpu_millicores": 1000, "resource": {"memory_bytes": 4096}}),
            json!({"cpu_cores": 1, "memory_bytes": 1}),
            json!({"cpu_millicores": 0, "memory_bytes": 1}),
            json!({"cpu_millicores": 250.5, "memory_bytes": 1}),
            json!({"cpu_millicores": -1, "memory_bytes": 1}),
            json!({"cpu_millicores": 1000, "memory_bytes": 0}),
            json!({"cpu_millicores": 1000, "memory_bytes": -1}),
            json!({"cpu_millicores": 1000, "memory_bytes": 1, "gpu_memory_bytes": 0}),
            json!({"cpu_millicores": 1000, "memory_bytes": 1, "gpu_memory_bytes": "1"}),
        ] {
            config["image"] = json!("worker");
            assert!(DockerSettings::deserialize(&config).is_err(), "{config}");
        }
    }

    #[test]
    fn rejects_invalid_container_fields() {
        let mut config = json!({"cpu_millicores": 1000, "memory_bytes": 1024});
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
