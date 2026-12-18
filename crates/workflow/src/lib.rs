//! Workflow and agent inventory validation.

pub mod graph;

use rayflow_core::scheduler::db::GpuDevice;
use std::collections::HashSet;

/// Total host capacity available to an agent, including its active claims.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResourceCapacity {
    pub cpu_cores: u32,
    pub memory_bytes: u64,
}

/// Archive files produced by the agent for a job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JobArtifactName {
    #[default]
    #[serde(rename = "result.json")]
    Result,
    #[serde(rename = "usage.json")]
    Usage,
}

impl JobArtifactName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Result => "result.json",
            Self::Usage => "usage.json",
        }
    }
}

impl std::str::FromStr for JobArtifactName {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "result.json" => Ok(Self::Result),
            "usage.json" => Ok(Self::Usage),
            _ => Err("expected result.json or usage.json"),
        }
    }
}

/// Validates the advertised inventory and returns its total GPU memory budget.
pub fn validate_gpu_devices(devices: &[GpuDevice]) -> Result<u64, &'static str> {
    let mut names = HashSet::with_capacity(devices.len());
    let mut total = 0_u64;
    for device in devices {
        if !is_qualified_cdi_device(&device.cdi_device) {
            return Err("gpu_devices must contain qualified CDI device names");
        }
        if !names.insert(device.cdi_device.as_str()) {
            return Err("gpu_devices must have unique CDI device names");
        }
        if device.memory_bytes == 0 {
            return Err("gpu_devices must have positive memory budgets");
        }
        total = total
            .checked_add(device.memory_bytes)
            .ok_or("total GPU memory exceeds the supported limit")?;
    }
    Ok(total)
}

/// Checks the qualified CDI name accepted in agent inventories and job selectors.
///
/// Rayflow stores these names in VARCHAR(255) columns. The component grammar
/// follows the CDI qualified name parser.
pub fn is_qualified_cdi_device(device: &str) -> bool {
    if device.len() > 255 {
        return false;
    }
    let Some((kind, name)) = device.split_once('=') else {
        return false;
    };
    let Some((vendor, class)) = kind.split_once('/') else {
        return false;
    };
    valid_component(vendor, false) && valid_component(class, false) && valid_component(name, true)
}

fn valid_component(component: &str, is_device_name: bool) -> bool {
    let bytes = component.as_bytes();
    bytes.first().is_some_and(|first| {
        first.is_ascii_alphabetic() || (is_device_name && first.is_ascii_digit())
    }) && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.iter().all(|&byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'_' | b'-' | b'.')
                || (is_device_name && byte == b':')
        })
}
