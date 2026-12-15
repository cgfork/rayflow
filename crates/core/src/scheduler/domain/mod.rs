use std::collections::HashMap;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::scheduler::db::{GpuDevice, Status};

/// A job an agent receives or tracks while executing a logical task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Job {
    /// Stable job identifier used to report execution outcomes.
    pub id: Uuid,
    /// Identifier of the graph that owns the task.
    pub graph_id: Uuid,
    /// Published graph version used by the node run.
    pub version: u64,
    /// Identifier of the node within that graph.
    pub node_id: Uuid,
    /// Identifier of the logical task that produced this job.
    pub task_id: Uuid,
    /// Canonical resource tier shared by jobs that reserve the same resources.
    pub spec: String,
    #[serde(default)]
    pub priority: i32,
    /// Current state in the job lifecycle.
    pub status: Status,
    /// Effective node configuration, when included in the job payload.
    /// Reclaimed jobs omit it.
    pub config: Option<Value>,
    /// CPU reserved by the job, in millicores.
    pub required_cpu_millicores: u64,
    /// Host memory the job requires, in bytes.
    pub required_memory_bytes: u64,
    /// GPU memory the job requires, in bytes.
    pub required_gpu_memory_bytes: u64,
    /// Container Device Interface (CDI) name of the assigned GPU, if any.
    pub assigned_gpu_cde_device: Option<String>,
    /// Time when the job's execution lease expires, if an expiry is set.
    pub expired_at: Option<Timestamp>,
    /// Time when the job was created.
    pub created_at: Timestamp,
    /// Time when the job record was last updated.
    pub updated_at: Timestamp,
}

/// An execution agent's advertised capacity and active job assignments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Agent {
    /// Stable identifier used to claim jobs and report their outcomes.
    pub id: Uuid,
    /// Total CPU capacity in cores before subtracting active jobs.
    pub cpu_cores: u32,
    /// Total host memory budget in bytes before subtracting active jobs.
    pub memory_bytes: u64,
    /// Aggregate GPU memory budget in bytes before subtracting active jobs.
    pub gpu_memory_bytes: u64,
    /// Advertised GPU devices and their individual memory budgets.
    pub gpu_devices: Vec<GpuDevice>,
    /// Jobs whose resource requirements count against the agent's capacity.
    pub active_jobs: Vec<Job>,
    /// Time when the agent was first observed.
    pub first_seen_at: Timestamp,
    /// Time when the agent was most recently observed.
    pub last_seen_at: Timestamp,
}

impl Agent {
    /// Returns the CPU cores left after active job reservations, with a minimum of zero.
    pub fn available_cpu_cores(&self) -> u32 {
        (self.available_cpu_millicores() / 1000) as u32
    }

    /// Returns the CPU left after active job reservations, in millicores.
    pub fn available_cpu_millicores(&self) -> u64 {
        self.active_jobs
            .iter()
            .fold(u64::from(self.cpu_cores) * 1000, |available, job| {
                available.saturating_sub(job.required_cpu_millicores)
            })
    }

    /// Returns the host memory bytes left after active job reservations, with a minimum of zero.
    pub fn available_memory_bytes(&self) -> u64 {
        self.memory_bytes.saturating_sub(
            self.active_jobs
                .iter()
                .map(|j| j.required_memory_bytes)
                .sum::<u64>(),
        )
    }

    /// Returns the aggregate GPU memory bytes left after active job reservations,
    /// with a minimum of zero.
    pub fn available_gpu_memory_bytes(&self) -> u64 {
        self.gpu_memory_bytes.saturating_sub(
            self.active_jobs
                .iter()
                .map(|j| j.required_gpu_memory_bytes)
                .sum::<u64>(),
        )
    }

    /// Yields each advertised GPU in order with its remaining memory budget.
    ///
    /// Subtracts reservations only from jobs assigned to that device and
    /// includes devices with zero bytes remaining.
    pub fn available_gpu_devices(&self) -> impl Iterator<Item = GpuDevice> {
        self.gpu_devices.iter().map(|device| {
            let available = device.memory_bytes.saturating_sub(
                self.active_jobs
                    .iter()
                    .map(|j| {
                        if let Some(assigned_device) = &j.assigned_gpu_cde_device {
                            if assigned_device == device.cdi_device.as_str() {
                                j.required_gpu_memory_bytes
                            } else {
                                0
                            }
                        } else {
                            0
                        }
                    })
                    .sum::<u64>(),
            );
            GpuDevice {
                cdi_device: device.cdi_device.clone(),
                memory_bytes: available,
            }
        })
    }

    /// Returns the remaining CPU millicores, host memory bytes, aggregate GPU memory
    /// bytes, and per-device GPU memory budgets, in that order.
    ///
    /// Accounts for active jobs in one pass and floors each remaining budget at
    /// zero. Per-device budgets follow the advertised device order.
    pub fn available_resources(&self) -> (u64, u64, u64, Vec<GpuDevice>) {
        let mut cpu_millicores = u64::from(self.cpu_cores) * 1000;
        let mut memory_bytes = self.memory_bytes;
        let mut gpu_memory_bytes = self.gpu_memory_bytes;
        let mut reserved_by_device: HashMap<&str, u64> = HashMap::new();

        for job in &self.active_jobs {
            cpu_millicores = cpu_millicores.saturating_sub(job.required_cpu_millicores);
            memory_bytes = memory_bytes.saturating_sub(job.required_memory_bytes);
            gpu_memory_bytes = gpu_memory_bytes.saturating_sub(job.required_gpu_memory_bytes);
            if let Some(device) = job.assigned_gpu_cde_device.as_deref() {
                let reserved = reserved_by_device.entry(device).or_default();
                *reserved = reserved.saturating_add(job.required_gpu_memory_bytes);
            }
        }

        let gpu_devices = self
            .gpu_devices
            .iter()
            .map(|device| {
                let reserved = reserved_by_device
                    .get(device.cdi_device.as_str())
                    .copied()
                    .unwrap_or_default();
                GpuDevice {
                    cdi_device: device.cdi_device.clone(),
                    memory_bytes: device.memory_bytes.saturating_sub(reserved),
                }
            })
            .collect();
        (cpu_millicores, memory_bytes, gpu_memory_bytes, gpu_devices)
    }
}
