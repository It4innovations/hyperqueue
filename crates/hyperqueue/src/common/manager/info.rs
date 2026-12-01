use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::time::Duration;
use tako::worker::WorkerConfiguration;

pub const WORKER_EXTRA_MANAGER_KEY: &str = "JobManager";

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash)]
pub enum ManagerType {
    Pbs,
    Slurm,
    /// Slurm allocations submitted through a remote FirecREST API.
    /// Workers spawned by this manager run inside ordinary Slurm jobs.
    Firecrest,
}

impl Display for ManagerType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ManagerType::Pbs => f.write_str("PBS"),
            ManagerType::Slurm => f.write_str("SLURM"),
            ManagerType::Firecrest => f.write_str("FirecREST"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct ManagerInfo {
    pub manager: ManagerType,
    pub allocation_id: String,
    /// Time that remains until the job ends
    pub time_limit: Option<Duration>,
    /// Maximum number of allowed memory that can be used on the node.
    pub max_memory_mb: Option<u64>,
    /// Autoalloc queue that submitted the allocation of the worker.
    ///
    /// The allocation id alone does not identify the allocation: queues that submit to
    /// different clusters (e.g. through FirecREST) can receive the same job id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_id: Option<u32>,
}

pub trait GetManagerInfo {
    fn get_manager_info(&self) -> Option<ManagerInfo>;
}

impl GetManagerInfo for WorkerConfiguration {
    fn get_manager_info(&self) -> Option<ManagerInfo> {
        self.extra
            .get(WORKER_EXTRA_MANAGER_KEY)
            .and_then(|info| serde_json::from_str(info).ok())
    }
}
