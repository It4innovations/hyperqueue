use serde::Deserialize;
use serde::Serialize;

use crate::server::job::JobTaskState;
use crate::transfer::messages::JobInfo;

#[derive(clap::ValueEnum, Clone, Copy, Serialize, Deserialize, Debug, Eq, PartialEq, Hash)]
pub enum Status {
    Waiting,
    Running,
    Finished,
    Failed,
    Canceled,
    Aborted,
    Opened,
}

impl Status {
    /// Upper-case name used in human-readable outputs.
    pub fn as_str(&self) -> &'static str {
        match self {
            Status::Waiting => "WAITING",
            Status::Running => "RUNNING",
            Status::Finished => "FINISHED",
            Status::Failed => "FAILED",
            Status::Canceled => "CANCELED",
            Status::Aborted => "ABORTED",
            Status::Opened => "OPENED",
        }
    }

    /// Lower-case name used in JSON output.
    pub fn as_lowercase_str(&self) -> &'static str {
        match self {
            Status::Waiting => "waiting",
            Status::Running => "running",
            Status::Finished => "finished",
            Status::Failed => "failed",
            Status::Canceled => "canceled",
            Status::Aborted => "aborted",
            Status::Opened => "opened",
        }
    }
}

pub fn job_status(info: &JobInfo) -> Status {
    let has_waiting = info.counters.n_waiting_tasks(info.n_tasks) > 0;

    if info.counters.n_running_tasks > 0 {
        Status::Running
    } else if has_waiting {
        Status::Waiting
    } else if info.counters.n_failed_tasks > 0 {
        Status::Failed
    } else if info.counters.n_aborted_tasks > 0 {
        Status::Aborted
    } else if info.counters.n_canceled_tasks > 0 {
        Status::Canceled
    } else {
        assert_eq!(info.counters.n_finished_tasks, info.n_tasks);
        if info.is_open() {
            Status::Opened
        } else {
            Status::Finished
        }
    }
}

#[inline]
pub fn get_task_status(status: &JobTaskState) -> Status {
    match status {
        JobTaskState::Waiting => Status::Waiting,
        JobTaskState::Running { .. } => Status::Running,
        JobTaskState::Finished { .. } => Status::Finished,
        JobTaskState::Failed { .. } => Status::Failed,
        JobTaskState::Canceled { .. } => Status::Canceled,
        JobTaskState::Aborted { .. } => Status::Aborted,
    }
}
