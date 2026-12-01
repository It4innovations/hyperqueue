use crate::common::utils::fs::get_current_dir;
use anyhow::Context;
use bstr::ByteSlice;
use std::fmt::Write;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, SystemTime};
use tako::Map;

use crate::common::manager::info::ManagerType;
use crate::common::manager::slurm::{
    format_slurm_duration, get_scontrol_items, parse_slurm_datetime,
};
use crate::common::utils::time::local_to_system_time;
use crate::server::autoalloc::queue::common::{
    ExternalHandler, add_start_stop_worker_commands, build_worker_args, build_worker_launch_line,
    create_allocation_dir, create_command, format_allocation_name, submit_script,
};
use crate::server::autoalloc::queue::{
    AllocationExternalStatus, AllocationStatusMap, AllocationSubmissionResult, QueueHandler,
    SubmitMode, common,
};
use crate::server::autoalloc::{Allocation, AllocationId, AutoAllocResult, QueueId, QueueInfo};

pub struct SlurmHandler {
    handler: ExternalHandler,
}

impl SlurmHandler {
    pub fn new(server_directory: PathBuf, name: Option<String>) -> anyhow::Result<Self> {
        let handler = ExternalHandler::new(server_directory, name)?;
        Ok(Self { handler })
    }
}

impl QueueHandler for SlurmHandler {
    fn submit_allocation(
        &mut self,
        queue_id: QueueId,
        queue_info: &QueueInfo,
        worker_count: u64,
        _mode: SubmitMode,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationSubmissionResult>>>> {
        let params = queue_info.params().clone();
        let timelimit = params.timelimit;
        let hq_path = self.handler.hq_path.clone();
        let server_directory = self.handler.server_directory.clone();
        let name = self.handler.name.clone();
        let allocation_num = self.handler.create_allocation_id();

        Box::pin(async move {
            let working_dir = create_allocation_dir(
                server_directory.clone(),
                queue_id,
                name.as_ref(),
                allocation_num,
            )?;

            let worker_args = build_worker_args(
                &hq_path,
                ManagerType::Slurm,
                &server_directory,
                queue_id,
                &params,
            );
            let worker_args = add_start_stop_worker_commands(
                worker_args,
                params.worker_start_cmd.as_deref(),
                params.worker_stop_cmd.as_deref(),
            );
            let script = build_slurm_submit_script(
                worker_count,
                timelimit,
                &format_allocation_name(name, queue_id, allocation_num),
                &working_dir.stdout().display().to_string(),
                &working_dir.stderr().display().to_string(),
                &params.additional_args.join(" "),
                params.worker_launch_cmd.as_deref(),
                &worker_args,
            );
            let id = submit_script(script, "sbatch", &working_dir, |output| {
                log::debug!("Sbatch output: {output}");
                output
                    .lines()
                    .map(|l| l.trim())
                    .find(|l| l.to_lowercase().starts_with("submitted batch job"))
                    .and_then(|l| l.split(' ').nth(3))
                    .map(|l| l.to_string())
                    .ok_or_else(|| anyhow::anyhow!("Missing job id in sbatch output\n{output}"))
            })
            .await;

            Ok(AllocationSubmissionResult::new(id, working_dir))
        })
    }

    fn get_status_of_allocations(
        &self,
        allocations: &[&Allocation],
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationStatusMap>>>> {
        let allocation_ids: Vec<AllocationId> =
            allocations.iter().map(|alloc| alloc.id.clone()).collect();
        let workdir = allocations
            .first()
            .map(|alloc| alloc.working_dir.as_ref().to_path_buf())
            .unwrap_or_else(get_current_dir);

        Box::pin(async move {
            let mut result = Map::with_capacity(allocation_ids.len());
            for allocation_id in allocation_ids {
                let status = get_allocation_status(&allocation_id, &workdir).await;
                result.insert(allocation_id, status);
            }

            Ok(result)
        })
    }

    fn remove_allocation(
        &self,
        allocation: &Allocation,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<()>>>> {
        let allocation_id = allocation.id.clone();
        let workdir = allocation.working_dir.as_ref().to_path_buf();

        Box::pin(async move {
            let arguments = vec!["scancel", &allocation_id];
            log::debug!("Running Slurm command `{}`", arguments.join(" "));
            let mut command = create_command(arguments, &workdir);
            let output = command.output().await?;
            common::check_command_output(output)?;
            Ok(())
        })
    }
}

async fn get_allocation_status(
    allocation_id: &str,
    workdir: &Path,
) -> AutoAllocResult<AllocationExternalStatus> {
    let arguments = vec!["scontrol", "show", "job", allocation_id];
    log::debug!("Running Slurm command `{}`", arguments.join(" "));

    let mut command = create_command(arguments, workdir);
    let output = command.output().await.context("scontrol start failed")?;
    let output = common::check_command_output(output).context("scontrol execution failed")?;

    let output = output
        .stdout
        .to_str()
        .map_err(|err| anyhow::anyhow!("Invalid UTF-8 in scontrol output: {:?}", err))?;
    let items = get_scontrol_items(output);
    parse_slurm_status(items)
}

fn parse_slurm_status(items: Map<&str, &str>) -> AutoAllocResult<AllocationExternalStatus> {
    let get_key = |key: &str| -> AutoAllocResult<&str> {
        let value = items.get(key);
        value
            .ok_or_else(|| anyhow::anyhow!("Missing key {} in Slurm scontrol output", key))
            .copied()
    };
    let parse_time = |time: &str| -> AutoAllocResult<SystemTime> {
        Ok(local_to_system_time(parse_slurm_datetime(time).map_err(
            |err| anyhow::anyhow!("Cannot parse Slurm datetime {}: {:?}", time, err),
        )?))
    };

    let status = get_key("JobState")?;
    let status = match parse_slurm_job_state(status) {
        Some(SlurmJobState::Queued) => AllocationExternalStatus::Queued,
        Some(SlurmJobState::Running) => AllocationExternalStatus::Running,
        Some(state @ (SlurmJobState::Finished | SlurmJobState::Failed)) => {
            let finished = matches!(state, SlurmJobState::Finished);
            let started_at = parse_time(get_key("StartTime")?)?;
            let finished_at = parse_time(get_key("EndTime")?)?;

            if finished {
                AllocationExternalStatus::Finished {
                    // TODO: handle case where the allocation didn't start at all
                    started_at: Some(started_at.into()),
                    finished_at: finished_at.into(),
                }
            } else {
                AllocationExternalStatus::Failed {
                    started_at: Some(started_at.into()),
                    finished_at: finished_at.into(),
                }
            }
        }
        None => anyhow::bail!("Unknown Slurm job status {}", status),
    };
    Ok(status)
}

/// Category of a Slurm job state, shared by the backends that observe Slurm jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlurmJobState {
    Queued,
    Running,
    /// The job has ended normally, or was ended by Slurm for a reason that does not
    /// indicate a problem with the allocation queue (time limit, preemption).
    Finished,
    /// The job has ended abnormally or was cancelled.
    Failed,
}

/// Maps a Slurm job state to its category, or returns `None` for an unknown state.
/// Besides the plain state reported by `scontrol`, it also accepts the form reported by
/// `sacct` for cancelled jobs (`CANCELLED by <uid>`).
pub(super) fn parse_slurm_job_state(state: &str) -> Option<SlurmJobState> {
    let state = match state {
        "PENDING" | "CONFIGURING" | "REQUEUED" => SlurmJobState::Queued,
        // A suspended job has already started; its workers resume when it is resumed.
        "RUNNING" | "COMPLETING" | "SUSPENDED" => SlurmJobState::Running,
        // `PREEMPTED` is final and only observed with `PreemptMode=CANCEL`; a job preempted
        // with `PreemptMode=REQUEUE` is reported as `REQUEUED` and then `PENDING`. Preemption
        // is not a failure of the allocation, so it must not count towards pausing the queue.
        "COMPLETED" | "TIMEOUT" | "PREEMPTED" => SlurmJobState::Finished,
        "FAILED" | "CANCELLED" | "NODE_FAIL" | "OUT_OF_MEMORY" | "BOOT_FAIL" | "DEADLINE" => {
            SlurmJobState::Failed
        }
        _ if state.starts_with("CANCELLED by ") => SlurmJobState::Failed,
        _ => return None,
    };
    Some(state)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_slurm_submit_script(
    nodes: u64,
    timelimit: Duration,
    name: &str,
    stdout: &str,
    stderr: &str,
    sbatch_args: &str,
    launch_cmd: Option<&str>,
    worker_cmd: &str,
) -> String {
    let mut script = format!(
        r##"#!/bin/bash
#SBATCH --nodes={nodes}
#SBATCH --job-name={name}
#SBATCH --output={stdout}
#SBATCH --error={stderr}
#SBATCH --time={walltime}
"##,
        nodes = nodes,
        name = name,
        stdout = stdout,
        stderr = stderr,
        walltime = format_slurm_duration(&timelimit)
    );

    if !sbatch_args.is_empty() {
        writeln!(script, "#SBATCH {sbatch_args}").unwrap();
    }

    // Some Slurm clusters have a default that does not play well with simply running
    // `srun`. For example, they can configure `--ntasks-per-node X` as a default option.
    // We should make sure that we execute exactly the number of workers that we want, on exactly
    // the number of nodes that we want. Therefore, we use `--ntasks` and `--nodes`.
    // The `--overlap` parameter is then used to make sure that nested invocations within the HQ
    // worker will be able to still consume Slurm resources.
    // The user can replace the launcher with `--worker-launch-cmd`.
    let default_launcher = format!("srun --overlap --ntasks={nodes} --nodes={nodes}");
    let launcher = match launch_cmd {
        Some(cmd) => Some(cmd),
        None if nodes > 1 => Some(default_launcher.as_str()),
        None => None,
    };
    write!(
        script,
        "\n{}",
        build_worker_launch_line(launcher, "bash", worker_cmd)
    )
    .unwrap();
    script
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn exec_line(nodes: u64, launch_cmd: Option<&str>, worker_cmd: &str) -> String {
        let script = build_slurm_submit_script(
            nodes,
            Duration::from_secs(3600),
            "name",
            "out",
            "err",
            "",
            launch_cmd,
            worker_cmd,
        );
        script.lines().last().unwrap().to_string()
    }

    #[test]
    fn single_node_runs_command_directly() {
        assert_eq!(
            exec_line(1, None, "init.sh && X=1 hq worker start; stop.sh"),
            "init.sh && X=1 hq worker start; stop.sh"
        );
    }

    #[test]
    fn multi_node_runs_whole_command_on_each_node() {
        assert_eq!(
            exec_line(2, None, "init.sh && X=1 hq worker start --a \"b\"; stop.sh"),
            "srun --overlap --ntasks=2 --nodes=2 bash -c 'init.sh && X=1 hq worker start --a \"b\"; stop.sh'"
        );
    }

    #[test]
    fn custom_launch_cmd() {
        let launcher = "srun --external-launcher --ntasks-per-node=1";
        let expected = "srun --external-launcher --ntasks-per-node=1 bash -c 'hq worker start'";
        assert_eq!(exec_line(1, Some(launcher), "hq worker start"), expected);
        assert_eq!(exec_line(3, Some(launcher), "hq worker start"), expected);
    }

    #[test]
    fn single_quote_in_command() {
        assert_eq!(
            exec_line(2, None, "echo 'x' && hq worker start"),
            r"srun --overlap --ntasks=2 --nodes=2 bash -c 'echo '\''x'\'' && hq worker start'"
        );
    }

    #[test]
    fn map_slurm_job_states() {
        let cases = [
            ("PENDING", SlurmJobState::Queued),
            ("CONFIGURING", SlurmJobState::Queued),
            ("REQUEUED", SlurmJobState::Queued),
            ("RUNNING", SlurmJobState::Running),
            ("COMPLETING", SlurmJobState::Running),
            ("SUSPENDED", SlurmJobState::Running),
            ("COMPLETED", SlurmJobState::Finished),
            ("TIMEOUT", SlurmJobState::Finished),
            ("PREEMPTED", SlurmJobState::Finished),
            ("FAILED", SlurmJobState::Failed),
            ("CANCELLED", SlurmJobState::Failed),
            ("CANCELLED by 12345", SlurmJobState::Failed),
            ("NODE_FAIL", SlurmJobState::Failed),
            ("OUT_OF_MEMORY", SlurmJobState::Failed),
            ("BOOT_FAIL", SlurmJobState::Failed),
            ("DEADLINE", SlurmJobState::Failed),
        ];
        for (state, expected) in cases {
            assert_eq!(parse_slurm_job_state(state), Some(expected), "{state}");
        }
    }

    #[test]
    fn unknown_slurm_job_state() {
        assert_eq!(parse_slurm_job_state("FROBNICATING"), None);
        assert_eq!(parse_slurm_job_state("CANCELLEDX"), None);
    }

    #[test]
    fn scontrol_node_fail_is_failed() {
        let items: Map<&str, &str> = [
            ("JobState", "NODE_FAIL"),
            ("StartTime", "2026-01-01T10:00:00"),
            ("EndTime", "2026-01-01T11:00:00"),
        ]
        .into_iter()
        .collect();
        assert!(matches!(
            parse_slurm_status(items).unwrap(),
            AllocationExternalStatus::Failed {
                started_at: Some(_),
                ..
            }
        ));
    }
}
