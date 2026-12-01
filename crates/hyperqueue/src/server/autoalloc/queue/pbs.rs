use crate::common::utils::fs::get_current_dir;
use anyhow::Context;
use std::fmt::Write;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;
use tako::Map;

use crate::common::manager::info::ManagerType;
use crate::common::manager::pbs::{format_pbs_duration, parse_pbs_datetime};
use crate::common::utils::time::local_to_system_time;
use crate::server::autoalloc::queue::common::{
    ExternalHandler, add_start_stop_worker_commands, build_worker_args, build_worker_launch_line,
    check_command_output, create_allocation_dir, create_command, format_allocation_name,
    submit_script,
};
use crate::server::autoalloc::queue::{
    AllocationExternalStatus, AllocationStatusMap, AllocationSubmissionResult, QueueHandler,
    SubmitMode,
};
use crate::server::autoalloc::{Allocation, AllocationId, AutoAllocResult, QueueId, QueueInfo};

pub struct PbsHandler {
    handler: ExternalHandler,
}

impl PbsHandler {
    pub fn new(server_directory: PathBuf, name: Option<String>) -> anyhow::Result<Self> {
        let handler = ExternalHandler::new(server_directory, name)?;
        Ok(Self { handler })
    }
}

impl QueueHandler for PbsHandler {
    fn submit_allocation(
        &mut self,
        queue_id: QueueId,
        queue_info: &QueueInfo,
        worker_count: u64,
        mode: SubmitMode,
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationSubmissionResult>>>> {
        let params = queue_info.params().clone();
        let timelimit = params.timelimit;
        let hq_path = self.handler.hq_path.clone();
        let server_directory = self.handler.server_directory.clone();
        let name = self.handler.name.clone();
        let allocation_num = self.handler.create_allocation_id();

        Box::pin(async move {
            let directory = create_allocation_dir(
                server_directory.clone(),
                queue_id,
                name.as_ref(),
                allocation_num,
            )?;
            let worker_args = build_worker_args(
                &hq_path,
                ManagerType::Pbs,
                &server_directory,
                queue_id,
                &params,
            );
            let worker_args = add_start_stop_worker_commands(
                worker_args,
                params.worker_start_cmd.as_deref(),
                params.worker_stop_cmd.as_deref(),
            );

            let script = build_pbs_submit_script(
                worker_count,
                timelimit,
                &format_allocation_name(name, queue_id, allocation_num),
                &directory.stdout().display().to_string(),
                &directory.stderr().display().to_string(),
                &params.additional_args.join(" "),
                params.worker_launch_cmd.as_deref(),
                &worker_args,
                mode,
            );
            let job_id =
                submit_script(script, "qsub", &directory, |output| Ok(output.to_string())).await;

            Ok(AllocationSubmissionResult {
                id: job_id,
                working_dir: directory,
            })
        })
    }

    fn get_status_of_allocations(
        &self,
        allocations: &[&Allocation],
    ) -> Pin<Box<dyn Future<Output = AutoAllocResult<AllocationStatusMap>>>> {
        let mut arguments = vec!["qstat"];
        for &allocation in allocations {
            arguments.extend_from_slice(&["-f", &allocation.id]);
        }

        // -x will also display finished jobs
        arguments.extend_from_slice(&["-F", "json", "-x"]);

        let allocation_ids: Vec<AllocationId> =
            allocations.iter().map(|alloc| alloc.id.clone()).collect();
        let workdir = allocations
            .first()
            .map(|alloc| alloc.working_dir.as_ref().to_path_buf())
            .unwrap_or_else(get_current_dir);

        log::debug!("Running PBS command `{}`", arguments.join(" "));

        let mut command = create_command(arguments, &workdir);

        Box::pin(async move {
            let output = command.output().await.context("qstat start failed")?;
            let output = check_command_output(output).context("qstat execution failed")?;

            log::trace!(
                "PBS qstat output\nStdout\n{}Stderr\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );

            let data: serde_json::Value =
                serde_json::from_slice(&output.stdout).context("Cannot parse qstat JSON output")?;

            let mut result = Map::with_capacity(allocation_ids.len());

            let jobs = &data["Jobs"];
            for allocation_id in allocation_ids {
                let allocation = &jobs[&allocation_id];
                if !allocation.is_null() {
                    let status = parse_allocation_status(allocation);
                    result.insert(allocation_id, status);
                }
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
            let arguments = vec!["qdel", &allocation_id];
            log::debug!("Running PBS command `{}`", arguments.join(" "));

            let mut command = create_command(arguments, &workdir);
            let output = command.output().await?;
            check_command_output(output)?;
            Ok(())
        })
    }
}

fn parse_allocation_status(
    allocation: &serde_json::Value,
) -> AutoAllocResult<AllocationExternalStatus> {
    let state = get_json_str(&allocation["job_state"], "Job state")?;
    let start_time_key = "stime";
    let modification_time_key = "mtime";

    let parse_time = |key: &str| {
        let value = &allocation[key];
        value
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Missing time key {} in PBS", key))
            .and_then(|v| Ok(local_to_system_time(parse_pbs_datetime(v)?)))
    };

    let status = match state {
        "Q" => AllocationExternalStatus::Queued,
        "R" | "E" => AllocationExternalStatus::Running,
        "F" => {
            let exit_status = get_json_number(&allocation["Exit_status"], "Exit status").ok();
            let started_at = parse_time(start_time_key).ok();
            let finished_at = parse_time(modification_time_key)?;

            if exit_status == Some(0) {
                AllocationExternalStatus::Finished {
                    started_at: started_at.map(|t| t.into()),
                    finished_at: finished_at.into(),
                }
            } else {
                AllocationExternalStatus::Failed {
                    started_at: started_at.map(|t| t.into()),
                    finished_at: finished_at.into(),
                }
            }
        }
        status => anyhow::bail!("Unknown PBS job status {}", status),
    };
    Ok(status)
}

#[allow(clippy::too_many_arguments)]
fn build_pbs_submit_script(
    nodes: u64,
    timelimit: Duration,
    name: &str,
    stdout: &str,
    stderr: &str,
    qsub_args: &str,
    launch_cmd: Option<&str>,
    worker_cmd: &str,
    mode: SubmitMode,
) -> String {
    let mut script = format!(
        r##"#!/bin/bash
#PBS -l select={nodes}
#PBS -N {name}
#PBS -o {stdout}
#PBS -e {stderr}
#PBS -l walltime={walltime}
"##,
        nodes = nodes,
        name = name,
        stdout = stdout,
        stderr = stderr,
        walltime = format_pbs_duration(&timelimit)
    );

    if !qsub_args.is_empty() {
        writeln!(script, "#PBS {qsub_args}").unwrap();
    }
    match mode {
        SubmitMode::DryRun => script.push_str("#PBS -h\n"),
        SubmitMode::Submit => {}
    }

    script.push('\n');

    // `pbsdsh` does not propagate the environment, so a login shell is used on the nodes.
    // The user can replace the launcher with `--worker-launch-cmd`.
    let launcher = match launch_cmd {
        Some(cmd) => Some(cmd),
        None if nodes > 1 => Some("pbsdsh --"),
        None => None,
    };
    script.push_str(&build_worker_launch_line(launcher, "bash -l", worker_cmd));
    script
}

fn get_json_str<'a>(value: &'a serde_json::Value, context: &str) -> AutoAllocResult<&'a str> {
    value
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("JSON key {} not found", context))
}
fn get_json_number(value: &serde_json::Value, context: &str) -> AutoAllocResult<u64> {
    value
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("JSON key {} not found", context))
}

#[cfg(test)]
mod tests {
    use super::build_pbs_submit_script;
    use crate::server::autoalloc::queue::SubmitMode;
    use std::time::Duration;

    fn exec_line(nodes: u64, launch_cmd: Option<&str>, worker_cmd: &str) -> String {
        let script = build_pbs_submit_script(
            nodes,
            Duration::from_secs(3600),
            "name",
            "out",
            "err",
            "",
            launch_cmd,
            worker_cmd,
            SubmitMode::Submit,
        );
        script.lines().last().unwrap().to_string()
    }

    #[test]
    fn single_node_runs_command_directly() {
        assert_eq!(
            exec_line(1, None, "init.sh && hq worker start"),
            "init.sh && hq worker start"
        );
    }

    #[test]
    fn multi_node_uses_pbsdsh() {
        assert_eq!(
            exec_line(2, None, "init.sh && hq worker start --a \"b\"; stop.sh"),
            "pbsdsh -- bash -l -c 'init.sh && hq worker start --a \"b\"; stop.sh'"
        );
    }

    #[test]
    fn single_quote_in_command() {
        assert_eq!(
            exec_line(2, None, "echo 'x' && hq worker start"),
            r"pbsdsh -- bash -l -c 'echo '\''x'\'' && hq worker start'"
        );
    }

    #[test]
    fn custom_launch_cmd() {
        assert_eq!(
            exec_line(1, Some("mpirun -ppn 1"), "hq worker start"),
            "mpirun -ppn 1 bash -l -c 'hq worker start'"
        );
    }
}
