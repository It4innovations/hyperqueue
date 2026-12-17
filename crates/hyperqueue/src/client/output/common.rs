use crate::client::status::{Status, job_status};
use crate::common::placeholders::{
    CompletePlaceholderCtx, ResolvablePaths, fill_placeholders_in_paths,
};
use crate::server::job::JobTaskState;
use crate::transfer::messages::{
    JobDetail, JobInfo, JobTaskDescription, TaskDescription, TaskKind, TaskKindProgram,
};
use std::path::PathBuf;
use tako::Map;
use tako::gateway::{ResourceRequest, ResourceRequestEntry};
use tako::program::StdioDef;
use tako::{JobTaskId, TaskId};

/// Writes the core of a resource request into `out`: `nodes: N` for a multi-node request,
/// otherwise one `resource: policy` item per entry, separated by `separator`
/// (sorted by resource name if `sorted` is set).
pub fn write_resource_request_items(
    out: &mut String,
    rq: &ResourceRequest,
    separator: &str,
    sorted: bool,
) {
    use std::fmt::Write;
    if rq.n_nodes > 0 {
        write!(out, "nodes: {}", rq.n_nodes).unwrap();
        return;
    }
    let mut write_items = |entries: &mut dyn Iterator<Item = &ResourceRequestEntry>| {
        for (i, entry) in entries.enumerate() {
            if i > 0 {
                out.push_str(separator);
            }
            write!(out, "{}: {}", entry.resource, entry.policy).unwrap();
        }
    };
    if sorted {
        let mut entries: Vec<_> = rq.resources.iter().collect();
        entries.sort_unstable_by_key(|x| &x.resource);
        write_items(&mut entries.into_iter());
    } else {
        write_items(&mut rq.resources.iter());
    }
}

pub struct ResolvedTaskPaths {
    pub cwd: PathBuf,
    pub stdout: StdioDef,
    pub stderr: StdioDef,
}

pub type TaskToPathsMap = Map<JobTaskId, Option<ResolvedTaskPaths>>;

/// Resolves task paths of the given job, as they would look like from the perspective of the worker.
pub fn resolve_task_paths(job: &JobDetail, server_uid: &str) -> TaskToPathsMap {
    let mut task_to_desc_map: Map<JobTaskId, (&std::path::Path, &TaskDescription)> =
        Default::default();

    for submit_desc in &job.submit_descs {
        match &submit_desc.description().task_desc {
            JobTaskDescription::Array { task_desc, ids, .. } => {
                for id in ids.iter() {
                    task_to_desc_map.insert(
                        JobTaskId::new(id),
                        (submit_desc.description().submit_dir.as_path(), task_desc),
                    );
                }
            }
            JobTaskDescription::Graph {
                tasks,
                resource_rqs: _,
            } => {
                for t in tasks {
                    task_to_desc_map.insert(
                        t.id,
                        (submit_desc.description().submit_dir.as_path(), &t.task_desc),
                    );
                }
            }
        };
    }

    job.tasks
        .iter()
        .map(|(job_task_id, task)| {
            let (submit_dir, task_desc) = task_to_desc_map.get(job_task_id).unwrap();
            let paths = match &task_desc.kind {
                TaskKind::ExternalProgram(TaskKindProgram { program, .. }) => match &task.state {
                    JobTaskState::Canceled {
                        started_data: Some(started_data),
                        ..
                    }
                    | JobTaskState::Running { started_data, .. }
                    | JobTaskState::Finished { started_data, .. }
                    | JobTaskState::Failed {
                        started_data: Some(started_data),
                        ..
                    } => {
                        let ctx = CompletePlaceholderCtx {
                            task_id: TaskId::new(job.info.id, *job_task_id),
                            instance_id: started_data.context.instance_id,
                            submit_dir,
                            server_uid,
                        };

                        let mut resolved_paths = ResolvedTaskPaths {
                            cwd: program.cwd.clone(),
                            stdout: program.stdout.clone(),
                            stderr: program.stderr.clone(),
                        };
                        let paths = ResolvablePaths {
                            cwd: &mut resolved_paths.cwd,
                            stdout: &mut resolved_paths.stdout,
                            stderr: &mut resolved_paths.stderr,
                        };
                        fill_placeholders_in_paths(paths, ctx);
                        Some(resolved_paths)
                    }
                    _ => None,
                },
            };
            (*job_task_id, paths)
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
pub enum Verbosity {
    Normal,
    Verbose,
}

#[derive(clap::Args)]
pub struct VerbosityFlag {
    /// Use this flag to enable verbose output.
    #[arg(short = 'v', action = clap::ArgAction::Count)]
    verbose: u8,
}

impl From<VerbosityFlag> for Verbosity {
    fn from(flag: VerbosityFlag) -> Self {
        if flag.verbose >= 1 {
            Verbosity::Verbose
        } else {
            Verbosity::Normal
        }
    }
}

pub const JOB_SUMMARY_STATUS_ORDER: [Status; 6] = [
    Status::Running,
    Status::Waiting,
    Status::Finished,
    Status::Failed,
    Status::Aborted,
    Status::Canceled,
];

pub fn group_jobs_by_status(jobs: &[JobInfo]) -> Map<Status, u64> {
    let mut map = Map::new();
    for status in &JOB_SUMMARY_STATUS_ORDER {
        map.insert(*status, 0);
    }
    for job in jobs {
        *map.entry(job_status(job)).or_default() += 1;
    }
    map
}
