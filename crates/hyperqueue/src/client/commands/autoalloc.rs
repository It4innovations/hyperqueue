use crate::client::commands::duration_doc;
use std::time::Duration;

use crate::client::commands::worker::{ArgServerLostPolicy, SharedWorkerStartOpts};
use crate::client::globalsettings::GlobalSettings;
use crate::client::output::outputs::OutputStream;
use crate::common::format::server_lost_policy_to_str;
use crate::common::manager::info::ManagerType;
use crate::common::utils::time::parse_hms_or_human_time;
use crate::rpc_call;
use crate::server::autoalloc::{
    Allocation, AllocationId, AllocationState, FirecrestAuth, FirecrestQueueParams, QueueId,
    QueueParameters,
};
use crate::server::bootstrap::get_client_session;
use crate::transfer::connection::ClientSession;
use crate::transfer::messages::{
    AutoAllocRequest, AutoAllocResponse, FromClientMessage, QueueCreateResponse, ToClientMessage,
};
use anyhow::Context;
use clap::{ArgGroup, Parser};
use humantime::format_duration;
use std::path::PathBuf;
use tako::resources::{CPU_RESOURCE_NAME, ResourceDescriptor, ResourceDescriptorItem};

#[derive(Parser)]
pub struct AutoAllocOpts {
    #[clap(subcommand)]
    subcmd: AutoAllocCommand,
}

#[derive(Parser)]
enum AutoAllocCommand {
    /// Displays allocation queues
    List,
    /// Display allocations of the specified allocation queue
    Info(AllocationInfoOpts),
    /// Display stdout/stderr of the specified allocation
    Log(LogAllocationOpts),
    /// Add a new allocation queue
    Add(AddQueueOpts),
    /// Pause an existing allocation queue
    ///
    /// Paused queues do not submit new allocations.
    Pause(PauseQueueOpts),
    /// Resume a previously paused allocation queue.
    Resume(ResumeQueueOpts),
    /// Try to submit an allocation to test allocation parameters
    DryRun(DryRunOpts),
    /// Removes an allocation queue with the given ID
    Remove(RemoveQueueOpts),
}

#[derive(Parser)]
struct LogAllocationOpts {
    /// Allocation ID
    allocation: AllocationId,

    /// Channel to output: "stdout" or "stderr"
    #[arg(value_enum)]
    channel: OutputStream,
}

#[derive(Parser)]
struct AddQueueOpts {
    #[clap(subcommand)]
    subcmd: AddQueueCommand,
}

#[derive(Parser)]
struct RemoveQueueOpts {
    /// ID of the allocation queue that should be removed
    queue_id: QueueId,

    /// Remove the queue even if there are currently running jobs
    ///
    /// The running jobs will be canceled.
    #[arg(long, num_args(0))]
    force: bool,
}

#[derive(Parser)]
enum AddQueueCommand {
    /// Create a PBS allocation queue
    Pbs(SharedQueueOpts),
    /// Create a SLURM allocation queue
    Slurm(SharedQueueOpts),
    /// Create an allocation queue submitting Slurm jobs through a FirecREST API
    Firecrest(Box<FirecrestQueueOpts>),
}

#[derive(Parser)]
#[command(group(
    ArgGroup::new("auth")
        .required(true)
        .args(["client_id", "access_token_file"])
))]
struct FirecrestQueueOpts {
    /// Base URL of the FirecREST API
    ///
    /// Example: `https://api.cscs.ch/hpc/firecrest/v2`
    #[arg(long)]
    api_url: String,

    /// Name of the target system (cluster) as known to FirecREST, e.g. `daint`
    #[arg(long)]
    system: String,

    /// URL of the OAuth2 token endpoint used for the client credentials grant
    ///
    /// Required together with `--client-id`.
    #[arg(long, requires = "client_id")]
    token_url: Option<String>,

    /// OAuth2 client ID
    ///
    /// Required together with `--token-url`. Either the client credentials or
    /// `--access-token-file` have to be used.
    #[arg(long, requires = "token_url")]
    client_id: Option<String>,

    /// Name of an environment variable that holds the OAuth2 client secret
    ///
    /// The variable is read in the environment of the **server**, at the time the queue
    /// is created or restored. The secret itself is never stored by HyperQueue.
    #[arg(
        long,
        default_value = "HQ_FIRECREST_CLIENT_SECRET",
        conflicts_with = "access_token_file"
    )]
    client_secret_env: String,

    /// Path to a file that contains a JWT access token for the FirecREST API
    ///
    /// Use it instead of the client credentials when you obtain the token by other means,
    /// e.g. a personal access token from a web portal. The path refers to the machine where
    /// the **server** runs. The server reads the file whenever it needs a token, so an
    /// expiring token can be replaced by overwriting the file. The token itself is never
    /// stored by HyperQueue.
    #[arg(long, value_hint = clap::ValueHint::FilePath, conflicts_with_all = ["token_url", "client_id"])]
    access_token_file: Option<PathBuf>,

    /// Path to the `hq` binary on the target cluster
    ///
    /// It must be the same version as the server.
    #[arg(long)]
    remote_hq_path: String,

    /// Directory on the target cluster containing the worker access file (`access.json`)
    ///
    /// If it is not set, the server uploads the worker access file to
    /// `~/.hq-server/firecrest/<server-uid>` on the target cluster through the FirecREST
    /// API. If it is set, the access file has to be copied there manually (generate it with
    /// `hq server generate-access`) before creating the queue.
    #[arg(long)]
    remote_server_dir: Option<String>,

    /// Existing directory on the target cluster where allocation stdout/stderr will be written
    ///
    /// It has to be an absolute path. Unlike `--remote-hq-path`, it is not expanded by a
    /// shell on the cluster, so it cannot contain e.g. `$HOME` or `~`. It also cannot contain
    /// whitespace or `%`.
    #[arg(long)]
    remote_workdir: String,

    #[clap(flatten)]
    shared: SharedQueueOpts,
}

fn parse_backlog(value: &str) -> Result<u32, anyhow::Error> {
    let value: u32 = value.parse()?;
    if value == 0 {
        Err(anyhow::anyhow!("Backlog has to be at least 1"))
    } else {
        Ok(value)
    }
}

#[derive(Parser)]
struct SharedQueueOpts {
    /// The maximal number of jobs that can be waiting in the queue
    #[arg(long, short, default_value_t = 1, value_parser = parse_backlog)]
    backlog: u32,

    #[arg(
        long,
        short('t'),
        value_parser = parse_hms_or_human_time,
        help = duration_doc!("Time limit (walltime) of PBS/Slurm allocations")
    )]
    time_limit: Duration,

    /// The maximal number of workers (=nodes) spawned in a single allocation
    #[arg(long, short, default_value_t = 1)]
    max_workers_per_alloc: u32,

    /// The maximum number of workers that can be queued/running at any given time in this queue
    #[arg(long)]
    max_worker_count: Option<u32>,

    /// Name of the allocation queue (for debug purposes only)
    #[arg(long, short)]
    name: Option<String>,

    #[clap(flatten)]
    worker_args: SharedWorkerStartOpts,

    /// The policy when a connection to a server is lost
    #[arg(long, default_value_t = ArgServerLostPolicy::FinishRunning, value_enum)]
    on_server_lost: ArgServerLostPolicy,

    /// Disables verifying the parameter correctness via dry-run
    ///
    /// If dry run is enabled, the server tries to submit a probing allocation to verify
    /// whether the parameters are correct. The allocation is immediately canceled.
    // This flag currently cannot be in [`AddQueueOpts`] because of a bug in clap:
    // https://github.com/clap-rs/clap/issues/1570.
    #[arg(long, global = true)]
    no_dry_run: bool,

    /// A command executed before the start of each worker
    ///
    /// It is executed as a shell command once on every node of an allocation, in the same shell
    /// that then starts the worker on that node. It is not executed for each task.
    #[arg(long)]
    worker_start_cmd: Option<String>,

    /// A command executed after the worker terminates
    ///
    /// It is executed as a shell command.
    /// Note that this execution is best-effort. It is not guaranteed that the script will always
    /// be executed.
    #[arg(long)]
    worker_stop_cmd: Option<String>,

    /// A command that will be prepended before arguments required for starting a worker
    ///
    /// Normally, the worker is started with `hq worker start ...`
    /// If you specify e.g. `--worker-wrap-cmd foo bar --arg=1`, the worker will be started using
    /// `foo bar --arg=1 hq worker start`.
    ///
    /// Note that if multiple workers are started in an allocation (on multiple nodes), then the
    /// provided wrapping command will be executed on each node.
    #[arg(long)]
    worker_wrap_cmd: Option<String>,

    /// A command that starts the worker on the allocated nodes
    ///
    /// It replaces the default launcher: `srun --overlap --ntasks=<N> --nodes=<N>` (Slurm) or
    /// `pbsdsh --` (PBS), which is otherwise used only for allocations with more than one node.
    /// When this option is set, the worker is always started as
    /// `<launch-cmd> bash -c '<worker command>'` (`bash -l -c` for PBS), where the worker command
    /// includes the start, wrap and stop commands.
    ///
    /// The number of nodes can differ between allocations, so use environment variables such as
    /// `$SLURM_JOB_NUM_NODES` instead of a fixed count,
    /// e.g. `--worker-launch-cmd 'srun --external-launcher --ntasks-per-node=1'`.
    #[arg(long)]
    worker_launch_cmd: Option<String>,

    #[arg(
        long,
        value_parser = parse_hms_or_human_time,
        help = duration_doc!(r#"
Worker's time limit

Time limit after which workers in the submitted allocations will be stopped.
By default, it is set to the time limit of the allocation.
However, if you want the workers to be stopped sooner, for example to give `worker_stop_cmd`
more time to execute before the allocation is killed, you can lower the worker time limit.

The limit must not be larger than the allocation time limit."#)
    )]
    worker_time_limit: Option<Duration>,

    /// Additional arguments passed to the submit command
    #[arg(trailing_var_arg(true))]
    additional_args: Vec<String>,
}

#[derive(Parser)]
struct DryRunOpts {
    #[clap(subcommand)]
    subcmd: DryRunCommand,
}

#[derive(Parser)]
enum DryRunCommand {
    /// Try to create a PBS allocation
    Pbs(SharedQueueOpts),
    /// Try to create a SLURM allocation
    Slurm(SharedQueueOpts),
    /// Try to create a Slurm allocation through a FirecREST API
    Firecrest(Box<FirecrestQueueOpts>),
}

#[derive(Parser)]
struct EventsOpts {
    /// ID of the allocation queue
    queue: u32,
}

#[derive(Parser)]
struct AllocationInfoOpts {
    /// ID of the allocation queue
    queue: u32,

    /// Display only allocations with the given state
    #[arg(long, value_enum)]
    filter: Option<AllocationStateFilter>,
}

#[derive(clap::ValueEnum, Clone, Eq, PartialEq)]
enum AllocationStateFilter {
    Queued,
    Running,
    Finished,
    Failed,
}

#[derive(Parser)]
struct PauseQueueOpts {
    /// ID of the allocation queue that should be paused
    queue_id: QueueId,
}

#[derive(Parser)]
struct ResumeQueueOpts {
    /// ID of the allocation queue that should be resumed
    queue_id: QueueId,
}

pub async fn command_autoalloc(
    gsettings: &GlobalSettings,
    opts: AutoAllocOpts,
) -> anyhow::Result<()> {
    let session = get_client_session(gsettings.server_directory()).await?;

    match opts.subcmd {
        AutoAllocCommand::List => {
            print_allocation_queues(gsettings, session).await?;
        }
        AutoAllocCommand::Add(opts) => {
            add_queue(session, opts).await?;
        }
        AutoAllocCommand::Info(opts) => {
            print_allocations(gsettings, session, opts).await?;
        }
        AutoAllocCommand::Log(opts) => {
            print_allocation_output(gsettings, session, opts).await?;
        }
        AutoAllocCommand::Remove(opts) => {
            remove_queue(session, opts.queue_id, opts.force).await?;
        }
        AutoAllocCommand::DryRun(opts) => {
            dry_run_command(session, opts).await?;
        }
        AutoAllocCommand::Pause(opts) => {
            pause_queue(session, opts).await?;
        }
        AutoAllocCommand::Resume(opts) => {
            resume_queue(session, opts).await?;
        }
    }
    Ok(())
}

async fn print_allocation_output(
    gsettings: &GlobalSettings,
    mut session: ClientSession,
    opts: LogAllocationOpts,
) -> anyhow::Result<()> {
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::GetAllocationInfo {
        allocation_id: opts.allocation,
    });
    let allocation = rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::AllocationInfo(alloc)) => alloc
    )
    .await?;
    gsettings
        .printer()
        .print_allocation_output(allocation, opts.channel)
}

fn args_to_params(manager: ManagerType, args: SharedQueueOpts) -> anyhow::Result<QueueParameters> {
    let SharedQueueOpts {
        backlog,
        time_limit,
        max_workers_per_alloc,
        max_worker_count,
        name,
        worker_args,
        worker_start_cmd,
        worker_stop_cmd,
        worker_wrap_cmd,
        worker_launch_cmd,
        worker_time_limit,
        additional_args,
        on_server_lost,
        no_dry_run: _,
    } = args;

    if let Some(ref idle_timeout) = worker_args.idle_timeout
        && *idle_timeout > Duration::from_secs(60 * 10)
    {
        log::warn!(
            "You have set an idle timeout longer than 10 minutes. This can result in \
wasted allocation duration."
        );
    }

    if let Some(ref worker_time_limit) = worker_time_limit
        && worker_time_limit > &time_limit
    {
        return Err(anyhow::anyhow!(
            "Worker time limit cannot be larger than queue time limit"
        ));
    }

    // Try to guess how would the resource descriptor look like for the worker
    let cli_resource_descriptor = construct_resources_from_cli(&worker_args);

    let SharedWorkerStartOpts {
        cpus,
        resource,
        coupling,
        group,
        detect_resources,
        no_hyper_threading,
        idle_timeout,
        heartbeat,
        overview_interval,
        min_utilization,
    } = worker_args;

    if cpus.is_none() && resource.is_empty() {
        log::warn!(
            "No worker resources were provided for this queue. Before the first worker connects from an allocation submitted by this queue, the queue will operate in probing mode."
        )
    }

    let mut worker_args = vec![];
    if let Some(cpus) = cpus {
        worker_args.extend([
            "--cpus".to_string(),
            format!("\"{}\"", cpus.into_original_input()),
        ]);
    }

    for arg in resource {
        worker_args.extend([
            "--resource".to_string(),
            format!("\"{}\"", arg.into_original_input()),
        ]);
    }
    if let Some(arg) = coupling {
        worker_args.extend(["--coupling".to_string(), format!("\"{arg}\"")])
    }
    if let Some(group) = group {
        worker_args.extend(["--group".to_string(), group]);
    }
    if no_hyper_threading {
        worker_args.push("--no-hyper-threading".to_string());
    }
    if let Some(detect_resources) = detect_resources {
        worker_args.extend([
            "--detect-resources".to_string(),
            detect_resources.into_original_input(),
        ]);
    }
    if let Some(overview_interval) = overview_interval {
        worker_args.extend([
            "--overview-interval".to_string(),
            format!("\"{}\"", overview_interval.into_original_input()),
        ]);
    }
    if let Some(heartbeat) = heartbeat {
        worker_args.extend([
            "--heartbeat".to_string(),
            format!("\"{}\"", format_duration(heartbeat)),
        ]);
    }

    if min_utilization > 0.0 {
        worker_args.extend([
            "--min-utilization".to_string(),
            format!("{}", min_utilization),
        ]);
    }

    worker_args.extend([
        "--on-server-lost".to_string(),
        format!("\"{}\"", server_lost_policy_to_str(&on_server_lost.into())),
    ]);

    if worker_launch_cmd
        .as_deref()
        .is_some_and(|cmd| cmd.trim().is_empty())
    {
        anyhow::bail!("--worker-launch-cmd must not be empty");
    }
    let worker_time_limit = worker_time_limit.unwrap_or(time_limit);
    worker_args.extend([
        "--time-limit".to_string(),
        format!("\"{}\"", format_duration(worker_time_limit)),
    ]);

    Ok(QueueParameters {
        manager,
        max_workers_per_alloc,
        backlog,
        timelimit: time_limit,
        min_utilization,
        name,
        additional_args,
        worker_start_cmd,
        worker_stop_cmd,
        worker_wrap_cmd,
        worker_launch_cmd,
        max_worker_count,
        worker_args,
        idle_timeout,
        cli_resource_descriptor,
        firecrest: None,
    })
}

fn firecrest_args_to_params(opts: FirecrestQueueOpts) -> anyhow::Result<QueueParameters> {
    let FirecrestQueueOpts {
        api_url,
        system,
        token_url,
        client_id,
        client_secret_env,
        access_token_file,
        remote_hq_path,
        remote_server_dir,
        remote_workdir,
        shared,
    } = opts;

    let auth = match (token_url, client_id, access_token_file) {
        (Some(token_url), Some(client_id), None) => FirecrestAuth::ClientCredentials {
            token_url,
            client_id,
            client_secret_env,
        },
        // The server may run in a different working directory than this client
        (None, None, Some(path)) => FirecrestAuth::AccessTokenFile {
            path: std::path::absolute(&path).with_context(|| {
                format!("Cannot resolve the path of the access token file {path:?}")
            })?,
        },
        // Ruled out by the argument group and constraints of the options
        _ => unreachable!("invalid combination of FirecREST authentication options"),
    };

    let mut params = args_to_params(ManagerType::Firecrest, shared)?;
    let firecrest = FirecrestQueueParams {
        api_url,
        system,
        auth,
        remote_hq_path,
        remote_server_dir,
        remote_workdir,
    };
    firecrest.validate()?;
    params.firecrest = Some(firecrest);
    Ok(params)
}

fn construct_resources_from_cli(args: &SharedWorkerStartOpts) -> Option<ResourceDescriptor> {
    let SharedWorkerStartOpts { resource, cpus, .. } = args;

    if resource.is_empty() && cpus.is_none() {
        return None;
    }

    let mut resources: Vec<ResourceDescriptorItem> =
        resource.iter().map(|x| x.as_parsed_arg().clone()).collect();
    let cpu_resources = resources.iter().find(|x| x.name == CPU_RESOURCE_NAME);
    if cpu_resources.is_none()
        && let Some(cpus) = cpus
    {
        resources.push(ResourceDescriptorItem {
            name: CPU_RESOURCE_NAME.to_string(),
            kind: cpus.as_parsed_arg().clone(),
        });
    };

    let resources = ResourceDescriptor::new(resources, Default::default());
    resources.validate(true).ok()?;
    Some(resources)
}

async fn dry_run_command(mut session: ClientSession, opts: DryRunOpts) -> anyhow::Result<()> {
    let parameters = match opts.subcmd {
        DryRunCommand::Pbs(params) => args_to_params(ManagerType::Pbs, params),
        DryRunCommand::Slurm(params) => args_to_params(ManagerType::Slurm, params),
        DryRunCommand::Firecrest(params) => firecrest_args_to_params(*params),
    };
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::DryRun {
        parameters: parameters?,
    });

    rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::DryRunSuccessful) => ()
    )
    .await?;

    log::info!(
        "A trial allocation was submitted successfully. It was immediately canceled to avoid \
wasting resources."
    );
    Ok(())
}

async fn add_queue(mut session: ClientSession, opts: AddQueueOpts) -> anyhow::Result<()> {
    let (parameters, dry_run) = match opts.subcmd {
        AddQueueCommand::Pbs(params) => {
            let no_dry_run = params.no_dry_run;
            (args_to_params(ManagerType::Pbs, params), !no_dry_run)
        }
        AddQueueCommand::Slurm(params) => {
            let no_dry_run = params.no_dry_run;
            (args_to_params(ManagerType::Slurm, params), !no_dry_run)
        }
        AddQueueCommand::Firecrest(params) => {
            let no_dry_run = params.shared.no_dry_run;
            (firecrest_args_to_params(*params), !no_dry_run)
        }
    };

    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::AddQueue {
        parameters: parameters?,
        dry_run,
    });

    let response = rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueueCreateResponse(response)) => response
    )
    .await?;

    match response {
        QueueCreateResponse::Created(queue_id) => {
            if dry_run {
                log::info!(
                    "A trial allocation was submitted successfully. It was immediately canceled to avoid wasting resources."
                );
            }

            log::info!("Allocation queue {queue_id} successfully created");
        }
        QueueCreateResponse::DryRunFailed(error) => {
            log::error!("Dry-run (test allocation submission) has failed");
            return Err(anyhow::anyhow!("{error}"));
        }
    }

    Ok(())
}

async fn remove_queue(
    mut session: ClientSession,
    queue_id: QueueId,
    force: bool,
) -> anyhow::Result<()> {
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::RemoveQueue { queue_id, force });

    rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueueRemoved(_)) => ()
    )
    .await?;

    log::info!("Allocation queue {queue_id} successfully removed");
    Ok(())
}

async fn print_allocation_queues(
    gsettings: &GlobalSettings,
    mut session: ClientSession,
) -> anyhow::Result<()> {
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::ListQueues);
    let response = rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueueList(r)) => r
    )
    .await?;

    gsettings.printer().print_autoalloc_queues(response);
    Ok(())
}

async fn print_allocations(
    gsettings: &GlobalSettings,
    mut session: ClientSession,
    opts: AllocationInfoOpts,
) -> anyhow::Result<()> {
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::GetQueueInfo {
        queue_id: opts.queue,
    });
    let mut allocations = rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueueInfo(allocs)) => allocs
    )
    .await?;
    filter_allocations(&mut allocations, opts.filter);
    gsettings.printer().print_allocations(allocations);
    Ok(())
}

async fn pause_queue(mut session: ClientSession, opts: PauseQueueOpts) -> anyhow::Result<()> {
    let PauseQueueOpts { queue_id } = opts;
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::PauseQueue { queue_id });

    rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueuePaused(_)) => ()
    )
    .await?;

    log::info!("Allocation queue {queue_id} successfully paused");

    Ok(())
}

async fn resume_queue(mut session: ClientSession, opts: ResumeQueueOpts) -> anyhow::Result<()> {
    let ResumeQueueOpts { queue_id } = opts;
    let message = FromClientMessage::AutoAlloc(AutoAllocRequest::ResumeQueue { queue_id });

    rpc_call!(session.connection(), message,
        ToClientMessage::AutoAllocResponse(AutoAllocResponse::QueueResumed(_)) => ()
    )
    .await?;

    log::info!("Allocation queue {queue_id} successfully resumed");

    Ok(())
}

fn filter_allocations(allocations: &mut Vec<Allocation>, filter: Option<AllocationStateFilter>) {
    if let Some(filter) = filter {
        allocations.retain(|allocation| {
            let status = &allocation.status;
            match filter {
                AllocationStateFilter::Queued => matches!(status, AllocationState::Queued { .. }),
                AllocationStateFilter::Running => {
                    matches!(status, AllocationState::Running { .. })
                }
                AllocationStateFilter::Finished => {
                    matches!(status, AllocationState::Finished { .. })
                }
                AllocationStateFilter::Failed => {
                    matches!(status, AllocationState::Finished { .. }) && status.is_failed()
                }
            }
        })
    }
}
