**Automatic allocation** is one of the core features of HyperQueue. When you run HyperQueue on an HPC cluster, it allows
you to autonomously ask the allocation manager (PBS/Slurm) for computing resources and spawn
HyperQueue [workers](worker.md)
on the provided nodes.

Using this mechanism, you can submit computations into HyperQueue without caring about the underlying PBS/Slurm
allocations.

!!! Note "Job vs allocation terminology"

    It is common to use the term "job" for allocations created by an HPC allocation manager, such as PBS or Slurm, which are used to
    perform computations on HPC clusters. However, HyperQueue also uses the term "job" for [task graphs](../jobs/jobs.md).

    To differentiate between these two, we will refer to jobs created by PBS or Slurm as `allocations`. We will also refer
    to PBS/Slurm as an `allocation manager`.

## Allocation queue

To enable automatic allocation, you have to create at least one `Allocation queue`. The queue describes a specific
configuration that will be used by HyperQueue to request computing resources from the allocation manager on your behalf.

Each allocation queue has a set of [parameters](#parameters). You can use them to modify the behavior of automatic
allocation, but for start you can simply use the defaults. However, you will almost certainly need to specify some
credentials to be able to ask for computing resources using PBS/Slurm.

To create a new allocation queue, you can use the [`hq alloc add`](cli:hq.alloc.add.pbs) command. Any trailing
arguments (passed after `--`) will be passed verbatim directly to `qsub`/`sbatch` when requesting a new allocation.

=== "PBS"

    ```bash
    $ hq alloc add pbs --time-limit 1h -- -qqprod -AAccount1
    ```

=== "Slurm"

    ``` bash
    $ hq alloc add slurm --time-limit 1h -- --partition=p1
    ```

!!! tip

    Make sure that a HyperQueue server is running when you execute this command. Allocation queues are not persistent,
    so you have to set them up each time you (re)start the server (unless you use [journaling](server.md#resuming-stoppedcrashed-server)).

You have to specify the `--time-limit` parameter to tell HyperQueue the walltime of the requested allocations (the upper
limit on their duration). The automatic allocator will automatically pass this walltime to PBS/Slurm, along with the
number of nodes that should be spawned in each allocation. Other parameters, such as project credentials, account ID,
queue/partition name or the number of requested CPU or GPU cores per node have to be specified manually by the user
using the trailing arguments.

!!! warning

    The corollary of the paragraph above is that you **should not** pass the number of nodes that should be allocated or the allocation walltime in the trailing arguments. Instead, you can specify various [parameters](#parameters) that tell the automatic allocator how to configure these options.

Once the queue is created, HyperQueue will start asking for allocations in order to provide computing resources
(HyperQueue workers). The exact behavior of the automatic allocation process is described [below](#behavior). You can
create multiple allocation queues, and you can even combine PBS queues with Slurm queues.

!!! warning

    Note that the HQ server needs to have access to `qsub` or `sbatch` binaries on the node where it is executed. If you
    want to submit PBS/Slurm allocations on a remote cluster, you will need to use e.g. a proxy to redirect the commands
    to that cluster. See [this issue](https://github.com/It4innovations/hyperqueue/issues/695) for more information. If you
    have a use-case for such remote PBS/Slurm allocation submission, please [let us know](https://github.com/It4innovations/hyperqueue/issues),
    as we could try to make that easier in HyperQueue if there was enough interest in it.

    If the remote cluster exposes a [FirecREST](https://eth-cscs.github.io/firecrest-v2/) API, you can submit
    allocations to it through HTTP, without any access to `qsub`/`sbatch`; see [below](#firecrest).

### Parameters

In addition to arguments that are passed to `qsub`/`sbatch`, you can also use several other command line options when
creating a new allocation queue.

!!! tip
We recommend you to specify the worker resources that will be available on workers spawned in the given allocation queue
using the `--cpus` and `--resource` flags as precisely as possible. It will help the automatic allocator create the
first allocation more accurately.

#### Time limit

- Format[^1]: **`--time-limit <duration>`**

Sets the walltime of created allocations.

This parameter is **required**, as HyperQueue must know the duration of the individual allocations.
Make sure that you pass a time limit that does not exceed the limit of the PBS/Slurm queue
that you intend to use, otherwise the allocation submissions will fail. You can use the
[`dry-run` command](#dry-run-command) to debug this.

By default, workers will use a [time limit](./worker.md#time-limit) equal to the time limit of the queue (unless
overridden).

!!! Important
If you specify a [time request](../jobs/jobs.md#time-management)
for a task, you should be aware that the time limit for the allocation queue **should be larger than the time request**
if you want to run this task on workers created by this allocations queue, because it will always take some time before
a worker is fully initialized. For example, if you set `--time-request 1h` when submitting a task, and `--time-limit 1h`
when creating an allocation queue, this task will never get scheduled on workers from this queue, because the worker
will
get started with an actual time limit of e.g. `59m 58s`.

#### Backlog

- Format: `--backlog <count>`
- Default: `1`

Maximum number of allocations that should be queued (waiting to be started) in PBS/Slurm at any given time. Has to be a
positive integer.

!!! note

    The **backlog** value does not limit the number of running allocations, only the number of queued allocations.

!!! warning

    Do not set the `backlog` to a large number to avoid potentially overloading the allocation manager.

#### Maximum number of workers per allocation

- Format: `--max-workers-per-alloc <count>`
- Default: `1`

The maximum number of workers that will be requested in each allocation. Note that if there is not enough computational
demand,
the automatic allocator can create allocations with a smaller number of workers.

!!! note

    If you use [multi-node](../jobs/multinode.md) tasks, you will probably want to use this parameter to set the maximum
    number of workers in a queue to the size of your [groups](../jobs/multinode.md#groups).

Note that the number of workers always corresponds to the number of requested nodes, as the allocator
always creates a single worker per node in a single allocation request.

#### Maximum worker count

- Format: `--max-worker-count <count>`
- Default: unlimited

Maximum number of workers that can be queued or running across all allocations managed by the allocation queue. The
total amount of workers will be usually limited by the manager (PBS/Slurm), but you can use this parameter to make the
limit smaller, for example if you also want to manage allocations outside HyperQueue.

#### Minimal utilization

- Format: `--min-utilization <ratio>`
- Default: `0.0`

Minimal utilization can be used to avoid creating allocations if there is not enough computational demand at the moment.
If the scheduler thinks that it can currently make use of `N` of worker resources (on a range of `0.0 - 1.0`) in a
single allocation of this queue, `min-utilization` has to be at least `N`, otherwise the allocation will not be created.

It has to be a floating point number between 0.0 and 1.0.

The default minimal utilization is `0`, which means that an allocation will be created if the scheduler thinks that it
can use any (non-zero) amount of resources of worker(s) in the allocation.

#### Worker resources

You can specify [CPU](../jobs/cresources.md) and [generic](../jobs/resources.md) resources of workers spawned by the
allocation queue. The name and syntax of these parameters is the same as when you create a
[worker manually](../jobs/resources.md#worker-resources):

=== "PBS"

    ```bash
    $ hq alloc add pbs --time-limit 1h --cpus 4x4 --resource "gpus/nvidia=range(1-2)" -- -qqprod -AAccount1
    ```

=== "Slurm"

    ```bash
    $ hq alloc add slurm --time-limit 1h --cpus 4x4 --resource "gpus/nvidia=range(1-2)" -- --partition=p1
    ```
    
    If you do not pass any resources, they will be detected automatically (same as it works with
    `hq worker start`).

As noted [above](#parameters), we recommend you to set these resources as precisely as possible, if you know them.

#### Idle timeout

- Format[^1]: `--idle-timeout <duration>`
- Default: `5m`

Sets the [idle timeout](worker.md#idle-timeout) for workers started by the allocation queue. We suggest that you do not
use a long duration for this parameter, as it can result in wasting precious allocation time.

#### Worker start command

- Format: `--worker-start-cmd <cmd>`

Specifies a shell command that will be executed on each allocated node just before a worker is started
on that node. You can use it e.g. to initialize some shared environment for the node, or to load software modules.

The command is executed once per worker, i.e. once on every node of the allocation, when the allocation starts. It is
not executed for each task. It runs in the same shell that then starts the worker
(`<start-cmd> && hq worker start ...`), so environment changes made by the command itself (e.g. `module load` or
`export`) are inherited by the worker and by the tasks that it runs. If the command fails, the worker on that node is
not started.

!!! Note

    A [multi-node task](../jobs/multinode.md) is started only on its root node, while the start command was already
    executed on all nodes of the allocation, because each node runs its own worker. The task itself is responsible for
    starting processes on the other nodes (e.g. using `srun` or `mpirun` with `HQ_NODE_FILE`).

#### Worker stop command

- Format: `--worker-stop-cmd <cmd>`

Specifies a shell command that will be executed on each allocated node just after the worker stops on
that node. You can use it e.g. to clean up a previously initialized environment for the node.

The command is executed regardless of how the worker ended, and also when the
[worker start command](#worker-start-command) failed and the worker was not started at all
(`<start-cmd> && hq worker start ...; <stop-cmd>`). Write it so that it also works when the start command did
not finish its work.

!!! Warning

    The execution of this command is best-effort! It is not guaranteed that the command will always be executed. For example,
    PBS/Slurm can kill the allocation without giving HQ a chance to run the command.

#### Worker wrap command

- Format: `--worker-wrap-cmd <cmds>`

Specifies a string that will be prepended before the command used to start a worker on a node inside an allocation.

For example, if you specify `--worker-wrap-cmd "podman run"`, each worker will be started using `podman run hq worker start ...`.

The wrap command receives the worker command as separate arguments, with the shell quotes already removed (e.g.
`--resource score=sum(36)`). If you use your own wrapper script, pass the arguments on with `"$@"` (or a bash array) and
do not re-parse them with `eval` or `bash -c "$*"`:

```bash
#!/bin/bash
# ... prepare the environment ...
exec "$@"
```

#### Worker launch command

- Format: `--worker-launch-cmd <cmd>`

Replaces the command that HQ uses to start a worker on each node of an allocation. By default, HQ uses
`srun --overlap --ntasks=<N> --nodes=<N>` (Slurm) or `pbsdsh --` (PBS) for allocations with more than one node, and
starts the worker directly when the allocation has a single node. When you set this option, the worker of every
allocation is started using `<cmd> bash -c '<worker command>'` (`bash -l -c` for PBS), where the worker command also
contains the start, wrap and stop commands.

You can use it e.g. to stop the worker from inheriting a CPU binding that is set by default for job steps on your
cluster:

```bash
$ hq alloc add slurm --worker-launch-cmd "srun --external-launcher --ntasks-per-node=1" ...
```

The number of nodes can be different for each allocation, so do not put a fixed node count into the command. Use
options such as `--ntasks-per-node=1` or environment variables such as `$SLURM_JOB_NUM_NODES` instead.

#### Worker time limit

- Format[^1]: `--worker-time-limit <duration>`

Sets the time limit of workers spawned by the allocation queue. After the time limit expires, the worker will be
stopped.
By default, the worker time limit is set to the time limit of the allocation queue. But if you want, you can shorten it
with this flag to make the worker exit sooner, for example to give more time for
a [worker stop command](#worker-stop-command)
to execute.

!!! Note

    This command is not designed to stop workers early if they have nothing to do. This functionality is
    provided by [idle timeout](#idle-timeout).

#### Name

- Format: `--name <name>`

Name of the allocation queue. It will be used to name allocations submitted to the allocation manager. Serves for debug
purposes
only.

[^1]: You can use various [shortcuts](../cli/shortcuts.md#duration) for the duration value.

### Automatic dry-run submission

Once you create an allocation queue, HyperQueue will first automatically create a test "dry run" allocation, to make
sure that PBS/Slurm accepts the arguments that you have passed to the `hq alloc add` command. This allocation will be
created in a suspended mode and it will be then immediately cancelled, so that it does not consume any resources.

You can disable this behavior using the `--no-dry-run` flag when running `hq alloc add`.

You can also create a dry-run submission [manually](#dry-run-command).

## FirecREST

In addition to executing `qsub`/`sbatch` locally, HyperQueue can submit Slurm allocations through a
[FirecREST v2](https://eth-cscs.github.io/firecrest-v2/) REST API (available e.g. at [CSCS](https://docs.cscs.ch)).
Because the submission happens over HTTPS, **the server does not have to run on the target cluster**: you can keep a
long-running HyperQueue server on your own machine, a VM or a Kubernetes pod, and spawn workers on the cluster through
the API. The spawned workers then connect back to the server over TCP, exactly like manually started workers.

```bash
$ hq alloc add firecrest \
    --api-url https://api.cscs.ch/hpc/firecrest/v2 \
    --system daint \
    --token-url https://auth.cscs.ch/auth/realms/firecrest-clients/protocol/openid-connect/token \
    --client-id <your-client-id> \
    --remote-hq-path /users/<user>/hq \
    --remote-workdir /scratch/<user>/hq-alloc \
    --time-limit 1h -- --account=<account> --partition=<partition>
```

The queue behaves like a Slurm allocation queue (the allocations are ordinary Slurm jobs, trailing arguments are
passed to `sbatch` via `#SBATCH` directives, workers detect the Slurm environment), and all the generic
[parameters](#parameters) apply. The additional parameters are:

- **`--api-url`**: base URL of the FirecREST API.
- **`--system`**: name of the target cluster as known to FirecREST.
- The credentials used to access the API, see [authentication](#authentication).

### Authentication

HyperQueue can authenticate to the FirecREST API in one of two ways.

**Client credentials** (e.g. at CSCS), used in the example above. HyperQueue obtains short-lived access tokens with the
OAuth2 client-credentials grant and manages (caches, refreshes) them automatically.

- **`--token-url`**: OAuth2 token endpoint.
- **`--client-id`**: OAuth2 client ID.
- **`--client-secret-env`**: name of an environment variable that holds the OAuth2 client secret
  (`HQ_FIRECREST_CLIENT_SECRET` by default). The variable has to be set **in the environment of the server**. Only the
  variable name is stored in the queue configuration and in the journal; the secret itself is never persisted. This
  also means that when you restore a server from a [journal](server.md#resuming-stoppedcrashed-server), the variable
  has to be set again, otherwise the queue will not be restored. Such a queue is removed (also from the journal), so
  you will have to re-create it with `hq alloc add`.

**Access token file**, for sites where you obtain the access token yourself. For example, on
[LUMI](https://docs.lumi-supercomputer.eu/development/api/firecrest/), FirecREST accepts personal access tokens that
you generate in the LUMI web interface and that are valid for 24 hours:

```bash
$ install -m 600 /dev/null ~/.lumi-firecrest-token   # an empty file readable only by you
$ cat > ~/.lumi-firecrest-token                       # paste the token, then press Ctrl+D
$ hq alloc add firecrest \
    --api-url https://api.lumi.csc.fi/v1 \
    --system lumi \
    --access-token-file ~/.lumi-firecrest-token \
    --remote-hq-path /users/<user>/hq \
    --remote-workdir /scratch/<project>/hq-alloc \
    --time-limit 1h -- --account=<project> --partition=<partition>
```

- **`--access-token-file`**: path to a file that contains the access token (a JWT). The path refers to the machine
  where **the server** runs; a relative path is resolved against the working directory of `hq alloc add`. Only the path
  is stored in the queue configuration and in the journal, the token itself is never persisted. Make the file readable
  only by you, the token gives the same access to the cluster as your login. The server warns if other users can read
  it.

The server reads the file whenever it needs a token, so **to replace an expiring token, simply overwrite the file**
with a new one (e.g. copy it with `scp` to the machine where the server runs). There is no need to restart the server
or to recreate the queue. The server logs when it starts using a new token and when the token expires, and it warns
an hour before the expiration.

While the token is expired, missing, or rejected by the API, the queue does not submit new allocations and does not
update the status of its allocations. Already running workers are not affected, because they do not use the token.
Such errors do not count towards the limits that [pause](#rate-limits) the queue or that consider its allocations
finished, and the queue resumes as soon as you provide a valid token. This also applies when the server is restored
from a [journal](server.md#resuming-stoppedcrashed-server) while the token is unavailable.
A token rejected by the API is tried again only after 5 minutes, or as soon as you replace it.

!!! warning

    HyperQueue cannot cancel allocations without a valid token. Removing a queue with active allocations then fails
    and the queue is kept, so provide a new token and remove it again. If you stop the server while the token is
    unavailable, the Slurm jobs stay on the cluster and you have to cancel them there with `scancel`.

Because the server cannot assume anything about the cluster's filesystem, you also have to provide cluster-side paths
(they are used verbatim on the cluster and are not interpreted by the server):

- **`--remote-hq-path`**: path to the `hq` binary **on the cluster**, used to start the workers. It should be the same
  version as the server binary. The path is inserted into the allocation script without quoting, so it is expanded by
  the shell on the cluster (see the tip below).
- **`--remote-server-dir`** (optional): directory **on the cluster** containing the worker access file (`access.json`),
  which tells the workers where the server runs and provides authentication keys. If it is not set, the server uploads
  the access file itself, see [below](#worker-access-file).
- **`--remote-workdir`**: directory **on the cluster** used as the working directory of the allocations. The
  stdout/stderr of each allocation are placed there as `<allocation-name>.<slurm-job-id>.stdout` (`.stderr`). It has
  to exist before the first allocation starts. Unlike `--remote-hq-path`,
  it is **not** expanded by a shell (it is passed to FirecREST and to `#SBATCH --output/--error` as is), so it has to
  be an absolute path without environment variables, e.g. `/users/<user>/hq-alloc` rather than `$HOME/hq-alloc`. It
  also cannot contain whitespace or `%`, because it is used in `#SBATCH` directives.

### Worker access file

The workers need the worker access file of the server. Unless you set `--remote-server-dir`, the server uploads it to
the cluster through the FirecREST API when the queue is created (and again when the queue is restored from a
[journal](server.md#resuming-stoppedcrashed-server)), to:

```
<home>/.hq-server/firecrest/<server-uid>/access.json
```

- Only the worker part of the access file is uploaded; the client key never leaves the server.
- The directory is accessible only to you (`700`). The file is rewritten only when its content differs, so all
  queues of one server (e.g. on different partitions, or on clusters sharing the home filesystem) share one file,
  while each server uses its own directory.
- The home directory is derived from the filesystem that FirecREST reports as `users` and your user name, and it is
  verified to be owned by you. If this fails, `hq alloc add` reports an error.
- The uploaded files are not deleted, consistent with the server directories that HyperQueue keeps locally.

If you prefer to manage the access file yourself, or the automatic upload does not work on your cluster, pass
`--remote-server-dir`. In that case, generate the access file with
[`hq server generate-access`](cloud.md#splitting-access-for-client-and-workers) and copy it to that directory on the
cluster before creating the queue; nothing is uploaded.

!!! tip "Clusters with a shared home directory and different CPU architectures"

    Clusters sharing a home directory can still need different `hq` binaries (e.g. at CSCS, `daint` is `aarch64` and
    `eiger` is `x86_64`). If you keep the binaries in per-architecture directories, let the shell on the cluster pick
    the right one. Quote the path so that your local shell does not expand it:

    ```bash
    $ hq alloc add firecrest ... --remote-hq-path '$HOME/.local/$(uname -m)/bin/hq'
    ```

    A bare `--remote-hq-path hq` also works if the allocations inherit a `PATH` containing the right binary, which
    depends on how your FirecREST deployment submits jobs.

!!! important "Network requirements"

    The server itself only needs outbound HTTPS access to the FirecREST API. The spawned workers, however, initiate a
    TCP connection **from the compute nodes to the server** (to the worker port advertised in the access file), so the
    server has to run on an address reachable from the compute nodes. If the cluster firewall does not allow that
    connection, workers will fail to connect: you can either run the server somewhere reachable (e.g. inside the
    cluster's network) or tunnel the worker port (e.g. with a reverse SSH tunnel).

    If the server runs outside the cluster's network, this typically means it needs a public IP address with the worker
    port open for inbound connections. The access file has to advertise that address, otherwise the workers will try
    to connect to the server machine's local hostname. Set it with `--worker-host` when generating the access file
    (`hq server generate-access ... --worker-host=<PUBLIC_HOST>`), see
    [different hostnames for workers and clients](cloud.md#setting-different-server-hostname-for-workers-and-clients).

!!! tip "Submitting jobs from outside the cluster"

    When the client submitting HyperQueue jobs also runs outside the cluster, the default working directory and
    stdout/stderr paths of tasks are derived from the client's submission directory, which most likely does not exist
    on the cluster. Pass explicit cluster-side paths to `hq submit` using `--cwd`, `--stdout` and `--stderr`.

## Behavior

The (automatic) allocator submits allocations into PBS/Slurm based on current computational demand. When an allocation
starts, a HyperQueue [worker](worker.md) will start and connect to the HyperQueue server that queued the allocation. The
worker has the [idle timeout](worker.md#idle-timeout) set to five minutes, so it will terminate if it doesn't receive
any new tasks for five minutes.

The allocator coordinates with the HyperQueue scheduler to figure out how many workers (and allocations) are needed
to execute tasks that are currently waiting for computational resources. To determine that, the allocator needs to know
the exact resources provided by workers that connect from allocations spawned by a given allocation queue. Because we
cannot know these resources exactly until the first worker connects, the allocator can behave slightly differently
before the first worker from a given allocation queue connects.

For example, assume that you have specified that workers in a given queue will have `4` CPU cores (using `--cpus 4` when
running `hq alloc add`). Here are a few scenarios for which we show how would the allocator behave:

- If we have waiting tasks that require `8` cores, no allocation will be submitted, because workers from this queue
  definitely cannot compute these tasks.
- If we have waiting tasks that require `2` cores, the allocator knows that workers from this queue will be able to
  compute them, so it will submit as many allocations are required to compute these tasks (based on [backlog](#backlog)
  and other limits).
- If we have waiting tasks that require `2` cores and `1` GPU, the allocator will first submit a single allocation,
  because it is possible that the spawned worker will have a GPU (which just wasn't explicitly specified by the user in
  `hq alloc add`). Then:
    - If the connected worker has a GPU available, the allocator will submit further allocations for these waiting
      tasks.
    - If the connected worker doesn't have a GPU available, the allocator will not submit further allocations to compute
      tasks that require a GPU.

### Rate limits

The allocator internally uses rate limiting to avoid overloading the PBS/Slurm allocation manager by spawning too many
allocations too quickly.

It also uses additional safety limits. If `10` allocations in a succession fail to be submitted or if `3` allocations
that were submitted fail to start in a succession, the corresponding allocation queue will be
automatically [paused](#pausing-automatic-allocation). Submissions of a FirecREST queue that fail because its
[access token](#authentication) is unavailable are not counted.

## Pausing automatic allocation

If you want to pause the submission of new allocations from a given allocation queue, without removing the queue
completely, you can use the [`hq alloc pause`](cli:hq.alloc.pause) command.

If you later want to resume allocation submission, you can use the [`hq alloc resume`](cli:hq.alloc.resume) command.

## Stopping automatic allocation

If you want to remove an allocation queue, use the [`hq alloc remove`](cli:hq.alloc.remove) command:

```bash
$ hq alloc remove <queue-id>
```

When an allocation queue is removed, its queued and running allocations will be
canceled immediately.

By default, HQ will not allow you to remove an allocation queue that contains a running allocation.
If you want to force its removal, use the `--force` flag.

When the HQ server stops, it will automatically remove all allocation queues and cleanup all
allocations.

## Debugging automatic allocation

Since the automatic allocator is a "background" process that interacts with an external allocation manager, it can be
challenging
to debug its behavior. To aid with this process, HyperQueue provides a dry-run allocation test and also various sources
of information that can help you figuring out what is going on.

### Dry-run command

To test whether PBS/Slurm will accept the submit parameters that you provide to the auto allocator
without creating an allocation queue, you can use the [`hq alloc dry-run`](cli:hq.alloc.dry-run) command. It accepts the
same
parameters as [`hq alloc add`](cli:hq.alloc.add.pbs), which it will use to immediately submit an allocation and print
any encountered errors.

```bash
$ hq alloc dry-run pbs --time-limit 2h -- q qexp -A Project1
```

If the allocation was submitted successfully, it will be canceled immediately to avoid wasting resources.

### Finding information about allocations

- **[`Basic queue information`](#display-information-about-an-allocation-queue)** This command will
  show you details about allocations created by the automatic allocator.
- **Extended logging** To get more information about what is happening inside the allocator, start the HyperQueue
  [server](server.md) with the following environment variable:

    ```bash
    $ RUST_LOG=hyperqueue::server::autoalloc=debug hq server start
    ```

  The log output of the server will then contain a detailed trace of allocator actions.

- **Allocation files** Each time the allocator submits an allocation into the allocation manager, it will write the
  submitted
  bash script, allocation ID and `stdout` and `stderr` of the allocation to disk. You can find these files inside the
  server directory:

    ```bash
    $ ls <hq-server-dir>/hq-current/autoalloc/<queue-id>/<allocation-num>/
    stderr
    stdout
    job-id
    hq-submit.sh
    ```

  You can output the contents of the `stdout` and `stderr` files of an allocation using the [`hq alloc log`](cli:hq.alloc.log) command.

## Useful autoalloc commands

Below you can find a list of useful automatic allocation commands. The complete `hq alloc` CLI reference can be
found [here](cli:hq.alloc).

### Display a list of all allocation queues

The [`hq alloc list`](cli:hq.alloc.list) command will show basic information about all allocation queues.

```bash
$ hq alloc list
```

### Display information about an allocation queue

The [`hq alloc info`](cli:hq.alloc.info) command will show allocations in the selected allocation queue.

```bash
$ hq alloc info <queue-id>
```

You can filter allocations by their state (`queued`, `running`, `finished`, `failed`) using the `--filter` option.

### Display stdout/stderr output of an allocation

The [`hq alloc log`](cli:hq.alloc.log) command will print the stdout/stderr output of a specific allocation. It can be used to debug allocation errors (e.g. some PBS/Slurm problems) or the output of workers spawned in allocations.

```bash
$ hq alloc log <allocation-id> <stdout/stderr>
```
