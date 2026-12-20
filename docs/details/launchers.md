# Launchers

A launcher decides where workflow managers start. It is to starting managers
what a remote is to reaching a machine: a named bundle containing
`launcher.json` and one executable named `launcher`. The bundle's `check` and
`start` operations let *httk-workflow* validate an environment and start
managers without scheduler-specific commands in the workflow engine. The
built-in `process` launcher is a workspace's default; named launchers such as
`slurm` submit managers through an external scheduler.

Named launchers are resolved project-first, then globally. A project-local
bundle lives at `httk_project/launchers/NAME`, a global one at
`~/.config/httk/launchers/NAME`.

## Inspecting and changing configuration

```console
httk launcher show cluster --json
httk launcher set cluster slurm.partition=gpu
httk launcher unset cluster slurm.partition
httk launcher set cluster --add confine.devices=/dev/example
httk launcher set cluster --remove confine.devices=/dev/example
httk launcher remove cluster
```

`set NAME KEY=VALUE` replaces a whole value and `unset NAME KEY` restores
fallback behavior. `set --add` and `set --remove` edit the colon-separated
`confine.devices`, `confine.pmix_roots` and `confine.readonly_paths` lists; one
`set` applies its `KEY=VALUE` pairs, then `--add`, then `--remove`, and saves
only when all of them are valid. Removing the last path leaves an explicit
empty list; unsetting the key restores its default.
Removing a launcher removes its bundle, not workspaces or running managers.

## Setting one up

The packaged kind is `slurm`. Create a global launcher profile on a machine
where `sbatch` is available:

```console
$ httk launcher add --kind slurm --global cluster
$ httk launcher check cluster
```

Settings can also be given at creation:

```console
$ httk launcher add cluster --kind slurm --global slurm.partition=batch
```

Launcher settings are non-secret configuration stored in `launcher.json` and
shared with the project; credentials do not belong there.

Then select the launcher in the workspace. The workspace setting is separate
from the bundle, so several workspaces can use the same launcher with different
workspace-level values:

```console
$ httk workspace set -w default manager.launch=cluster
$ httk workspace set -w default manager.workers=4
$ httk workspace set -w default slurm.account=project-123
$ httk workspace set -w default slurm.time_limit=02:00:00
$ httk workspace set -w default environment.prelude='module load httk'
$ httk run --count 4 --workspace default
```

`httk run --count 4` returns the submitted scheduler job IDs.

### Workspace settings

| Setting | Meaning |
| --- | --- |
| `manager.launch` | Launcher name; the built-in `process` launcher is the default. |
| `manager.count` | Default number of managers; `--count N` overrides it for one invocation. |
| `manager.workers` | Default number of workers per manager; `--workers N` overrides it. |
| `manager.command` | The manager interpreter/command used after `environment.prelude`; without a prelude, the launching Python interpreter is used (for a daemon submission, the daemon configuration's `python`). |
| `manager.allocation` | The `--allocation` probe a launcher passes its managers: `auto`, `none`, `slurm`, `host` or `exec:PATH`; the Slurm launcher's default is `slurm`. |
| `manager.launch_template` | Argv template for the attempt launch prefix; placeholders `{procs}` `{nodes}` `{hosts}` `{nodefile}` `{gpus}` `{mem}` `{cpus_per_proc}`, and `{launch_arguments}` as a whole word, which expands to the `manager.launch_arguments` words and then the launch arguments the scheduling algorithm chose (zero or more words; without it the algorithm's are appended and a non-empty `manager.launch_arguments` is refused). |
| `manager.launch_mpi` | Slurm MPI plugin appended as `--mpi=<name>` to the built-in Slurm launch step (for example `pmi2` for Intel MPI); ignored when `manager.launch_template` is set. |
| `manager.launch_arguments` | Words of your own, split like shell words, added to the launch prefix after the built-in Slurm step's arguments, or at the `{launch_arguments}` word of `manager.launch_template` (a template without that word refuses a non-empty value); before the scheduling algorithm's words. No effect where no prefix applies. See [placement and binding](taskmanager.md#placement-and-binding). |
| `manager.confine.block_mpi_spawn` | Under `manager.confine=bwrap`: `on` (default) relays confined ranks' Slurm PMI-1 and refuses `MPI_Comm_spawn`, `auto` does so only when Slurm sets `PMI_FD`, `off` passes Slurm's PMI through; see [PMI-2 launches](workspace_daemon.md#pmi-2-launches-intel-mpi). |
| `manager.bind_cpus` | `true`, `1` or `yes` pins locally executed attempts to the CPUs of their processor slots; off by default. |
| `manager.gpu_sharing` | `off` (default) or `mps`: run `gpu_share` jobs on slices of the manager's own GPUs through NVIDIA MPS; read once at manager start. See [sharing GPUs](taskmanager.md#sharing-gpus-nvidia-mps). |
| `manager.scheduling` | The managers' scheduling algorithm: `greedy` (default), `aging`, or an installed one; see [scheduling algorithms](taskmanager.md#scheduling-algorithms). |
| `manager.scheduling.<name>.<option>` | An option of scheduling algorithm `<name>`, such as `manager.scheduling.aging.interval`; an option the algorithm does not declare refuses its managers' start. |
| `manager.confine`, `confine.*` | Attempt confinement; see [Confinement](#confinement). |
| `slurm.account` | Slurm account directive. |
| `slurm.partition` | Slurm partition directive. |
| `slurm.time_limit` | Slurm time limit directive; a string is a Slurm `--time` duration and an integer counts minutes. |
| `slurm.time_limit_max` | The longest `--time-limit` a start may request, in the same form; defaults to `slurm.time_limit`, so a start can only shorten it. Not a batch directive. |
| `slurm.nodes` | Number of Slurm nodes. |
| `slurm.cpus_per_task` | CPUs per Slurm task. |
| `slurm.ntasks` | Number of Slurm tasks. |
| `slurm.ntasks_per_node` | Slurm tasks per node. |
| `slurm.mem` | Slurm memory allocation. |
| `slurm.gres` | Slurm generic resource request. A manager reads its GPU count from whichever form the job requested: `--gpus`, `--gpus-per-node`, `--gpus-per-task`, or `--gres=gpu:N`; each gives per-node counts when Slurm exports the per-node, per-task or batch-node GPU variables that determine them, and the aggregate count only otherwise. |
| `slurm.reservation` | Slurm reservation. |
| `slurm.export` | Launcher setting only, never read from workspace settings: sbatch `--export` mode for a workspace-daemon manager submission, `NONE` (default) or `NIL`. |
| `slurm.sbatch_options` | Further `sbatch` options as one string of shell words, each `--name` or `--name=value`; see below. |
| `environment.prelude` | Shell setup run before the manager, such as a module load or environment activation. |

Keys outside these tables under `manager.`, `slurm.` or `environment.` have
no effect, and an unknown `confine.*` key makes managers refuse to start:
`workspace show` and `launcher show` mark them *unrecognized*, and
setting one prints a warning. `launcher show` also marks a key a `slurm`
launcher does not read, such as `manager.launch`; a launcher of another kind
reads its settings with its own executable, so its keys are only *undeclared*.
An `sbatch` option without a key of its own goes in `slurm.sbatch_options`.

The `slurm.*` values become batch directives, except `slurm.time_limit_max`,
which bounds `--time-limit` (see below), and `slurm.export`, which sets
the `sbatch --export` command-line mode (`NONE` or `NIL`, default `NONE`) of a
workspace-daemon manager submission; see the site's `sbatch` manual for what
each mode means. `environment.prelude` runs before
the manager under `set -e`, and `manager.command` is then looked up on the
resulting `PATH`. Without a prelude, the launcher preserves the Python
interpreter that started the command.

`slurm.sbatch_options` passes options that have no keyed setting. Each word
becomes one `#SBATCH` line, after httk's own directives:

```console
$ httk launcher set cluster 'slurm.sbatch_options=--qos=high --constraint=rome --mail-type=END'
```

Write long options only (`--qos=high`, not `-q high`); quote a value with
spaces in shell style (`--comment="nightly run"`). An empty setting passes no
options (use `httk launcher unset NAME slurm.sbatch_options` to drop the key). Backslashes,
control characters, empty option values and repeated options are refused. So
are the options httk sets itself (`--job-name`, `--chdir`, `--output`,
`--error`, `--input`, `--export`, `--export-file`, `--parsable`, `--clusters`,
`--requeue`, `--no-requeue`, `--wrap`, `--array`, `--uid`, `--gid`,
`--get-user-env`, `--test-only`, `--wait`), those that make `sbatch` exit
without submitting (`--help`, `--usage`, `--version`), and those with a keyed
setting above (`--time` is `slurm.time_limit`, `--mem` is `slurm.mem`, and so
on), including any abbreviation of them, since `sbatch` accepts unambiguous
prefixes. A launcher
value replaces a workspace value entirely; the two are not combined. An
`SBATCH_*` variable in the environment of the user who runs `httk run`
outranks the script's directives.

For MPI programs, `slurm.ntasks` requests the total number of processes and
`slurm.ntasks_per_node` their placement per node, while `slurm.cpus_per_task`
requests the CPU cores allocated to each process. Set the task count for MPI
ranks, and use `cpus_per_task` when each rank needs several cores.

### Overrides and debugging

`--launcher NAME` overrides `manager.launch` for one invocation, including
`--launcher process`:

```console
$ httk run --workspace default --count 4 --launcher cluster
```

For a debugging pass, run exactly one manager in the current process:

```console
$ httk run --count 1 --inline --workspace default
```

`--inline` shows manager output directly and ignores the workspace launcher.
`--detach` starts `process` managers detached and returns immediately.

With a Slurm launcher whose effective settings (workspace settings overridden
by the launcher's) set a bound, `slurm.time_limit` or `slurm.time_limit_max`,
`--time-limit DURATION` replaces `slurm.time_limit` as
the jobs' `--time` for this start, and the managers follow that allocation's
end. The launcher refuses a duration above `slurm.time_limit_max` (by default
`slurm.time_limit`); `launcher add` and `launcher set` refuse a
`slurm.time_limit` above `slurm.time_limit_max`. With any other launcher, or a
Slurm launcher whose `slurm.time_limit` is unset, `0` or `UNLIMITED` without a
`slurm.time_limit_max`, `--time-limit` stays the managers' own deadline:

```console
$ httk launcher set cluster slurm.time_limit_max=1-00:00:00
$ httk run --workspace default --launcher cluster --time-limit 12:00:00
```

The printed result's `time_limit` is the effective `--time`.

Launch behaves the same on a login node, through a workspace addressed by a
configured `machine_names` name, and when a remote invokes the manager on its
owning machine: the remote supplies transport, and the target workspace's
launcher starts the managers.

### Generated files

After submission, the Slurm template leaves its generated files below the
workspace:

```text
logs/launchers/<launch id>.sbatch
logs/launchers/<launch id>.out
logs/managers/<manager-id>.log
```

Every launcher gives each manager a fresh launch id, exports it as
`HTTK_LAUNCH_ID`, and writes everything it produces for that manager as
`logs/launchers/<launch id>.<ext>`: here the batch script and the scheduler
output, standard error merged into `<launch id>.out`. The process launcher
writes the manager's standard output and error to `<launch id>.out` the same
way. The manager records its launch id in its `owner.json`, and
`httk workspace gc` (category `launcher_logs`) removes launcher output after
`retention.trash_days` once no owner records that id. Each manager writes its
own log `logs/managers/<manager-id>.log`; no file is shared between managers.

## Several launchers

Create separate profiles when, for example, CPU and GPU managers need different
queues or reservations:

```console
$ httk launcher add cpu --kind slurm --global slurm.partition=cpu
$ httk launcher add gpu --kind slurm --global slurm.partition=gpu
$ httk launcher set gpu slurm.reservation=gpu-a100
$ httk run --workspace default --launcher cpu --count 4
$ httk run --workspace default --launcher gpu --count 2
```

Settings in a launcher's `launcher.json` `settings` object take precedence over
workspace settings with the same key, so `cpu` and `gpu` keep different
scheduler values while starting managers for the same workspace. `launcher
list`, `launcher show [--json]`, and `launcher remove` inspect and manage the
visible bundles.

## Confinement

A manager with `manager.confine=bwrap` starts every attempt in a Bubblewrap
sandbox in which the workspace is read-only and only the attempt's own job
directory is writable; parallel launches go through the trusted manager. The
manager itself stays unconfined. {doc}`taskmanager` describes the sandbox, and
{doc}`workspace_daemon` the deployment that requires it. Set the keys on a
launcher or as workspace settings:

| Key | Default | Meaning |
| --- | --- | --- |
| `manager.confine` | `none` | `none` runs attempts unconfined; `bwrap` confines each attempt. |
| `confine.readonly_paths` | existing of `/usr`, `/bin`, `/lib`, `/lib64`, `/etc`, the manager's resolved `sys.prefix` and `sys.base_prefix`, and the directories the `httk` packages are imported from, nested entries dropped | Colon-separated absolute paths bound read-only at their own paths into attempts and ranks. Must not cover `/`, `/tmp`, `/tmp/home`, `/proc` or `/dev`, or contain or lie inside the workspace; list a narrower directory such as `/software` rather than `/home`. |
| `confine.isolate_network` | `true` | `true` or `false` (also `1`, `0`): give attempts a private network namespace. Ranks of a confined launch always use the host network. |
| `confine.bwrap` | `bwrap` on `PATH` | Absolute path of the Bubblewrap executable. |
| `confine.devices` | none | Colon-separated device nodes below `/dev` bound into attempts and ranks, such as GPU or InfiniBand devices. |
| `confine.pmix_roots` | none | Colon-separated approved parents of the per-step PMIx directory exposed to ranks. |
| `confine.shm_root` | `/dev/shm` | Node-local parent of the per-launch directories `httk-<token>/`, whose `shm/` is the ranks' `/dev/shm`; it must be a tmpfs, which the manager checks at start and each rank helper checks before joining. |
| `confine.environment.<NAME>` | none | A variable set in every rank's environment, such as site MPI tuning; `NAME` is a portable identifier outside `HTTK_*`, the value at most 4096 bytes. The GPU visibility variables `CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`, `ZE_AFFINITY_MASK` and `GPU_DEVICE_ORDINAL` are refused: they would override every rank's own (see [rank sandboxes](workspace_daemon.md#rank-sandboxes)). |

Values are strings; an unknown `confine.*` key or a malformed value refuses the
manager's start, and is refused already by `launcher add` and
`launcher set` for a `slurm` launcher. With `bwrap`, a manager probes
Bubblewrap once when it starts and refuses to start if it cannot build the
sandbox. If confinement becomes unavailable later, for example after a
workspace setting changes, the manager stops claiming work and reports the
reason until it is available again.

### Pinned settings

A `slurm` launcher pins its own values of `manager.confine`,
`manager.launch_template`, `manager.launch_mpi`, `manager.launch_arguments`, `manager.confine.block_mpi_spawn`, `manager.bind_cpus`,
`manager.gpu_sharing`, `manager.scheduling`, every `manager.scheduling.*` option and every `confine.*` key on each manager it starts: they are passed as `--setting KEY=VALUE`, appended after any
`--setting` given on the command line, and the last occurrence of a key wins.
Pinned values override the workspace setting of the same key and stay fixed
for the manager's lifetime. Every other workspace setting, and any of these
keys the launcher does not set, is read live at each claim, except
`manager.scheduling` and its options, which a manager reads once when it
starts. The process
launcher has no bundle and pins nothing; set the keys as workspace settings,
or pass `--setting` to `httk run` yourself (the
option is not shown in `--help` and accepts only these keys); `httk run
--scheduling` and `--scheduling-option` pin the scheduling keys too, and a
`--setting` or launcher pin of the same key wins over them. Job parameters
and declared job environment never reach these keys.

```console
$ httk launcher add confined --kind slurm --global manager.confine=bwrap
$ httk run --workspace default --launcher confined --count 2
```

### Extending path lists

For the colon-separated path settings of a `slurm` launcher
(`confine.readonly_paths`, `confine.devices`, `confine.pmix_roots`),
`launcher set NAME --add KEY=PATH[:PATH...]` appends absolute paths in
order without duplicates, after any `KEY=VALUE` pairs, and prints the resulting value:

```console
$ httk launcher set confined --add confine.readonly_paths=/software:/opt/modules
```

When `confine.readonly_paths` is not set yet, the list starts from the default
computed by the interpreter running this command, so adding one path does not
drop the system directories, Python prefixes and *httk* import roots. List
everything a prelude or code needs at run time there: module trees, conda or
virtual-environment prefixes and code binaries.

## From Python

The launcher helpers are in `httk.workflow.launchers`. After a workspace has
been initialized, the equivalent setup and a scheduler submission are:

```python
import sys
from pathlib import Path

from httk.workflow import Workspace
from httk.workflow.launchers import (
    add_launcher,
    check_launcher,
    configure_launcher,
    list_launchers,
    resolve_launcher,
    start_managers,
)

project = Path(".").resolve()
workspace = Workspace(project / "default")

add_launcher(
    "cluster",
    template="slurm",
    settings={"slurm.partition": "batch"},
    global_=True,
)
target = resolve_launcher("cluster", project=project)
check_launcher(target)
print(list_launchers(project))
workspace.set_setting("manager.launch", "cluster")
workspace.set_setting("manager.workers", 4)

result = start_managers(
    target,
    workspace_root=workspace.root,
    argv=[
        sys.executable, "-m", "httk.core.cli", "run",
        "--by-path", "--workspace", str(workspace.root),
    ],
    count=4,
    settings=workspace.settings,
    timeout=None,
)
print(result)
```

`add_launcher` creates the bundle from the maintained template and
`check_launcher` runs its environment check. Pass a `settings` mapping to
`add_launcher`, or update an existing bundle with `configure_launcher` (the CLI
equivalent is `httk launcher set NAME KEY=VALUE...`).

For local debugging, bypass launcher submission and run one manager
in-process:

```python
from httk.workflow import TaskManager, Workspace

workspace = Workspace("default")
with TaskManager(workspace, maximum_workers=4) as manager:
    census = manager.run_until_idle()
print(census)
```

## Writing a launcher

A custom launcher is a versioned bundle with `launcher.json` and an executable
`launcher` that answers the `check` and `start` operations, each with one JSON
request and one JSON result. {doc}`launcher_authoring` has the complete bundle
layout, request and result documents, settings precedence, and refusal rules.
