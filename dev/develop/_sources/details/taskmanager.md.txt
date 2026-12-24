# Task-manager usage in detail

This guide covers setting up workspaces, installing workflows, submitting jobs,
running managers, and inspecting, controlling and maintaining workspaces. See
[the project and workflow command line](workflow_cli.md) for the complete
command tree and {doc}`workflow_filesystem_api` for the on-disk protocol.

## Setting up a workspace

### Initializing

`WORKSPACE` is optional. Without it, a command uses the closest enclosing
workspace, then the project's recorded default, the registry default, and
finally the per-user default workspace. A project does not contain workspaces;
record its routing explicitly with `workspace default NAME`.

`workspace init PATH` creates a named local workspace in a directory of its
own, which must be new or empty (it is never a project root), or adopts and
registers an existing workspace. The first local workspace initialized inside a
project becomes the project's default. *httk-workflow* owns the workspace top
level: `.httk-workspace/`, `jobs/`, `workflows/`, `logs/`, `postprocess/` and,
once enabled, `exchange/`. `REMOTE:PATH` initializes and names a workspace on
that remote.

```console
httk workspace init --name WORKSPACE runs/WORKSPACE
```

Library callers construct `Workspace(path)` directly; the registry is the
command-line contract. See {doc}`workflow_cli` for the whole `workspace` group
and {doc}`/campaigns` for spreading a very large run across many workspaces.

### Durability

Protocol publications are synchronized to storage by default. `--no-durable`
skips the `fsync` calls for throwaway workspaces: submission and transitions get
faster, but a node crash may lose the latest publications.

### Workspaces on a cluster

Manager launch is a property of the workspace. On the cluster, install the
packaged Slurm launcher and configure the workspace it owns:

```console
httk launcher add --kind slurm --global cluster
httk workspace init --name runs /scratch/rar/httk/runs
httk workspace set -w runs manager.launch=cluster
httk workspace set -w runs slurm.partition=batch
httk workspace set -w runs vasp.command=vasp_std
httk run --workspace runs --count 4
```

From a desk, the same operations reach that workspace through a remote as
`kappa:runs`; `run --workspace kappa:runs` invokes
`httk run --workspace runs --count 4 --detach` on kappa, which
uses the owning workspace's launcher. Move jobs there and back with
`job move` ({doc}`remotes`).

### Workspace policy

Policy tunables belong to the workspace rather than to a process, so every
manager, CLI and independent implementation attaching it agrees on them. They
live in `.httk-workspace/format.json`:

```console
httk workspace show -w WORKSPACE policy.visibility_deadline_seconds policy.retention
httk workspace set -w WORKSPACE policy.visibility_deadline_seconds=30 \
  policy.retention.attempt_control_days=14
httk workspace unset -w WORKSPACE policy.retention.trash_days
```

| Key | Default | Meaning |
| --- | --- | --- |
| `visibility_deadline_seconds` | `5.0` | How long another node's change may take to become visible; see [the visibility deadline](#the-visibility-deadline). |
| `retention.attempt_control_days` | absent (keep) | Age after which `gc` removes old attempt directories. |
| `retention.trash_days` | `1.0` | Age after which `gc` removes the logs of departed managers and their launcher output. |
| `retention.owner_tombstone_days` | `30.0` | Age after which `gc` removes the tombstone of a recovered owner. |
| `retention.daemon_history_days` | `30.0` | Age after which the [workspace daemon](workspace_daemon.md#quotas) retires settled requests and ended manager starts, freeing their quota; the daemon applies it, not `gc`, and never before a request's signed lifetime plus clock skew has passed. |

On the command line each key carries a `policy.` prefix (`policy.retention`
sets the whole object, `policy.retention.MEMBER` merges one member), and
`workspace unset` restores a key's default. Values are JSON, validated on
write; `null` or `"keep"` keeps a retention category forever, and an unknown
key is refused. A policy write is a
read-modify-write of `format.json`, verified by re-reading it and redone when
a concurrent writer replaced it in between; writers are not serialized, so the
last writer of a key wins. Managers read the policy when
they attach, so restart long-running managers after a change.

### Application settings

A workspace also holds *application settings*: a flat map of dotted names to
small values that a runner resolves at run time, such as the VASP command or a
pseudopotential library. The SDK itself reads `children.placement` (`nested`
by default, or `flat`) to place spawned children, from the attempt's settings
snapshot only, so neither a job parameter nor the environment overrides it;
a manager's [pinned settings](launchers.md#pinned-settings) do apply, since
they enter that snapshot. The manager launch profile is also a workspace
setting, so each workspace carries its own scheduler requirements.

```console
httk workspace set -w WORKSPACE vasp.command=vasp_std
httk workspace show -w WORKSPACE
```

The `slurm.*` settings become batch directives of the workspace's Slurm
launcher ({doc}`launchers`). A runner reads a setting with
`a.setting("vasp.command")`, resolved in layers: the job's inputs, a real
`HTTK_VASP_COMMAND` deployment override, the workspace setting, then the
runner's default. The manager exports scalar settings into each attempt's
environment and snapshots them into `HTTK_WORKFLOW_CONTEXT`, so settings are
non-secret configuration: do not store credentials there.

## Shared filesystems

Several nodes under the same account may attach one workspace, so metadata
visibility is part of the filesystem configuration. The protocol uses no file
locks and no hard links; all coordination is atomic renames of directories
whose names are fresh tokens.

### Mount options

- NFS: use a **hard** mount; a soft mount can apply a rename after reporting a
  failure. Bound attribute caching, starting with `actimeo=5` (or
  `acdirmin=1,acdirmax=5`) and `lookupcache=positive`. With the default
  `acdirmax=60`, another node may legally serve a stale directory listing for
  up to a minute. `noac` is correct but usually far too slow for a workspace
  with many jobs. `nolock` is fine. Use NFSv4.1 or newer where available.
- Lustre and GPFS: no special options.
- Mounts backed by an object store, and FUSE caches without rename atomicity,
  are not supported. The protocol requires `rename(2)` to be atomic and a
  rename onto a non-empty directory to fail.

### The visibility deadline

A decision that rests on something being absent (another owner's job gone, a
join child vanished, a request's job not found) is only taken after the
observation has been repeated across `visibility_deadline_seconds`. Set it
comfortably above the mount's worst-case staleness window:

| Filesystem | Recommended `visibility_deadline_seconds` |
| --- | --- |
| Local disk, tmpfs, single node | `5` (the default) |
| Lustre, GPFS, BeeGFS | `10` |
| NFS with `actimeo=5` | `30` |
| NFS with default caching (`acdirmax=60`) | `120` |

The deadline costs nothing in the common case: it delays only destructive
decisions and recovery of dead owners.

### Clocks

No decision that hands over a job or removes data depends on a clock. Clocks
pace retries, schedule deadlines and drains, date records and drive retention.
Two policies use them to fail or set aside, never to let a second writer in: the
join grace and the quarantine of stale request files. Heartbeats are
informational only.

## Installing workflows

A job runs only a workflow installed in its workspace, together with every
workflow it calls. Install once, then create jobs by id or short name:

```console
httk workflow install --workspace WORKSPACE 'git+https://github.com/httk/workflows-vasp#vasp-relax'
httk workflow install --workspace WORKSPACE ./my-workflow
httk workflow list -w WORKSPACE
httk job new --workspace WORKSPACE vasp.relax --input structure=POSCAR
```

`job new --install` installs a missing workflow first, and a runner file,
command template or bare workflow document given to `job new` is always
installed ad hoc. Installation copies the package into
`workflows/<slug>--<h16>/`, installs its declared calls (unless `--no-calls`)
and builds a `[workflow.build]` package for this platform (unless
`--no-build`). `httk workflow build` builds an installed workflow for another
platform, and `httk workflow uninstall --workspace WORKSPACE SELECTOR` removes
one; `--check` warns about unfinished jobs that still use it.

`job move` (and `push`/`pull`) installs the workflows its jobs need
in the destination when it lacks them and the source has them, never replacing
an installation (see {doc}`remotes`). Otherwise a job ejected, adopted, or
transferred with `--no-workflows` into a workspace that lacks its workflow
stays `ready` and unclaimed until the workflow is installed there; `job adopt`
and `job move` warn about it, and `job why` and `job precheck` name
it. Do not reinstall a workflow that unfinished jobs
use: an id is one workflow, and the installed digest is recorded at each launch
(`workflow_pin`), not enforced. Nothing refuses a reinstall, but each
consequence is reported: `workflow install` warns and names the unfinished
jobs that use the id (running attempts lose the old tree, later steps run the
new one); the manager logs a warning when a job's next launch runs a different
tree than its last; `job why` reports a `workflow pin` check when the installed
tree differs from the last launch's pin; and `httk collect` refuses such a job
with both digests and the remedies: reinstall the tree it ran with, or rerun
the job on the installed tree (`httk job restart --reason TEXT JOB`
for a failed or paused job, or `job resume --tree` when it failed waiting on
failed children; a succeeded job is deleted with `httk job delete` and created
again).
To edit the runner for one job only, unlock the job and edit its own copy of
the package instead (`httk job unlock`, see {doc}`/restarting_jobs`).

## Submitting jobs

`job new` scaffolds and submits jobs; see {doc}`workflow_cli`. A payload
prepared some other way, a directory with an immutable `job.json` naming an
installed workflow, is submitted as it is:

```console
httk job submit --workspace WORKSPACE PAYLOAD
```

The placement comes from the payload's `job.json`. Submission copies by
default; `--move` does a same-filesystem rename and consumes the source
directory. Job directories never nest: no placement component may itself parse
as a job key (`<tag>--<uuid>`). Submission, adoption and spawned children all
refuse such a placement (spawned children default to a nested
`<parent key>.children` placement; see {doc}`/campaigns`); a spawn that names one fails the parent attempt with
`protocol_error`.

## Checking readiness

### The precheck

Run the read-only precheck before starting managers:

```console
httk job precheck --workspace WORKSPACE
httk job precheck --workspace WORKSPACE --json
```

For `ready`, `waiting` and `paused` jobs it reports environment entries and
how they resolve, whether the job's workflow and its calls are installed and
built here, jobs **no live manager can claim** (naming the closest manager's
unmet requirements), jobs of a built-in format (CWL, PWD, jobflow, httk v1)
whose engine modules are absent (with the pip extra to install;
`indeterminate` while a live manager may have them), and declared **required
inputs** missing from the payload. Any problem gives exit status `1`. The
report is advisory; the authoritative checks run at claim and at attempt start.

### Which owners serve a workspace

`httk workspace owners WORKSPACE` (alias `workspace managers`) lists every
registered owner (managers, CLI processes, daemons) with its kind, host,
process, allocation end and its liveness from the read-only death proof. It
answers what serves the workspace without a `job why` on an arbitrary job.
`--kind manager` narrows it.

## Running managers

### Starting a manager

```console
httk run --workspace WORKSPACE --workers 8
httk run --workspace WORKSPACE --pool vasp --capability gpu --workers 4
```

Without pool configuration, a manager advertises the reserved `default` pool;
`--pool` replaces it, so `--pool vasp` alone does not claim `default` jobs.
By default it runs until idle, which suits batch invocations and tests; pass
`--keep-running` to keep serving. Idle means no attempt running and no job it could
claim; a manager that serves the workspace's exchange also waits while the
inbox holds an entry it may still adopt or a finished exchange tree of its
pools can be (or was asked to be) returned, and does not exit as idle within
`--idle-grace` seconds of starting (default 120, ending with `--idle-timeout`
when that is shorter), so a bundle still arriving or being adopted by another
manager is not missed. Exchange work it cannot progress, such as a return
waiting for the client to fetch an earlier copy, does not hold it. A manager
whose ready jobs wait for unavailable confinement also waits out the grace,
re-probing, and then exits with status 2 naming confinement instead of
reporting idle. Ready jobs left waiting for GPU health also end it with
status 2; see [Sharing GPUs](#sharing-gpus-nvidia-mps).

Pools whose name starts with `exchange-` belong to the exchange: adoption sets
`exchange-<key>` from the bundle's `owner_key` (see {doc}`workspace_daemon`),
the workspace daemon's managers claim only the pool of the key that started
them, and the children of an exchange job (keyed or keyless, `origin`
`exchange`) stay in its pool. A job outside the exchange cannot place a child in
an exchange pool: its outcome fails with `protocol_error`.

A manager registers as an owner in `.httk-workspace/owners/<owner-id>/`, claims
a job by renaming its directory into `jobs/owned/<owner-id>/`, and is from then
on the only writer of that job. It acts only on jobs whose directory and
`job.json` its own account owns. A job directory is written by the job it
holds, so the manager treats what a job wrote as hostile: it reads outcomes,
transactions, children and the payload it seals only once the attempt and
every launch it made have been reaped, and never follows a symlink there.

### Launching managers

`run` launches managers through the launcher bundle that the
workspace's `manager.launch` setting selects: the built-in `process` launcher
starts detached local processes, and a named bundle, such as the Slurm launcher
`cluster` above, starts them as it defines. `manager.count`, `manager.workers`,
`manager.command`, `manager.allocation` and the launch-prefix and confinement
settings shape the launch; {doc}`launchers` lists them all, and which of them a
`slurm` launcher pins on its managers
([pinned settings](launchers.md#pinned-settings)).

`--inline` runs one manager in the current process, ignoring the workspace
launcher, and combines only with `--count 1`. `--detach` starts the managers
and returns immediately. A remote workspace always uses this detached
invocation once the remote adapter has reached its owning machine.

The packaged Slurm launcher writes one mode-0700 batch script per manager,
`logs/launchers/<launch id>.sbatch`, submits each once, and returns the Slurm
job ids and launch ids; Slurm writes the manager's output to
`logs/launchers/<launch id>.out`. If
submission fails after one or more jobs were accepted, the command refuses with
text containing `submitted: N` and `job_ids: [...]`; cancel those jobs before
retrying.

### Confining attempts

With `manager.confine=bwrap` the manager, which stays trusted and unconfined,
starts each attempt inside a Bubblewrap sandbox:

- `jobs/` and `workflows/` are visible read-only at their real paths, and
  `.httk-workspace/format.json` is available as a read-only content snapshot.
  This keeps cross-job reads, `stage_input`, `Attempt.parent` and installed
  workflow reads working. The attempt's own job directory is writable at its
  real path; other workspace paths, including the rest of `.httk-workspace/`
  and `exchange/`, are absent, and the sandbox root is remounted read-only. The
  job's trusted entries
  (`job.json`, `state.json`, `.httk-job/seal.json`, `.httk-job/releases/`,
  `logs/` and `workflow/`) are read-only for the attempt and its ranks
  overlays (a symlinked one fails the launch), and the attempt cannot write the workspace root,
  `.httk-workspace/` or another job;
- the paths of `confine.readonly_paths` are read-only, and `/tmp`, `/proc`,
  `/dev/shm`, the user, PID, IPC and UTS namespaces and (unless
  `confine.isolate_network=false`) the network are private.

The full sandbox is described in
[confined attempts](workspace_daemon.md#confined-attempts). Whatever a prelude
or code needs at run time (module trees, conda or virtual-environment prefixes,
code binaries) must be listed in `confine.readonly_paths`. The PID namespace is
also what makes an attempt's end provable: an unconfined attempt can leave
processes behind. The keys and their defaults are in {doc}`launchers`.
Entries in `confine.readonly_paths` may not contain or lie inside the workspace;
list a narrower directory such as `/software` rather than `/home`.

A manager probes Bubblewrap when it starts and refuses to start if it cannot
build the sandbox or a confinement setting is malformed. If confinement becomes
unavailable after it started, it stops claiming work, logs the reason and
reports the ready jobs under `ready_blocked["confinement"]` until confinement is
available again. A workspace with the exchange extension requires
`manager.confine=bwrap` of every manager.

### Startup banner and idle summary

`run` prints one startup line (manager id, workspace, log
file, pools, capabilities, resources) and, on exiting idle, one summary line:

```text
idle: 3 succeeded, 1 failed, 2 not claimable here (capability=gpu: 2), 0 waiting on children, 0 paused
```

*Not claimable here* breaks ready jobs down by what this manager lacks: a pool,
a capability, an unmet `requires` of the installed workflow, a workflow or call
that is not installed or not built here, a `gpu_share` it cannot place or GPU
health ([Sharing GPUs](#sharing-gpus-nvidia-mps)), a resource beyond its
capacity, a `mintime` beyond the time it has left, or unavailable confinement. If the
manager reaches `--idle-timeout`, the advice names the mismatches and the flags
that would clear them rather than just suggesting a longer timeout.

### Logging

The console shows warnings and errors; the complete info-level record goes to
the manager's own file `logs/managers/<owner-id>.log`. `--log-level` raises or
lowers both, `--json-logs` writes one JSON object per line, and `--log-file
PATH` names a fixed file for one in-process manager. A manager rotates its log
at start and past 16 MiB, keeping one backup; `gc` (category `manager_logs`)
removes the logs of departed managers after `trash_days`.

A launcher gives each manager a fresh launch id (32 hexadecimal digits),
exported as `HTTK_LAUNCH_ID` and recorded in the manager's `owner.json`
(`null` for a manager started by hand). Everything the launcher produces for
that manager is `logs/launchers/<launch id>.*`: the Slurm script
`<launch id>.sbatch`, and standard output and error merged in
`<launch id>.out` (from Slurm, or from the process launcher). The `.out` file
receives the detached manager's console output on standard error (warnings by
default, everything with `--log-level debug`); it is not rotated and is kept
while the manager runs. Use `logs/managers/<owner-id>.log` (rotated) for
detailed logs. `gc` (category
`launcher_logs`) removes those files after `trash_days` once no owner record
carries the launch id, together with the published tails
`exchange/launchers/<launch id>.log` older than `trash_days`.

Each job also keeps its own timeline, `logs/runlog.jsonl`, appended only by its
owner, and the attempt output `logs/stdio.out`; `job log` prints them.

### Draining

A draining manager stops claiming, sends `SIGTERM` to its running attempts,
keeps committing their outcomes for up to `--drain-timeout` seconds (sending
`SIGKILL` to any attempt still running 10 s into the drain), gives back the
jobs it still holds, and exits successfully. Three things start a drain:

- `SIGTERM` or `SIGINT`, which batch systems send at walltime, for an `--keep-running`
  manager;
- `SIGTERM` (not `SIGINT`, which still stops at once) for a manager running
  until idle;
- reaching the drain point of a known allocation end (see
  [Time requirements](#time-requirements)), in either mode.

A signal during a drain the deadline started, or a second signal during a
signal drain, kills the attempts and exits immediately; the jobs it still holds
are recovered once its death is proven. An attempt the drain stopped that
published no outcome fails with `owner_lost` (an unclean restart, retried only
if `retry_policy.retry_on` lists it; a package declares it in
[`[workflow.retry_policy]`](workflow_packages.md#workflowretry_policy)), unless it had already exceeded its
`maxtime`, which stays `timeout`; an outcome the runner publishes on `SIGTERM`
wins as usual. A runner whose program runs under `ProcessSupervisor` (the
`httk.codes.<code>` run helpers, `httk_workflow_run`) ends by the `SIGTERM`
itself once the program is stopped, so it publishes none. During a stop (a
drain, a cancel, a `maxtime` stop) the manager waits for the attempt's whole
process group, also after the runner itself has exited, until the stop's grace
ends and it sends `SIGKILL`; the attempt is committed only once the group is
gone. After a drain the manager prints
`drained (<reason>): N attempt(s) left for recovery` instead of the idle
summary.

### Owners, death and recovery

A job changes hands only when its owner is **proven dead** or an operator
**attests** that it is. There is no lease and no time-based takeover: a manager
that stops heartbeating, freezes, or loses its node keeps its jobs until one of
those happens.

Every tick, a manager probes a few other registered owners and recovers those
proven dead. The proof comes from the process table of the host it runs on or
from the batch scheduler: the owner's process is gone on its recorded host
(boot id, pid and start ticks), or, observed from another host, its recorded
allocation has provably ended; and every launch it recorded under
`owners/<id>/launches/` has ended too. A probe that cannot decide says
`unknown` and changes nothing. `workspace status` writes the tombstone of an
owner it proves dead, and `workspace gc` (category `dead_owners`) recovers
every recoverable owner; a CLI owner killed by a signal is provable only on
its own host, so run `gc` there.

Recovery never continues another owner's work. It returns each job, unchanged,
to the state it was claimed from, and the next claimant reconciles it from its
`state.json`: a decided commit is finished, a pending release applied, an
attempt that never started is launched again, and an attempt that was running
without a published outcome fails with `owner_lost` under the retry policy. A
published outcome is committed, not rerun.

When no probe can decide (a host that is gone, an allocation nobody can be
asked about), the operator attests the death:

```console
httk workspace owners WORKSPACE
httk workspace attest-dead OWNER WORKSPACE --force --reason "node17 rebooted"
```

`attest-dead` runs the death proof first: an owner proven alive is refused, and
one the proof cannot decide needs `--force`. The next manager tick or
`workspace gc` then recovers its jobs. Attesting an owner that is still running
can apply a request twice and run work twice until that owner notices its
tombstone and stops (fail-stop: it kills every attempt it started and touches no
job). Even for a dead owner a narrow window remains in which a request can apply
twice; see {doc}`workflow_filesystem_api` under accepted limitations. Attest
only after confirming that the owner process and every launch it started are
gone.

Managers that share one allocation cannot recover each other's jobs before that
allocation (or the sibling's processes, on this host) ends.

### Unresolvable join children

A job `waiting` on a child that cannot be found in this workspace fails with
`dependency_failure` after `--join-grace-seconds` (default `3600`) instead of
waiting forever. `job why` on the waiting job shows each child and what blocks
it.

## Resources

### Advertising capacities

Managers may advertise integer resource capacities, such as
`resources={"procs": 8, "mem": 32768}`. On the command line, repeat
`--worker-resource` once per resource; for example, four workers sharing 32
CPUs and 128000 MB:

```console
httk run --workspace WORKSPACE --workers 4 \
  --worker-resource procs 32 --worker-resource mem 128000
```

Command-line capacities must be non-negative integers and override any
same-named capacity detected from the allocation. Labels other than `procs` and
`mem` are opaque to the manager. `manager.workers` remains the concurrency
limit, and there is no `manager.resources` workspace setting.

### How jobs are packed

A manager skips a ready job when one of its declared resources is missing,
zero-capacity, or larger than the manager's capacity (for a job with
[alternatives](#alternatives-and-value-domains): in every alternative). Such a job is never
claimed by that manager and is reported in the idle summary under
`ready_blocked["resources"]`. Jobs that fit are packed against the reservations
of running attempts.

`procs` and `mem` are special: a job that omits one gets the manager's fair
share (`capacity // workers`, or the whole capacity when that quotient is zero),
so undeclared jobs still occupy one worker's share. Only jobs declaring both can
pack more densely than one per worker.

A dynamic requirement published by an `advance` or `wait` outcome applies to the
next activation and is kept across retries. From the SDK:
`a.advance("analyse", resources={"procs": 1, "mem": 2000, "matlab_license_slots": 1})`.
The Bash bridge equivalent is
`httk_workflow_advance analyse --resource procs=1 --resource mem=2000 --resource matlab_license_slots=1`.
A dynamic requirement may also be a list of alternatives with value domains,
as below.

### Example

A workflow mixing a wide relaxation with dense analysis steps declares:

```toml
[workflow.resources]
procs = 4
mem = 16000            # MB

[workflow.steps.relax]
resources = { procs = 32, mem = 120000 }

[workflow.steps.analyse]
resources = { procs = 1, mem = 2000, matlab_license_slots = 1 }
```

and is served by:

```console
httk run --workers 4 \
  --worker-resource procs 32 --worker-resource mem 128000 \
  --worker-resource matlab_license_slots 2
```

`relax` then runs alone, while one-proc `analyse` steps run together, at most
two at a time because of the two `matlab_license_slots`.

### Alternatives and value domains

A requirement is one table or a list of 2 to 16 tables, its *alternatives*, in
preference order. This step runs on 16 to 64 processors, or on one GPU:

```toml
[[workflow.steps.relax.resources]]
procs = "16-64"
mem = "64000-"
maxtime = "24:00:00"

[[workflow.steps.relax.resources]]
gpus = 1
procs = 8
maxtime = "12:00:00"
```

From the SDK the same is `resources=[{...}, {...}]`, and from the Bash bridge
`--resource procs=16-64 ... --or --resource gpus=1 ...`; see
[the manifest](workflow_packages.md#workflowresources-and-workflowstepsname).

`procs`, `gpus`, `mem` and labels without a reserved meaning take a *value
domain* instead of one integer: comma-separated items, each `N`, `MIN-MAX` or,
for the last one, the open `MIN-`, such as `"16-32"`, `"8,16,32"`,
`"1-4,8-16"` or `"16-"`. Items are sorted and adjacent ones merged;
overlapping items, empty items, signs and 0 beside other values are refused.
Text holding one value (`"16"`, `"16-16"`) is that integer. `nodes`,
`gpu_share` and the time labels take no domain; the time labels may differ
between alternatives. `job.json`, outcomes and `state.json` store a list of
alternatives as a JSON array and a domain as a list of `[min, max]` pairs,
`max` `null` when open (`"1-4,8-"` is `[[1, 4], [8, null]]`).

The built-in choice starts the first alternative, in declared order, that is
not blocked and whose *minimum* (every label at its smallest allowed value)
fits the free resources now. It then raises its labels one at a time, `gpus`,
`procs`, `mem`, then the others by name, each to the largest allowed value
that fits with the labels before it at their chosen values and those after it
at their minimum. Accepted consequences:

- An alternative whose minimum does not fit counts as not fitting, even where a
  larger value would fit: `mem` is split over nodes in proportion to `procs`,
  so `{procs = "1-2", mem = 100}` on two nodes of 50 each fits only at 2
  processors.
- Each label is raised in turn: the result is not a global optimum.
- An open or wide domain takes all the free capacity it can reach, so jobs
  after it in the same pass may wait; give domains a maximum. It also takes
  the processors a suspended attempt gave back, which then cannot resume.

A [scheduling algorithm](scheduling_algorithm_authoring.md#choosing-resources)
can choose differently. Omitted `procs` and `mem` get the fair share in every
alternative. The attempt runs with one concrete value per label: the context
member `resources` (time labels included, in seconds), `resource_alternative`
(the declared index, 0 for a single table), and the variables
`HTTK_WORKFLOW_RESOURCES` (sorted `name=value` pairs joined by `,`, empty
without labels) and `HTTK_WORKFLOW_RESOURCE_ALTERNATIVE`. Settings and launch
options cannot set `HTTK_WORKFLOW_*` variables, and the ranks of confined
parallel launches do not receive these two.

The requirement an attempt chooses from comes from one level: the dynamic
requirement of the last `advance` or `wait` outcome, else the step's, else the
job's, taking the first that is a list, an empty table, or a table naming a
label other than the time labels. Each time label still resolves on its own
through the levels, with the selected level replaced by the alternative; a list
at another level contributes a time label only when all its alternatives
declare the same value, except that its largest `maxtime` always applies.

A job none of whose alternatives can run here is counted in the census under
the blocker of the alternative that got furthest through the checks (GPU
sharing, resources, GPU health, then time; the earlier alternative on a tie),
so a reason that clears by itself wins over a static one. `job why` lists the
alternatives and any pin; whether one fits a manager's free resources now is
not known there.

### Keeping the first choice

By default every attempt chooses afresh, so a retry may run another
alternative or other values. With `[workflow] reselect_resources = false` (or
`ChildSpec(reselect_resources=False)`; `job.json` then carries
`"reselect_resources": false`), the first attempt of an activation that
actually runs pins its choice: the alternative and the exact concrete
requirement it launched with, fair shares and time labels included, in
`state.json` `activation.resource_choice`. Retries, `continue` and `restart`
keep it on any manager; the next activation (an advance, a join, or
`override_step`) chooses afresh. A vetoed, held or failed launch pins
nothing, and `job debug` never pins.

A pinned job waits until exactly its pin fits. A manager it can never fit
reports it as `resources pinned`; to choose afresh, pause the job, then
`override_step` to its step. An invalid stored requirement or pin, possible
only by hand editing, is reported as `resources invalid` and never silently
replaced.

### Upgrading before using alternatives

Older managers cannot read alternatives or domains: they skip a ready job
declaring them, fail as damaged a waiting parent declaring them or a job whose
dynamic requirement is a list, and stop altogether on a domain in a dynamic
requirement. Upgrade every manager, daemon and CLI that
serves a workspace before any workflow there declares or publishes a list or a
domain. Single-table requirements, and their `job.json`, are unchanged.

### Time requirements

`maxtime` (the time limit of one attempt), `mintime` (the least remaining
allocation time needed to start one) and `warntime` (how long before its
deadline an attempt should wind down) are reserved labels. Jobs declare them as
Slurm `--time` strings, such as `maxtime = "24:00:00"` in a manifest,
`resources={"maxtime": "2:00:00"}` from the SDK, or `--resource maxtime=2:00:00`
from the Bash bridge; `job.json` and the attempt context hold seconds. They are
job requirements, never capacities: `--worker-resource`,
`TaskManager(resources=...)` and campaign manager resources refuse them. The
label `gpu_share` is reserved as well; see
[Sharing GPUs](#sharing-gpus-nvidia-mps).

Each time label resolves on its own (dynamic requirement, then step, then
job). A manager enforces `maxtime`: an attempt still running `maxtime` seconds
after its launch gets `SIGTERM`, then `SIGKILL` after the cancellation grace
(10 s), and fails with the reserved code `timeout` unless it published an
outcome meanwhile; `retry_policy.retry_on` (declared in
[`[workflow.retry_policy]`](workflow_packages.md#workflowretry_policy)) can list
`timeout`. The attempt is
told when the `SIGTERM` comes: the context member `deadline`,
`HTTK_WORKFLOW_DEADLINE` and `Attempt.deadline`. A spawned child never inherits
`mintime`, and its `maxtime` is capped at the spawning attempt's.

A manager may also know when its own allocation ends: `--time-limit DURATION`
(a Slurm `--time` string, counted from the manager's start), its
[allocation probe](#allocations), or `SLURM_JOB_END_TIME`; the earliest wins.
Its drain point is `--deadline-margin` seconds (120 by default) before that
end. With a known end, a ready job whose `mintime` exceeds the time left until
the drain point stays ready, and from the drain point on nothing is claimed;
attempts are told the earlier of their `maxtime` deadline and the drain point.
Through a Slurm launcher with a bound, `--time-limit` sets the job's `--time`
instead; see {doc}`launchers`.
`workspace owners` and `job why` show each manager's time left. At the drain
point the manager [drains](#draining) and exits. An allocation end that has
passed is never evidence of death on its own.

### Winding down before the deadline

A step that can stop early and resume later declares `warntime`, for example
`[workflow.steps.run.resources] warntime = "5:00"`. Each attempt with a
deadline (the earlier of its start plus `maxtime` and the drain point) and a
resolved `warntime` above zero gets a stop warning: the deadline minus
`warntime`, at least 0, as the context member `stop_warning`,
`HTTK_WORKFLOW_STOP_WARNING`, `Attempt.stop_warning` and
`httk_workflow_context stop_warning`. It may already be in the past at launch.
Without a known allocation end and without `maxtime` there is no deadline and
no warning. The manager sends no signal and does nothing else with it: the
step polls it, for example from a
[supervisor monitor](runtime_helpers.md#running-processes), and
a step that stops in time publishes `advance` (optionally with a `mintime`, so
a manager about to drain does not pick it up) for a later manager to resume. A
step still running at its deadline is stopped as before: `timeout` at its
`maxtime`, `owner_lost` at the drain point. `warntime` never gates a start and is never counted against capacity.

### Allocations

A manager learns what its allocation consists of from an allocation probe
selected by `--allocation SPEC`: a list of nodes, each with its host name,
`procs`, `mem`, `gpus` and, when known, GPU device ids and CPU lists, plus the
allocation's end time. The allocation's capacity is the node sums (`procs`,
`gpus`, `mem` when every node knows it, and `nodes`) plus any extra resources it
reports; `--worker-resource` still overrides any same-named capacity. The probe
runs once, when the manager starts, and the allocation is recorded in the
manager's `owner.json`, where the death proof later asks about it.

| SPEC | Meaning |
| --- | --- |
| `auto` (default) | `slurm` when `SLURM_JOB_ID` is set, else `none` |
| `none` | no allocation; capacities come only from `--worker-resource` |
| `slurm` | the Slurm probe below |
| `host` | this machine as one node: its usable processors, half its physical memory, and the GPUs announced in `CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES` or `ZE_AFFINITY_MASK` |
| `exec:PATH` | run executable PATH inside the allocation; it prints one allocation envelope (see [launcher authoring](launcher_authoring.md#allocation-probes)) and later answers whether the allocation has ended |

The Slurm probe lists the job's hosts with `scontrol show hostnames
$SLURM_JOB_NODELIST` (a one-node job needs no `scontrol`), splits the tasks
over them by `SLURM_TASKS_PER_NODE` (`16(x2),8`), splits memory accordingly,
and reads the GPU device ids of the batch host from the first of the variables
above. Multiple GPU nodes require `SLURM_GPUS_PER_NODE` consistent with the
total. The probe also records `SLURM_CPUS_PER_TASK` and the job's identity
(`SLURM_JOB_ID` and, when set, `SLURM_CLUSTER_NAME`), so that another host can
later ask `squeue` whether the allocation has ended. When the nodes cannot be
described consistently, it warns and keeps the aggregate counts only.

Launchers choose the probe for the managers they start: the Slurm launcher
passes `--allocation slurm` (or its `manager.allocation` setting), and the
process launcher passes `host` for one manager and `none` for several. Binding
to devices needs one manager per allocation, so with `--count` above one every
child gets `none`.

### Placement and binding

A manager whose allocation lists its nodes keeps a per-node inventory and
places every attempt on it: `procs`, `gpus`, `mem` and `nodes` are then decided
by the inventory, while other labels are still counted. Without listed nodes
everything is counted as described above. `mem` is placed only when every node
knows its memory.

- An attempt goes on one node when it fits there, on the node with the fewest
  free `procs` that holds its `procs`, `gpus` and `mem` (ties go to the first
  node in allocation order).
- Otherwise it spills: nodes with the most free `gpus` first when it needs
  GPUs, then the nodes with the largest remaining capacity, with `mem` split in
  proportion to the slots taken on each node. A `mem`-only requirement never
  spills.
- `nodes=N` gives the attempt N whole idle nodes to itself, the smallest ones
  in allocation order that together hold its `procs`, `gpus` and `mem`.

Concurrent attempts never share a processor slot, nor a GPU id except as
[GPU shares](#sharing-gpus-nvidia-mps). A job that can
never be placed even on an idle inventory, such as `nodes=3` on two nodes, is
reported under `ready_blocked["resources"]` with the first of `nodes`, `procs`,
`gpus`, `mem` that does not fit.

Every placed attempt is told what it got. Its context member `binding` holds
`nodes` (per node: `host`, `procs`, `gpus` and, when placed, `mem`),
`nodefile`, `file` and, when one applies, `launch`. `file` is `binding.json` in
the attempt directory: the same object with each node's `gpu_ids` and `cpus`
added when known, and, on a node the manager
[places by locality](#placing-by-locality-numa), `cpu_domains` and
`gpu_domains`: the NUMA domain of each entry of `cpus` and `gpu_ids`, or
`null` where unlocalized. The runner environment carries `HTTK_WORKFLOW_NODELIST` (the
hosts, comma-separated), `HTTK_WORKFLOW_NODEFILE` (a file in the manager's
launch record below `.httk-workspace/owners/` with exactly one host line per
reserved processor slot, the `PBS_NODEFILE` convention) and
`HTTK_WORKFLOW_LAUNCH` (the launch prefix, shell-quoted). The Python SDK
exposes the member as `Attempt.binding`, and Bash reads it with
`httk_workflow_context binding`.

The launch prefix is what a runner puts before its parallel command. It is
`shlex`-quoted, so in Bash run `eval "$HTTK_WORKFLOW_LAUNCH vasp_std"`, and in
Python split it with `shlex.split`; `read -ra` does not undo the quoting.
Inside a Slurm allocation it is

```text
env SLURM_HOSTFILE=NODEFILE srun [--mpi=M] --ntasks=T --distribution=arbitrary
     --exact --cpus-per-task=C
     [--mem=MBM | --mem-per-cpu=MBM] [--gpus=G | --gres=none]
```

with `T` the nodefile's line count, equal to the reserved processor slots,
and `M` the workspace setting `manager.launch_mpi` when it is set. The hostfile
alone names the nodes: `srun` refuses `--nodes` with the arbitrary
distribution, and a `--nodelist` would replace the hostfile, so the prefix
passes neither (a custom `manager.launch_template` using
`--distribution=arbitrary` must not either). A one-node attempt with `mem` gets
`--mem` (its share); a multi-node one gets `--mem-per-cpu`. `--gpus=G` is added
when it has GPUs and `--gres=none` when the allocation has GPUs it does not
get, including when the worker capacity (`--worker-resource gpus 0`) leaves
this manager none. This built-in prefix still needs acceptance on a real Slurm cluster. The
workspace setting `manager.launch_template` replaces it for every kind of
allocation; it is split like shell words, and the placeholders are substituted
in each word:

```console
httk workspace set -w WORKSPACE \
  manager.launch_template='mpirun -np {procs} --hostfile {nodefile}'
```

A word that is exactly `{launch_arguments}` becomes the
`manager.launch_arguments` words (below) followed by the launch arguments a
[scheduling algorithm](#scheduling-algorithms) chose for the attempt (zero or
more words). Without that word the algorithm's arguments are appended to the
prefix and a non-empty `manager.launch_arguments` is refused; inside a longer
word the placeholder is refused.
A template naming any other placeholder fails the attempt's preparation with
`protocol_error`. Outside Slurm and without a template there is no launch
prefix.

The workspace setting `manager.launch_arguments` adds fixed words of your own
to the launch prefix, split like shell words: on the built-in Slurm step they
follow the step's own arguments, and with `manager.launch_template` they go at
its `{launch_arguments}` word. Either way the words a scheduling algorithm
chose come after them. The setting is never appended to a template: a template
without a `{launch_arguments}` word and a non-empty setting fail the attempt's
preparation with `protocol_error`. Where no prefix applies (outside Slurm
without a template, and for [GPU shares](#sharing-gpus-nvidia-mps) in a Slurm
allocation) it adds nothing, though a value that does not split like shell
words (or has empty words or NUL) still fails every placed attempt. The manager reads it for each attempt, and a launcher can pin it like
`manager.launch_mpi`; a launcher that pins its prefix can pin this setting to
`""` so that workspace writers cannot add words to it.

```console
httk workspace set -w WORKSPACE \
  manager.launch_arguments='--cpu-bind=cores --mem-bind=local --gpu-bind=per_task:1'
```

The hostfile decides where each rank runs, so do not add a second
distribution (`-m`, `--distribution`), `--nodes` or `--nodelist`. The words
apply to every attempt that gets a prefix. For a workspace whose Slurm-step
attempts all run one rank per GPU, try the words above; otherwise leave out
`--gpu-bind`, or have a scheduling algorithm add it per attempt through
`LaunchOptions.launch_arguments`. `--gpu-bind=closest` may give a task several
GPUs. Like the built-in step itself, these options still
need acceptance on the target cluster.

The code run helpers (`run_vasp`, `run_pw`, `run_cp2k`, `run_abinit`,
`run_lammps`, the mdrun step of `run_gromacs`, and the `httk_<code>_run` Bash
functions and `<code>-run` bridge verbs) prepend this prefix themselves, so a
code command setting names only the program (`vasp.command = "vasp_std"`). ORCA
gets no prefix by default because it starts its own MPI. A code command that
itself starts with `srun` or `mpirun` is refused when a prefix applies. The
generic `run` verb, `Attempt.run` and `httk_workflow_run` never prepend the
prefix.

In a [confined attempt](#confining-attempts) `HTTK_WORKFLOW_LAUNCH` is a
launch client instead, used the same way: the trusted manager records the
launch under `owners/<owner-id>/launches/` and the ranks of a launch on each
node run in one shared sandbox, and the attempt is not committed until every launch is reaped. See
[parallel launches](workspace_daemon.md#parallel-launches).

An attempt placed on one node that is the manager's own host is executed
locally, so the manager also binds it to its devices:

- When the share has GPUs whose ids are known, the runner environment sets the
  variable the ids came from (`CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES`
  or `ZE_AFFINITY_MASK`) to exactly those ids. A local attempt that requests no
  GPUs on a node with GPUs sees none (except for Level Zero, whose empty mask
  does not hide devices). A worker started with `--worker-resource gpus 0` on
  a node with GPUs therefore gives its attempts no GPUs: they see none, and
  in a Slurm job their steps ask for `--gres=none`, so that GPU
  autodetection does not pick up the node's GPUs. In a confined attempt,
  every parallel launch the manager starts for it gets the same values, and
  its ranks get the GPU variables their launcher sets, never the runner's; see
  [rank sandboxes](workspace_daemon.md#rank-sandboxes). An attempt placed on
  other nodes gets no GPU values: a `manager.launch_template` that forwards to
  remote or several nodes must set or clear GPU visibility on each target
  itself, as `srun` does per task.
- With `manager.bind_cpus` true, the `slurm` (batch host only) and `host`
  probes split the manager's CPU affinity into equal slots, one per processor
  slot (along NUMA domains where it can, see
  [placing by locality](#placing-by-locality-numa)), and the runner is pinned
  to the union of its slots' CPUs before it starts. In a confined attempt,
  every parallel launch the manager starts for it is pinned to the same CPUs
  before its gate opens. A pin the kernel refuses is logged as a warning
  (`cannot pin attempt ... to CPUs ...`, or `cannot pin launch ... of attempt
  ...` for a confined launch). Thread counts such as
  `OMP_NUM_THREADS` are not set.

```console
httk workspace set -w WORKSPACE manager.bind_cpus=true
```

Placement is in memory only: a replacement manager places its own attempts on
its own inventory. The binding is information for well-behaved runners; there
is no backfill or reservation, and device identity holds only for attempts
executed locally.

### Placing by locality (NUMA)

On a node with several NUMA domains, such as a node of several Grace Hopper
superchips, a run is often faster when each rank's CPUs, memory and GPU sit in
one domain. A manager places the attempts it runs on its own node by locality
when, at its start:

- `manager.bind_cpus` is on;
- two or more NUMA nodes hold CPUs of the manager's CPU affinity and together
  partition it (a domain is a NUMA node holding CPUs of that affinity;
  CPU-less NUMA nodes, such as a superchip's GPU memory, are not domains);
- the allocation's node on this host has CPU slots of one width: the `host`
  probe and the `slurm` probe on the batch host give them, an `exec:` probe
  only when its slots are all equally wide.

There is no setting of its own. The manager decides once at start; a later
change of `manager.bind_cpus` stops or starts pinning as usual but does not
turn locality on or off. Other nodes of a multi-node allocation are not placed
by locality.

What it changes:

- The node's CPU slots are cut along the domains: each slot lies within one
  domain where the widths allow, and a smaller `procs` capacity keeps slots
  spread over the domains in proportion.
- An attempt with GPUs gets CPU slots in its GPUs' domains (a block per GPU),
  and slots of other domains only when those fall short.
- An attempt without GPUs goes into one domain that holds all its slots when
  one does, preferring domains whose GPUs are busy and the tightest fit, so
  that domains with free GPUs stay free for GPU work (otherwise into the
  domains with the most free slots).
- Among idle GPUs that are interchangeable (same mode, health `ok`, no shares
  and no MPS daemon), an attempt takes the one whose domain has the most free
  CPU slots, unless a Slurm step chooses its GPUs or the attempt has the whole
  node.

Locality is a preference, never a refusal: it changes only which slots and
GPUs an attempt is given. With the built-in scheduling algorithms (`greedy`,
`aging`) every scheduling pass admits the same jobs as it would without it,
given the same sequence of starts and ends; events of one particular GPU, such
as its MPS daemon failing, can make the two diverge. Each attempt's
`binding.json` lists the domain of each of its slots and GPUs (`cpu_domains`,
`gpu_domains`, see [placement and binding](#placement-and-binding)).

Right after its start line (and the GPU sharing line, if any), the manager
log says which domains the
manager uses, with the slots and GPUs its capacity keeps in each:

```text
placing by locality on gh001: domain 0 (CPUs 0-71, 72 slots, GPUs 0), domain 1 (CPUs 72-143, 72 slots, GPUs 1), domain 2 (CPUs 144-215, 72 slots, GPUs 2), domain 3 (CPUs 216-287, 72 slots, GPUs 3); unlocalized: 0 slots, GPUs none
```

A domain's CPUs are its whole NUMA node, which may include CPUs outside the
manager's affinity. A GPU's domain comes from the CUDA driver (its host NUMA
id) or else from its PCI device. Only CUDA device ids are placed in domains;
MIG, ROCm and Level Zero ids stay unlocalized, and when the CUDA UUID probe
fails every GPU does, with the reason appended as
`(GPUs unlocalized: REASON)`. When `manager.bind_cpus` is on and two or more
NUMA nodes hold the manager's CPUs but locality cannot apply, the line is
instead `not placing by locality on HOST: REASON`, with reasons such as:

- `the CPU slots of the node on this host are unknown or differ in width`
- `this host's NUMA nodes do not partition the manager's CPUs`
- `it has no allocation` or `the allocation has no node on this host`
- `the manager's capacity leaves its node on this host no CPU slots`

Nothing is logged with `manager.bind_cpus` off or on a host with a single
domain. For log handlers, the records carry the event `locality_started`
(fields `host`, `domains`, `unlocalized` and, after a failed probe,
`gpu_reason`) or `locality_unavailable` (`host`, `reason`), both with context
`locality`.

Confined parallel launches are pinned like the runner (above). Memory is not
bound: Linux normally places a page on the NUMA node of the CPU that first
touches it, and the attempt is pinned before it starts, so its newly allocated
memory is normally local, though the kernel allocates elsewhere when that node
runs short. Page cache and shared memory already resident elsewhere, the MPS
server's memory, memory left behind by a later `rebind`, and GPU-managed memory
on Grace Hopper are not covered, and domain memory is not accounted. Strict
binding, which trades remote allocation for local reclaim or an out-of-memory
kill, is an explicit choice: `numactl --membind=N --` as a
[scheduling algorithm's](#scheduling-algorithms) `LaunchOptions.wrapper`, or
`--mem-bind=local` in `manager.launch_arguments` for Slurm steps. The wrapper
binds only the runner and the processes it starts itself, not the ranks of a
Slurm step or of a confined attempt's parallel launches.

An attempt that gets a Slurm step (`srun`) still has its slots chosen this
way, which keeps whole domains free for local work, but the step chooses its
own cores and GPUs; the built-in step is unchanged, and
`manager.launch_arguments` is the way to steer it.

Size jobs to fit a domain. An attempt that does not declare `procs` gets the
fair share ([how jobs are packed](#how-jobs-are-packed)), which with one
worker is every slot of the node, across all domains; declare `procs` (and
`mem`) per job.

Limitations:

- Only the manager's own node, and only with `manager.bind_cpus` on at start.
- Slurm steps choose their own cores and GPUs, and CPU-only steps can overlap
  attempts the manager pinned, which Slurm does not see; a workload of GPU
  shares alone is the predictable configuration.
- The MPS control daemons and servers are not pinned.
- No per-rank binding: a multi-rank attempt is pinned to all of its slots, and
  a runner that binds its ranks reads `cpu_domains` and `gpu_domains`. The
  order of `gpu_ids` by domain is best effort.
- Only idle GPUs are traded: a share that joins a GPU already holding shares
  stays there, even when its CPUs are then in another domain.
- An attempt on a Slurm batch host with a local `manager.launch_template`
  (such as `mpirun`) gets locality for its slots but not for its GPUs.
- Hyperthread siblings are not kept in one slot.
- A scheduling algorithm that names slots or GPUs itself (explicit bindings,
  `rebind`, `resume`, GPU modes), and events of one particular GPU (such as its
  MPS daemon failing), are outside the guarantee that locality never changes
  which jobs a pass admits.
- On a host with several domains the CPU slots differ from those a manager
  without locality would cut.
- Locality has so far been tested only against emulated NUMA topologies; it
  still needs acceptance on multi-domain hardware.

#### Recipe: GPU shares on superchip nodes

To run several one-rank GPU jobs per superchip through
[GPU sharing](#sharing-gpus-nvidia-mps), each with its CPUs next to its GPU,
turn on both settings:

```console
httk workspace set -w WORKSPACE manager.bind_cpus=true
httk workspace set -w WORKSPACE manager.gpu_sharing=mps
```

and declare each GPU step as one rank per share:

```toml
[workflow.steps.relax]
resources = { gpu_share = 25, procs = 1, mem = 16000 }
```

The VASP run helpers of *httk-workflow-vasp* plan such a share as a one-rank
GPU run.

Size the manager for it. Shares fill one GPU before the next, and each takes
its slots from its GPU's domain, spilling to other domains when that runs
short, so each domain needs at least as many slots as shares fit on one GPU
(four for 25 % shares). The slots are the allocation's `procs`: with
`--allocation host` every CPU of the manager is a slot, and its GPU ids come
only from `CUDA_VISIBLE_DEVICES`; in a Slurm allocation they are the job's
tasks on the batch host, so request enough of them (`--ntasks-per-node=16` on
four superchips; `--ntasks-per-node=4` would give one wide slot per domain and
run only four jobs at once). `--workers` defaults to 1, so give enough workers
too:

```console
CUDA_VISIBLE_DEVICES=0,1,2,3 httk run --workspace WORKSPACE --allocation host --workers 16
```

Then read the manager log: `sharing GPUs ...` names the shared GPUs, and
`placing by locality on ...` should list each GPU under the domain of its
superchip, with enough slots in each domain. GPUs listed under `unlocalized`,
or a `not placing by locality` line, mean the shares get no local CPUs; the
line says why.

### Sharing GPUs (NVIDIA MPS)

A step that needs only part of a GPU declares `gpu_share`, a percentage of one
GPU from 1 to 100 (0 or absent means none). A manager with
`manager.gpu_sharing=mps` runs several such attempts on one GPU at once through
NVIDIA Multi-Process Service (MPS):

```toml
[workflow.steps.analyse]
resources = { gpu_share = 25, procs = 1, mem = 4000 }
```

```console
httk workspace set -w WORKSPACE manager.gpu_sharing=mps
CUDA_VISIBLE_DEVICES=0,1 httk run --workspace WORKSPACE --allocation host --workers 8
```

GPU sharing has so far been tested only against a stand-in for
`nvidia-cuda-mps-control`; it still needs acceptance on NVIDIA hardware.

`gpu_share` is declared like any requirement: in `resources` and step
resources, from the SDK (`resources={"gpu_share": 25}`), from Bash
(`--resource gpu_share=25`) and in dynamic requirements. It combines with
`procs`, `mem` and other labels, but a positive `gpu_share` with a positive
`gpus` or `nodes`, or a `gpus` domain, in one alternative is refused. It is a job requirement, never a capacity:
`--worker-resource gpu_share N` refuses the manager start. Undeclared `procs`
and `mem` get the fair share as usual, so declare both for dense packing;
`manager.workers` still bounds how many attempts run. `gpu_share` was an
ordinary label before: a job whose `job.json` carries a value above 100, or a
positive one beside `gpus` or `nodes`, is now skipped as unusable, and a
counted capacity of that name is refused. A job whose stored dynamic
requirement carries an invalid `gpu_share` (from a hand edit or an older
store) stays ready and is reported as blocked (`invalid`, below).

The setting `manager.gpu_sharing` is `off` (default) or `mps`; any other
value refuses the manager start. A manager reads it once when it starts, and
a launcher may pin it. With `mps`, the manager shares the GPUs of its own
node in its [allocation](#allocations), and only when:

- the node's GPU ids are known from `CUDA_VISIBLE_DEVICES` (with
  `--allocation host`, on the batch host of a Slurm allocation, or from an
  `exec:` probe reporting `gpu_ids` with `gpu_variable`
  `CUDA_VISIBLE_DEVICES`);
- `nvidia-cuda-mps-control` is on the manager's `PATH`;
- the ids resolve to distinct full GPU UUIDs through the CUDA driver (MIG
  devices are not shared).

Right after its start line, the manager log (`logs/managers/<owner-id>.log`, or
the `--log-file`) says which: `sharing GPUs 0, 1 of n001 through NVIDIA MPS
(GPU-..., GPU-...)` when it shares, otherwise one warning
`manager.gpu_sharing=mps, but this manager does not share GPUs: ...` with the
reason, such as `nvidia-cuda-mps-control is not on PATH`; it then shares
nothing. The line describes the GPUs only: a manager that confines its attempts
logs it too, and its share jobs are reported as `confined`. With the setting
`off` nothing is logged. Other
nodes of a multi-node allocation never share. Shares are offered only to
unconfined attempts (`manager.confine=none`), never under `bwrap`, so not in a
workspace served through the workspace daemon or with the exchange extension. No
administrator rights are needed: the manager runs its MPS daemons as its own
user and never changes the GPU compute mode, so the default mode works
(`EXCLUSIVE_PROCESS` is not required; without it, processes outside the
manager can still use the GPU, as for whole GPUs).

Placement follows these rules:

- A share goes on one GPU of the sharing node, together with all of its
  `procs` and `mem`; the shares on a GPU add up to at most 100. The manager
  prefers the shared GPU with the least room that fits, then an idle GPU whose
  daemon still runs, then the first idle GPU in allocation order.
- A GPU is used whole or shared, never both at once. A `gpus` placement takes
  only a GPU with no shares and no MPS daemon, so a whole-GPU job waits until
  the daemon of a GPU whose shares ended has stopped; a `nodes` placement needs
  a node without MPS daemons.
- In a Slurm allocation, where a launch step chooses its own GPUs, a node never
  holds shares and whole-GPU placements at the same time: a whole-GPU
  placement waits while the node has a share or an MPS daemon, and a share
  waits while a whole-GPU placement holds GPUs there.
- A share in a Slurm allocation gets no launch prefix, with or without
  `manager.launch_template`: its command runs directly in the batch step,
  without `srun` options or step accounting, and launch arguments have no
  effect; `manager.bind_cpus` still pins it. On a `host` allocation a
  `manager.launch_template` applies as to any attempt.

The manager runs one MPS control daemon per shared GPU, started when a share
first needs the GPU. While it starts, the job stays ready and unclaimed, and
nothing is charged to it; one daemon starts at a time per node. A daemon stops
once its GPU has held no share, and no share job of this manager has waited
for room, for 60 seconds. Each daemon gets a fresh node-local directory
`/tmp/httk-mps-g<index>-*`, where `<index>` is the GPU's position in the
node's GPU id list (not its device id); it holds the daemon's `pipe` and `log`
directories (`control.log`, `server.log`) and `keeper.err`. Nothing goes in
the workspace, and the directory is removed when the daemon stops cleanly. The
manager stops its daemons when it exits, and they stop if it is killed.

A share's runner environment holds:

| Variable | Value |
| --- | --- |
| `CUDA_VISIBLE_DEVICES` | the full UUID of its GPU, such as `GPU-1a2b3c4d-...` |
| `CUDA_MPS_PIPE_DIRECTORY`, `CUDA_MPS_LOG_DIRECTORY` | the `pipe` and `log` directories of the GPU's daemon |
| `CUDA_MPS_ACTIVE_THREAD_PERCENTAGE` | the share, such as `25` |

Its `binding` node has `gpus` 0 and `gpu_share`, and `binding.json` adds the
GPU id as `gpu_ids`. A code in a container with a private `/tmp` needs the
pipe directory bound in.

`gpu_share` limits the compute share (streaming multiprocessors) of each CUDA
process of the attempt: every process gets the full percentage, rounded down
to the hardware's granularity. The cap is NVIDIA's active thread percentage
(Volta and newer GPUs); it is an upper bound, not a reservation. Memory is not
divided. NVIDIA's own mechanism for a memory limit, not exercised by *httk₂*,
is `CUDA_MPS_PINNED_DEVICE_MEM_LIMIT` set by the step, such as `0=4G` (the
client sees its GPU as device 0).

GPU health is tracked per GPU:

- a daemon that fails to start, or ends before any share ran on it, makes its
  GPU `unavailable` for shares; it is tried again after 300 seconds,
  indefinitely;
- a server `FAULT`, a daemon that dies under running shares (their GPU work
  may fail; CUDA processes they start afterwards run without MPS and without
  the cap), clients that cannot be detached (below) or a server that outlives
  its daemon make the GPU `quarantined`: neither whole nor shared use until it
  holds no share, has no daemon and its server is gone. A quarantined GPU also
  blocks `gpus` and `nodes` jobs that need it.

Ready jobs a manager cannot serve for these reasons are reported under
`ready_blocked["gpu_sharing"]`, and the first of each reason is logged as a
warning:

| Reason | Meaning |
| --- | --- |
| `off` | `manager.gpu_sharing` is `off`, or no node of the manager shares its GPUs |
| `no_inventory` | the manager has no node inventory |
| `confined` | the manager confines its attempts (`manager.confine=bwrap`) |
| `too_large` | the share with its `procs` and `mem` does not fit the sharing node even when idle |
| `invalid` | the job's stored dynamic requirement carries an invalid `gpu_share` |
| `unavailable` | GPU health: the GPUs the job needs are unavailable for shares |
| `quarantined` | GPU health: the GPUs the job needs are quarantined |

While a manager keeps running, the reason is in its log
(`not starting jobs that need GPU sharing or healthy GPUs: ...`, with the GPU
named in the `GPU <id> is unavailable ...` and `GPU <id> is quarantined: ...`
warnings); `httk job why` does not check `gpu_share` or GPU health.

A manager running until idle does not exit while ready jobs wait for GPU
health that will change by itself (a retry coming due, a quarantine
resolving), up to `--idle-timeout` (one hour by default); with a broken MPS
setup it waits that long. If it then has ready jobs blocked by GPU health,
`httk run` prints no idle summary but

```text
stopped: N ready job(s) of this manager's pools did not start for GPU health (REASON); the manager log names the GPUs
```

and exits with status 2. For the other reasons the idle summary names them,
such as `GPU sharing off: 1`, and it exits with status 0.

When the manager stops a share (cancellation, `maxtime`, draining, a kill
after the grace), it first freezes the attempt's processes and detaches their
CUDA clients with MPS `terminate_client`, then sends the signal. The share's
GPU work therefore ends before it gets `SIGTERM`; a step that must wind down
on the GPU uses [`warntime`](#winding-down-before-the-deadline). All GPUs of
one stop share one 10-second deadline; a client that cannot be detached by
then, or whose `terminate_client` is refused, quarantines its GPU at once.
`httk job debug` runs a share job without MPS, as if it declared no `gpu_share`.

Limitations:

- Daemons belong to one manager: managers sharing a node do not coordinate
  their GPUs, so give independent managers disjoint devices.
- NVIDIA's limit of 60 client CUDA contexts per GPU (normally one per
  process, at default settings) is not enforced; a client beyond it fails to
  create its context.
- Shares on one GPU are not isolated: a share that crashes or is killed from
  outside with GPU work outstanding, or that causes a fatal GPU fault, can
  fail every share on that GPU.
- If the manager itself is killed, its daemons stop under still-running
  shares.
- Shares still running on a faulted GPU are not stopped; it stays quarantined
  until they end, so give shares a `maxtime`.
- A crash of both the manager and a daemon's keeper can leave a
  `/tmp/httk-mps-*` directory behind.
- Processes a workflow kills itself (supervision checkers, adapters) are not
  detached first, which can disturb the other shares on that GPU.
- A batch system's signal to the whole step, such as at the allocation's end,
  reaches the daemons together with the attempts.

### Capacities from SLURM

Inside a SLURM batch allocation, a manager derives capacities, but only when
`SLURM_JOB_ID` is present:

| SLURM variable | Manager resource |
| --- | --- |
| `SLURM_NTASKS` | `procs` |
| `SLURM_GPUS` (`4`, `a100:4` or `a100:2,v100:2`) | `gpus` |
| `SLURM_JOB_NUM_NODES` | `nodes` |
| `SLURM_MEM_PER_CPU`, `SLURM_CPUS_PER_TASK`, `SLURM_NTASKS` | `mem = MEM_PER_CPU × CPUS_PER_TASK (default 1) × NTASKS` |
| `SLURM_MEM_PER_NODE`, `SLURM_JOB_NUM_NODES` | fallback `mem = MEM_PER_NODE × JOB_NUM_NODES` when `SLURM_MEM_PER_CPU` is absent |

Memory is recorded in MB. A trailing `M`, `G` or `K` is accepted. Missing or
invalid input omits only the affected capacity, with a warning for invalid
input. For multiple local managers, the launcher supplies host `procs` and half
the host physical memory in MB when the caller did not, split across managers;
explicit resource pairs are per-manager values and stay unchanged.

## Scheduling

A manager never reads the whole workspace on a tick. Each tick it checks that
it is still alive (fail-stop otherwise), gives back any job of its own it does
not hold, probes a few other owners, serves one bounded window of request
files, evaluates waiting jobs, commits the attempts that ended, and claims from
one bounded window of `ready` jobs (`discovery_budget`, 4096 by default),
resumed from a cursor on the next tick. The terminal state directories are
never opened by scheduling, so a tick grows with the work in flight, not with
accumulated history.

Within a window, eligible jobs are claimed in priority order (`p000` first) up
to the free worker slots (with the default
[scheduling algorithm](#scheduling-algorithms)). Priority is therefore best-within-window, not
exact-global: the price of bounded discovery. Eligibility is checked from
`job.json` and `state.json` before claiming, in this order: pool, capabilities,
the workflow and its calls installed and built, the installed `requires`, then
for each [alternative](#alternatives-and-value-domains) GPU sharing, the
resources, GPU health, and `mintime` against the drain point. A job that fails
a check (every alternative fails one) stays `ready`, unclaimed and not failed.

A claim is one atomic rename of the job directory into `jobs/owned/<owner-id>/`.
Of two managers that try, exactly one wins; the other moves on.

### Scheduling algorithms

Which eligible jobs of the window start is decided by the manager's
*scheduling algorithm*. The manager runs it once per tick while it is not
draining, after supervising its running attempts. The algorithm sees the
window's eligible jobs, the running attempts and the free resources, and
starts jobs; an algorithm may also stop, suspend and resume running attempts,
change the priority of ready jobs, and steer launches (CPUs, a wrapper
command, launch arguments). The manager itself still enforces its worker
slots, resources, drain point and job ownership, whatever the algorithm asks.
Two algorithms ship with *httk-workflow*; installed packages can add others
(see {doc}`scheduling_algorithm_authoring`).

`greedy`, the default, is the behaviour described above: the jobs of the
window that fit the free resources are chosen first, then started in priority
order while a worker slot is free and neither `procs` nor `mem` is exhausted.
A large job can therefore wait for ever behind a stream of smaller jobs that
keep taking the resources it needs.

`aging` is greedy on aged priorities, and serves jobs that waited too long
first come, first served:

- A job's effective priority is its priority minus one per full `interval` it
  has waited (lower runs first); jobs are ranked by effective priority, then
  by how long they waited.
- A job that has waited at least `reserve_after` is *overdue*. The overdue job
  that has waited longest is protected: when it fits it starts before any
  other job, and when it does not fit no other job starts until it fits.
- An overdue job that does not fit is protected only when the capacity it waits
  for is bound to return: every running attempt has a deadline (a `maxtime`,
  or the manager's drain point) and, with a drain point, the job's `mintime`
  (the smallest among its unblocked alternatives) fits between the last of those deadlines and the drain point. Otherwise it
  is not protected (the manager log says so once) and the next overdue job is
  considered.
- It stops no attempt, changes no priority durably and starts no job around a
  protected one (no backfill).

| Option | Default | Meaning |
| --- | --- | --- |
| `interval` | `10:00` (10 minutes) | The waiting time worth one priority step; positive. |
| `reserve_after` | `1:00:00` (1 hour) | The waiting time after which a job is overdue; may be `0`. |

Both are Slurm `--time` durations (`M`, `M:S`, `H:M:S`, `D-H`, `D-H:M` or
`D-H:M:S`; a bare number counts minutes). While protection is
permitted, an overdue job is protected once every overdue job that has waited
longer, and any job protected before it, has started, and then starts once the running attempts it needs end,
which their deadlines bound; otherwise aging alone bounds its wait by its
priority gap times `interval`. Waiting times are the manager's own estimates:
from when it first saw the job `ready` (the job directory's change time at that
moment), kept across claims and releases by other managers, restarted after
an attempt of the job ran, and forgotten when the manager has not seen the job
for two full passes over `ready`. A restarted manager estimates afresh, and no
guarantee holds across managers.

Select the algorithm with the workspace setting `manager.scheduling` and its
options with `manager.scheduling.<name>.<option>`, or for one invocation with
`httk run`:

```console
httk workspace set -w WORKSPACE manager.scheduling=aging
httk workspace set -w WORKSPACE manager.scheduling.aging.reserve_after=4:00:00
httk run --workspace WORKSPACE --scheduling aging \
  --scheduling-option interval=30:00 --scheduling-option reserve_after=2:00:00
```

`--scheduling NAME` is given once, and every `--scheduling-option OPTION=VALUE`
follows it. Both become pinned settings of the managers started, which win
over the workspace settings; a launcher that pins `manager.scheduling` or its
options (see [pinned settings](launchers.md#pinned-settings)) wins over both.
Only the selected algorithm's options are read; those of other algorithms are
ignored. A manager resolves its algorithm and options once, when it starts,
and keeps them for its lifetime. The options are application settings like any
other, so attempts see them: never put secrets in them. Starts through a
`mount-daemon` remote and with `--campaign` refuse both flags; their managers
use the workspace setting or their launcher's pins. `httk job debug` always
uses `greedy`.

The startup line names the algorithm (`scheduling=aging`), as do the manager's
`manager_started` log event, its owner record (`owner.json` member
`scheduling`) and the manager descriptions of `httk job why`.

A manager refuses to start when its algorithm is unknown, an option is not one
the algorithm declares or its value is malformed, or the algorithm cannot be
imported, constructed or attached. For an unknown name the error lists the
known algorithms; for an undeclared option, the options the algorithm declares.
`httk workspace show` and `httk launcher show` mark such settings
*unrecognized*. An algorithm that raises during a pass does not stop the
manager: the error is logged (event `scheduling_failed`; repeats of the same
kind of error at most once a minute, with a count), whatever the pass already did
stands, and the next tick tries again. The idle summary and the idle-timeout
message say how many consecutive passes failed, and after 3 consecutive
failures the manager resumes the attempts the algorithm suspended, where their
resources allow. Jobs an algorithm declares it withholds while nothing runs
are reported in the idle summary as *held by the scheduling algorithm*.

An attempt an algorithm stops ends like a drained one: without a published
outcome it fails with `owner_lost`, unclean, with the message
`the scheduling algorithm NAME stopped the attempt: REASON`, and it is retried
only if `retry_policy.retry_on` lists `owner_lost`. Suspensions and resumptions
appear in the job's `logs/runlog.jsonl` as `attempt_suspended` and
`attempt_resumed`. Neither built-in algorithm stops or suspends anything.

### Restricting a manager to placement prefixes

Placement prefixes restrict what a manager scans:

```console
httk run --workspace WORKSPACE \
  --placement project-a \
  --placement project-b/2026
```

The flag is repeatable, and every scheduling scan is confined to those
subtrees. Overlapping assignments are safe, since the claim rename still
arbitrates each job, and disjoint ones divide the scanning. A manager with
prefixes does not serve the exchange. `job why` reports a prefix mismatch when a
live manager's prefixes exclude the diagnosed job.

## Inspecting a workspace and its jobs

### Workspace status

```console
httk workspace status WORKSPACE
httk workspace status --json WORKSPACE
```

`status` prints the job counts per state, whether the workspace is sealed, and
the owners with their liveness; an owner it proves dead gets its tombstone, for
the next manager tick or `workspace gc` to recover. `httk monitor`
gives an interactive view of the same counts, with pages, details and controls;
see {doc}`monitor`.

### Listing and reading jobs

For large workspaces, list jobs a page at a time with
`job list --json --limit N`, passing its `next_after` value back as `--after`.
`--state` selects states, `--placement` prunes to a placement prefix,
`--tag-contains` narrows the stream before state is read, and `--step` keeps
the jobs at a step (the current activation's, or the initial step before the
first activation).

These commands find a job by listing its placement in each state and read its
`job.json`, `state.json` and run logs; none writes anything:

```console
httk job list --workspace WORKSPACE --state ready --placement project-a
httk job show --workspace WORKSPACE JOB
httk job log --workspace WORKSPACE --limit 20 JOB
httk job why --workspace WORKSPACE JOB
```

`JOB` is a job UUID, a complete `tag--uuid` job key, a tag, a unique prefix of
a UUID or key, or a path to or inside a job. A job directory, or a path inside
one, names that job; a placement directory names every job below it. Globs such
as `jobs/ready/silicon*` expand from the current working directory. An exact
tag beats a prefix; an ambiguous tag or prefix is refused, listing the jobs it
matched. A job's directory name changes at every move, so script with UUIDs or
keys, never with paths.

`job show` reports the state and phase, placement, priority, workflow (after a
`set_workflow`, the declared one and the one the job runs:
`demo (local:demo) -> demo-next (local:demo-next) by set_workflow`; the JSON
report carries `workflow_override`), step,
the activation and attempt counters against the effective retry budgets (a
limit raised by `set_budget` reads `1/3 (declared 1)`), the last failure, a waiting job's children, and the payload, workdir and attempt paths.
`job log` prints the owner's run log (`claimed`, `attempt_started`, `outcome`,
`committed`, `released`, `recovered`, ...), oldest first, then the runner's own
annotations.

### Why a job is not running

`job why` answers this for every state:

- `ready`: every claim precondition, one line each: the installed and built
  workflow and its calls, the claim pool, required capabilities, each live
  manager's verdict, and the attempt budgets; for a job with alternatives,
  domains or a pin, a `resources` line lists them (domains as text) and says
  that whether one fits a manager's free resources is not known here, and an
  invalid stored requirement or pin fails that line;
- `owned`: the owner's liveness from the death proof (alive, dead and about to
  be recovered, or undecidable from this host) and the phase (`idle`,
  `launching` or `running`);
- `waiting`: the join condition, every child with its state, and which children
  block;
- `failed`: the failure, whether an operator `continue` still fits in the retry
  budget, and the last attempt's `error.json` breadcrumb;
- `paused`, `succeeded` and `cancelled`: the state and how to proceed;
- **held**: a job held for a transfer, which is in neither state tree, is shown
  with its hold path, transfer id, destination and the state it returns to,
  and how to take it back.

For `ready`, `owned` and `failed` jobs it also folds the run log into one
attempt-history line and flags a job under an unlimited retry budget that has
attempted well past a small threshold as flapping. Operator requests still
pending for the job are shown.

### Reading results

Reading results rather than status is collecting: `httk collect WORKSPACE`
streams `CollectedJob` summaries, and `--raw` exposes the `JobRecord` stream for
a data layer; see {doc}`/details/collecting`.

## Controlling jobs

### Requests

Operators change jobs only through request files: one
`.httk-workspace/requests/<job-uuid>.<request-uuid>.json` per job, applied by
the job's owner. A manager claims an unowned job to apply its requests and
releases it; a job a manager is running gets a `cancel` at once and every other
request at the next attempt boundary.

```console
httk job pause --workspace WORKSPACE --reason "inspection" JOB
httk job set JOB step=relax --reason "redo relax"
httk job set JOB priority=100 --reason "urgent"
httk job set JOB budget.max_attempts_per_activation=3 --reason "flaky node"
httk job set workflow=relax@v1.3.0 --state ready --reason "bump"
```

| Action (command) | Applies to | Effect |
| --- | --- | --- |
| `cancel` (`job cancel`) | any non-terminal job | `cancelled`; a running attempt is stopped first |
| `pause` (`job pause`) | a job not terminal, paused or waiting | `paused`, at the next boundary when running |
| `continue` (`job resume`) | a failed or paused job (a succeeded one when unlocked) | `waiting` with the retained join when the job failed at its wait on children (no new attempt); otherwise `ready`, the failure cleared and a new attempt; the declared retry allowance is restored first unless `--keep-budget` |
| `restart` (`job restart`) | a failed or paused job (a succeeded one when unlocked) | `ready`; the failure is cleared, a retained join is dropped, and a new attempt is recorded; the declared retry allowance is restored first unless `--keep-budget` |
| `override_step` (`job set step=STEP`) | a failed or paused job (a succeeded one when unlocked) | `ready` with a new activation of `STEP`; a retained join is dropped; the declared retry allowance is restored first unless `--keep-budget` |
| `set_priority` (`job set priority=N`) | any job | the new priority `N` (0 is highest) |
| `set_budget` (`job set budget.*=N`) | any job not succeeded (unless unlocked) or cancelled | the retry budgets raised or lifted per `budget.*` key; merged into `state.json` `budget_override`, state and priority unchanged; a limit set below what the job has used ends it at the next budget check |
| `set_workflow` (`job set workflow=W`) | any job not succeeded (unless unlocked) or cancelled whose workflow `W` may replace | the job runs the installed `W` from its next attempt; recorded as `state.json` `workflow_override`, `runner_steps` cleared, state and priority unchanged; refused naming the failed compatibility rule (see {doc}`/restarting_jobs`) |
| `detach` (`job detach`) | a spawned job | independent of its parent, permanently |
| `unlock` (`job unlock`) | a job that is not already unlocked with its copy (a succeeded job only once unsealed) | debug mode: the one-way `state.json` `unlocked` marker, a copy of the installed package at `workflow/` in the job directory the runner is launched from (unless `--no-copy`), and the integrity rules relaxed; see {doc}`/restarting_jobs` |
| `eject` (`job eject`) | a quiescent job | moved out as a bundle to its destination (not into an exchange inbox when unlocked) |
| `delete` (`job delete`) | a terminal or paused job; a succeeded one only after `unseal` (not for an unlocked job); no waiting parent | removed |
| `seal` (`job seal`) | a succeeded job without a seal (refused for an unlocked job) | sealed |
| `unseal` (`job unseal`) | a sealed succeeded job | released from its seal |

Requests apply once, in posting order. A request that does not apply where the
job now is is dropped and recorded in the job's `state.json` history with the
reason; `job why` shows it. A request whose signature fails to verify, or whose
job cannot be found, is moved to quarantine by `gc` after a day. `continue`,
`restart` and `override_step` of a child that a parent's observations name are
refused unless `--force` is given. The exception is a child that its parent's
join still names: the parent failed at its wait with a retained join, or waits
on the child again. Fixing the child and continuing it needs no `--force`. `job resume --tree PARENT` resumes such a parent's failed
descendants, deepest first, before the parent itself. `restart` of a job that
recorded a failed or cancelled child, which its rerun spawning step would
reuse, is refused unless `--force` is given; see {doc}`/restarting_jobs`.

The retry budgets that bind a revival, a retry and an `advance` are the
effective ones: the `retry_policy` limits in `job.json` with the `budget_override`
that `set_budget` wrote into `state.json`. `job.json` is never edited. Each
revival (`continue`, `restart`, `override_step`) first raises that override so
every declared limit again allows its declared number of units from that point
(a declared-unlimited limit is restored to unlimited), and records the raised
limits in history; `--keep-budget` keeps the limits as they are, so a job that
failed for lack of budget then needs `set_budget` first. Automatic retries never
raise a limit; see {doc}`/restarting_jobs`.

Each request verb (`job cancel`, `pause`, `resume`, `restart`, `set`) posts the files and, as a short-lived CLI owner, applies each
request at once to a job no owner holds. A job held by an owner (a manager, or
a dead one until `gc` or reconciliation) gets it at that owner's next
boundary, and its outcome prints `queued`. It exits `1` when a request is
refused or uncertain. `job pause --wait` waits until each job was
observed `paused`, and exits `1` when a pause was superseded, dropped or timed
out (`--timeout SECONDS`). `job set step=` is checked against the steps the
runner recorded after its first attempt; `--force` publishes anyway.

When the operator has an identity from `httk setup`, the request carries a
signature by that identity's key (Ed25519, or the post-quantum
`mldsa87-ed448-shake256` default for newer keys) over its canonical JSON; it is attribution, not
authorization. See [the command guide](workflow_cli.md#operator-identity).

### Applying requests now

`job delete`, `job seal`, `job unseal`, `job detach` and `job unlock` post the request and,
as a short-lived CLI owner, apply it at once to an unowned job. Each job prints
one line:

| Line | Meaning | Exit status |
| --- | --- | --- |
| `removed`, `sealed`, `unsealed`, `detached`, `unlocked` | applied now | `0` |
| `queued` | an owner holds the job and applies the request at its next boundary | `0` |
| `refused` | the request cannot apply where the job is (the reason follows) | `1` |

### Cancelling a running job

A `cancel` of a running attempt sends `SIGTERM` to its process group and its
launches, then `SIGKILL` after the cancellation grace, and the job commits as
`cancelled` once the attempt is reaped, whatever it published. Transactions the
attempt had committed still apply. An attempt that ended without an outcome
while a `cancel` was pending is cancelled too.

### Deleting jobs

`httk job delete JOB...` removes a terminal or paused job. A succeeded job is
never changed by the protocol until it is released from its seal with
`httk job unseal`, so delete it with:

```console
httk job unseal --yes JOB
httk job delete --yes JOB
```

A child that a non-terminal parent still waits on is refused. `--yes` skips
only the confirmation. Cancel a running or ready job first. Never delete a job
directory with `rm -r`: a manager may hold it at that moment.

## Freeing disk

After a commit, the manager removes the attempt directory unless the job
failed or was cancelled, which keep it as evidence. Everything else that
accumulates is collected by `workspace gc`, explicitly or from a long-lived
manager:

```console
httk workspace set -w WORKSPACE policy.retention.attempt_control_days=14
httk workspace gc --dry-run WORKSPACE
httk workspace gc WORKSPACE
httk workspace gc --category requests --category tmp_entries WORKSPACE
httk run --workspace WORKSPACE --gc-interval 3600
```

| Category | What goes |
| --- | --- |
| `dead_owners` | owners proven dead are recovered: their jobs return to the states they were claimed from |
| `attempt_control` | attempt directories of unowned jobs older than `attempt_control_days`; a failed or cancelled job keeps the one its `state.json` names |
| `placement_directories` | empty placement directories of the unowned states |
| `requests` | request files older than a day that are malformed or whose job is not found go to quarantine |
| `manager_logs` | `logs/managers/<owner-id>.log` of departed owners older than `trash_days` |
| `launcher_logs` | `logs/launchers/<launch id>.*` whose launch id no owner record carries, and `exchange/launchers/<launch id>.log`, older than `trash_days` |
| `owner_tombstones` | tombstones of recovered owners older than `owner_tombstone_days` |
| `tmp_entries` | write temporaries and removal leftovers older than a day, and leftovers of a crashed workflow reinstall |

`gc` prints one row per category with the candidates, what was removed and the
bytes reclaimed; `--json` lists every entry, and `--category` (repeatable)
selects categories. A collection killed halfway leaves the workspace consistent,
and running it again finishes it. There is no age-based collection of scratch,
held transfers or quarantine: ownership decides, and quarantine is removed only
by hand. A manager with `--gc-interval` collects every category but
`dead_owners`, which its ticks handle anyway; it is off by default.

## Checking a workspace

`workspace check` walks `jobs/` and reports what the kernel cannot read or
resolve on its own:

```console
httk workspace check WORKSPACE
httk workspace check --json WORKSPACE
httk workspace repair WORKSPACE
```

Like `fsck` for a filesystem, run it only while no other actor uses the
workspace: no managers, CLI operations, daemon or transfers. Findings from a
busy workspace may be transient. `workspace repair` is refused unless the workspace is
quiescent: every owner must be proven dead, and every dead owner recovered, so
no owned jobs or dead-owner scratch remain. Stop the managers, run
`httk workspace gc` (which recovers dead owners), then rerun. `repair` also
asks "Make sure no other operations are ongoing in this workspace. Continue?";
`--yes` answers it, and without a terminal `repair` needs `--yes`.

| Finding | Meaning and remedy |
| --- | --- |
| `unparsable_name` | an entry that is neither a placement directory nor a job name of its position; `repair` moves it to quarantine |
| `duplicate_job` | one job UUID in two places, after a cross-filesystem crash, a duplicate delivery or two concurrent adoptions; inspect both and delete one |
| `orphan_owned` | `jobs/owned/<id>/` without its owner's directory; resolve it with `workspace attest-dead` |
| `tombstoned_owner_with_jobs` | a recovered owner holds jobs, launches or scratch again; `workspace gc` recovers it |
| `unreadable_state` | a `state.json` that exists but does not decode; the next claimant fails the job with `protocol_error` |
| `foreign_owner` | a job directory another account owns, which managers skip |
| `stale_exchange_index` | an exchange index entry whose job is not in the workspace (a job removed by hand), which blocks the client's resubmission of that name; `repair` removes it |
| `unindexed_exchange_job` | an exchange root without its exchange index entry; `repair` recreates the entry |

`workspace check` writes nothing. The command exits `0` when nothing is
left for an operator and `1` otherwise. `httk project repair` adds the
workspace health checks: dead owners not yet recovered, scratch of unknown
owners, old temporaries, and holds or incoming copies older than seven days.

## The foreground debug runner

```console
httk job debug --workspace WORKSPACE --start-step relax PAYLOAD
httk job debug --workspace WORKSPACE --follow-children JOB
```

`job debug` drives one job to a terminal state in the foreground, streaming the
job's `logs/stdio.out` to the console as it grows. A private task manager
restricted to that job performs every transition, so the job runs through the
same code paths as in production and no unrelated work is claimed.
`--log-level` raises the private manager's console log, which is quiet by
default.

The first argument is a payload directory, submitted fresh at `--placement`
(default `debug`), or a selector of an existing job. `--step` overrides a fresh
payload's initial step; for a job with history use an `override_step` request.
`--follow-children` drives a waiting job's spawned children, depth first, then
resumes the parent. The exit status is `0` when the job succeeded, `3` when it
failed, and `4` when it stopped without finishing (paused, cancelled, or
waiting for children without `--follow-children`).

Each attempt runs one [alternative](#alternatives-and-value-domains) at its
minimum, on capacity invented to fit it: `--alternative N` names it by its
declared index (default: the pinned one of a pinned activation, else 0;
naming another than the pin, or one the job does not declare, is refused).
`job debug` never pins a choice, and a job that cannot start here (a blocker,
such as its claim pool) stops at once with the reason instead of waiting for
the timeout.

## Runner contract

The runner executes in the job's workdir `run/`. It reads the context in
`HTTK_WORKFLOW_CONTEXT` and publishes its outcome by renaming a complete
`outcome.tmp.<nonce>/` to `outcome.ready/` in its attempt directory
`HTTK_WORKFLOW_CONTROL_DIR`. Data reaches the payload only through
transactions, applied by the manager after the attempt ended. See
{doc}`workflow_filesystem_api` for the complete protocol, and
{doc}`runtime_helpers`, {doc}`/sdks/bash_api` or the {doc}`/sdks/sdk_parity`
table for the SDKs that implement it.

The manager puts its own interpreter's directory first on the runner's `PATH`,
so `#!/usr/bin/env python3` (and `HTTK_WORKFLOW_PYTHON`) is the interpreter in
which the installed workflow's `requires` were checked at claim. Runners start
behind a one-byte launch gate that opens only after the launch is recorded, so
a launch the manager did not record never ran. Converted `httk-v1` packages run
through the same manager; select their `taskset` pool with `--pool` (see
[*httk* v1 task compatibility](v1_compatibility.md)).
