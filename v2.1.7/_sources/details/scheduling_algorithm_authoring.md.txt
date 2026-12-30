# Writing a scheduling algorithm in detail

A manager's scheduling algorithm decides which ready jobs start, and when (see
[scheduling algorithms](taskmanager.md#scheduling-algorithms) for choosing
one). *httk-workflow* ships `greedy` and `aging`; any installed distribution
can add more. This guide covers writing one and packaging it. The API is
{py:mod}`httk.workflow.scheduling`; {py:class}`~httk.workflow.scheduling_algorithms.AgingScheduling`
is written against the same public API and doubles as a larger example.

## The model

The algorithm *decides* and the manager *does*. A manager constructs one
{py:class}`~httk.workflow.scheduling.SchedulingAlgorithm` for its lifetime
and calls it through a {py:class}`~httk.workflow.scheduling.SchedulingInterface`,
which answers queries and performs actions. Every action re-checks the
manager's invariants itself (worker slots, resources, drain point, job
ownership), so an algorithm cannot overcommit the manager or touch a job it
does not own; it can only choose among what is legal.

The callbacks, all on the manager thread:

| Callback | When |
| --- | --- |
| {py:meth}`~httk.workflow.scheduling.SchedulingAlgorithm.attach` | once, after the manager registered as an owner; raising refuses the manager's start |
| {py:meth}`~httk.workflow.scheduling.SchedulingAlgorithm.schedule` | once per tick while the manager is not draining, after it supervised its running attempts: one *pass* |
| {py:meth}`~httk.workflow.scheduling.SchedulingAlgorithm.attempt_starting` | for every attempt the manager launches, before its runner runs; raising vetoes the launch |
| {py:meth}`~httk.workflow.scheduling.SchedulingAlgorithm.attempt_ended` | once for every attempt `attempt_starting` saw, after its result is committed; when the manager closes with it still running, or the commit fails, `ending.classification` is `None` |
| {py:meth}`~httk.workflow.scheduling.SchedulingAlgorithm.detach` | when the manager closes (not after a fail-stop) |

Callbacks run synchronously and delay supervision while they run: keep them
quick, and give system commands timeouts. Mutating actions
({py:meth}`~httk.workflow.scheduling.SchedulingInterface.start`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.stop`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.set_priority`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.suspend`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.resume`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.hold`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.set_gpu_mode`) are legal only
inside `schedule` and never inside an attempt hook, even one that runs during
a pass; listing the window
({py:meth}`~httk.workflow.scheduling.SchedulingInterface.ready_jobs`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.blocked_jobs`) is legal
only during a pass. Elsewhere they raise
{py:class}`~httk.workflow.scheduling.SchedulingError`.
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.refresh`,
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.pids` and
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.rebind` are legal in a
pass and in the hooks, and the other queries at any time on the manager
thread.

The queries:

- {py:attr}`~httk.workflow.scheduling.SchedulingInterface.manager`: a
  {py:class}`~httk.workflow.scheduling.ManagerView` with the manager's id, host,
  pools, capabilities, worker slots, capacity, allocation end and drain point,
  the CPUs it may run on (`permitted_cpus`), whether it has a node inventory and
  confines attempts, and its cancel grace.
- {py:meth}`~httk.workflow.scheduling.SchedulingInterface.free`,
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.workers_free`,
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.has_room` (a start
  could succeed now: a free worker slot, `procs` and `mem` not exhausted, not
  draining, confinement available),
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.suspended_count` and
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.nodes` (one
  {py:class}`~httk.workflow.scheduling.NodeView` per inventory node, with free
  processor slots, GPU ids and CPU slots, its GPUs as described in
  [GPU sharing](#gpu-sharing), and its NUMA domains as described in
  [Locality](#locality); empty without an inventory).
- `ready_jobs()`: the eligible jobs of the manager's current discovery window
  (at most `discovery_budget` jobs, resumed from a cursor next pass), as
  {py:class}`~httk.workflow.scheduling.ReadyJob` views in `(priority,
  order_key)` order. Listing advances the cursor; the window is listed at most
  once per pass and later calls return the same views. A `ReadyJob` carries the
  job's resource `alternatives` and `pin` (see [choosing resources](#choosing-resources)),
  workflow, step, `job.json`, `state.json` and `waiting_since`, the manager's
  estimate of when the job started waiting. `blocked_jobs()` lists the window's
  jobs this manager may not run, each with its blocker `(kind, name)` and its
  `alternatives` (empty when a job-wide check such as the pool blocks it).
- `refresh(job)`: re-read one job by id without claiming it, returning its
  current view, its blocker, or `None` once it is no longer ready. This is how
  an algorithm checks a job it remembers from an earlier window.
- {py:meth}`~httk.workflow.scheduling.SchedulingInterface.choose` (the
  built-in resource choice),
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.fits`,
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.admissible` (`has_room()`
  and it fits) and
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.default_binding`
  (what the built-in placement would reserve now), each for the job or for one
  {py:class}`~httk.workflow.scheduling.ResourceChoice` of it. `choose`, `fits`
  and `default_binding` take `released=`, a what-if: the answer as if those
  running attempts had ended, so a preempting algorithm need not reimplement
  placement.
- {py:meth}`~httk.workflow.scheduling.SchedulingInterface.running`: one
  {py:class}`~httk.workflow.scheduling.LiveAttempt` per attempt, with its
  reservation, the `choice` it launched with and whether a retry keeps it
  (`pinned`), binding, start time, deadline, launcher pid, rendered launch
  prefix (`launch`), `suspended`, `stopping` (`cancel`, `timeout`, `drain`,
  `scheduling`, `exiting` once its runner exited, or `None`), `phase`
  (`starting` during `attempt_starting`, then `running`) and
  `requeues_if_stopped`.
- {py:meth}`~httk.workflow.scheduling.SchedulingInterface.now`,
  {py:meth}`~httk.workflow.scheduling.SchedulingInterface.monotonic` (read
  time through these, so tests can replace them) and `interface.logger`, a
  child of `httk.workflow` whose records reach the manager log.

Views are immutable snapshots of the pass that produced them, compared by
identity: key what you remember across passes by `job_id` or `attempt_id`, not
by view. Pass only views the interface returned; every action re-validates the
view it is given, so a view from an earlier pass is accepted but may be found
stale. `order_key` is stable within one pass only.

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.request_wakeup` asks
for the next pass no later than the given number of seconds (at least 0.1 s).
The shortest request wins, it applies to the next sleep only (renew it every
pass), and it never lengthens the manager's poll interval.

## A complete example

This algorithm starts the jobs of the window that need the fewest processor
slots first, with an option naming the resource to sort by:

```python
# src/site_scheduling/smallest_first.py
from collections.abc import Mapping
from typing import ClassVar

from httk.workflow.scheduling import ReadyJob, SchedulingAlgorithm, SchedulingInterface


class SmallestFirstScheduling(SchedulingAlgorithm):
    """Start the fitting jobs of the window that need the least of one resource first.

    :param options: ``resource``, the resource to sort by (default ``procs``).
    """

    name: ClassVar[str] = "smallest_first"

    def __init__(self, options: Mapping[str, str]) -> None:
        super().__init__(options)
        self.resource = options.get("resource", "procs")

    def schedule(self, interface: SchedulingInterface) -> None:
        """Start the fitting jobs, smallest first.

        :param interface: The manager's interface.
        """

        # A full manager lists nothing: listing reads the job directories.
        if not interface.workers_free() or not interface.has_room():
            return
        jobs = sorted(interface.ready_jobs(), key=lambda job: (self.least(job), job.priority, job.order_key))
        for job in jobs:
            if not interface.has_room():
                break
            if interface.fits(job):
                interface.start(job)

    def least(self, job: ReadyJob) -> int:
        """Return the least of the resource any alternative the job may run here needs.

        :param job: The job.
        :return: The smallest minimum among its unblocked alternatives.
        """

        return min(item.minimum.get(self.resource, 0) for item in job.alternatives if item.blocker is None)
```

The class attribute `name` is the algorithm's identity: it must match
`[a-z][a-z0-9_]*` and equal the name it is registered under, and `__init__`
must call `super().__init__(options)`. The manager calls the registered factory
(a class or any callable) with a read-only mapping of the configured options,
all strings; raise `ValueError` for a malformed option, which refuses the
manager's start with your message. `schedule` is the only method an algorithm
must implement.

The registration package records the name, the factory as a
`"module:attribute"` string and the declared options:

```python
# src/httk/registry/scheduling/site_scheduling/__init__.py
from httk.core.register import register_scheduling_algorithm

register_scheduling_algorithm(
    "smallest_first", factory="site_scheduling.smallest_first:SmallestFirstScheduling", options=("resource",)
)
```

The distribution ships both:

```text
site-scheduling/
├── pyproject.toml
└── src/
    ├── site_scheduling/
    │   ├── __init__.py
    │   └── smallest_first.py
    └── httk/                     no __init__.py
        └── registry/             no __init__.py
            └── scheduling/       no __init__.py
                └── site_scheduling/
                    └── __init__.py
```

```toml
[build-system]
requires = ["setuptools>=77"]
build-backend = "setuptools.build_meta"

[project]
name = "site-scheduling"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = ["httk-workflow"]

[tool.setuptools.packages.find]
where = ["src"]
namespaces = true
```

`httk`, `httk.registry` and `httk.registry.scheduling` are PEP 420 namespace
packages shared by every distribution, so they never get an `__init__.py`. At
`import httk.core`, which every `httk` command runs, discovery imports every
package directly below `httk.registry.scheduling` (a package directory with an
`__init__.py`; a plain module there is ignored), so a registration error fails
every command at once. The registration package must therefore stay cheap and
lazy: import only `register_scheduling_algorithm`, never the algorithm module,
which is imported only when a manager selects the algorithm. Name the
registration package after your distribution so it cannot collide with
another's. Registering a name again with identical values is a no-op; with
different values it is an error.

After `pip install`, select it like a built-in:

```console
httk workspace set -w WORKSPACE manager.scheduling=smallest_first
httk workspace set -w WORKSPACE manager.scheduling.smallest_first.resource=mem
httk run --workspace WORKSPACE --scheduling smallest_first --scheduling-option resource=gpus
```

`httk workspace show` marks `manager.scheduling.smallest_first.resource` as
recognized by the algorithm, and an option it does not declare as
*unrecognized*: a manager refuses to start with it. For tests, pass an
instance directly: `TaskManager(workspace, scheduling=SmallestFirstScheduling({}))`
(see {py:class}`~httk.workflow.TaskManager`); one instance serves one manager.

## Actions

Every action returns a result whose `status` says how it ended, with an
optional `detail` text; none raises for an ordinary refusal. Plugin mistakes
(a choice, binding or options that cannot apply, a priority outside 0 to 999)
raise `ValueError` before anything is touched.

### Starting

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.start` claims the job,
reconciles it (applying pending operator requests), assesses it again and
launches its next attempt. {py:class}`~httk.workflow.scheduling.StartResult`
statuses:

| Status | Meaning |
| --- | --- |
| `started` | launched; `attempt` is its `LiveAttempt` (admission, not runner success) |
| `lost` | another owner claimed it first, or it is no longer ready |
| `consumed` | claimed, but reconciliation left nothing to launch (a request applied, a recovery, a damaged job): it is no longer as observed |
| `stale` | with an explicit choice, binding or options only: the job's alternatives, pin, step, activation or `job.json` digest changed, or they no longer validate; released untouched |
| `ineligible` | a blocker appeared once owned (with an explicit choice: on its alternative); released |
| `no_room` | no worker slot or resources, checked before the claim and again after reconciliation; released or never claimed |
| `held` | confinement is unavailable, or a GPU share waits for its MPS daemon ([GPU sharing](#gpu-sharing)); released |
| `budget_exhausted` | failed by the job's retry budget |
| `launch_failed` | the launch failed and was committed as such (which may retry the job) |
| `vetoed` | `attempt_starting` raised: back in `ready`, no attempt charged, and its next launch reuses the attempt id |

An explicit `binding=` (a {py:class}`~httk.workflow.scheduling.ResourceBinding`
of {py:class}`~httk.workflow.scheduling.NodeBinding` shares) needs a node
inventory. It names shares as `default_binding` returns them, whose output it
accepts unchanged, and is reserved by the processor-slot and GPU identities it
names. A binding that does not match the choice or the nodes raises
`ValueError` before the claim; one whose resources are taken now gives
`no_room` without claiming. For a job with a label of more than one allowed
value, a binding needs an explicit `choice=`, and `default_binding` one too.

### Choosing resources

A job's requirement is one or more
[alternatives](taskmanager.md#alternatives-and-value-domains), each label with
a set of allowed values. `ReadyJob.alternatives` holds every declared one as a
{py:class}`~httk.workflow.scheduling.ResourceAlternative`: its declared
`index`, `allowed` values per consumable label (a
{py:class}`~httk.workflow.scheduling.ResourceDomain`, `(min, max)` pairs with
`max` `None` when open; a fixed or fair-share value `v` is `((v, v),)`), its
`minimum`, its time labels and its `blocker` in this pass (`None` when it may
run; GPU health and the drain point can clear it later). A job with
`reselect_resources = false` whose activation already ran has `pin`, a
`ResourceChoice`, and only that alternative.

`start(job)` launches the built-in choice, which `choose(job)` returns: the
first unblocked alternative whose minimum fits, its labels raised in turn
(`gpus`, `procs`, `mem`, then the others by name) to the largest allowed value
that fits. `choose(job, alternative=N)` applies that rule to one alternative.
To choose otherwise, pass a `ResourceChoice(alternative, requirement)` with
one allowed value for exactly each label of an unblocked alternative's
`allowed`; `fits`, `admissible` and `default_binding` take it too. This
algorithm starts every job at its minimum, so domains never take more than
they must:

```python
from httk.workflow.scheduling import ResourceChoice

for job in interface.ready_jobs():
    for alternative in job.alternatives:
        choice = ResourceChoice(alternative.index, alternative.minimum)
        if alternative.blocker is None and interface.admissible(job, choice):
            interface.start(job, choice=choice)
            break
```

`start(job, choice=...)` validates the choice against the view before the
claim, raising `ValueError` for an unknown or blocked index, a missing or extra
label, or a value outside its domain. Once owned, the job is `stale` when its
alternatives, pin, step, activation or `job.json` digest changed, and
`ineligible` when the chosen alternative is now blocked.

### Steering a launch

`options=` takes {py:class}`~httk.workflow.scheduling.LaunchOptions`,
validated before the claim:

- `cpus`: the CPU affinity of the launcher, set before its runner runs, for
  attempts whose binding has no CPU slot identities on this host; a subset of
  `manager.permitted_cpus`. Where the binding has them, choose CPUs through its
  `cpu_slots` instead (an explicit binding's slots pin the attempt even without
  `manager.bind_cpus`); giving `cpus` there raises `ValueError`. One
  vocabulary per situation, never two.
- `environment`: extra runner variables, winning over the manager's own (such
  as `PATH`, or the `CUDA_VISIBLE_DEVICES` that hides GPUs from an attempt
  given none). Names must not start with `HTTK_`. For a confined attempt, a
  variable the confinement would drop or replace (`HOME`, `TMPDIR`, `SLURM_*`,
  `PMI_*`, ..., and the GPU visibility variables such as
  `CUDA_VISIBLE_DEVICES`, which its ranks get from their launcher) raises
  `ValueError`; the variables do not reach the ranks of confined parallel
  launches.
- `wrapper`: an argv the launcher execs after its gate opens and before the
  sandbox and the command (`launcher → wrapper → [bwrap …] → command`), in the
  same process and session with the same descriptors, outside the sandbox.
  It runs with the working directory `/` (the attempt's working directory is
  entered after it), its program is resolved to an absolute path with the
  manager's `PATH`, and it must exec its remaining arguments, for example
  `("numactl", "--cpunodebind=0", "--membind=0", "--")`. A wrapper that cannot
  apply fails the attempt itself, which makes it the place for mandatory
  launch conditions.
- `launch_arguments`: words added to the attempt's rendered parallel-launch
  prefix, after any `manager.launch_arguments` words, at a `{launch_arguments}`
  word of `manager.launch_template` or else at its end (see {doc}`launchers`);
  for a confined attempt, to every launch
  the manager renders for it. No effect without a rendered prefix
  (`LiveAttempt.launch` is `None`).

```python
from httk.workflow.scheduling import LaunchOptions

interface.start(job, options=LaunchOptions(wrapper=("numactl", "--cpunodebind=0", "--membind=0", "--")))
```

### Stopping and reprioritizing

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.stop` follows the
*drain rule*: `SIGTERM` to the attempt (and every confined launch it made),
`SIGKILL` after the manager's cancel grace. Without a published outcome the
attempt ends `owner_lost`, unclean, with the message
`the scheduling algorithm NAME stopped the attempt: REASON`; it is retried only
if the job's `retry_policy.retry_on` lists `owner_lost`, and it is charged to
the job's budgets. An outcome the runner still publishes wins. Because the
default `retry_on` is empty, a stop that would fail the job is refused
(`would_fail`) unless you pass `allow_failure=True`;
`LiveAttempt.requeues_if_stopped` tells in advance.
{py:class}`~httk.workflow.scheduling.StopResult` statuses are `stopping`,
`already_stopping` (another stop is under way, named in `detail`), `ended` and
`would_fail`. A stop cause, once set, is not replaced.

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.set_priority` claims a
ready job, reconciles it and releases it under the new priority (0 to 999),
running nothing and charging nothing; the job's history records the change
(`scheduling_priority`, naming the algorithm). It is durable and every manager
sees it. {py:class}`~httk.workflow.scheduling.PriorityResult` statuses:
`changed` (with the job's new view while it is still eligible here), `lost`,
`consumed` and `unchanged`. An algorithm that only reorders, like `aging`, need
not change priorities durably.

### Holding

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.hold` declares that
this pass deliberately withholds the eligible jobs it did not start. It expires
with the pass, so renew it every pass. While a hold is declared and nothing
runs, the idle census reports those jobs as *held by the scheduling algorithm*
with your reason, and `httk run` ends idle instead of waiting for its idle
timeout. An algorithm that withholds work while nothing runs without declaring
a hold keeps a run-until-idle manager waiting until its timeout.

### Suspending and resuming

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.suspend` sends
`SIGSTOP` to every process of the attempt's execution scope and returns `done`
once all of them are stopped within 1 s (otherwise everything is continued
again: `failed`). A suspended attempt gives back its worker slot and its
processors (with an inventory, the CPU slots of its share; a whole node stays
its own) and keeps its `mem`, `gpus` and other labels. At most
`maximum_workers` attempts are suspended at once (`limit`). Its `maxtime` keeps
counting wall-clock time.
{py:meth}`~httk.workflow.scheduling.SchedulingInterface.resume` reserves the
same slots again (or, with `binding=`, other free CPU slots on its node) and a
worker slot, then sends `SIGCONT`; `no_room` when they are taken, `already`
when it is not suspended. {py:class}`~httk.workflow.scheduling.ControlResult`
statuses are `done`, `already`, `ended`, `no_room`, `limit`, `failed` and
`unsupported`.

The manager keeps suspensions safe without the algorithm's help:

- Stopping a suspended attempt (a cancel, its `maxtime`, `stop`, a drain or the
  manager closing) resumes it first when its slots are still free, so it gets
  the normal `SIGTERM` grace; when they went to another attempt, its processes
  are killed with `SIGKILL` at once, without running a `SIGTERM` handler.
- A suspension record in the attempt's launch directory below the manager's
  owner record and a guard process continue the stopped processes if the
  manager dies; the job is then recovered like any job of a dead manager.
- An attempt continued from outside (for example by `scontrol resume`) is
  resumed when its slots can be reserved, and stopped again otherwise.
- After 3 consecutive failing passes the manager resumes every suspended
  attempt it can.

The Python {py:class}`~httk.workflow.supervision.ProcessSupervisor` does not
count stopped time against its inactivity timeouts; its total `timeout` and the
timers of other SDKs and of the job's own programs are not rebased.

### Execution scope, `pids` and `rebind`

The *execution scope* of an attempt is the launcher, its process group and
session, every process whose parent chain reaches it, and every process whose
initial environment carries the attempt's control directory, among the
processes of the manager's user. `pids(attempt)` returns it.
`rebind(attempt, cpus)` sets the affinity of every thread of every process in
it; where the attempt's share has CPU slot identities, `cpus` must be exactly
a union of as many whole slots as it holds, each its own or free, and its
reservation moves to them. {py:class}`~httk.workflow.scheduling.RebindResult`
reports `status` (`applied`, `ended`, `unsupported`), `applied` (threads set),
`failed` (`(tid, errno)` pairs) and `complete` (a final rescan found no unseen
thread). The attempt's `binding.json` and runner context keep their launch-time
values.

`suspend`, `resume` and `rebind` are `unsupported` for an attempt still
starting (steer it through `start` instead), one with a rendered
parallel-launch prefix or confined launches, and one not solely on this host.

## GPU sharing

A manager with `manager.gpu_sharing=mps` places `gpu_share` jobs on the GPUs of
its own node (see [Sharing GPUs](taskmanager.md#sharing-gpus-nvidia-mps) for
the feature and its placement rules). An algorithm sees every GPU and can keep
GPUs for one kind of use.

### The GPUs of a node

`NodeView.shares_gpus` says whether the node places GPU shares, and
`NodeView.gpu_devices` lists its GPUs in allocation order, held or not, as
{py:class}`~httk.workflow.scheduling.GpuView`s (empty when the node does not
know its GPU ids):

| Field | Meaning |
| --- | --- |
| `gpu_id` | the device id, as in `free_gpu_ids` and bindings |
| `uuid` | the full UUID on the node that shares its GPUs, else `None` |
| `use` | `idle` (held by no placement), `whole` (held by a whole-GPU or whole-node placement) or `shared` (holding GPU shares) |
| `share_used` | the sum of the shares it holds, in percent (0 unless `shared`) |
| `mode` | `auto`, `whole` or `shared`, set by the algorithm (below) |
| `health` | `ok`, `unavailable` (no shares until a retry) or `quarantined` (no placements until resolved) |
| `daemon` | the state of its MPS control daemon (`starting`, `running`, `stopping`), or `None` |
| `domain` | the NUMA domain it is attached to, on a node the manager [places by locality](#locality), else `None` |

`free_gpu_ids` keeps its meaning, the GPUs held by no placement: a GPU leaves
it with its first share and returns after its last. A free GPU can still refuse
a whole-GPU placement, because it is kept `shared`, has an MPS daemon or is
quarantined; its `GpuView` says which. On a node with `NodeView.step_exclusive`
(in a scheduler allocation, where launch steps choose their own GPUs), a
whole-GPU placement also waits for every MPS daemon on the node to end. Every
`nodes()` call reads the current state.

### GPU modes

{py:meth}`~httk.workflow.scheduling.SchedulingInterface.set_gpu_mode` sets how
one GPU may be placed: `whole` (no GPU shares), `shared` (only GPU shares, on
a node that shares its GPUs) or `auto` (both, the default). It is a mutating
action and returns a
{py:class}`~httk.workflow.scheduling.GpuModeResult` whose `status` is `changed`
or `unchanged`; an unknown host or GPU id, an unknown mode, `shared` on a
node that does not share its GPUs, or a manager without a node inventory raises
`ValueError`. Modes cannot be set in `attach`: set them in every pass, where a
call that changes nothing returns `unchanged` and costs nothing (only changes
are logged). `greedy` and `aging` never set modes.

A mode governs future placements only:

- Nothing running is moved or stopped: shares on a GPU set to `whole`, or a
  whole-GPU attempt on a GPU set to `shared`, run to their end. Once a `whole`
  GPU holds no share, its MPS daemon stops at the end of the tick, even while
  shares wait.
- `choose`, `fits`, `admissible` and `default_binding` answer with the new mode at once.
  Views taken before the change predate it; call `nodes()` again. `fits` and
  `default_binding` with `released=` keep modes and health and assume no MPS
  daemons, so under
  `auto` they are optimistic about a daemon's idle stop: to free a GPU for a
  whole-GPU job by stopping its shares, set it `whole` in the same pass.
- Static eligibility ignores modes: a job that only modes keep from fitting
  stays in `ready_jobs()`, `refresh` returns it as ready, and the census counts
  it as claimable. GPU health is planned with the modes kept: a job whose only
  GPUs left by the modes are unhealthy is blocked (below).
- Set modes before `ready_jobs()` or `blocked_jobs()`: the window is assessed
  (GPU health included) with the modes at listing time.
- An algorithm that reserves capacity for a waiting job, as `aging` does, must
  not protect a job its own modes exclude: it stays eligible but never fits,
  and everything else waits behind it.
- Explain a wait the modes cause with a [hold](#holding), but only while the
  node has no MPS daemon (`daemon` is `None` for every GPU) and every GPU's
  `health` is `ok`. Otherwise a job may be waiting for a daemon to start or
  stop, or for GPU health, and a hold declared while nothing runs would let
  `httk run` end idle with runnable work. The cost is that an idle exit can
  wait for a daemon's idle stop, up to about 60 seconds.
- A whole-node placement takes every GPU of an idle node whatever its modes.
  Among idle GPUs, a share prefers one whose daemon runs, then one kept
  `shared`.

This algorithm keeps the first GPU of the sharing node for shares and the
others for whole-GPU jobs, and otherwise schedules like `greedy`:

```python
# src/site_scheduling/split_gpus.py
from typing import ClassVar

from httk.workflow.scheduling import SchedulingInterface
from httk.workflow.scheduling_algorithms import GreedyScheduling


class SplitGpusScheduling(GreedyScheduling):
    """Keep the first GPU of the sharing node for GPU shares and the others whole, then schedule like greedy."""

    name: ClassVar[str] = "split_gpus"

    def schedule(self, interface: SchedulingInterface) -> None:
        """Pin the GPU modes, then start the fitting jobs.

        :param interface: The manager's interface.
        """

        # Before the window is listed, which assesses it with the modes of that moment.
        sharing = [node for node in interface.nodes() if node.shares_gpus]
        for node in sharing:
            for index, gpu in enumerate(node.gpu_devices):
                interface.set_gpu_mode(node.host, gpu.gpu_id, "shared" if index == 0 else "whole")
        super().schedule(interface)
        # Jobs the modes keep waiting stay ready: name the wait, but only when no daemon or GPU health explains it.
        gpus = [gpu for node in interface.nodes() if node.shares_gpus for gpu in node.gpu_devices]
        if sharing and all(gpu.daemon is None and gpu.health == "ok" for gpu in gpus):
            interface.hold("the first GPU is kept for GPU shares")
```

### Starting GPU shares

An explicit `binding=` for a `gpu_share` job is one
{py:class}`~httk.workflow.scheduling.NodeBinding` on the sharing node, not
`whole`, with `gpus` 0, the alternative's `gpu_share`, the one GPU in `gpu_ids`, and
its `procs`, `mem` and CPU slots, as `default_binding` returns it; any other
shape raises `ValueError`. A binding whose GPU refuses the placement now (its
mode, health or daemon, or a full GPU) gives `no_room` with the reason in
`detail`, as does a whole-GPU binding naming a GPU kept `shared` or one with an
MPS daemon.

When a share's GPU has no MPS daemon yet, `start` starts one and returns `held`
with the detail `starting MPS for GPU <id>` (or `GPU <id>: <why>` when the
daemon cannot start). The job is released, nothing is charged, and it
stays ready; it fits again once the daemon runs. Treat `held` as a transient
refusal, as `aging` does for its protected job.

`blocked_jobs()` and `refresh` report the jobs the manager cannot serve with
the blocker `("gpu_sharing", reason)`, with the reasons listed under
[Sharing GPUs](taskmanager.md#sharing-gpus-nvidia-mps): `off`, `no_inventory`,
`confined`, `too_large` and `invalid` for shares, and `unavailable` and
`quarantined` for any job needing GPUs that GPU health, with the current modes
kept, keeps from fitting idle nodes.

## Locality

A manager that [places by locality](taskmanager.md#placing-by-locality-numa)
(decided at its start: `manager.bind_cpus` on and two or more NUMA domains on
its own node) describes that node's domains in `NodeView.domains`, one
{py:class}`~httk.workflow.scheduling.DomainView` per domain; on other nodes and
without locality it is empty, and `GpuView.domain` is `None`.

| Field | Meaning |
| --- | --- |
| `index` | the NUMA node number |
| `cpus` | all of its CPUs, as a cpulist; it may include CPUs outside `ManagerView.permitted_cpus` |
| `mem` | its physical memory in MiB, or `None` when unknown |
| `kernel_mem_free` | the kernel's `MemFree` of the NUMA node when the view was built, in MiB, or `None` when unreadable |
| `gpu_ids` | the node's GPUs attached to it |
| `cpu_slots` | the node's processor slots within it, as cpulists |
| `free_cpu_slots` | those of its slots that are free |

`kernel_mem_free` excludes reclaimable page cache and counts every process on
the host, so it is not `NodeView.free_mem`, the manager's own accounting.
Slots and GPUs in no domain are unlocalized.

The built-in placement already prefers locality: `start` without a binding,
and `default_binding`, take CPU slots in the domains of the attempt's GPUs and
trade idle, interchangeable GPUs for ones near free slots, without changing
what fits. An algorithm that never names slots or GPUs keeps the guarantee
that locality never changes which jobs a pass admits.

Strict policies stay with plugins: an explicit `NodeBinding` with
`cpu_slots` and `gpu_ids` at start, `rebind()` and `resume(binding=)` for
running and suspended attempts, and a `LaunchOptions.wrapper` such as
`("numactl", "--membind=N", "--")` for memory. Explicit bindings and the other
actions that name slot or GPU identities are outside the guarantee above;
passing a `default_binding` result to `start(binding=)` names them, so it is
an explicit binding.

## Errors

| What raises | What happens |
| --- | --- |
| `attach`, or the factory | the manager refuses to start |
| `schedule` | logged as `scheduling_failed` (with a traceback the first time, then at most once a minute per exception type, with a count); what the pass did stands; the next tick tries again; consecutive failures show in the idle summary and timeout message, and after 3 the manager resumes suspended attempts |
| `attempt_starting` | vetoes this launch without charging an attempt (`start` returns `vetoed`); {py:class}`~httk.workflow.scheduling.LaunchVeto` is logged at info level, anything else as an error |
| `attempt_ended`, `detach` | logged and ignored: the attempt's result is already committed |

Only exceptions from your code are caught. An exception that escapes the
manager's own code inside an action is the manager's: it is latched and raised
again after the pass or hook, whatever your code caught, and stops the manager.
So is the loss of the manager's ownership: once an action observed it, every
later action raises it again and the manager fail-stops. Exceptions outside
`Exception` (such as `KeyboardInterrupt`) propagate.

## Trust

Algorithm code is trusted at the same level as *httk-workflow* itself: it runs
unconfined in the manager process, may run system commands, and there is no
security boundary around it. Jobs are not trusted. A job directory is written
by the job, so `ReadyJob.definition` and `state` are job-controlled data:
never resolve a program, path or command from them or from a job's directory
in algorithm code. Algorithm options are application settings that attempts
receive in their settings snapshot, so they must not carry secrets.

## Limitations

- The execution scope is best effort: a process of the job that starts a new
  session and scrubs its environment leaves it, and any process carrying the
  attempt's control-directory variable counts as the attempt's.
- Steering at start (the hooks, `wrapper`, `cpus`, `environment`) applies to
  the runner's process tree. The ranks of a confined attempt's parallel
  launches, started later by the manager, are steered only through
  `launch_arguments`; when the attempt is pinned (its slots or `cpus`), so are
  they, but they are not wrapped.
- Each manager schedules alone: reservations, GPU modes and waiting ages live
  in its memory, and nothing coordinates algorithms across managers or
  survives a manager restart.
