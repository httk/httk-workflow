# Workflow packages in detail

A workflow package is one portable directory that describes, instantiates,
runs, and collects a workflow. Its `httk_workflow.toml` manifest is the
*httk*-owned glue around a runner, not an embedded OPTIMADE declaration
language: it generates the workflow declaration, or points to an externally
authored one that it validates and carries.

## Package layout

The smallest useful package has a manifest and an executable `run` entry (or a
`[workflow.runner] command` in its place):

```text
my-workflow/
├── httk_workflow.toml
├── run
├── instantiate.py       # optional
├── instantiate           # optional executable hook
├── collect.py            # optional
├── collect               # optional executable hook
└── support/              # any regular support files
```

`run` receives the normal runner environment and publishes the outcome
protocol the manager reads. The runner entry, hooks, and postprocess scripts
may be written in any language that runs as an executable on the host. A
workflow is a manifest plus the members it references.

A `.py` instantiate or collect hook runs in-process; any other hook runs as an
executable under the contracts in [Hooks and trust](#hooks-and-trust). Both
assemble successful outputs the same way but handle collector failures
differently.

Manifest members must be relative regular files inside the package, which may
also hold other support files. A non-`.py` instantiate or collect member, and
a selected postprocess member, must be executable (`chmod +x`). Symlinks,
special files, absolute names, and `..` members are refused.

A package runs only once it is installed in a workspace, which copies it to
`workflows/<slug>--<h16>/package/` under the id `local:<name>` (see
[Installation and lifecycle](#installation-and-lifecycle)):

```console
httk workflow show ./my-workflow
httk workflow install --workspace WS ./my-workflow
httk job new --workspace WS example.relax --input structure=POSCAR
```

`httk job new ./my-workflow --install` installs and creates the
job in one command. In Python, `new_job(workspace, "my-workflow", install=True)`
does the same, and
`httk.workflow.packages.load_workflow_package` registers a package
on this machine by name without installing it.

## Runner realizations

`[workflow.runner]` selects one of four forms. The executable form is the
ordinary package runner. The `format` forms delegate instantiate, run, and
default collection to a registered realization in `httk.workflow.compat` (see
{doc}`/details/workflow_compat`).

| Form | Manifest selector | Required/allowed members | Runner contract |
| --- | --- | --- | --- |
| executable entry | no `format` | `entry` or `command`, `steps`, `initial_step` | the package entry (default `run`) or the declared `command`, plus the declared step set |
| document format | `format = "cwl"` or `"pwd"` and `document` | format keys only; `port` is allowed on document inputs/outputs | the built-in `cwl_runner.py` or `pwd_runner.py` |
| jobflow | `format = "jobflow"` and `maker` or `document` | `maker` or `document` (exactly one); `port` is allowed on inputs/outputs | the built-in `jobflow_runner.py` |
| httk-v1 | `format = "httk-v1"` and no `document` | `taskset`, `attempts` | the built-in `v1_runner.py` over a snapshot of the package in the payload |

A format package installs like any other, with `install.json`
`runner.builtin` naming its realization; the manager runs that built-in
runner from its own *httk-workflow* installation.

In the `format` forms the realization supplies the steps and consumes the
inputs, so `entry`, `command`, `steps`, `initial_step`, `[workflow.instantiate]`
and input `destination` keys are forbidden. An omitted httk-v1 destination
becomes an `ht.instantiate.py` global. `[workflow.collect]` may
override the default collector; CWL, PWD, and jobflow have one, while httk-v1
has none and normally declares a hook. Unknown format keys are errors.

## `httk_workflow.toml` reference

`parse_workflow_manifest` validates the vocabulary below, and unknown keys at
any level are errors. TOML syntax, member containment, nonempty names,
aliases, runner members, hook members, parameter destinations, input defaults,
and output relationships are all validated before a provider is returned.

### `[workflow]`

| Key | Required | Meaning |
| --- | --- | --- |
| `name` | yes | Nonempty workflow name with no whitespace, not starting with `git+`. It is the short name of every installation, the `job.json` workflow `name`, and the collect dispatch key; the id is `local:<name>`, or the commit-pinned git URI for a package installed by URI. |
| `alias` | no | Alternate name matching `[a-z0-9._-]+`. |
| `description` | no | Human-readable summary and generated declaration description. |
| `declaration_uri` | no | String `$id` for the generated or external workflow declaration. |
| `declaration_file` | no | Relative regular-file member containing an externally authored OPTIMADE-format workflow declaration JSON. |
| `resources` | no | Default resource requirements: a table mapping resource labels to non-negative integers or value domains, or to Slurm duration strings for `maxtime`, `mintime` and `warntime`; or an array of such tables, the alternatives. |
| `reselect_resources` | no | Boolean, default `true`. `false` keeps the resources the first running attempt of an activation chose for its retries; see [keeping the first choice](taskmanager.md#keeping-the-first-choice). |
| `retry_policy` | no | The retry policy every job of the package is created with; see [`[workflow.retry_policy]`](#workflowretry_policy). |
| `steps` | no | Per-step resource overrides. Valid only with an executable runner, and only for names in its declared `steps` list. |
| `calls` | no | The sub-workflows this one calls: a `[workflow.calls]` table mapping an alias to a workflow name or commit-pinned git URI. |
| `settings` | no | The workspace settings the workflow reads, as a list of unique dotted names outside *httk-workflow*'s namespaces; see [`settings`](#settings). |
| `requires` | no | Minimum distribution versions as a list of `NAME>=VERSION` strings (only `>=`, a plain `N(.N)*` release, each distribution once), for example `["httk-workflow>=2.1.6", "httk-atomistic>=2.1.2"]`. |

```toml
[workflow]
name = "example.relax"
alias = "relax"
description = "Relax one structure."
declaration_uri = "https://example.org/workflows/relax"
# declaration_file = "declaration.json"
requires = ["httk-workflow>=2.1.6"]

[workflow.resources]
procs = 4
mem = 4096

[workflow.retry_policy]
retry_on = ["owner_lost"]
maximum_attempts_per_activation = 3

[workflow.steps.relax.resources]
procs = 8
```

### Where `requires` is checked

`requires` is recorded in `install.json` when the package is installed and
checked against the interpreter doing the work:

- **At claim time.** A manager whose environment does not meet the installed
  workflow's `requires` leaves the job unclaimed for another manager, as with
  a missing capability; `httk job why` and `httk job precheck` name the
  unmet requirement. Install the required versions in its environment and
  restart it.
- **When describing.** `httk workflow show` refuses a workflow whose
  requirements this interpreter does not meet, listing every unmet
  requirement and its installed version.

A plugin's `[plugin] requires` applies to every workflow it bundles and is
merged in, keeping the higher minimum per distribution.

The manager puts its own interpreter's directory first on `PATH` for every
runner, so a Python runner's `#!/usr/bin/env python3` is the interpreter the
requirements were checked in and needs no import guard. Describe, executable
instantiate hooks, and postprocess scripts get the same `PATH`.

### `[workflow.calls]`: declared sub-workflows

A workflow that calls others with `Attempt.call` (or `httk_workflow_call` and
the other SDKs' `call`) declares them, so its dependencies are known before
any job runs:

```toml
[workflow.calls]
child = "examples.subworkflow-child"
relax = "git+https://github.com/httk/workflows-vasp@458aacb2493586faa2c9ac033334457569aeaf75#vasp-relax"
```

Each key is an alias (label syntax) and may not equal another entry's
reference. Each value is either a workflow name known where the package is
installed (registered, plugin-bundled or fetched), or a git URI pinned to a
full commit hash, so every installation calls the same definition. A path is
refused, because it would resolve against whatever directory the install runs
in.

The declaration is resolved through the workspace store:

- **At installation**, `httk workflow install` (and `job new --install`)
  installs every declared call first, recursively, unless `--no-calls` is
  given, and records in `install.json` `calls` each alias against the
  installed id it resolved to. A call cycle is refused.
- **At claim time**, a manager claims a job only when its workflow and every
  workflow it calls, transitively, are installed in the workspace and, for a
  package with `[workflow.build]`, built for the manager's platform. The
  check only looks things up and never fetches. Until then the job stays
  unclaimed, and `httk job why`, `httk job precheck`, and the manager's
  idle summary name what to install or build.
- **At call time**, `Attempt.call` accepts only a declared alias or the
  installed id an alias names, and the callee must be installed. An ad hoc
  workflow (a runner file) declares no calls and so can call nothing.

A table instead of a string declares a **call slot**, whose target each job's
creator binds (see [call slots](composing_workflows.md#call-slots)):

```toml
[workflow.calls.forces]
declaration_file = "calls/structure-forces.json"   # required: the interface declaration
description = "computes the forces on every site of one structure"
default = "ase.static"                             # optional, a reference like a fixed call's
default_parameters = { calculator = "ase.calculators.emt:EMT" }   # optional, only with default
```

Unknown keys are refused, and the interface document is validated when the
manifest is parsed (see
[interface declarations](declarations.md#interface-declarations)). A slot's
`default` follows the alias rules of a fixed call, and `default_parameters`
(job-parameter rules: string keys, finite values, the size limit) are passed
when a job binds the slot to its default. `install.json` records the fixed
calls in `calls` and the slots in `slots`, alias to the default's installed id,
the default as written when it is not installed, or `null`. Installing never
installs a default: `httk workflow install` prints a notice for each one that
is not installed, job creation refuses to rely on it until it is (except with
`job new --install`), and `httk workflow build` also builds the installed
defaults and the workflows they call. A default is not a dependency of a job that bound another
workflow: readiness follows the job's own bindings. A workflow installed as the
target of a fixed call must give every slot a default.

### `[workflow.resources]` and `[workflow.steps.NAME]`

`[workflow.resources]` maps validated resource labels to non-negative,
non-boolean integers; units are opaque. The reserved time labels `maxtime`
(the time limit of one attempt), `mintime` (the least remaining allocation
time a manager needs to start one) and `warntime` (how long before its deadline
an attempt is told to wind down; it sets the attempt's
[stop warning](taskmanager.md#winding-down-before-the-deadline) and sends no
signal) are instead Slurm `--time` strings: `M`,
`M:S`, `H:M:S`, `D-H`, `D-H:M`, or `D-H:M:S`, so `"30"` is 30 minutes and
`"2-12"` is 60 hours. Integers are refused for them, and `job.json` stores
seconds. The reserved label `gpu_share` is an integer percentage of one GPU,
0 to 100, that excludes a positive `gpus` or `nodes`; see
[sharing GPUs](taskmanager.md#sharing-gpus-nvidia-mps). A Python `WorkflowProvider(resources=..., step_resources=...)` takes the
same Slurm strings as the manifest. An executable runner may add
`[workflow.steps.NAME]` tables, each holding only `resources`, where
`NAME` must occur in `[workflow.runner].steps`. `format` runners reject
`[workflow.steps]`, because the realization supplies the steps.

```toml
[workflow.resources]
procs = 4
mem = 16000            # MB
maxtime = "24:00:00"

[workflow.steps.relax]
resources = { procs = 32, mem = 120000 }

[workflow.steps.analyse]
resources = { procs = 1, mem = 2000, matlab_license_slots = 1 }
```

Here `relax` and `analyse` override the defaults. The manager's advertised
capacities decide whether each activation fits. The time labels resolve one by
one rather than as a whole table, so `relax` keeps the 24-hour `maxtime`; they
are never counted against a manager's capacity.

A requirement may instead list 2 to 16 alternatives in preference order, as an
array of tables (`[[workflow.resources]]`, `[[workflow.steps.NAME.resources]]`)
or an inline array; one table keeps the meaning above. `procs`, `gpus`, `mem`
and labels without a reserved meaning also take a value domain as text:
`"16-32"`, `"8,16,32"`, `"1-4,8-16"` or the open `"16-"`. A manager runs the
first alternative whose minimum fits, each domain raised as far as it fits;
see [alternatives and value domains](taskmanager.md#alternatives-and-value-domains)
for the grammar, the choice and its limits.

```toml
[workflow]
name = "example.vasp"
reselect_resources = false   # retries keep the first running attempt's choice

[[workflow.resources]]       # first choice: CPUs, as many as fit up to 64
procs = "16-64"
mem = "64000-"
maxtime = "24:00:00"

[[workflow.resources]]       # otherwise one GPU
gpus = 1
procs = 8
maxtime = "12:00:00"

[workflow.steps.analyse]
resources = [{ procs = "4-8", mem = 8000 }, { procs = 1, mem = 2000 }]
```

A Python `WorkflowProvider` takes the same as a sequence of mappings and
`reselect_resources=False`.

### `[workflow.retry_policy]`

The table declares the retry policy of every job created from the package:

```toml
[workflow.retry_policy]
retry_on = ["owner_lost"]
maximum_attempts_per_activation = 3
# maximum_total_attempts = 10
# maximum_activations = 50
```

Its keys are the four members of the `job.json` `retry_policy`, written there
unchanged: `retry_on`, an array of nonempty failure codes, and the limits
`maximum_attempts_per_activation`, `maximum_total_attempts` and
`maximum_activations`, each an integer of at least 1. An absent limit is
unbounded. Without the table, or with an empty one, a job retries nothing.

`retry_on` lists codes of manager-detected failures (see
[Exit without an outcome](workflow_filesystem_api.md#exit-without-an-outcome)).
The usual declaration is `retry_on = ["owner_lost"]` with
`maximum_attempts_per_activation`, which restarts a job whose manager died, or
drained it at the end of its allocation. A failure a runner publishes with
`retryable: true` is retried whatever `retry_on` says, within the same budgets.
`timeout` and `process_failure` can be listed too, but a plain re-run usually
repeats them. A runner that launches its program with `ProcessSupervisor` (the
`httk.codes.<code>` run helpers) ends without an outcome on a drain, so its job
is retried under `retry_on = ["owner_lost"]`; a runner that publishes an
outcome on `SIGTERM` is not.

A retry is a new attempt of the same step in the same job directory. Nothing
the ended attempt wrote there is removed; the new attempt is told through
`is_unclean_restart` (`HTTK_WORKFLOW_UNCLEAN_RESTART=1`). Declare `owner_lost`
only for a workflow whose every step can be started again over the files a
killed attempt left. When an unconfined manager dies hard (killed or crashed,
not drained), recovery does not stop the dead attempt's processes, which may
still run when the retry starts in the same directory; under confinement
(`manager.confine`) or once the batch allocation has ended this cannot happen.

`httk job set JOB budget.max_total_attempts=N` (and the other `budget.*` keys) raises the limits of an existing job (see
{doc}`/restarting_jobs`); its `retry_on` cannot change, and `set_workflow` keeps
the job's original `retry_policy`, since `job.json` is not rewritten. A child started with
`Attempt.call` takes the called workflow's declared policy. A spawned child,
which runs the same workflow, takes its parent's policy unless its `ChildSpec`
gives any retry field. `format = "httk-v1"` refuses the table, because its
`attempts` option sets the policy; `format = "jobflow"` always gives its jobs
unlimited activations, so `maximum_activations` has no effect there. A
`[workflow.recognize]` package never runs and refuses the table.

### `[workflow.runner]`: executable form

Without `format`, the table describes an executable runner.

| Key | Required/default | Meaning |
| --- | --- | --- |
| `entry` | `"run"` | Relative executable package member the manager runs, for example `run.py` or `run.sh`; excludes `command`. |
| `command` | absent | Argument vector the manager runs instead of the entry; excludes `entry`. |
| `initial_step` | `"start"` when present; otherwise sole step | First scaffolded step. |
| `steps` | required | Nonempty runner step list. |
| `seal_succeeded` | absent | Boolean recorded in each job's `job.json`: whether a succeeded job is sealed. Absent defers to the workspace setting `seal.succeeded`; spawned children inherit their parent's value. |

`initial_step` is required when `steps` has several names and no `start`.
Every job can commit data with transactions, and its workdir is always the
persistent `run/`.

A descriptive entry name such as `run.py` or `run.sh` is recommended, because
it keeps editors and linters working. An entry other than `run` is installed
as the command `["{package}/<entry>"]` and follows the `command` rules below:
it must be an executable regular member (`chmod +x`, with a `#!` line), not a
build artifact, and the package must have no `run` member.

`command` is a nonempty array of strings naming the program a compiled, JVM,
or interpreted package runs, so no one-line `run` bridge script is needed. An
element may use only two placeholders: `{package}`, the installed package
tree (`workflows/<slug>--<h16>/package/`), and `{artifacts}`, the build
registered for this machine's platform (see
[Building and registering binaries](#building-and-registering-binaries)). The
manager runs the expanded vector in the job workdir with the attempt
environment (including `HTTK_WORKFLOW_RUNNER_ROOT` and
`HTTK_WORKFLOW_RUNNER_ARTIFACTS`) and any workflow prelude.

```toml
[workflow.runner]
command = ["{artifacts}/relax"]                        # C, C++, Fortran, Ada, Rust
# command = ["java", "-cp", "{artifacts}/classes", "Relax"]
# command = ["perl", "{package}/relax.pl"]
steps = ["publish", "prepare", "run"]
initial_step = "prepare"
```

The command is validated when the package loads:

- A placeholder starts its element or directly follows `NAME=` (as in
  `-Dhome={package}`). The rest of the element is empty or `/PATH`, a relative
  POSIX path whose parts are nonempty and not `.` or `..`.
- The first element starts with a placeholder or is a bare program name found
  on the attempt `PATH` (`java`, `perl`, `python3`). Absolute paths and other
  paths containing `/` are refused.
- Each `{package}/MEMBER` names an existing regular source member (not a build
  artifact); as the program, it must be executable.
- `{artifacts}` requires `[workflow.build]`, and each `{artifacts}/PATH` must
  be a relative path covered by `[workflow.build].artifacts`.
- The package must not contain a `run` member.

A job of a package using `{artifacts}` is not claimed until its build is
registered for the manager's platform, like a `run` bridge into the
artifacts. `httk workflow show`
runs a command without `{artifacts}` with `HTTK_WORKFLOW_DESCRIBE=1` to check
the manifest steps. Describe has no build registration, so for a compiled
package it reports the manifest alone.

### `[workflow.runner]`: format vocabulary

| Key | CWL/PWD | jobflow | httk-v1 | Meaning |
| --- | --- | --- | --- | --- |
| `format` | required: `"cwl"` or `"pwd"` | required: `"jobflow"` | required: `"httk-v1"` | Select the realization. |
| `document` | required, relative regular member | optional, relative regular member; mutually exclusive with `maker` | forbidden | Format document member. |
| `maker` | forbidden | required when `document` is omitted; `module:Class` Maker spec | forbidden | Import a Maker class for the jobflow root. |
| `port` | optional on an input/output table | optional on an input/output table | forbidden | Alias a manifest name to a document or jobflow port. |
| `modules` | PWD only, list of relative `.py` members | forbidden | forbidden | Package Python modules to stage. |
| `module_path` | PWD only, list of import roots | forbidden | forbidden | Additional PWD import roots. |
| `allowed_modules` | PWD only, list of module prefixes | forbidden | forbidden | PWD import allowlist. |
| `taskset` | forbidden | forbidden | label, default `"default"` | v1 claim pool. |
| `attempts` | forbidden | forbidden | integer, default `10` | v1 retry budget. |
| `entry`, `steps`, `initial_step` | forbidden | forbidden | forbidden | Built-in realization steps. |
| `seal_succeeded` | optional boolean | optional boolean | optional boolean | As in the executable form. |

`port` defaults to the manifest name. For a document format, each effective
input and output port must exist in the document and occur only once. Jobflow
ports are open, because Maker `make()` signatures are not inspected. Preparing
a `maker`-form job imports the named module on the submitting machine to
verify the class, so submit where the Maker is installed; describing or
resolving the package never imports it.

### `[workflow.inputs.<NAME>]`

| Key | Meaning |
| --- | --- |
| `destination` | Optional payload-relative destination for executable runners. Omit it when `[workflow.instantiate]` consumes the value. `format` runners forbid it because the realization's hook consumes every input; for httk-v1 an omitted destination is an `ht.instantiate.py` global. |
| `description` | Optional input description. |
| `entry_type` | Optional declaration entry type. |
| `ref` | Optional declaration reference. |
| `role` | Optional declaration role; defaults to the input key. |
| `required` | Optional boolean; defaults to `true` when the input declares `entry_type`, otherwise `false`. |

A required input must be supplied at submission: staging its `destination`
(including a directly staged file) satisfies it, and a hook-consumed input
needs a value. The check runs before any instantiate hook, so a missing input
is refused without running package code, and hooks need not null-check
required inputs. It does not apply to `format` workflows, which satisfy their
own inputs.

A file given for an input with a `destination` is copied there byte for byte,
except for a `structures` input when the registered readers know both its
format and the destination's (a `POSCAR*`, `CONTCAR*`, `*.vasp` or `*.poscar`
name is a POSCAR) and they differ. A different compression only
(`POSCAR.gz` into `POSCAR`) is decompressed and recompressed, keeping the bytes
exactly. A different format is converted: `job new --input structure=Si.cif`
into `destination = "POSCAR"` loads the structure and writes the POSCAR, as
`--input-from` does. A structure the destination format cannot hold (a CIF
holding several structures, charges, partial occupancy, site moments outside
mCIF, a trajectory) is refused rather than copied. `staged_files` records the
written file, not the given one.

The given file itself (with `--input` or `--input-from`), converted or
copied, is recorded in that file's `staged_files` entry as `original`: its
base name, size and SHA-256 as read (the compressed bytes of a compressed
file; for a symbolic link, the file it points to). Its path is recorded only
when the job is created with `job new --source-root DIR` (`source_root=` of
`httk.workflow.new_job`/`new_jobs`), relative to DIR, and every structure
file given must then lie under DIR, or the job is refused; *httk* never
records an absolute path of the machine that creates the job, but a wide
root such as `/` records most of it. A file that changes while it is staged
refuses the job.

`collect --into` stores the original as a `files` entry without a URL (its
bytes are not held) and an import record (`UnitcellStructureImportRecord`,
entry type `imports`) linking it to the main structure entry read from the
input, with `source_uri` the recorded relative path, or the file name
without one, and `importer` `httk-workflow <version>`. Files are identified
by content, so a verbatim copy is the staged file's own entry, and the given
name survives only in `source_uri`. No import is stored for an input that is
recorded as its file only (compressed, larger than 64 MiB, not loadable, or
mutated or deleted during the job), nor under a record selection
(`collect --records`) whose structure record the import cannot embed. The
importer version is part of the import's identity, so collecting a job again
after upgrading *httk-workflow* adds a new import record. A store created
before it held an import needs `--upgrade` once to add the `imports` family
(and the `files` family, when it has none).

```toml
[workflow.inputs.structure]
destination = "POSCAR"
entry_type = "structures"
ref = "https://example.org/types/structure"
description = "The starting structure."
role = "initial_structure"
# required defaults to true here because entry_type is declared.

[workflow.inputs.settings]
description = "Values consumed by instantiate.py."
role = "settings"
```

### `[workflow.parameters.<NAME>]`

Each parameter accepts `type`, `description`, and `default`. `type` is one of
`"string"`, `"number"`, `"integer"`, `"boolean"`, `"array"`, or `"object"`,
and a default must have that JSON/TOML type.

```toml
[workflow.parameters.kpoint_density]
type = "number"
default = 30.0
description = "Sampling density."
```

A workflow that declares no parameters leaves the channel fully open. Once it
declares any, three rules apply at submission:

- **Defaults** fill in each declared name nobody supplied and are recorded
  verbatim in `job.json`. They are applied *after* any instantiate hook. The
  hook's parameters hold only caller-supplied values plus any a format
  realization wires in; it sees the declared defaults separately, as
  `InstantiateContext.defaults` or the executable envelope's `defaults`. The
  hook's final parameters therefore win over defaults, and a caller-supplied
  value stays unless the hook changes it.
- **Types** are enforced: a supplied value, or one the hook sets, that
  mismatches its declared `type` is an error, as in the environment channel.
- **Undeclared names** are kept, because parameters are open, with one stderr
  warning naming it and the declared names.

The declared parameter and input metadata also travel in the optional
`job.json` `declared` member (sections `parameters` and `inputs`), shaped like
the environment member, so a later precheck can read them.

### `[workflow.environment.<NAME>]`

Environment entries are declared, typed settings a runner consumes. Each table
accepts `type`, `description`, `default`, and `setting`. `type` is `string`,
`number`, `integer`, `boolean`, `array`, or `object`; when present, defaults
and job overrides must have that JSON/TOML type. `setting` names the dotted
workspace setting, and so the environment variable used for lookup; it
defaults to the entry name. Format realizations may contribute entries (the
`httk-v1` realization contributes four `httk_v1.*` entries), and a manifest
entry overrides one with the same name.

```toml
[workflow.environment.command]
type = "string"
description = "Executable used by the runner."
setting = "tool.command"
default = "echo"
```

Resolution is most-specific first:

1. the job override;
2. the declared setting's `HTTK_` environment variable, upper-cased with dots
   replaced by underscores;
3. the workspace application setting;
4. the declaration's `default`.

`Attempt.environment(name, default=...)` reads the resolved value of a
declared name and raises `KeyError` for an unresolved one unless the call
supplies a default. `Attempt.setting` is the separate, untyped
application-setting lookup, ordered parameter, `HTTK_*`, workspace, call
default.

The runner resolves every declared entry at attempt start, before any step
code runs. A missing default-less entry or a type error publishes the
non-retryable `environment_unresolved` failure, naming the layers consulted
and the remedies. On success, the values and their source layers are recorded
as the observed `environment` declaration
(`httk-workflow-environment-resolution` version 2). A one-line run-log note
records the same resolution after the handler completes, so the gate never
creates or touches a workdir before the handler; if the handler aborts before
a workdir exists, the declaration is kept and the note omitted. The snapshot
holds for the whole attempt, and unchanged resolutions on later activations
add no observed data or log lines.

The CLI supplies per-job overrides with repeatable `--environment NAME=VALUE`,
decoding JSON values when possible. In Python, `new_job(environment={...})`
supplies shared overrides, and each `JobItem` in `new_jobs` may carry its own
`environment` mapping. `workflow show` shows each entry's type, setting,
default, and description.

### `settings`

The optional `[workflow]` member `settings` lists the workspace settings the
workflow reads beyond its environment entries, such as keys it reads with
`Attempt.setting`. It only informs: `httk workspace show` marks a key
an installed workflow declares as *recognized by workflow NAME*, and writing it
prints no notice. Each item is a dotted setting name, listed once. A name in a
namespace *httk-workflow* owns (`manager`, `slurm`, `confine`, `environment`,
`seal`, `postprocess`, `children`, `httk_v1`) is refused: the workflow's own
keys belong outside them. The setting each environment entry resolves counts
as declared without being listed, and `workflow show` shows the combined
list. An environment entry whose setting lies in one of those namespaces keeps
working as before, but never changes how the key is classified.

A manifest rejects unknown keys before its `requires` is checked, so an
*httk-workflow* older than the release that introduced `settings` refuses a
package that uses it.

```toml
[workflow]
name = "mywf"
settings = ["mywf.threshold", "mywf.mode"]
```

### `[workflow.outputs.<NAME>]`

`entry_type` is required; `ref`, `description`, `product_of`, and `role` are
optional, and `role` defaults to the output key. `product_of` is a scalar
reference to an input or output role naming "the single entity this output is
an attribute-like property of". Joint derivations stay unmarked; the `Run`
carries them. Self-references, output cycles, ambiguous parameter/output
names, and unknown roles are rejected.

```toml
[workflow.outputs.relaxed]
entry_type = "structures"
ref = "https://example.org/types/structure"
description = "The relaxed structure."
product_of = "initial_structure"
role = "relaxed_structure"
```

### `[workflow.references.<LABEL>]`

Each table declares one literature reference the workflow's method relies on,
for runner and `[workflow.recognize]` packages alike. The keys are the OPTIMADE
`references` fields (except `immutable_id` and `last_modified`); every scalar
is a nonempty string, so quote numbers (`year = "1999"`), and `authors` and
`editors` are nonempty lists of `{name, firstname?, lastname?}` tables. At least
one of `doi`, `url` and `title` is required. `LABEL` is a local handle that
`httk workflow show` and the collect report show; it is not stored.

```toml
[workflow.references.paw]
doi = "10.1103/PhysRevB.59.1758"
title = "From ultrasoft pseudopotentials to the projector augmented-wave method"
authors = [{name = "G. Kresse"}, {name = "D. Joubert"}]
journal = "Physical Review B"
volume = "59"
pages = "1758"
year = "1999"
```

`httk collect --into` stores each reference as a `references` entry cited by
the job's stored entries and run; see {doc}`/details/collecting`.

### `[workflow.instantiate]` and `[workflow.collect]`

The presence of either table declares that hook. Each has exactly one key,
`file`, naming a relative regular member: a `.py` file selects the in-process
Python path, and any other must be executable and selects the subprocess
contract. `workflow show` reports `kind=python` or `kind=executable` for
each. The contracts are in [Hooks and trust](#hooks-and-trust).

```toml
[workflow.instantiate]
file = "instantiate.py"

[workflow.collect]
file = "collect.py"
```

### `[workflow.postprocess.<NAME>]`

Curated postprocess scripts are provider-owned executables, explicitly
selected and run after a job is collected. A package can declare several:

```toml
[workflow.postprocess.relaxation-report]
file = "scripts/relaxation_report"
description = "write a text and JSON relaxation summary"

[workflow.postprocess.archive]
file = "scripts/archive_results.sh"
description = "copy selected results to an archive"
```

| Key | Required | Meaning |
| --- | --- | --- |
| `<NAME>` | required | The name selected by `httk postprocess SCRIPT`. |
| `file` | required | A relative executable regular file inside the registered package. |
| `description` | optional | Human-readable text shown by `workflow show`. |
| `outputs` | optional | List of file patterns the script writes, relative to its output directory, making its results collectable ({doc}`collecting`). |

`outputs` entries are unique relative POSIX paths (no `..`, no empty
segments). A literal such as `"report.json"` names a required file; a pattern
with a glob character (`*?[`, or `**`) matches zero or more files, as in
`"figures/*.png"`. Dot-prefixed components, backslashes and control characters
in a declared pattern, and an empty list, are refused at load time. Glob
matches of dot-prefixed files or directories, and anything reached through a
symlink, are never collected. A script without
`outputs` keeps working but cannot be collected.

`describe` lists them under `postprocess scripts:`, separately from the
collect hook, which is the provider's output adapter returning role-keyed data
to `collect`. The old flat `[workflow.postprocess]` table with a `file` key is
rejected with an error pointing the collect hook to `[workflow.collect]`.

Scripts run only from the provider registered on this machine or the package
given with `--workflow-dir`, never from job payloads or the workspace's
installed copies. A script receives `HTTK_WORKFLOW_WORKSPACE_DIR`,
`HTTK_WORKFLOW_JOB_DIR` (the immutable payload, read-only to the script), and
`HTTK_WORKFLOW_POSTPROCESS_DIR` (the output directory), plus
`HTTK_WORKFLOW_WORKDIR` and `HTTK_WORKFLOW_DATA_DIR` when they exist, so
scripts should fall back across them. It runs with the framework's
interpreter directory first on `PATH`, in the output directory
`<root>/<placement>/<job_key>/<NAME>/`, where reports belong. The root is
`<workspace>/postprocess` by default, the `postprocess.directory` workspace
setting when set, or the `postprocess --output-dir` override. Output never lands in the payload,
so a sealed job can still be postprocessed.

### `[workflow.build]`

A compiled package declares its foreground build and disposable outputs:

```toml
[workflow.build]
command = "make"
platform = "uname -sm"       # optional; omit for one `any` registration
artifacts = ["relax", "*.o"]
```

| Key | Required | Meaning |
| --- | --- | --- |
| `command` | yes | Shell-word build command string. |
| `platform` | no | Shell-word platform probe command; omit it for one `any` registration. |
| `artifacts` | yes | Nonempty list of relative POSIX `fnmatch` patterns for build outputs. |

Patterns match relative paths, and a directory match covers its subtree. They
may not strip `run` or `httk_workflow.toml`, so a committed `run` entry and
the manifest stay in the source package. See
[Building and registering binaries](#building-and-registering-binaries).

## Inputs, parameters, and files

A job is created from three kinds of things, and the distinction carries
meaning.

**Inputs** are what the workflow operates on, named in its declaration and
described by OPTIMADE property and entry-type definitions. They define what
the workflow is: two runs of `vasp.relax` on different structures are one
workflow applied to different inputs, and the inputs and declared outputs give
its `$id` meaning across databases. Inputs are staged into the payload at
creation (`new_job(..., inputs={"structure": ...})`), become the input roles
of the recorded provenance, and are what a served entry's `has_input` edges
point to.

**Parameters** are the knobs one implementation exposes: cutoffs, densities,
tolerances, switches. They are left out of the declaration by design. Almost
any of the hundreds of settings in a VASP calculation could be hard-coded in
an INCAR template or lifted out for the caller. If each changed which
workflow ran, nearly every calculation would be a distinct workflow, the
declaration registry would fragment, and every knob would need a curated
property definition. Instead, an implementation may expose any number of
parameters without changing its declared identity. They need no property
definitions and travel in `job.json` as opaque JSON, digest-pinned and
reproducible, but never appear among the declared inputs and outputs.

**Files** stage additional payload content by name, without either role.

The implementer draws the boundary. A knob that changes what is computed, not
just how carefully or by what route, is not a parameter: make it a declared
input, or declare a different workflow.

## Generated and external declarations

Without `declaration_file`, `workflow_declaration_from_manifest(provider)`
generates an OPTIMADE-format document with optional `$id` and `description`,
entry-typed input entries, and output entries. `product_of` is curation
metadata and is never emitted. The document becomes
`provider.declarations["workflow"]` and is embedded in `job.json`.

With `declaration_file`, the document is validated and embedded verbatim. Its
`$id` must equal `declaration_uri` when both are given, its input and output
role maps must exactly cover the manifest's entry-typed inputs and outputs,
an entry's `ref` must equal the manifest's where both give one, and it must not
contain `product_of`. The declaration is the authoritative
OPTIMADE document; the manifest is the authoritative *httk*-owned glue.

## Building and registering binaries

The `[workflow.build]` vocabulary, the build engine, `BuildSpec`, and its
execution helpers are shared `httk.core.building` machinery. *httk-workflow*
owns where builds of installed workflows are registered.

### Build environment

The build command runs in a scratch copy of the installed source tree and can
use only files in that package and the installed language SDKs. Its
environment keeps no `HTTK_WORKFLOW_*` variable except
`HTTK_WORKFLOW_LANGUAGES_DIR`, the absolute path of the installed
`httk/workflow/languages` directory, with one subdirectory per SDK (`c`,
`cpp`, `fortran`, `rust`, `ada`, `java`, `perl`). The manager exports the same
variable to every attempt. A C package, for example, builds with
`cc -I"$HTTK_WORKFLOW_LANGUAGES_DIR/c" relax.c
"$HTTK_WORKFLOW_LANGUAGES_DIR/c/httk_workflow.c" -o relax`.

The source digest does not cover the SDK, so rebuild after upgrading
*httk-workflow*, or vendor the SDK into the package. The per-language relax
packages of
[workflows-vasp-other-languages](https://github.com/httk/workflows-vasp-other-languages)
are complete examples.

### Sources-only installation

A build-declaring package is installed as sources only: declared artifacts are
stripped, and the installed tree digest pins the remaining sources, not a
machine's compiler output. Each platform builds its own native runner. The
manager passes the registered artifact directory to the runner as
`HTTK_WORKFLOW_RUNNER_ARTIFACTS` and never modifies the installed tree.

The build command is never inferred from the runner entry. A compiled package
declares `command = ["{artifacts}/relax"]`, or locates its binaries under
`$HTTK_WORKFLOW_RUNNER_ARTIFACTS` from a committed `run` entry. The runner
runs with the job workdir as its cwd.

### Registering a build

Installing a package builds it for the installing machine's platform (unless
`--no-build` is given), and so do the installs of its calls.
`httk workflow build` rebuilds installed workflows, by id or short name, in
the foreground:

```console
httk workflow install --workspace WORKSPACE ./my-workflow
httk workflow build --workspace WORKSPACE examples.chain-rust
httk job new --workspace WORKSPACE examples.chain-rust --start-step prepare
httk run --workspace WORKSPACE
```

A workflow without `[workflow.build]` is refused by `workflow build`.
Managers never build, which avoids a thundering herd compiling the same
package. On a shared filesystem, one registration per platform tag serves all
matching nodes. A heterogeneous cluster should declare `platform` and run
`httk workflow build` once on a node of each resulting tag; without it, one
`any` registration gives every node the same binary regardless of
architecture.

### Registrations and failures

A build is registered at
`WORKSPACE/workflows/<slug>--<h16>/builds/<tag>/`, holding `build.json`
(the id, source digest, command, platform probe and its output, tag, and
time) and `artifacts/`. A rebuild replaces it.
`httk workflow build --workspace WORKSPACE --list` lists registrations.

A manager runs the installed package's platform probe to find its tag. A job
whose workflow, or any workflow it calls, has no build for that tag, or whose
probe fails, is not claimed; `httk job why` and `httk job precheck` name
the `httk workflow build` to run. A build that disappears between that check
and the launch fails the attempt with `runner_unavailable`, and a probe that
fails then with `runner_build_failed`.

## Installed plugin workflows

Installed *httk₂* plugins bundle workflow package directories by listing them
in `httk_plugin.toml`; the full plugin manifest and installation rules are
documented in *httk-core*:

```toml
[plugin]
workflows = ["workflows/relax"]
```

Each directory loads as a normal workflow package, with its canonical id and
optional alias. Resolution checks in-process registrations first and plugins
only on a miss, so an in-process registration wins. A name provided by two
plugins is poisoned: looking it up raises an error naming both. Other plugin
workflows stay resolvable.

Plugin discovery is lazy and cached per process, so start a new process after
installing a plugin. Installation is explicit consent, so plugin workflows
share the installed/registered trust tier. `httk workflow install --workspace
WS NAME` installs one into a workspace like any package directory; resolving
a name never executes a hook or build command. Listings and unknown-workflow hints
label plugin entries `[plugin PLUGIN_NAME]`, with any alias, and
`workflow show` reports `source: installed-package`.

## Hooks and trust

### Python hooks

Python hooks keep their in-process signatures:

```python
def instantiate(context):
    # context.payload, context.inputs, context.parameters (caller-supplied only),
    # context.defaults (declared defaults, read-only), context.tag
    ...


def collect(record):
    # return {"output_role": entry_object, ...}
    ...
```

An instantiate hook runs during scaffolding and may write the payload or
update parameters. A collect hook runs during `collect` and returns role-keyed
outputs. The framework validates the roles, derives unfulfilled ones, writes
each manifest/provider `product_of` curation into its data-record output as a
`product_of` edge (record content; `--into` rewrites it to the store-minted
id), overlays output edges onto the `Run`, and emits `ProductLink` values.

Instantiate hooks run from the installed package, verified against its tree
digest. The job collector fallback runs from the installed package, verified
against the digest the job ran with. Registered-directory collectors run
current source bytes, by explicit registration consent.

### Executable instantiate hook

The hook is launched from the installed package tree, verified against its
tree digest, with the staging payload as working directory. Inherited `HTTK_WORKFLOW_*` variables
are removed; only `HTTK_WORKFLOW_WORKSPACE_DIR` (the workspace path) is
supplied, and the framework's interpreter directory is first on `PATH`. One
JSON request arrives on stdin:

```json
{
  "format": "httk-workflow-instantiate",
  "format_version": 3,
  "workflow": "example.relax",
  "tag": "silicon",
  "parameters": {"cutoff": 520},
  "defaults": {"cutoff": 450, "kpoint_density": 30.0},
  "inputs": {
    "structure": {"kind": "file", "path": "files/inputs/structure/POSCAR"},
    "settings": {"kind": "value", "value": {"kpoints": [4, 4, 4]}}
  }
}
```

`tag` is a string or `null`. `parameters`, `defaults`, and `inputs` are
objects: `parameters` holds only caller-supplied values (plus any a format
realization wires in), and `defaults` the declared parameter defaults, applied
after the hook to every parameter still absent. Version 3 added `defaults` and
stopped merging them into `parameters`; `httk.workflow.hookapi` accepts only
version 3. An input descriptor is `{"kind": "file", "path": "<payload-relative
POSIX path>"}` or `{"kind": "value", "value": <JSON value>}`. The hook may
read file inputs relative to its working directory and write files into the
payload. It returns one JSON object on stdout:

```json
{"parameters": {"cutoff": 520, "derived": "ready"}, "tag": "silicon-4x4x4"}
```

`parameters` is a required object and is merged into the job parameters. An
optional string `tag` is used only when the caller supplied none. A nonzero
exit, malformed stdout, or an invalid response aborts submission.

Before launch, the framework serializes the inputs the hook consumes (those
without a manifest `destination`):

| Supplied input | Descriptor and staged member |
| --- | --- |
| Existing regular file path or path-like value | `{"kind": "file", "path": "files/inputs/<name>/<basename>"}`; the file is copied there. |
| JSON-native value | `{"kind": "value", "value": <value>}` with the value unchanged. Accepted shapes are strings, booleans, `null`, finite numbers, lists, and string-keyed mappings, recursively. |
| Live object or other non-JSON-native value | Everything else goes through registered-writer serialization. `httk.core.save` probes registered dispatch keys in deterministic sorted order: extension keys stage `files/inputs/<name>/<name><extension>`, while exact-basename keys stage `files/inputs/<name>/<basename>`; the first successful writer wins. |

An object with no registered writer is a submission error naming its type and
the remedies: use a `.py` hook, or register a `httk.core` writer. The Python
path receives the original `InstantiateContext` and inputs; serialization is a
property of the executable boundary, not a semantic difference.

### Executable collect hook

The hook runs with its package tree as working directory. For the opt-in job
collector, that is the workspace's installed tree, whose digest is checked
against the one the job ran with (`state.json` `workflow_pin`); a
registered-directory provider is the explicit-consent exception and runs its
current source tree.

One process handles all of a collector's records in a sweep. It receives a
handshake line, then one record line per job in collection order:

```json
{"format": "httk-workflow-collect-stream", "format_version": 2}
{"record": {"workspace_id": "workspace", "job_id": "job-1", "state": "succeeded", "job": {}}}
```

`record` is the complete `JobRecord.as_mapping()` mapping, shortened above.
The hook writes one response line per record, in the same order:

```json
{"job_id": "job-1", "outputs": {"energy": {"value": 3.14}}}
```

or:

```json
{"job_id": "job-1", "error": "could not read the result"}
```

The response `job_id` must match the record. A malformed response, wrong job
id, explicit error, missing response, or unresolvable output degrades that job
only; the sweep continues with the other responses.

Each output value is exactly one of these wrappers:

| Wrapper | Result |
| --- | --- |
| `{"entry": { ... }}` | A registered entry type is reconstructed as its real entry. The mapping must contain a registered string `type`, which must equal the declared output's `entry_type` when one is declared; a declared `ref` naming a registered definition IRI narrows the choice, and an unrelated `ref` is ignored with a warning. A registered record that constructs itself from the mapping (`from_obj`, as `files`, `records`, and `runs` do) owns it; otherwise the mapping is the family's served OPTIMADE form (for `structures`: `lattice_vectors`, `species`, `species_at_sites`, `cartesian_site_positions`, and so on, plus `_httk_*` extensions) and is read through the family's OPTIMADE entry binding, the one a remote entry is read with, via `httk.core.optimade.served_entry`. An optional `id` must match the constructed record (for a served form, its content id). |
| `{"value": <JSON value>}` | A `DataRecord`. If the declared output has `ref`, the referenced property definition is loaded and the value is hard-validated with `httk-store` (which is required at collect time); without `ref`, a generated `_httk_custom_*` property definition is used. |
| `{"file": "<path>"}` | A workspace-confined `FileRecord`. The wrapper must contain exactly the `file` key, and the path must resolve to a regular file below the workspace or workdir. |

The discriminator is reserved, and extra keys are rejected. The `url` of a
workflow-produced `files` entry is a workspace-relative POSIX locator,
resolved against a root at read time and containment-checked, not a
dereferenceable URL; this keeps it relocation-stable and follows the
local-file locator convention.

The Python path hands ordinary objects to the same assembler, with the same
role validation and record assembly. Only failures differ: an exception from a
registered Python collector aborts collection iteration, while a bad
executable response degrades only its job.

### Run and product curation

The job-embedded declaration governs the `Run`, the immutable facts per job.
Product curation (`product_of` edges on data records and `ProductLink`s)
comes from the live registered provider's manifest, so it reflects today's
curation. Under the job collector fallback it comes from the verified
installed manifest the job ran with. With neither reachable, no
products are emitted.

### Trust tiers

1. **Registered.** A provider registered by a package, domain or plugin on
   this machine carries its collect adapter and postprocess scripts, trusted
   by the registration and distribution boundary.
2. **Explicit installation.** A package, runner file or URI is installed into
   a workspace because an operator selected it, and jobs run it from that
   installed copy. Registered directory providers run the current
   source-directory hook bytes at collection time, without a digest gate.
3. **Job collector, off by default and digest-verified.** `collect` loads a
   collect hook from the job's installed workflow package only with
   `allow_job_collector=True` (CLI `--allow-job-collector`). The installation
   must carry the job's workflow id, and its tree digest must match the one
   the job ran with (`state.json` `workflow_pin`). Refusal or tampering
   degrades that job instead of stopping the sweep.
4. **Embedded workflow.** A job created with `job new --embed-workflow` embeds its tree in
   `workflow/`; with `--allow-job-collector` its hooks are loaded from a
   verified snapshot of that tree (see *Embedded workflows* below).

## Git URI references

A workflow reference starting with `git+` is a git URI
({py:mod}`httk.workflow.git_workflows`, built on the shared
`httk.core.git_sources`). One that fails to parse is an error and never falls
through to path or id resolution.

### Grammar

```text
git+SCHEME://AUTHORITY/PATH[@REF][#SUBDIR]      SCHEME = https | http | file
```

`#` is split first (the fragment is the package subdirectory), then `@REF` at
the last `@` after the authority, so refs may contain `/`. The authority may
be empty only for `file`. Refused: ssh and `git@host:path` forms, userinfo in
the authority (it would be copied into `job.json`), a query, an empty ref or
one starting with `-`, an empty fragment, and a subdirectory that is
absolute, has backslashes, or has empty, `.`, or `..` components.

### Canonical form

The canonical form is
`git+SCHEME://AUTHORITY(scheme and host lowercased)PATH(trailing / stripped)@COMMIT[#SUBDIR]`,
where `COMMIT` is the full lowercase commit hash (40 or 64 hex digits). The
path is otherwise verbatim, so `…/repo` and `…/repo.git` differ.

The canonical URI is the provider's `workflow_id` and `definition_uri`, the
installation's id and so the job's `workflow` id, and the collected `Run`'s `workflow_definition_uri`. It
identifies the workflow *definition* (its code); the declaration `$id` stays
the manifest's `declaration_uri`, if any. The manifest `[workflow] name`, which
may not start with `git+`, becomes the provider's short `name`.

### Cache layout

Under `httk.core.userdirs.data_home()`:

```text
git/<sha256(repository)[:16]>/<commit>/                 checkout tree, .git removed
git/<sha256(repository)[:16]>/<commit>.json             checkout record
workflows/installed/<sha256(canonical URI)[:32]>.json   fetched workflow entry
```

A pinned URI whose `<commit>/` tree exists is a cache hit and runs no git.
Clones land in a temporary directory beside the final name and are renamed
into place; JSON files are replaced atomically. Every fetch rewrites the
fetched entry, refreshing `referenced_at`. Git runs without
hooks, global or system configuration, credential helpers, `GIT_*`
environment, or terminal prompts, so private repositories are not supported.

A package whose tree cannot be installed (for example one containing a
symlink) is refused at fetch time. Its runner and instantiate hook run from
the workspace's installed copy; its collect hook and postprocess scripts run
from the cache tree, like a plugin package. `httk workflow fetch URI...` only
fetches, and `httk workflow forget SELECTOR...` removes fetched entries, never
the cached checkouts.

### Resolution precedence

`httk workflow install` (and `--install` on `job new`, with or without `--campaign`)
resolves its source as a package directory (id `local:<name>`), a git URI
(fetched with {py:func}`~httk.workflow.git_workflows.fetch_workflow`; id the
canonical URI), a runner file or bare workflow document (an ad hoc package,
id `adhoc:<name>@<sha12>`), or a workflow name known on this machine. A
short name resolves to in-process registrations, then installed plugins,
then fetched git workflows by `name` or `alias`; a name with no package
directory (registered in-process only) cannot be installed. Among fetched
entries claiming the name, one lineage (`repository`, `subdir`) selects its
most recently referenced commit, and several lineages are an error naming
the competing URIs. `workflow list --available` and the unknown-workflow hint include
fetched short names that are neither shadowed nor conflicted.

`job new SOURCE` tells the same kinds apart in the same order: an existing
runner file, document or package directory before a git URI before a name.
A directory without `httk_workflow.toml` is read as a name unless
`--language` names a directory format, so a directory of a workflow's name
where the job is created does not hide that workflow. Without installing,
`new_job` and `job new` look the workflow up in the workspace store by id or
short name, and map a package directory, alias or fetched git URI to the id
it would be installed under; a runner file, `--command` or bare document is
always installed ad hoc.
`workflow show` resolves through
{py:func}`~httk.workflow.scaffold.resolve_workflow`, fetching a git URI but
installing nothing.

### Cache-only lookup

`workflow_provider(URI)`, like
{py:func}`~httk.workflow.git_workflows.fetched_workflows`, returns a fetched
provider only for a pinned URI with a fetched entry and otherwise `None`,
also for malformed URI text. It never runs git or writes files. Collection
dispatches through it, so a job payload can never cause code acquisition.
With `--allow-job-collector`, a job whose URI is not fetched here uses the
workspace's installed copy, verified against the digest the job ran with.

## Installation and lifecycle

### Installation

Installing copies the package's sources into the workspace store,
`workflows/<slug>--<h16>/` (`slug` the sanitized short name, `h16` the first
16 hex digits of the SHA-256 of the id), as `package/` with an
`install.json` that records the id, short name, source, tree digest, resolved
calls, `requires`, runner, steps and initial step, and with `builds/` for
registered builds. Reinstalling an id replaces its installation; jobs keep
their workflow id, so users do not reinstall a workflow that queued jobs are
using. A reinstall is never refused, but `workflow install` warns and names
the unfinished jobs that use the id, the manager logs a warning when a job's
next launch runs a different tree than its last, `job why` reports the
mismatch between the installed tree and the job's `workflow_pin` as a
`workflow pin` check, and `httk collect` refuses the job with both digests and
the remedies: reinstall the tree it ran with, or rerun it on the installed
tree (`httk job restart --reason TEXT JOB` for a failed or paused job,
or `job resume --tree` when it failed waiting on failed children; a succeeded job
is deleted with `httk job delete` and created again).
`job new DIR --install` reinstalls when the sources
of `DIR` have changed since the installation (compared by the installed
digest's rules, ignoring `.git` and declared build artifacts), so an
edited package directory is picked up by the next job.

An installation made by an older httk, whose tree digest framed files
differently, no longer matches its recorded digest: running its hooks or
collecting its jobs is refused with that reason, and `httk workflow install
SOURCE` reinstalls it. Jobs launched before the upgrade pinned the old digest,
so after the reinstall they cannot be collected: restart them (`httk job
restart JOB`) or delete them and create them again; the same holds for the
runner copy of an unlocked job. An installation copied from another workspace
whose record an older httk wrote is refused until that workspace reinstalls it
and sends it again. The ad hoc id of a document directory embeds its tree
digest (without `.git`), so reinstalling one creates a second installation
beside the old id; remove the old one with `httk workflow uninstall ID`.

To iterate on a runner
for one job only, without reinstalling, unlock the job: it gets its own copy of
the installed `package/` at `workflow/` in the job directory to edit and rerun (see
{doc}`/restarting_jobs`). `httk workflow list --workspace WS` and
`httk workflow show --workspace WS ID` show installations; the manager
records the id and tree digest it launched in `state.json` `workflow_pin`.
The store layout is specified in
{doc}`/details/workflow_filesystem_api`.

`new_jobs` and CLI `--input-from` campaigns prepare a format package once and
instantiate it per job. Realization-produced parameter names are reserved,
and collisions fail loudly. httk-v1 snapshots the complete package into each
payload at preparation, so later edits do not affect later jobs, and rejects
symlinks.

### Lifecycle commands

The usual lifecycle is install, instantiate, run, then collect:

```console
httk workflow install --workspace WS ./my-workflow
httk job new --workspace WS example.relax \
    --input-from structure structures/ \
    --parameter kpoint_density=30.0 \
    --placement project/screening
httk run --workspace WS
httk collect --workspace WS
httk collect --workspace WS --into results.sqlite --id-base httk.workflow
```

`httk workflow show TARGET [--json]` reports a registered id or alias,
git URI, runner file, or package directory without installing it. `collect`
emits one `CollectedJob` summary per line by default, `--raw` emits
`JobRecord` records, and `--allow-job-collector` enables the third trust
tier.

### Storing results

In Python, call `store.save(...)` yourself. `--into` is the CLI shortcut: it
opens a file-backed SQLite `SqlStore`, saves output entries, runs, and
products, and reports stored ids. Entry families and record classes resolve
lazily from the core registry, so output types may require *httk-store* and
*httk-atomistic*. `--id-base BASE` is required with `--into`, and
`--id-series SERIES` defaults to `1`. Edges to outputs without store ids use
content ids until the outputs are saved; `--into` then rewrites them to the
minted ids.

Each job's entries, run, and products are stored as one job-level operation.
A storage failure appears on that job's summary as `storage_error` while other
jobs may still be stored, so a sweep can partially succeed. Check each JSONL
line's `storage_error` before retrying or reconciling the destination store.

See {doc}`/details/declarations` for declaration carriage,
{doc}`/details/provenance` for the tree-pinned provenance handoff,
{doc}`/details/collecting` for collect-hook and fallback behavior, and
{doc}`/details/workflow_cli` for the complete command reference.

## Embedded workflows

`httk job new --embed-workflow` makes a job that embeds its workflow in
`<job>/workflow/` and names no installation. This section is the reference;
the short version is in {doc}`/workflow_packages`.

### Creating a job with an embedded workflow

`--embed-workflow` combines with every SOURCE (an installed id or alias, a git URI, a package
directory, a runner file) and with `--command CMD` (and the API's
`new_job(..., embed_workflow=True)` / `new_jobs(..., embed_workflow=True)`), and is refused with
`--install`. Nothing is installed; fetching a git URI into the fetch cache is
allowed, as for `workflow show`. The creator resolves the package, builds one
scratch snapshot of it (no symlinks, special files, hard-linked files, `.git` or
`__pycache__`), computes the embedded digest, runs the instantiate hooks from that
snapshot pinned to the digest, and copies the snapshot into each job's
`workflow/`, re-verifying the digest. A hook that writes `workflow/` in the
payload is refused. A package with `[workflow.build]`, a language realization
(CWL, PWD, jobflow, httk v1) and a fixed callee that is not installed are refused
for embedding. Campaigns copy the tree per job.

The job records:

- `workflow = {id, name}` with the id `embedded:<name>@<sha12>` (`sha12` the first
  12 hex digits of the tree digest);
- an `embedded` member in `job.json`, frozen at creation:
  `{tree_sha256, runner: {entry} | {command}, steps, initial_step, calls, slots, requires, source}`.
  `runner` is exactly one of a single entry name or a command list without
  `{artifacts}`, `calls` values are installed workflow ids (never `embedded:`),
  `slots` and `requires` have the shape of `install.json`, and `source` is a
  commit-pinned git URI or `null`.

Everything else `job.json` freezes for an installed workflow (declarations,
parameters, inputs, resources, environment, call-slot bindings, seal policy) is
frozen the same way.

### The embedded digest

The tree digest is not the store's `tree_digest`. It is the SHA-256 over the
sorted entries, each framed as `D\0<path>\n` for a directory or
`F\0<path>\0<exec 0|1>\0<size>\0<sha256 of content>\n` for a file, walked
through descriptors without following symlinks; it refuses symlinks, special
files, files with more than one hard link and a `__pycache__` directory
anywhere. `PYTHONDONTWRITEBYTECODE=1` is set for runners and for instantiate and
collect executables, so running an embedded-workflow job does not add bytecode to the tree.

### Security model and what is guaranteed

- **Job-local code runs only inside the job's sandbox.** The manager, the
  workspace daemon, launch templates, build steps and platform probes never
  execute or parse anything from `workflow/`.
- **Privileged settings never come from `workflow/`.** The runner entry or
  command, steps, calls, slot interfaces, `requires`, resources, environment
  declarations, parameters and seal policy are in `job.json`, written by the job's
  creator from the manifest read at creation. `job.json` is immutable,
  digest-pinned and a read-only overlay in confined attempts.
- **Read-only while running.** In a confined attempt and its ranks, `workflow/`
  is a read-only overlay; an attempt that creates it fails.
- **Pinned at a trusted moment, verified before trusted use.** The manager
  compares the embedded digest of `workflow/` with `embedded.tree_sha256` after
  the claim and before every launch (a mismatch fails the job with
  `protocol_error`, "workflow/ changed since the job was created" or "the job's
  workflow/ is missing") and records `workflow_pin` with `source: "embedded"`.
  Collection verifies it again from a snapshot.
- **Trust follows the author of `job.json`.** An operator-created job embeds
  operator-trusted code. Children of an embedded-workflow job get the parent's verified
  tree from the manager, never from the runner. Untrusted exchange bundles never
  hold an embedded workflow.

These guarantees hold for confined attempts and their ranks. An unconfined
attempt already runs with the manager's uid and authority, so there is nothing
for it to escape and the digest checks are integrity checks only. Anyone with
filesystem access to the workspace, or with remote install rights, can already do
anything; the model defends against the running job.

### Children, collection, transfer

- **Children.** A child of an embedded-workflow job must name the parent's embedded id and
  have the same `embedded` member; the manager copies the parent's verified
  `workflow/` into each child at publication (replay-safe: a complete copy
  with the right digest is kept, a temporary or mismatching one is recopied). A
  child payload that brings its own `workflow/` is refused. Children of an embedded-workflow
  job that name a store workflow are unaffected.
- **Collection.** `collect` never runs an embedded collector from the payload. With
  `--allow-job-collector` (the same opt-in as for an installed tree, and only when
  no registered provider supplies a collector) it copies `workflow/` into a private
  snapshot in the system temporary directory, requires the snapshot's embedded
  digest to equal both `embedded.tree_sha256` and the pin (`source == "embedded"`),
  runs the hooks and executable collectors from the snapshot (never from the
  payload; Python hook modules are per snapshot) and removes it when the collect
  window ends. A registered provider of the same short name is never used for an
  embedded-workflow job. A mismatch degrades that job (see {doc}`collecting`). The run's
  definition URI is `embedded.source` when set, else none, and `JobRecord.job`
  holds `embedded`. Postprocess scripts
  never run from a payload.
- **Damaged state.** Rebuilding a damaged `state.json` never deletes the `workflow/`
  of a job with an embedded workflow, and keeps `workflow/` whenever `job.json` cannot be read.
- **Seals.** `workflow/` is a payload member, so the job seal covers it.
- **Transfer.** `job move`, `job adopt` and `job eject` bundles carry
  `workflow/` (trusted bundles); an embedded id is never reported as a missing
  workflow, while its fixed callees and slot-bound workflows are shipped or
  required as for any job. Trusted bundles run the embedded-workflow job at the destination with nothing installed.
  An untrusted exchange bundle with an `embedded` member is refused for every member,
  root included ("member <id>: an untrusted bundle may not hold an embedded workflow
  (job.json's embedded)").
- **Switching and unlocking.** `set_workflow` is refused for an embedded-workflow job and to
  an `embedded:` target ("an embedded workflow cannot be switched; unlock the job and
  edit workflow/ instead"), by the CLI and the owner. `unlock` never uses the store and keeps the tree ("job unlocked; existing runner
  copy kept"; a request to copy when the tree is missing is dropped: "the embedded
  workflow/ is missing; nothing to copy"); an unlocked embedded-workflow job launches unverified with `source: "copy"` and re-pins the
  digest (see {doc}`/restarting_jobs`).
- **Inspection.** `job show` appends "; embedded, digest <sha12>" to the workflow
  line (JSON member `embedded`). `job why` has an "embedded workflow" check
  (`workflow/ has the digest <sha12> job.json froze`, or the launch texts; for an
  unlocked job `the job is unlocked: its workflow/ launches unverified`), and its
  installed-workflow check reads "its calls are installed and built here".
  Precheck reports the launch texts as a runner problem. None of them reports an
  embedded-workflow job as not installed. `workflow uninstall --check` counts jobs whose
  dependencies (embedded fixed calls and slot bindings) include the workflow.

### Limits

An embedded workflow has no store build and cannot embed its callees; two jobs with the same
tree are not deduplicated; an older httk-workflow rejects a `job.json` with
`embedded`; and an embedded workflow shares the prelude of an installed workflow of
the same name.
