# Bash runner API

*For authors writing a workflow runner in Bash.* The complete authoring surface,
each function beside its Python equivalent, is the table in {doc}`sdk_parity`,
which is normative and enforced by the test suite; this page teaches it.

A native Bash runner is one script that implements the steps of one workflow, the
same shape as a Python runner: `httk_workflow_runner` declares the workflow and
its steps, one `step_<name>` function implements each of them, and
`httk_workflow_main` dispatches the step the manager asked for.

Directory-package hooks are language-independent too. A Bash executable can be
the manifest's instantiate or collect hook; it consumes the JSON contract in
{doc}`../workflow_packages` rather than the runner SDK. For example, an
instantiate hook can use `jq` to read the envelope, stage a file from the
payload-relative descriptor, and return the required response:

```bash
#!/usr/bin/env bash
set -euo pipefail

request=$(cat)
input_path=$(jq -r '.inputs.structure.path' <<<"$request")
cp -- "$input_path" files/structure-from-hook
parameters=$(jq '.parameters + {"prepared_by": "bash"}' <<<"$request")
jq -n --argjson parameters "$parameters" '{parameters: $parameters}'
```

This example is deliberately honest about JSON-in-Bash: general JSON needs a
parser such as `jq`; any language with JSON support can implement the same
contract. Python authors can use `httk.workflow.hookapi`'s `instantiate_main()`
and `collect_main()` helpers.

Nothing declares the shape of the workflow up front. A step decides *at run time*
which children to spawn and which step runs next, so the graph of a job is
whatever its steps published. Every Bash function below performs its work through
exactly the same implementation as the Python
{doc}`authoring SDK <../runtime_helpers>`, so a Bash runner and a Python runner
publish the same bytes for the same campaign.

The manager exports the absolute path of the packaged, sourced library as
`$HTTK_WORKFLOW_BASH_API`, so a runner never has to locate Python package data
itself; a code-support distribution exports its own library the same way (see
{doc}`../code_support`). The library sets `HTTK_WORKFLOW_BASH_API_VERSION`
(currently `2`) when sourced. Each function of these libraries is one invocation
of one subcommand of
{py:mod}`httk.workflow.shell_bridge`, the public name of the command bridge that
publishes through the same implementation the Python SDK does; read that module
when writing a runner in a third language.

## A complete runner

This is a full defect campaign: it characterizes a structure, spawns one child
job per candidate site, gathers them, and either reports or triages.

```bash
#!/usr/bin/env bash
# Defect campaign: characterize, relax every site, aggregate, triage.
set -euo pipefail
source "$HTTK_WORKFLOW_BASH_API"
httk_workflow_runner defects characterize relax aggregate triage

step_characterize() {
    local site
    while read -r site; do
        httk_workflow_spawn "site-$site" \
            --step relax \
            --parameter site="$site" \
            --parameter structure=@"defect-$site.json" >/dev/null
    done <sites.txt
    httk_workflow_gather aggregate --when all_terminal --on-impossible triage
}

step_relax() {
    if ! httk_workflow_run --timeout 3600 -- relax --site "$(httk_workflow_parameter site)"; then
        httk_workflow_retry "the relaxation did not finish"
        return
    fi
    httk_workflow_put energy.json results/energy.json >/dev/null
    httk_workflow_succeed
}

step_aggregate() {
    local label state job_key workdir data failed=
    : >campaign.tsv
    while IFS=$'\t' read -r label state job_key workdir data; do
        printf '%s\t%s\n' "$label" "$(cat "$data/results/energy.json")" >>campaign.tsv
    done < <(httk_workflow_children --succeeded)
    while IFS=$'\t' read -r label state job_key workdir data; do
        failed=${failed:+$failed,}$label
    done < <(httk_workflow_children --failed)
    if [ -n "$failed" ]; then
        httk_workflow_advance triage --state failed="$failed"
    else
        httk_workflow_succeed
    fi
}

step_triage() {
    local failed
    failed=$(httk_workflow_state_get failed || true)
    httk_workflow_runlog_note "sites that did not relax: $failed"
    httk_workflow_fail defects.child_failed "failed: $failed"
}

httk_workflow_main
```

The runner is a single file, and every child job runs the same file at a
different step. Creating a job from the file installs it in the workspace as
an `adhoc:defects@<sha12>` workflow, and every job, parent and child, runs that
installation:

```console
httk job new --workspace workflow-workspace defects.sh --start-step characterize \
    --parameter encut=520 --placement project/si-vacancies
```

A Bash step can also prepare a payload itself, with
`httk_workflow_job_prepare DESTINATION SPEC.json`, where the spec object holds
the members of `JobSpec` — including `name`, `workflow_id`, `workflow_name`,
`initial_step`, and `parameters` — and the created job's identity is printed back as
JSON.

The libraries require Bash 4.2 or newer and work with `set -euo pipefail`. They
call the manager's `HTTK_WORKFLOW_PYTHON` with argv arrays; they never evaluate a
command string, and they need neither `jq` nor `eval`.

## Registration and dispatch

`httk_workflow_runner WORKFLOW STEP...` declares the complete step set before any
work happens. Declaring the same step twice is refused, and so is a step name
that cannot spell a Bash function suffix.

`httk_workflow_main` checks the registration against the functions that exist —
in both directions, because a declared step with no `step_` function would fail
one activation later and a `step_` function nobody declared would never be
dispatched — replays any workdir batch an interrupted attempt sealed but did not
apply, and then dispatches. It turns every ending of a step into an outcome:

| Ending | Published outcome |
| --- | --- |
| the handler publishes one | that outcome |
| the handler returns without publishing | `fail("no_outcome", ...)` |
| the step is not registered | `fail("unknown_step", "... registered steps: ...")` |
| the handler aborts | an `error.json` breadcrumb, then a nonzero exit the manager records as `process_failure` |

`HTTK_WORKFLOW_DESCRIBE=1` makes `httk_workflow_runner` print
`{"format": "httk-workflow-runner-description", "format_version": 2, "workflow":
..., "steps": [...]}` and exit before any step function is even defined, so a
tool can enumerate the steps of a runner it is not running. It is produced by the
shell itself: describing a runner reads no attempt context, needs no interpreter,
and touches nothing on disk. `httk_workflow_main --describe` does the same. The
step set is also recorded in the job's `state.json` as `runner_steps`, from the
first outcome the job publishes.

`job new FILE` executes FILE in this describe mode to infer its
workflow and initial step when it installs FILE as an `adhoc:` workflow. The file must call `httk_workflow_runner WORKFLOW
STEP...` before any work, including before `httk_workflow_main`; a file that
never registers fails deterministically with the file name and that missing-call
message.

### Returning, not exiting

The outcome functions **return**; they do not exit. `httk_workflow_main` owns the
process exit status, because it is the one place that knows whether the step
published anything. A handler that has said how it ended should simply return:

```bash
step_relax() {
    if [ ! -f OUTCAR ]; then
        httk_workflow_fail relax.no_output "the relaxation produced no OUTCAR"
        return
    fi
    httk_workflow_succeed
}
```

The handler runs in a subshell whose exit is where every ending is turned into an
outcome, so a `set -e` abort in the middle of a step is reported as the failure it
is: the unpublished draft is discarded, `<control>/error.json` records the step,
the failing command, and the exit status, and the runner exits nonzero. Nothing a
step composed lives in shell state, so the subshell costs a step nothing.

## What a step reads

| Call | What it returns |
| --- | --- |
| `httk_workflow_parameter NAME [DEFAULT]` | one member of the job's opaque `parameters` object |
| `httk_workflow_parameter_items [-0\|--null] NAME [DEFAULT]` | the elements of one JSON-array parameter, one per line (NUL-terminated with `-0`); strings raw, other elements as compact JSON |
| `httk_workflow_setting NAME [DEFAULT]` | one application setting: job parameter, `HTTK_*`, workspace setting, then the call default |
| `httk_workflow_environment NAME [DEFAULT]` | one declared workflow environment value: job override, declared setting `HTTK_*`, workspace setting, declaration default, then the call default |
| `httk_workflow_stage_input NAME DESTINATION [DEFAULT]` | copies the payload file parameter NAME names (DEFAULT is the payload-relative fallback, e.g. `files/POSCAR`) to DESTINATION in the workdir; 1 when the payload has no such file |
| `httk_workflow_context [FIELD]` | the attempt context, or one field of it |
| `httk_workflow_state_get NAME` | one key of the job's JSON state |
| `httk_workflow_declaration NAME` | one workflow declaration: the observed document, else the declared one; 1 when neither exists |
| `httk_workflow_children [--spawned] [--all\|--succeeded\|--failed]` | one tab-separated row per observed child, or with `--spawned` per published child |
| `httk_workflow_child [--spawned] LABEL FIELD` | one field of one observed (or, with `--spawned`, published) child |
| `httk_workflow_parent [FIELD]` | the job that spawned this one, or one field of it; 1 when there is no reachable parent |
| `$HTTK_WORKFLOW_STEP` | the step this attempt runs |
| `$HTTK_WORKFLOW_WORKDIR`, `$HTTK_WORKFLOW_JOB_DIR`, `$HTTK_WORKFLOW_DATA_DIR` | absolute paths: the persistent `run/` workdir, the job directory, and its `data/`, which exists once a transaction put something there |
| `$HTTK_WORKFLOW_DURABLE` | `1` on a storage-durable workspace, `0` otherwise |
| `$HTTK_WORKFLOW_IS_RESTART`, `$HTTK_WORKFLOW_UNCLEAN_RESTART`, `$HTTK_WORKFLOW_ATTEMPT_REASON` | the context's `is_restart` and `is_unclean_restart` as `1`/`0`, and its `attempt_reason` |
| `httk_workflow_context resources`, `$HTTK_WORKFLOW_RESOURCES`, `$HTTK_WORKFLOW_RESOURCE_ALTERNATIVE` | the concrete resources this attempt runs with: the context object (time labels in seconds), the same as sorted `name=value` pairs joined by `,` (empty without labels), and the index of the [alternative](../details/taskmanager.md#alternatives-and-value-domains) chosen (0 for a single requirement; `httk_workflow_context resource_alternative`); the ranks of confined parallel launches do not get the variables |
| `httk_workflow_context deadline`, `$HTTK_WORKFLOW_DEADLINE` | the epoch second at which the manager stops this attempt: the earlier of its start plus its `maxtime` and the manager's drain start; with neither, the call prints nothing and the variable is unset |
| `httk_workflow_context stop_warning`, `$HTTK_WORKFLOW_STOP_WARNING` | the epoch second from which this attempt should wind down: its deadline minus its `warntime`, at least 0; without a deadline or a `warntime`, the call prints nothing and the variable is unset |
| `httk_workflow_context binding`, `$HTTK_WORKFLOW_NODELIST`, `$HTTK_WORKFLOW_NODEFILE`, `$HTTK_WORKFLOW_LAUNCH` | the nodes, nodefile and launch prefix the attempt was given: the context object (its `file` member names `binding.json`, which adds per-node `gpu_ids` and `cpus`, and `cpu_domains` and `gpu_domains` on a node [placed by locality](../details/taskmanager.md#placing-by-locality-numa)), the comma-separated hosts, the nodefile path (one host line per processor slot), and the shell-quoted launch prefix (such as `srun ...`, or in a confined attempt the launch client that has the manager start the ranks; set only when one applies; run it with `eval` when it may hold quoted words); only when the manager has a node inventory, otherwise the call exits 1 and the variables are unset |

A step starts in its workdir, so ordinary relative paths are workdir paths.

`httk_workflow_parameter` prints a string raw and any other value as compact
JSON, so an array parameter such as `values = [1, 4, 9]` reads back as the one
line `[1,4,9]`, which plain Bash cannot take apart. `httk_workflow_parameter_items`
prints its elements instead, one per line, in the same spelling (a string element
raw, anything else — a number, a nested array or object — as compact JSON), ready
for `mapfile`:

```bash
mapfile -t values < <(httk_workflow_parameter_items values)
wait $!    # a process substitution hides its exit status; wait recovers it for set -e
for value in "${values[@]}"; do
    ...
done
```

A missing parameter without a default exits 1, as `httk_workflow_parameter` does;
DEFAULT is parsed like a `--parameter` value, so `'[1, 4, 9]'` is an array. A
value that is not an array — including an object — is refused with exit 2 rather
than guessed at: an object has no one obvious line spelling (keys only?
`key=value`, when keys may contain `=`?), so read an object parameter's members
through a JSON tool such as `jq` or declare an array parameter instead. An empty
array prints nothing. In line mode an element containing a newline is refused
(exit 2), so the reader never sees one element as two; `-0`/`--null` terminates
each element with a NUL instead and carries newlines intact:

```bash
mapfile -d '' -t labels < <(httk_workflow_parameter_items --null labels)
wait $!
```

An element containing a NUL cannot be carried by either spelling and is refused.

`httk_workflow_environment` only reads names declared by the workflow and
returns exit status 1 for an undeclared or unresolved name without a default.
The declared environment metadata and per-job overrides are described in
{doc}`../workflow_packages`.

`$HTTK_WORKFLOW_DURABLE` is the durability contract for a Bash runner. There is
no new function: every outcome, transaction, spawn, and workdir batch you publish
through `httk_workflow_*` already synchronizes itself before it becomes
authoritative exactly when this is `1`, because the bridge reads the same
workspace mode from the attempt context. A step that writes its own protocol
bytes by hand should honour the same flag; a step that only calls the packaged
functions never has to look at it.

Job state is stored inside the payload, below `.httk-job/`, so it survives
retries and step advances, and it travels with a transferred job. `httk_workflow_state_set NAME VALUE` stores one value,
`httk_workflow_state_merge NAME=VALUE ...` several in one atomic replace, and
`httk_workflow_state_delete NAME` removes one. A value that parses as JSON is
stored as that JSON value, and anything else as the string it is, so
`state_set answer 42` stores a number and `state_set stage relaxing` a string.
`NAME=@file.json` reads the value from a file.

`httk_workflow_declare NAME FILE.json` records what this job *observed* about its
own workflow declaration, and `httk_workflow_declaration NAME` prints one back —
the observed document when the job wrote one, the document `job.json` declared
otherwise, and exit status 1 when there is neither. The document is passed as a
file because a whole JSON object is what a command line cannot quote, and it is
carried verbatim: nothing in *httk-workflow* looks inside it. It is stored at
`.httk-job/declarations/NAME.json`, digest-excluded like the rest of `.httk-job/`,
and the last write of a name wins:

```bash
httk_workflow_declaration workflow >declared.json
jq '.outputs = {"structures": 3}' declared.json >refined.json
httk_workflow_declare workflow refined.json
```

See {doc}`../details/declarations` for the declared/observed contract and what a collect
reports.

`httk_workflow_children` prints `label`, terminal state, job key, workdir, and
data directory, separated by tabs; the workdir and data columns are absolute
paths, located when read, and are empty when the child was not found. Under confinement the children are visible read-only.
That is one row per child, so the whole join reads with `read`:

```bash
while IFS=$'\t' read -r label state job_key workdir data; do
    ...
done < <(httk_workflow_children --succeeded)
```

`httk_workflow_child LABEL FIELD` reads one field of one child, where `FIELD` is
`label`, `state`, `job_id`, `job_key`, `failure_code`, `failure_message`,
`payload`, `workdir`, or `data`. The observation is empty
unless this activation followed a gather, which is why `aggregate` above hands
what it learned to `triage` through job state.

`--spawned` switches both verbs to every child the job has published across
activations (live state, or `missing`; the most recent one under a repeated
label).

`httk_workflow_parent` reads the other direction: the job that spawned this one.
Without a field it prints the parent as one JSON object; `FIELD` is `job_id`,
`job_key`, `placement`, `workspace_id`, `activation_id`, `spawn_id`, `payload`, or
`workdir`, the last two as absolute paths (the workdir is the parent's `run/`,
read-only under confinement). It exits 1 for a root job, for a detached child,
and for a child whose parent is not found at its recorded placement in this
workspace; an unknown field is refused with 2. Assign the
answer before using it, because a command substitution inside another
command's arguments loses its exit status under `set -e`:

```bash
parent_workdir=$(httk_workflow_parent workdir)
# -f: a replayed step finds the link already there. The INCAR sets
# ICHARG = 11 and LCHARG = .FALSE., so VASP only reads through the link.
ln -sfn "$parent_workdir/CHGCAR" CHGCAR
```

See the "Sharing files with children" section of {doc}`../details/composing_workflows`
for when reading in place is the right choice and what keeps it safe.

## What a step publishes

Exactly one outcome per attempt. `httk_workflow_spawn`, `httk_workflow_call`, and
`httk_workflow_put` accumulate in one implicit draft below the attempt control
directory, and the draft has no effect until a terminal call publishes it with a
single atomic rename. A second terminal call is refused, and a draft left by an
aborted handler is discarded, so no half-outcome ever reaches the manager.

The draft lives in the control directory rather than in shell state, which is
what lets a Bash step compose it across as many bridge calls as it likes: the
spawned children and the implicit data transaction are read back from the
draft by whichever process asks next.

| Call | Meaning |
| --- | --- |
| `httk_workflow_advance STEP [--state NAME=VALUE ...] [--priority N] [--resource NAME=VALUE ... [--or --resource NAME=VALUE ...]]` | run `STEP` next; the state is written before publication |
| `httk_workflow_gather STEP [--when C] [--count N] [--on-impossible STEP] [--priority N] [--resource NAME=VALUE ... [--or --resource NAME=VALUE ...]]` | wait for the children spawned on this attempt, then run `STEP` at the optional priority |
| `httk_workflow_succeed` | the job is done |
| `httk_workflow_retry REASON` | repeat this activation within the job's attempt budget |
| `httk_workflow_pause REASON` | stop until an operator resumes the job |
| `httk_workflow_fail CODE MESSAGE [--details @FILE.json] [--retryable] [--priority N]` | the canonical failure record at the optional terminal priority |

`fail` publishes the one canonical failure object,
`{"code", "message", "details", "retryable"}`, which is exactly what a Python
runner and the manager itself publish. `CODE` is the string a job lists in
`retry_on`; `--retryable` declares that repeating the attempt could help, which
the manager honours within the job's budgets; `--priority` changes the
priority the failed job is released with.

Every step name these calls accept is checked against the registered set at the
call that names it, so `httk_workflow_advance colect` is refused immediately,
listing the registered steps, instead of failing the job one activation later.
The same check covers a gather target, its `--on-impossible` step, and the
`--step` of a spawned child that inherits this runner.

### Spawning children

`httk_workflow_spawn LABEL ...` registers one child job, to be created when the
outcome is published, and prints its job key. The label is mandatory and unique
per parent job: it is how `gather` and `httk_workflow_children` name that
child later, and it becomes the child's job tag by default, so its payload
directory is readable at a glance. A spawn or call whose label names an
existing child of this job reuses it: nothing new is created, and the existing
child's key is printed. Registering one label twice in an attempt is refused.
See {doc}`../restarting_jobs`.

A spawned child needs no prepared payload at all. `--step` and `--parameter`
synthesize a complete `job.json`, and everything not given follows the spawning
job: its installed workflow, its claim pool, its priority, its resources, and
its sealing. A child never inherits `mintime`, and its `maxtime` is capped at
this attempt's.

| Option | Meaning |
| --- | --- |
| `--step STEP` | the step the child starts at; required unless `--payload` is given |
| `--parameter NAME=VALUE`, `--parameter NAME=@FILE.json` | one member of the child's `parameters` object |
| `--payload DIRECTORY` | spawn a prepared payload directory (from `httk_workflow_job_prepare`) instead of synthesizing a job |
| `--placement PATH` | where the child is created; `<this job's placement>/<this job's key>.children` by default, or this job's placement with workspace setting `children.placement=flat` |
| `--tag TAG`, `--name NAME` | override what the child is called |
| `--priority N`, `--claim-pool POOL`, `--capability NAME` | override how the child is scheduled |
| `--retry-on CODE`, `--max-attempts-per-activation N`, `--max-total-attempts N`, `--max-activations N` | the child's retry policy; with none of them, the spawning job's |
| `--resources @FILE.json` | the child's requested resources: a JSON object, or an array of up to 16 objects, the alternatives (`maxtime`, `mintime` and `warntime` as Slurm duration strings, other values integers or domain text) |
| `--step-resources @FILE.json` | the child's per-step resource requirements: an object whose values are spelled as `--resources` |

To start a different workflow, use `httk_workflow_call`.

### Calling another workflow

`httk_workflow_call LABEL WORKFLOW ...` spawns a *different* workflow as a
child job and prints its job key. `WORKFLOW` is an alias declared in
`[workflow.calls]` of this job's installed workflow, or the installed id an
alias names, and the called workflow must be installed in the workspace too
(`httk workflow install` installs the declared calls with the caller). `call`
builds a complete child payload from the installed package: its `--file` and
`--input` arguments are staged, its instantiate hook runs, and its `job.json` is
written, so the child runs that workflow's own runner. Wait for it with
`httk_workflow_gather` and read it back with `httk_workflow_children`, exactly as
for a spawned child. The child's job tag defaults to the label, just as with
`spawn`, and its every `maxtime` is capped at this attempt's.

| Option | Meaning |
| --- | --- |
| `--file NAME=PATH` | stage `PATH` into the child payload as `NAME` (a bare name lands under `files/`) |
| `--input NAME=VALUE`, `--input NAME=@FILE.json` | one of the called workflow's declared inputs |
| `--parameter NAME=VALUE`, `--parameter NAME=@FILE.json` | one member of the child's `parameters` object |
| `--environment NAME=VALUE` | override one of the called workflow's declared environment values |
| `--tag TAG`, `--name NAME` | what the child is called; the tag defaults to `LABEL` |
| `--placement PATH` | where the child is created; `<this job's placement>/<this job's key>.children` by default, or this job's placement with workspace setting `children.placement=flat` |
| `--priority N` | the child's scheduling priority |
| `--step STEP` | override the called workflow's initial step |

An undeclared or uninstalled workflow is refused. Calling needs the workspace
root readable from where the step runs, the same
condition `httk_workflow_children` needs. See {doc}`../details/composing_workflows` for
the full model, a worked example, and how results move between calls.

### Gathering them

`httk_workflow_gather STEP` joins exactly the children spawned on this attempt —
the same bundle that creates them, which is what makes the join resolvable — and
runs `STEP` when the condition holds. `--when` is `all_succeeded` (the default),
`all_terminal`, `any_succeeded`, `any_terminal`, or `at_least` with `--count`.
`--priority` changes the priority of the activation that resumes after the join.
When the condition can no longer be met the job advances to `--on-impossible` if
one is named, and fails with `dependency_failure` otherwise. Add
`--resource NAME=VALUE` one or more times to `httk_workflow_advance` or
`httk_workflow_gather` to set the next activation's resource requirement. A
value is an integer or value-domain text such as `--resource procs=16-64`,
except for the reserved time labels `maxtime`, `mintime` and `warntime`, which
take a Slurm duration such as `--resource maxtime=1:30:00` (`M`, `M:S`,
`H:M:S`, `D-H`, `D-H:M`, or `D-H:M:S`). A bare `--or` separates
[alternatives](../details/taskmanager.md#alternatives-and-value-domains), in
preference order:

```bash
httk_workflow_advance relax --resource procs=16-64 --resource maxtime=24:00:00 \
    --or --resource gpus=1 --resource procs=8
```

A leading, trailing or doubled `--or`, and a label given twice in one
alternative, are refused.

### Data and workdir changes

`httk_workflow_put SOURCE DESTINATION` stages a copy of a file or a directory
for `data/DESTINATION` in the attempt's implicit transaction, which commits with
the outcome, and prints the payload-relative destination. The manager applies it
exactly once when it commits the outcome, whatever the action; a file replaces
what is there and a directory is merged into what is there:

```bash
httk_workflow_put energy.json results/energy.json      # prints data/results/energy.json
httk_workflow_put bands results/bands
httk_workflow_succeed
```

`httk_workflow_transaction` is a commit point in the middle of a step. `begin`
prints a handle, `put HANDLE SOURCE DESTINATION` stages into it with
destinations relative to the job directory (`data/...` lands in `data/`), and
`commit HANDLE` commits it. The manager applies every committed transaction at
the next attempt boundary, before any later attempt starts, whatever the
outcome; an uncommitted one is discarded. There is no removal operation:

```bash
txn=$(httk_workflow_transaction begin)
httk_workflow_transaction put "$txn" WAVECAR data/checkpoint/WAVECAR
httk_workflow_transaction commit "$txn"
```

`httk_workflow_workdir_apply SPEC.json` applies a replayable batch of changes to
the *workdir*, which `httk_workflow_main` completes on the next attempt if this
one is interrupted after sealing it. A spec uses the protocol operation names
`make-dir`, `put-file`, `put-tree`, `replace-tree`, and `remove`. Sources are
copied into a sealed bundle before publication, and symlinks and special files
are rejected.

## Many calls, one interpreter

Each Bash function above is one short-lived Python process. A step that composes
many operations can send them as one group instead, one command per line, sharing
that process's attempt and its draft:

```bash
httk_workflow_batch <<'EOF'
# lines are the bridge commands behind the functions, with shell quoting
state-set converged true
state-set energy -12.5
put energy.json results/energy.json
put bands results/bands
EOF
```

A batch stops at its first failing line, names that line on stderr, and reports
its exit status. An absent `stage-input` (`httk_workflow_stage_input`) is a failing
line too, so stage optional inputs outside a batch. Blank lines and `#` comments
are ignored, and a batch cannot contain another batch. There is no long-lived
coprocess: a batch removes the interpreter starts that matter without a second
process to keep alive and reap.

## Exit codes

Every function reports one of three statuses, so an absent answer never looks
like a broken call:

| Status | Meaning |
| --- | --- |
| `0` | the call succeeded |
| `1` | the answer is legitimately absent: an unset state key, a missing parameter without a default, a null child field, a child that was not observed |
| `2` | the call is refused: bad usage, a protocol violation such as a second terminal call, or a corrupt attempt context |

Reading something that may not be there is therefore an ordinary conditional:

```bash
if energy=$(httk_workflow_state_get energy); then
    printf 'resuming from %s\n' "$energy"
fi
failed=$(httk_workflow_state_get failed || true)
```

The functions that run a program report the classified outcome of that program
instead:

| Status | Meaning |
| --- | --- |
| `22` | `httk_workflow_run`, and a code's run function such as *httk-workflow-vasp*'s `httk_vasp_run`: the program exited nonzero |
| `124` | the program timed out and its process group was terminated |
| `125` | a checker or a diagnostic stopped the program; also what the manager's launcher reports for a runner it could not start at all |
| `20` | *httk-workflow-vasp*'s `httk_vasp_run` and `httk_vasp_diagnose`: a structured diagnostic stop |
| `21` | *httk-workflow-vasp*'s `httk_vasp_run`: the calculation completed without converging |
| `3` | *httk-workflow-vasp*'s `httk_vasp_remedy_plan`: the reviewed policy has no safe remaining action |

## Supervised commands

`httk_workflow_run [--timeout S] [--grace S] [--report FILE] [--stdout FILE]
[--stderr FILE] [--checker SPEC.json] -- ARGV...` runs an argv array under
supervision and terminates its whole process group on timeout. The versioned JSON
report it writes is authoritative. Without explicit `--stdout` or `--stderr`,
the program's output is forwarded live, in arrival order, to the inherited
stdout or stderr while only bounded tails are retained in the report. Explicit
output paths remain authoritative instead of being duplicated to the inherited
streams. An explicit output file is truncated when the run starts, so a retry in a
persistent workdir never inherits the previous run's output. A `SIGTERM` or
`SIGINT` the bridge receives stops the program's process group, and the bridge
then ends by that signal without writing the report (status 128 + the signal
number). A runner under `httk_workflow_main` waits for the command it is
running, then ends by the same signal and publishes nothing, so a drained or
cancelled runner ends without an outcome.

A checker spec has format `httk-workflow-checker-spec`, format version 2, an
`argv` string array, and optional `required` and `sources` fields. Each source
contains `path` and may contain `name` and a positive `inactivity_timeout`. The
checker receives one `httk-workflow-checker-event` JSON object per line on stdin
and emits `httk-workflow-checker-result` version 2 objects on stdout. Diagnostics
belong on stderr.

`httk_workflow_runlog_note`, `httk_workflow_runlog_headline`, and
`httk_workflow_runlog_append MESSAGE FILE...` retain structured evidence in the
job's `.httk-job/runlog.jsonl`, which `httk job log` shows
beside the owner-written timeline; `httk_workflow_log LEVEL MESSAGE...` writes a
timestamped line to stderr, which the manager retains too. `httk_calc`,
`httk_template_render`,
`httk_compress`, and `httk_decompress` are safe replacements for commonly used
*httk* v1 conveniences: templates use `string.Template` and an explicit JSON
values object, never `eval`.

## Code Bash APIs

A simulation code's Bash API ships with its code-support distribution, not with
*httk-workflow*; see {doc}`../code_support`. *httk-workflow-vasp*'s
`httk_vasp_*` surface, for example, corresponds directly to functions in
`httk.codes.vasp`:

- `prepare`, `prepare_kpoints`, `prepare_potcar`, `get_tag`, `set_tag`, and
  `nbands`;
- `run` and `diagnose`;
- `remedy_plan` and `remedy_apply`;
- `finalize` (OUTCAR cleaning, POTCAR summaries and output compression);
- `preclean`, `clean_outcar`, `normalize_poscar`, `scale_poscar`,
  `rattle_poscar`, and the energy, volume, POTIM, plane-wave, and POTCAR
  summary extractors.

Source `$HTTK_WORKFLOW_VASP_BASH_API` after `$HTTK_WORKFLOW_BASH_API`. Every option
of the underlying subcommand is available, because the arguments are passed through
untouched.

Remedies are never automatic. Applying a decision uses a replayable workdir batch
and records before/after input digests and policy history. Preparation also
enforces the conservative 240-byte VASP workdir-path limit.

Since version 2 of that library (its current version is in
`HTTK_VASP_BASH_API_VERSION`), three defaults hold in Bash and in Python at once:

- k-point centering starts at `Monkhorst-Pack`, because the reviewed ladder promotes
  `Gamma` as the fix for two k-point failure classes;
- `httk_vasp_preclean` keeps `CONTCAR` and `vasp-run-report.json`, which are what a
  remedy and a restart read; `--also-remove NAME` deletes them anyway;
- `httk_vasp_rattle_poscar` requires `--seed` or `--entropy`, because an unseeded
  retry rattles a structure exactly like the attempt before it.

`httk_vasp_remedy_plan` prints the diagnosed problem on stdout, takes `--directory`
(the calculation the remedy is validated against) and `--policy`, and records the
escalation ladder in the job state directory rather than in the workdir, so a
cleaned workdir does not reset it. A complete Bash VASP runner built on
these functions is `vasp.relax-bash` of workflows-vasp: see {doc}`../vasp_runners`.

## Mapping from *httk* v1

| *httk* v1 capability | Native *httk₂* replacement |
| --- | --- |
| `HT_TASK_INIT`, next/finished/broken | `httk_workflow_runner`, `step_` functions, and the outcome functions |
| `HT_TASK_SUBTASKS`, `HT_TASK_CREATE` | `httk_workflow_spawn` and `httk_workflow_gather` |
| `HT_TASK_ATOMIC_*` | `httk_workflow_put` / `httk_workflow_transaction`, or `httk_workflow_workdir_apply` |
| `HT_TASK_STORE_VAR` | `httk_workflow_state_set` and `state_get`, which belong to the job |
| `HT_TASK_RUN_CONTROLLED`, follow-file checkers | `httk_workflow_run` and the checker JSON-lines protocol |
| priority file | `--priority` on the published outcome |
| run log helpers | `httk_workflow_runlog_*` |
| math, template, compression | `httk_calc`, `httk_template_render`, `httk_compress`; no shell evaluation |
| node probing through `mpirun` | requested resources in the attempt context |
| POTCAR/KPOINTS/INCAR preparation | `httk_vasp_prepare*` |
| stdout/OSZICAR/OUTCAR checkers | VASP 5/6 structured diagnostics |
| `VASP_INPUTS_ADJUST/FIX_ERROR` | explicit `httk_vasp_remedy_plan` and `httk_vasp_remedy_apply` |
| energy/volume/POTIM/plane waves/cleanup | native VASP extraction and cleanup functions |

Trivial path matching and field splitting use normal quoted Bash constructs.
Native code does not source or expose the legacy `HT_TASK_*` or `VASP_*`
function names. Unchanged *httk* v1 workflows continue to use
[*httk* v1 task compatibility](../details/v1_compatibility.md). For a step-by-step
conversion, see
[*httk* v1 migration guide](../httk_v1_migration_guide.md).
