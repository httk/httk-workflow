# Collecting results

Collecting is the read-only counterpart of running: it reads stopped jobs back
out of a workspace as records and, optionally, stores them. *httk-workflow*
has no database dependency of its own. It produces records, and *httk-store*
consumes them.

```console
httk collect --workspace default
httk collect --workspace default --state succeeded --state failed --placement project/screening
httk collect --workspace default --into results.sqlite --id-base httk.campaign
httk collect --workspace default --job <job-key> --into results.sqlite --id-base httk.campaign
```

`--job JOB` (repeatable) collects one job and every job it spawned, directly
or through its children, instead of the whole workspace. JOB is anything
`httk job show` accepts: a UUID, a job key, a tag, a unique prefix, or a path
to or inside a job. Only jobs in the collected states (`--state`, default
`succeeded`) are collected, so a failed parent yields its succeeded
descendants; a selected job that has not finished yet is refused. It cannot be combined with `--placement`.
`--step STEP` (repeatable) collects only the jobs at that step: the step of
their current activation, or the initial step of one never activated.

Each collected job prints one JSON summary line, and the sweep ends with one
summary line of counts. The command exits non-zero only when a job could not be
collected, stored or read, so it doubles as a gate. `--into` saves each job's
output entries, its run and its product links in a file-backed SQLite store;
`--id-base` names the namespace of the minted entry ids, which an id ledger
beside the store keeps stable across rebuilds (see {doc}`provenance`).
With `--into`, a job the store already holds is not collected again (no
collector runs; the summary counts it as `already_collected`) unless it
finished again since. Such a job is collected again: a changed result is stored
as a revision, while an identical result with new times is currently a storage
error ("run metadata changed since it was stored") on each collect, a known
limitation. `--recollect` collects such jobs again, for example after
installing a collector they were first collected without; storing is
deduplicated, so unchanged jobs change nothing.

Records are stored as they are: their own validators run only with
`--validate`. `--records TYPE=NAME` selects the registered record kind an
entry type is stored as, and a store laid out before a record family that a
collect needs refuses with an additive-layout message until rerun with
`--upgrade`. Literature references a workflow declares are stored as
`references` entries cited by the job's stored outputs and run. Each is
covered in {doc}`details/collecting`.

A file a job produced is collected as a `files` entry whose URL is
`data/<workspace name>/<path relative to the workspace root>`, for example
`data/default/jobs/succeeded/<job directory>/data/report.json`. The workspace
name is its registered name, or its directory's name when it is not
registered. The prefix is fixed, and the URL is part of a file entry's
identity, so its content id depends on the workspace's registered name: collect
into a store under the same registered workspace name every time, because
another name changes the URLs and therefore the file entries and the links that
name them. `httk serve STORE` (*httk-serve*) run inside the collected workspace, or
with `-w WORKSPACE`, serves the bytes too; elsewhere `--data-path DIR` (or
`NAME=DIR`) serves them, or `--data-url URL` points at an external file
server.

A job's declared inputs become stored entries too, each named by an input
edge of the job's run, so a `product_of` curation links a result to the input
it came from. An input staged as a file (a `destination` such as `POSCAR`) is
loaded by the framework; an input handed over another way, such as a jobflow
port, is collected when the workflow's collect hook hands it over (see
{doc}`details/collecting`).

## What a record holds

The low-level `job_records()` iterator yields one `JobRecord` per stopped
job, read from its `job.json`, its `state.json` and its run log: the validated
job definition with its digest, the installed workflow it ran (id and tree
digest), the terminal state and failure, the paths of the payload, workdir and
committed data, the attempt timeline, the children it spawned, and its
declarations. A job whose run log or state is damaged is still collected, with
`provenance.gaps` set, so a result never becomes invisible because part of its
history did not survive.

`collect()` dispatches each record through the collector its workflow
provides and yields a `CollectedJob` with role-keyed outputs, the run, and
products. A workflow package supplies that collector as its `[workflow.collect]`
hook, which reads the job's parameters and result files through the record:

```python
from httk.codes.vasp.collect import read_total_energy


def collect(record):
    prefix = record.parameter("data_prefix", "vasp") or ""
    return {"total_energy": read_total_energy(record.result_file("OUTCAR", data_prefix=prefix))}
```

A job without a usable collector is reported as *degraded*, with every
declared output role unfulfilled; a workflow that only orchestrates others and
declares no outputs is *run-only* and stores just its run.

A job in debug mode (`httk job unlock`, see {doc}`restarting_jobs`) is
degraded too: `job is unlocked (debug mode); pass --force to collect it`,
nothing is stored for it and the command exits nonzero. `--postprocess`
reports it as an error without running the script. `httk collect --force` collects it anyway
(also with `--postprocess`),
and with `--into` stores its run with no mark that it was unlocked, so you take
responsibility for the result. Every report line of the job carries `"unlocked": true`;
`--raw` readouts are not gated.

From Python, a consumer reads a workspace like this:

```python
from httk.workflow import Workspace, collect

workspace = Workspace("workspace")  # the workspace directory
for item in collect(workspace, states=("succeeded",)):
    print(item.record.job_key, item.outputs)
```

## Postprocess output

Files a postprocess script wrote can be stored as their own provenance run,
once the script declares `outputs` ({doc}`details/workflow_packages`):

```console
httk collect WS --postprocess NAME --into results.sqlite --id-base mydb
```

This collects the jobs, then runs `NAME` on every selected job whose output for
it the store does not hold yet (or whose run was just stored or revised),
replacing the script's earlier output on disk, and stores the declared output
files. Running it again reruns nothing; `--rerun-postprocess` reruns the script
on every selected job. `--postprocess` is repeatable and requires `--into`. See
{doc}`details/collecting`.

## Recognized calculations

A directory tree of finished calculations that were never run through a
workspace, such as a folder of VASP runs, is collected by walking it:

```console
httk collect calculations/ --dry-run
httk collect calculations/ --into results.sqlite --id-base mydb
```

Each directory is offered to the recognized-calculation collectors that
installed code packages register (see {doc}`code_support`). A collector is a
workflow package with a `[workflow.recognize]` table and a `recognize.py` hook
that claims a directory from its content, so the stored run keeps the same
identity wherever the directory lives. `--dry-run` prints how every directory
would be claimed without collecting anything.

The full guide, {doc}`details/collecting`, covers every record member, the
summary line and exit codes, the two-pass `--into` storage and its revisions,
executable collect hooks and their limits, format fallbacks for CWL, PWD and
jobflow jobs, and the recognition, identity and collision rules of calculation
trees.
