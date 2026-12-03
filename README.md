# httk-workflow

![Status: Early beta](https://img.shields.io/badge/status-early--beta-orange)

> **⚠️ EARLY BETA**
>
> This is an early beta release of *httk₂*. The organization of the packages
> and their APIs should not yet be regarded as stable, and may change between
> releases.

*httk-workflow* is the filesystem-native workflow engine for
[*httk₂*](https://github.com/httk/httk2).

It provides the `httk.workflow` Python API in three layers — the language-neutral
filesystem protocol (`httk.workflow.protocol`), the execution and authoring
surface (`httk.workflow` — `Runner`, `Attempt`), and orchestration and management
(`Workspace`, `TaskManager`, `collect`, and named submodules) — and registers
the `httk` commands for everything below: `job`, `workspace`, `workflow`, `run`,
`monitor`, `collect`, `postprocess`, `push`, `pull`, `manager`, `daemon`,
`launcher`, `remote`, `campaign`, `config` and `v1`. Legacy
`ht_steps`/`ht_run` workflows are converted to packages and execute through
the normal manager in the same *httk₂* workspace. Jobs change state and owner only
by atomic renames of their directories, with no file locks, so interrupted
managers and calculations are recovered without cleanup hooks.

*httk₂* workflows are language-independent: runners, hooks, and postprocess
scripts can be written in any language; a workflow is a manifest plus the
members it references. Python hooks remain first-class, with an in-process fast
path. Successful hook outputs use the same assembly semantics as executable
hooks; collector failures differ deliberately: registered `.py` exceptions
abort iteration, while executable-hook errors degrade per job and continue the
sweep.

From nothing to a finished VASP relaxation, without writing a runner, using
the `vasp.relax` workflow of
[workflows-vasp](https://github.com/httk/workflows-vasp) by its git URI:

```console
httk setup --name "Your Name" --email you@example.org
httk project init --name quickstart .
httk workspace init --name default workspace
httk job new 'git+https://github.com/httk/workflows-vasp#vasp-relax' --install --input structure=POSCAR --tag silicon
httk workspace set -w default vasp.command="$PWD/examples/mock_vasp.py"
httk run
httk collect
```

`httk setup` sets up your per-user operator identity, used to attribute and sign
what you publish, and is idempotent.

[`docs/quickstart.md`](docs/quickstart.md) explains each command, and
`examples/quickstart.sh` runs the whole sequence apart from the one-time
identity setup — with the mock VASP above standing in for VASP on a machine
that has none.

## Install

```console
python -m pip install httk-workflow
```

Three integration extras exist: `httk-workflow[cwl]`, `httk-workflow[jobflow]` and
`httk-workflow[atomate2]`. The `cwl` extra adds the CWL *parser* needed to
prepare the CWL realization; executing the normalized plan needs
nothing extra, so the extra belongs only on the machine that creates the job.
Python Workflow Definition documents need no extra at all.

Simulation-code support is installed separately as `httk-workflow-<code>`, for
example `python -m pip install httk-workflow-vasp` (or `python -m pip install "httk2[vasp]"`); see
[code support](docs/code_support.md).

## Running tests

The everyday regression gate is the normal profile: `make test`. It runs a
parallel pass (`PYTHONPATH=src python -m pytest -q -m "not timing"`) followed by
a serial pass (`PYTHONPATH=src python -m pytest -q -m timing -n 0`). The default
marker selection omits only full-depth `extended` parameter cases.
Parallel workers follow pytest-xdist's detected CPU count, capped at 16;
override with `-n N` or `PYTEST_XDIST_AUTO_NUM_WORKERS=N` when needed.
Profiled tests keep one test body and reduce their input scale in normal mode;
they still exercise every property with representative inputs.

Run `make test-extended` at phase ends and in CI to select every parameter case
at its current full depth; it uses the same two passes with
`HTTK_TEST_PROFILE=extended`. The underlying knob is
`HTTK_TEST_PROFILE=normal|extended`; an explicit extended parallel invocation
is `HTTK_TEST_PROFILE=extended PYTHONPATH=src python -m pytest -q -m "not timing"`,
followed by the serial timing command above. `make ci` uses the same extended
profile with fast-fail enabled. Tests whose process timing must remain
comparable use the `timing` marker and run serially after the parallel pass.

The quickstart and Python-tour example tests relax with the `vasp.relax`
workflow of [workflows-vasp](https://github.com/httk/workflows-vasp). They are
skipped unless `HTTK_TEST_WORKFLOWS_VASP` names a git URI of that repository,
such as `HTTK_TEST_WORKFLOWS_VASP=git+file:///path/to/workflows-vasp` for a
local clone. Module CI does not set it yet, so these tests skip there.

## What it does

- **Runs workflows without a graph.** A step decides at run time which children
  to spawn and which step runs next, so a two-step relaxation and a
  partitioned child campaign are the same engine —
  [runners in Python](docs/runtime_helpers.md),
  [in Bash](docs/sdks/bash_api.md),
  [in C](docs/sdks/c_api.md),
  [in modern Fortran](docs/sdks/fortran_api.md),
  [in safe Rust](docs/sdks/rust_api.md), or
  [in C++, Ada, Java and Perl](docs/sdks/index.md), with a
  [normative parity table](docs/sdks/sdk_parity.md) between the language SDKs.
- **Recovers instead of cleaning up.** A job's directory location is its state
  and only its owner writes it; work changes hands only when the owner is
  proven dead, so an interrupted manager, node, or calculation is resumed from
  what is on disk. The protocol is specified in
  [`docs/workflow_filesystem_api.md`](docs/workflow_filesystem_api.md).
- **Runs ready-made VASP workflows** from
  [workflows-vasp](https://github.com/httk/workflows-vasp) by git URI, so an
  ordinary relaxation or single point needs no runner written at all — see
  [`docs/vasp_runners.md`](docs/vasp_runners.md). The VASP helper API they
  build on is the separate *httk-workflow-vasp* distribution; any code plugs
  in the same way ([`docs/code_support.md`](docs/code_support.md)).
- **Runs workflows written elsewhere.** Python Workflow Definition and CWL
  documents become ordinary jobs; see
  [`docs/workflow_compat.md`](docs/workflow_compat.md).
- **Reaches other machines.** Versioned [remote adapters](docs/details/remotes.md)
  transport files and run commands on a cluster; the workspace's [launcher](docs/details/launchers.md)
  starts its managers, and crash-recoverable `push` and `pull` move jobs there and back.
- **Manages projects and identity**: XDG configuration, signed project
  manifests, and workspace policy; see
  [`docs/workflow_cli.md`](docs/workflow_cli.md).
- **Hands results to a data layer.** [`collect`](docs/collecting.md) yields one
  collected result per stopped job; *httk-workflow* itself has no database dependency.
- **Keeps *httk* v1 workflows running.** Converted `ht_steps`/`ht_run` packages
  execute unchanged on the normal engine — see
  [`docs/details/v1_compatibility.md`](docs/details/v1_compatibility.md) and the
  [migration guide](docs/httk_v1_migration_guide.md).

```console
httk project init --name example .
httk project manifest .
httk workspace status
```
