# VASP workflows

The ready-made VASP workflows live in the
[workflows-vasp](https://github.com/httk/workflows-vasp) repository, one
workflow package per subdirectory. *httk-workflow* does not bundle them, nor the
VASP helper API they are built on: that lives in the separate
*httk-workflow-vasp* distribution (`pip install httk-workflow-vasp`), which
provides `httk.codes.vasp` and the Bash VASP API. See {doc}`code_support` for
how a code-support distribution plugs into *httk-workflow*.

| URI | Short name | What it does |
| --- | --- | --- |
| `git+https://github.com/httk/workflows-vasp#vasp-relax` | `vasp.relax` | relax a structure with the reviewed remedy ladder |
| `git+https://github.com/httk/workflows-vasp#vasp-relax-bash` | `vasp.relax-bash` | the same relaxation, authored in Bash |
| `git+https://github.com/httk/workflows-vasp#vasp-static` | `vasp.static` | one single-point calculation of a fixed structure |
| `git+https://github.com/httk/workflows-vasp#vasp-relax-static` | `vasp.relax-static` | relax, then evaluate the relaxed structure statically |
| `git+https://github.com/httk/workflows-vasp#vasp-relax-static-coarse` | `vasp.relax-static-coarse` | relax on a coarse k-point mesh with a Python BFGS driver, then one final-mesh static calculation |
| `git+https://github.com/httk/workflows-vasp#vasp-relax-static-hse` | `vasp.relax-static-hse` | an HSE relaxation from a PBE-relaxed start, calling `vasp.relax-static-coarse` for each stage |
| `git+https://github.com/httk/workflows-vasp#vasp-general` | `vasp.general` | any VASP calculation run on input files the job supplies; only the POTCAR may be assembled |
| `git+https://github.com/httk/workflows-vasp#vasp-band-structure` | `vasp.band-structure` | the electronic band structure of a fixed structure along its HPKOT k-path |
| `git+https://github.com/httk/workflows-vasp#vasp-relax-ions` | `vasp.relax-ions` | one accurate ionic relaxation in a fixed cell (`ISIF = 2`) or at fixed volume (`ISIF = 4`) |
| `git+https://github.com/httk/workflows-vasp#vasp-dos` | `vasp.dos` | the density of states, Fermi energy and band gaps on a dense uniform mesh |
| `git+https://github.com/httk/workflows-vasp#vasp-dielectric` | `vasp.dielectric` | dielectric tensors, Born effective charges and piezoelectric tensor of an insulator (DFPT) |
| `git+https://github.com/httk/workflows-vasp#vasp-elastic` | `vasp.elastic` | the elastic tensor and moduli from strained `vasp.relax-ions` child jobs |
| `git+https://github.com/httk/workflows-vasp#vasp-eos` | `vasp.eos` | the Birch–Murnaghan equation of state from fixed-volume `vasp.relax-ions` child jobs |
| `git+https://github.com/httk/workflows-vasp#vasp-phonons` | `vasp.phonons` | harmonic phonons with phonopy from `vasp.static` child jobs, with an optional non-analytical correction |
| `git+https://github.com/httk/workflows-vasp#vasp-full-characterization` | `vasp.full-characterization` | one material characterized by the packages above as child jobs, sharing one relaxation, one self-consistent density and one dielectric run |

Each takes one input, `structure`, staged as `files/POSCAR`; it is required
except in `vasp.general`, whose job may supply its own input files. Their job
parameters, failure codes, postprocess scripts (`relaxation-report`,
`relaxation-plot`) and result layout are documented in that repository. The
property workflows (`vasp.dos` through `vasp.full-characterization`) collect
typed records with *httk-analyse*, and `vasp.phonons` needs phonopy where jobs
run. To install every workflow of the repository into a workspace at once, give
its root URI: `httk workflow install --workspace WS 'git+https://github.com/httk/workflows-vasp@<ref>'`.

## Install, run, uninstall

A workflow is installed in a workspace before jobs of it are created.
Installing a URI fetches it and records its canonical URI, pinned to the full
commit (append `@<ref>` before `#` to choose a branch, tag or commit); every
job of it records that id. Once installed, the short name selects it, and
`job new URI --install` installs on first use:

```console
httk workflow install --workspace default 'git+https://github.com/httk/workflows-vasp#vasp-relax'
httk workspace set -w default vasp.command=vasp_std
httk job new vasp.relax --input structure=POSCAR --tag silicon
httk run
httk collect
httk workflow uninstall --workspace default vasp.relax
```

`httk plugin install git+https://github.com/httk/workflows-vasp` makes all of
the repository's workflows known on this machine by short name, still to be installed in each
workspace. See {doc}`details/workflow_uris` for URI resolution,
short names and the trust model.

The VASP command is the `vasp.command` application setting, resolved most
specific first: a job's own `vasp.command` parameter, then `HTTK_VASP_COMMAND`
in the environment, then the workspace setting. The pseudopotential library
resolves the same way as `vasp.pseudo_library` (`HTTK_VASP_PSEUDO_LIBRARY`).
The command names only the program: the parallel start comes from the attempt's
launch prefix (`HTTK_WORKFLOW_LAUNCH`), which the manager renders from its
placement (the `manager.launch_template` setting when set, for any allocation
kind; otherwise the built-in `srun` prefix inside a Slurm allocation; outside an
allocation without a template there is none), and `run_vasp` prepends it. A command that
itself starts with `srun` or `mpirun` is refused when a prefix applies; see
{doc}`details/taskmanager`.
See {doc}`sdks/sdk_parity` for the resolution table. The persistent `run/`
workdir is the result; the workflows' own `publish_data` parameter
(`--parameter publish_data=true`) also publishes a curated copy into `data/`.

## Writing a VASP runner of your own

The workflows-vasp runners (`vasp-relax/run.py`, `vasp-static/run.py`,
`vasp-relax-static/run.py`, and the Bash `vasp-relax-bash/run.sh`) are ordinary runners ({doc}`runtime_helpers`) whose
steps call the `httk.codes.vasp` helpers of *httk-workflow-vasp*: `prepare`
builds the inputs with `prepare_vasp_inputs`, `run` supervises VASP with
`run_vasp` and, on a known failure, applies a remedy from `plan_vasp_remedy`
and retries, and `publish` records the results. A Bash runner uses the same
functions through the VASP Bash API, sourced as `$HTTK_WORKFLOW_VASP_BASH_API`
after the generic `$HTTK_WORKFLOW_BASH_API`. A group whose practice differs
copies a workflow package from the repository and edits it, or keeps the
workflows and registers its own remedy policy. See {doc}`code_support` for the
helper library and the Bash API.
