# Legacy workflow seal golden fixtures

Produced on December 19 2026 by *httk-workflow* `23a7de9` with *httk-core*
`a258488`, the last commits before post-quantum signatures, from pristine
worktrees of those commits. They pin the seal formats those commits wrote, so
every later *httk-workflow* must keep verifying them unchanged
(`tests/module/test_seal_formats.py`).

All keys are fixed **test-only** Ed25519 seeds, so the signatures are
deterministic:

- project key seed `bytes(range(32))`, public key
  `ed25519:A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=`;
- identity `fixture` (`Fixture Operator <fixture@example.org>`) seed
  `bytes(range(32, 64))`, public key
  `ed25519:Kay64UG8yvCyLhqU000LxzYeUm0L/hLIl5S8kyKWbdc=`.

`legacy_workflow_project.zip` is a project (`README.txt`, the anchor with its
seed) with one workspace member, `work`, holding two succeeded jobs:

- `golden--518d7c42-c36e-481d-bb47-caf3a0677ebd` (placement `jobs/sealed`),
  sealed by the `seal` request with an `httk-seal` version 1 job seal signed by
  the project key and the `fixture` identity. Its `files/moved.txt` was then
  removed and an `httk-job-release` version 1 record of it written
  (`record_job_release`, same keys, released to
  `next--00000000-0000-4000-8000-000000000000`).
- `golden--7ec87c86-396e-4061-84ba-34855ea9f1ad` (placement `jobs/unsealed`),
  unsealed.

The workspace carries an `httk-seal` version 1 workspace seal and the project
an `httk-seal` version 1 project seal, both signed by the same two keys. Extract
the ZIP to use it (it keeps the empty directories a workspace needs).

The generator ran outside the repositories with the pristine `src/` trees and
the pristine `tests/` (for `v3_helpers`) on `PYTHONPATH` and an isolated
configuration home. It replaced the seed generators of `httk.core.identity`
and `httk.core.project.anchor` with the fixed seeds, then called
`write_identity_config`/`ensure_identity_key`, `initialize_project`,
`v3_helpers.workspace`/`submit` (and a CLI owner releasing each job to
`succeeded`), `seal_job`, `record_job_release`, `seal_workspace` and
`seal_project`.
