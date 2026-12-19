# Pinned version 2 workflow seal documents

Written on December 19 2026 by this *httk-workflow* (the first that writes
`httk-seal` version 2 job and workspace seals and `httk-job-release` version
2 records) with the fixed **test-only** Ed25519 keys of
`tests/data/legacy_seals/README.md` (project seed `bytes(range(32))` as role
`project`, identity seed `bytes(range(32, 64))` as role `identity`) and a
fixed clock (`2026-12-19T00:00:00Z`; release `at`
`2026-12-19T00:00:00.000000Z`). Ed25519 signatures are deterministic, so
`tests/module/test_seal_formats.py` compares the bytes: a writer and a reader
that change the message construction together still fail.

| File | Content |
|---|---|
| `job_seal_v2.json` | The job seal of the test's fixed payload (`job.json`, `files/runner`), job `pinned--00000000-0000-4000-8000-000000000002`. |
| `release_v2.json` | The release record of its `files/runner` (amends `body_shake256`, carries `shake256`). |
| `release_v2_amending_v1.json` | A version 2 release record of `files/runner` of the legacy fixture's version 1 job seal (amends its `body_sha256`, no `shake256`). |
| `workspace_seal_v2_upgraded.json` | The legacy fixture's workspace seal after `upgrade_workspace_seal`, with the `fixture` identity local and default. |

They were produced by calling the test module's own helpers (`_payload`,
`_seal`, `_release`, `_install_identity`) with the clock fixed as the
`fixed_clock` fixture fixes it.
