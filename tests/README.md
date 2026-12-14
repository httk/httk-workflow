# Tests

```
tests/
  conftest.py, attempt_fixtures.py, v3_helpers.py, ...   shared support, imported by name
  workflow_fixtures/   the packaged test workflow (a support package)
  module/              tests that need only the httk distributions this repository declares
  integration/         tests that need further httk distributions
```

Tests in `module/` may depend only on the httk distributions *httk-workflow* declares, directly or
through its `dev`/`ci` extras (today *httk-core*). A test that needs more (*httk-atomistic*,
*httk-store*, *httk-serve*, *httk-analyse*, *httk-workflow-vasp*, ...) goes in `integration/` and
imports what it needs unconditionally, never behind `pytest.importorskip`. New integration tests of
combined modules go in the repository of the module they test.

- `make test`: the module tests, normal profile (`make ci` and GitHub CI run the same, after the format, lint and type checks).
- `make test-extended`: every test, the ones marked `extended` included, at `HTTK_TEST_PROFILE=extended` depth; run by `make test-all` and the weekly `extended` workflow, not by `make ci`.
- `make test-integration`: the integration tests.
- `make ci`: what this repository's CI runs, the module tests only.
- `make ci-all`: `make ci`, then the integration tests.

`tools/check_test_layout.py` enforces the layout; `make lint` runs it.

Time budget, measured with `-n 4`: the normal profile (both passes) takes at most 10 minutes, the
extended profile adds at most 10 more, and no single normal test runs longer than 30 s or extended
test longer than 60 s. A deeper or wider variant worth keeping goes in the extended profile: a
`pytest.param(..., marks=pytest.mark.extended)` cell, or `test_profile.scale(normal=..., extended=...)`.
