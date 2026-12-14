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

- `make test`: the module tests (`make test-extended` for the extended profile).
- `make test-integration`: the integration tests.
- `make ci`: what this repository's CI runs, the module tests only.
- `make ci-all`: `make ci`, then the integration tests.

`tools/check_test_layout.py` enforces the layout; `make lint` runs it.
