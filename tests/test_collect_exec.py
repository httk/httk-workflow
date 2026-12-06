"""Executable collector stream and manifest checks."""

from __future__ import annotations

import hashlib
import json
import subprocess
import time
from builtins import __import__ as real_import
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, replace
from pathlib import Path, PurePosixPath
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest
from httk.core import DataRecord, FileRecord
from httk.core.storage import content_id

from conftest import time_limit
from httk.workflow import Workspace
from httk.workflow import collecting as collecting_module
from httk.workflow import scaffold as scaffold_module
from httk.workflow.collecting import (
    MAX_COLLECT_RESPONSE_LINE_BYTES,
    MAX_COLLECT_STDERR_LINE_BYTES,
    JobRecord,
    _resolve_executable_output,
    _run_executable_collector,
)
from httk.workflow.compat import _data_record
from httk.workflow.compat.cwl import _file_record
from httk.workflow.hookapi import Collected
from httk.workflow.packages import parse_workflow_manifest
from httk.workflow.scaffold import WorkflowProvider
from httk.workflow.workflow_cli._describe import _workflow_description
from test_collect import campaign as _collect_campaign


@pytest.fixture(name="campaign")
def _campaign_fixture(tmp_path_factory: pytest.TempPathFactory) -> tuple[Workspace, dict[str, str]]:
    factory = cast(
        Callable[[pytest.TempPathFactory], tuple[Workspace, dict[str, str]]],
        vars(_collect_campaign)["__wrapped__"],
    )
    return factory(tmp_path_factory)


def _record(root: Path, job_id: str = "job-1") -> JobRecord:
    return JobRecord(
        workspace_root=root,
        workspace_id="workspace",
        job_id=job_id,
        job_key=f"{job_id}--{job_id}",
        job={},
        runner_provenance=None,
        state="succeeded",
        failure=None,
        placement=PurePosixPath("."),
        payload_path=PurePosixPath("."),
        workdir_path=PurePosixPath("."),
        data_path=None,
        provenance={},
        runner_steps=None,
        children={},
        declarations={},
    )


def _hook(root: Path, body: str) -> Path:
    path = root / "collect-hook"
    path.write_text(f"#!/usr/bin/env python3\n{body}\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def _live_record(root: Path, job_id: str, workflow: str) -> JobRecord:
    return replace(_record(root, job_id), job={"workflow": workflow})


def _run(record: JobRecord) -> object:
    return collecting_module._core().Run(
        workflow_declaration_uri=None,
        inputs=(),
        artifacts=(),
        outputs=(),
        source_id=f"{record.workspace_id}:{record.job_id}",
        last_modified=None,
    )


def test_python_collector_failure_degrades_and_fail_fast_raises(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    workspace = Workspace.initialize(tmp_path / "workspace")
    records = [_live_record(workspace.root, name, "python") for name in ("good", "bad", "after")]
    called = []

    def collector(record):
        called.append(record.job_id)
        if record.job_id == "bad":
            raise RuntimeError("boom")
        return {}

    provider = SimpleNamespace(
        collector=collector,
        collector_exec=None,
    )
    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter(records))
    monkeypatch.setattr(scaffold_module, "workflow_provider", lambda _name: provider)
    monkeypatch.setattr(__import__("httk.workflow.provenance", fromlist=["run_record"]), "run_record", _run)

    collected = list(collecting_module.collect(workspace, batch_size=2))
    assert [item.record.job_id for item in collected] == ["good", "bad", "after"]
    assert collected[1].missing_collector == "workspace:bad: collector failed: boom"
    called.clear()
    with pytest.raises(ValueError, match="workspace:bad: collector failed: boom"):
        list(collecting_module.collect(workspace, fail_fast=True, batch_size=64))
    assert called == ["good", "bad"]


@pytest.mark.parametrize("error", [KeyboardInterrupt, ImportError, collecting_module._CollectEnvironmentError])
def test_python_collector_environment_failure_propagates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, error: type[BaseException]
) -> None:
    workspace = Workspace.initialize(tmp_path / "workspace")
    record = _live_record(workspace.root, "interrupted", "python")
    provider = SimpleNamespace(
        collector=lambda _record: (_ for _ in ()).throw(error()),
        collector_exec=None,
    )
    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter((record,)))
    monkeypatch.setattr(scaffold_module, "workflow_provider", lambda _name: provider)
    monkeypatch.setattr(__import__("httk.workflow.provenance", fromlist=["run_record"]), "run_record", _run)

    with pytest.raises(error):
        list(collecting_module.collect(workspace))


def test_collector_import_failure_is_fatal(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    workspace = Workspace.initialize(tmp_path / "workspace")
    record = _live_record(workspace.root, "missing", "python")
    provider = SimpleNamespace(collector="missing_test_collector_module:collect", collector_exec=None)
    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter((record,)))
    monkeypatch.setattr(scaffold_module, "workflow_provider", lambda _name: provider)
    monkeypatch.setattr(__import__("httk.workflow.provenance", fromlist=["run_record"]), "run_record", _run)
    with pytest.raises(ImportError, match="missing_test_collector_module"):
        list(collecting_module.collect(workspace))


def test_executable_unreadable_output_degrades_only_its_job(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {}}}), flush=True)\n",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={})

    def resolve(record, *_args):
        if record.job_id == "bad":
            raise PermissionError("unreadable output")
        return 7

    monkeypatch.setattr(collecting_module, "_resolve_executable_output", resolve)
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "bad"), _record(tmp_path, "good")], provider, tmp_path
    )
    assert "unreadable output" in failures[0]
    assert resolved == {1: Collected({"answer": 7})}


def test_collect_windows_input_and_keeps_mixed_collector_order(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    workspace = Workspace.initialize(tmp_path / "workspace")
    records = [
        _live_record(workspace.root, name, workflow)
        for name, workflow in (("exec-1", "exec"), ("python", "python"), ("exec-2", "exec"))
    ]
    executable = SimpleNamespace(collector_exec="collect", directory=workspace.root)
    python = SimpleNamespace(collector=lambda _record: {}, collector_exec=None)
    observed: list[list[str]] = []

    def guarded_records() -> Iterator[JobRecord]:
        yield records[0]
        yield records[1]
        raise AssertionError("the second window was consumed before the first result")

    def executable_collect(group: Sequence[JobRecord], _provider: object, _root: Path):
        observed.append([record.job_id for record in group])
        return {index: {} for index in range(len(group))}, {}, None

    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: guarded_records())
    monkeypatch.setattr(scaffold_module, "workflow_provider", lambda name: executable if name == "exec" else python)
    monkeypatch.setattr(__import__("httk.workflow.provenance", fromlist=["run_record"]), "run_record", _run)
    monkeypatch.setattr(collecting_module, "_run_executable_collector", executable_collect)

    first = next(collecting_module.collect(workspace, batch_size=2))
    assert first.record.job_id == "exec-1"
    assert observed == [["exec-1"]]

    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter(records))
    collected = list(collecting_module.collect(workspace, batch_size=3))
    assert [item.record.job_id for item in collected] == ["exec-1", "python", "exec-2"]
    assert observed[-1] == ["exec-1", "exec-2"]


@pytest.mark.parametrize("batch_size", [0, -1, True, 1.5])
def test_collect_rejects_non_positive_integer_batch_sizes(batch_size: object, tmp_path: Path) -> None:
    workspace = Workspace.initialize(tmp_path / "workspace")
    with pytest.raises(ValueError, match="batch_size must be a positive integer"):
        list(collecting_module.collect(workspace, batch_size=cast(Any, batch_size)))


def test_collect_main_emits_v1_jsonl(tmp_path: Path) -> None:
    source = Path(__file__).parents[1] / "src"
    hook = _hook(
        tmp_path,
        f"import sys; sys.path.insert(0, {str(source)!r})\n"
        "from httk.workflow.hookapi import collect_main\n"
        "collect_main(lambda record: {'answer': {'value': record['job_id']}})",
    )
    completed = subprocess.run(
        [str(hook)],
        input='{"format":"httk-workflow-collect-stream","format_version":2}\n{"record":{"job_id":"job-1"}}\n',
        text=True,
        capture_output=True,
        check=False,
    )
    assert completed.returncode == 0
    assert json.loads(completed.stdout.splitlines()[0]) == {
        "job_id": "job-1",
        "outputs": {"answer": {"value": "job-1"}},
    }


def test_executable_outputs_resolve_core_records(tmp_path: Path) -> None:
    (tmp_path / "result.txt").write_text("result", encoding="utf-8")
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    job_id = request['record']['job_id']\n"
        "    print(json.dumps({'job_id': job_id, 'outputs': {\n"
        "        'value': {'value': 3},\n"
        "        'file': {'file': 'result.txt'},\n"
        "        'entry': {'entry': {'type': 'files', 'url': 'result.txt', 'name': 'result.txt', 'sha256': '0' * 64}}\n"
        "    }}), flush=True)",
    )
    provider = SimpleNamespace(
        collector_exec=hook.name,
        directory=tmp_path,
        outputs={"value": {"role": "value"}, "file": {"role": "file"}, "entry": {"role": "entry"}},
    )
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {}
    assert isinstance(resolved[0].outputs["value"], DataRecord)
    assert isinstance(resolved[0].outputs["file"], FileRecord)
    assert isinstance(resolved[0].outputs["entry"], FileRecord)


def test_non_utf8_response_degrades_only_that_job(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "seen = 0\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    if seen == 0: sys.stdout.buffer.write(b'\\xff\\n'); sys.stdout.buffer.flush()\n"
        "    else: print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 2}}}), flush=True)\n"
        "    seen += 1",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "job-1"), _record(tmp_path, "job-2")], provider, tmp_path
    )
    assert 0 in failures and 1 in resolved


def test_oversized_response_line_degrades_that_job(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        "        sys.stdout.buffer.write(b'{' + b'x' * (8 * 1024 * 1024) + b'\\n'); sys.stdout.buffer.flush()\n",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert resolved == {}
    assert "exceeded" in failures[0]


def test_response_line_boundary_excludes_newline(tmp_path: Path) -> None:
    exact = _hook(
        tmp_path,
        f"import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        "        response = {'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': ''}}}\n"
        f"        response['outputs']['answer']['value'] = 'x' * ({MAX_COLLECT_RESPONSE_LINE_BYTES} - len(json.dumps(response, separators=(',', ':'))))\n"
        "        encoded = json.dumps(response, separators=(',', ':')).encode(); assert len(encoded) == "
        f"{MAX_COLLECT_RESPONSE_LINE_BYTES}\n"
        "        sys.stdout.buffer.write(encoded + b'\\n'); sys.stdout.buffer.flush()\n",
    )
    provider = SimpleNamespace(collector_exec=exact.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {} and 0 in resolved

    oversized = _hook(
        tmp_path,
        f"import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        "        response = {'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': ''}}}\n"
        f"        response['outputs']['answer']['value'] = 'x' * ({MAX_COLLECT_RESPONSE_LINE_BYTES} - len(json.dumps(response, separators=(',', ':'))) + 1)\n"
        "        encoded = json.dumps(response, separators=(',', ':')).encode(); assert len(encoded) == "
        f"{MAX_COLLECT_RESPONSE_LINE_BYTES + 1}\n"
        "        sys.stdout.buffer.write(encoded + b'\\n'); sys.stdout.buffer.flush()\n",
    )
    provider.collector_exec = oversized.name
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert resolved == {} and "exceeded" in failures[0]


def test_oversized_stderr_degrades_the_group(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        "        sys.stderr.buffer.write((b'x' * 65535 + b'\\n') * 17); sys.stderr.buffer.flush()\n"
        "        print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 1}}}), flush=True)\n",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "job-1"), _record(tmp_path, "job-2")], provider, tmp_path
    )
    assert resolved == {} and set(failures) == {0, 1}
    assert "stderr exceeded" in failures[0]


def test_stderr_line_boundary_excludes_newline(tmp_path: Path) -> None:
    exact = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        f"        sys.stderr.buffer.write(b'x' * {MAX_COLLECT_STDERR_LINE_BYTES} + b'\\n'); sys.stderr.buffer.flush()\n"
        "        print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 1}}}), flush=True)\n",
    )
    provider = SimpleNamespace(collector_exec=exact.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {} and 0 in resolved

    oversized = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        f"        sys.stderr.buffer.write(b'x' * {MAX_COLLECT_STDERR_LINE_BYTES + 1} + b'\\n'); sys.stderr.buffer.flush()\n"
        "        print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 1}}}), flush=True)\n",
    )
    provider.collector_exec = oversized.name
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert resolved == {} and "stderr line exceeded" in failures[0]


@pytest.mark.timing
def test_descendant_holding_pipes_does_not_hang_collection(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(collecting_module, "DEFAULT_COLLECT_TIMEOUT", 0.2)
    hook = _hook(
        tmp_path,
        "import subprocess, sys\nsubprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    started = time.monotonic()
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert time.monotonic() - started < time_limit(2, ceiling=20)
    assert resolved == {} and "timed out" in failures[0]


def test_unlaunchable_executable_degrades_the_group(tmp_path: Path) -> None:
    hook = tmp_path / "unlaunchable"
    hook.write_text("#!/definitely/missing/interpreter\n", encoding="utf-8")
    hook.chmod(0o755)
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "job-1"), _record(tmp_path, "job-2")], provider, tmp_path
    )
    assert resolved == {} and set(failures) == {0, 1}


def test_non_executable_registered_collector_degrades_the_group(tmp_path: Path) -> None:
    hook = _hook(tmp_path, "raise SystemExit(0)")
    hook.chmod(0o644)
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "job-1"), _record(tmp_path, "job-2")], provider, tmp_path
    )
    assert resolved == {} and set(failures) == {0, 1}
    assert "not executable" in failures[0]


def test_unicode_line_separator_inside_json_survives(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request: print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 'left\\u2028right'}}}, ensure_ascii=False), flush=True)",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {}
    answer = resolved[0].outputs["answer"]
    assert isinstance(answer, DataRecord)
    assert answer.value == "left\u2028right"


def test_surplus_response_degrades_the_group(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' in request:\n"
        "        response = {'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 1}}}\n"
        "        print(json.dumps(response), flush=True); print(json.dumps(response), flush=True)",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert resolved == {}
    assert "surplus" in failures[0]


def test_collect_main_serialization_error_does_not_drop_the_tail(tmp_path: Path) -> None:
    source = Path(__file__).parents[1] / "src"
    hook = _hook(
        tmp_path,
        f"import sys; sys.path.insert(0, {str(source)!r})\n"
        "from httk.workflow.hookapi import collect_main\n"
        "collect_main(lambda record: {'answer': {'value': set()} if record['job_id'] == 'job-1' else {'value': 2}})",
    )
    completed = subprocess.run(
        [str(hook)],
        input='{"format":"httk-workflow-collect-stream","format_version":2}\n'
        '{"record":{"job_id":"job-1"}}\n{"record":{"job_id":"job-2"}}\n',
        text=True,
        capture_output=True,
        check=False,
    )
    lines = [json.loads(line) for line in completed.stdout.splitlines()]
    assert lines[0]["job_id"] == "job-1" and "error" in lines[0]
    assert lines[1] == {"job_id": "job-2", "outputs": {"answer": {"value": 2}}}


def test_cwl_empty_basename_is_preserved(tmp_path: Path) -> None:
    (tmp_path / "result.txt").write_text("result", encoding="utf-8")
    result = _file_record(_record(tmp_path), {"path": "result.txt", "basename": ""}, "prefix", "port", 0)
    assert result.name == ""


@pytest.mark.parametrize("method", ["zst", "gz"])
def test_a_compressed_output_records_its_content_digest(tmp_path: Path, method: str) -> None:
    from httk.core.digests import sha256_file

    from httk.workflow.collecting import _workspace_file_record
    from httk.workflow.runtime_utils import compress_files

    content = b"EIGENVAL content\n" * 100
    (tmp_path / "EIGENVAL").write_bytes(content)
    (stored,) = compress_files([tmp_path / "EIGENVAL"], method=method, remove_source=True)
    (tmp_path / "plain.txt").write_bytes(content)
    result = cast(FileRecord, _workspace_file_record(_record(tmp_path), stored.name))
    plain = cast(FileRecord, _workspace_file_record(_record(tmp_path), "plain.txt"))
    assert result.content_sha256 == hashlib.sha256(content).hexdigest()
    assert result.sha256 == sha256_file(stored) and result.media_type == plain.media_type
    assert plain.content_sha256 is None


def test_a_corrupt_compressed_output_is_collected_without_a_content_digest(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from httk.workflow.collecting import _workspace_file_record

    (tmp_path / "EIGENVAL.zst").write_bytes(b"not a zstd stream")
    result = cast(FileRecord, _workspace_file_record(_record(tmp_path), "EIGENVAL.zst"))
    assert result.content_sha256 is None and result.size == len(b"not a zstd stream")
    assert "EIGENVAL.zst does not decompress" in caplog.text


def test_a_decompression_bomb_output_is_collected_without_a_content_digest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from httk.workflow import _util
    from httk.workflow.collecting import _workspace_file_record
    from httk.workflow.runtime_utils import _zstd

    monkeypatch.setattr(_util, "_CONTENT_BASE_BYTES", 1 << 20)
    (tmp_path / "WAVECAR.zst").write_bytes(_zstd().compress(bytes(32 << 20)))
    result = cast(FileRecord, _workspace_file_record(_record(tmp_path), "WAVECAR.zst"))
    assert result.content_sha256 is None and result.sha256 is not None
    assert "WAVECAR.zst does not decompress within bounds" in caplog.text


def test_in_process_and_executable_collectors_have_identical_results(
    campaign: tuple[Workspace, dict[str, str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace, _ = campaign
    source_record = next(iter(collecting_module.job_records(workspace)))
    package = tmp_path / "collector-package"
    package.mkdir()
    source = Path(__file__).parents[1] / "src"
    hook = _hook(
        package,
        f"import sys; sys.path.insert(0, {str(source)!r})\n"
        "from httk.workflow.hookapi import collect_main\n"
        "collect_main(lambda record: {'first': {'value': 'first-' + record['job_id']}, "
        "'second': {'value': 'second-' + record['job_id']}})",
    )
    workflow_id = "tests.collect.exec-conformance"
    workflow_uri = "https://example.test/workflows/exec-conformance"
    document = {
        "$id": workflow_uri,
        "inputs": [{"name": "source", "entry_type": "records"}],
        "outputs": [
            {"name": "first", "entry_type": "records"},
            {"name": "second", "entry_type": "records"},
        ],
    }
    provenance = {
        "workflow_declaration_uri": workflow_uri,
        "inputs": {"source": {"type": "records", "id": "input-id"}},
        "artifacts": {"artifact": {"type": "records", "id": "artifact-id"}},
        "outputs": {"first": {"type": "records", "id": "old-output-id"}},
    }
    record = replace(
        source_record,
        job={**source_record.job, "workflow": workflow_id},
        declarations={
            "workflow": {"declared": document, "observed": None},
            "provenance": {"declared": provenance, "observed": None},
        },
    )

    def in_process(record: JobRecord) -> Mapping[str, object]:
        return {
            "first": _data_record("first", f"first-{record.job_id}"),
            "second": _data_record("second", f"second-{record.job_id}"),
        }

    def prepared_records(
        _workspace: Workspace,
        *,
        states: Iterable[str],
        placement: str | PurePosixPath | None,
        on_skipped: Callable[[str], None] | None = None,
        jobs: Iterable[str] | None = None,
        steps: Iterable[str] | None = None,
    ) -> Iterator[JobRecord]:
        del states, placement, on_skipped, jobs, steps
        yield record

    provider = WorkflowProvider(
        workflow_id=workflow_id,
        declarations={"workflow": document},
        directory=package,
        outputs={
            "first": {"entry_type": "records", "role": "first", "product_of": "source"},
            "second": {"entry_type": "records", "role": "second", "product_of": "first"},
        },
        collector=in_process,
    )
    monkeypatch.setitem(scaffold_module._WORKFLOW_PROVIDERS, provider.workflow_id, provider)
    monkeypatch.setattr(collecting_module, "job_records", prepared_records)
    in_process_results = list(collecting_module.collect(workspace))

    executable_provider = provider.__class__(
        workflow_id=provider.workflow_id,
        declarations=provider.declarations,
        directory=provider.directory,
        outputs=provider.outputs,
        collector_exec=hook.name,
    )
    monkeypatch.setitem(scaffold_module._WORKFLOW_PROVIDERS, provider.workflow_id, executable_provider)
    executable_results = list(collecting_module.collect(workspace))

    assert len(in_process_results) == len(executable_results) == 1
    expected, actual = in_process_results[0], executable_results[0]
    assert expected.unfulfilled == actual.unfulfilled == ()
    assert set(expected.outputs) == set(actual.outputs) == {"first", "second"}
    for role in expected.outputs:
        expected_value = expected.outputs[role]
        actual_value = actual.outputs[role]
        assert type(expected_value) is type(actual_value)
        assert isinstance(expected_value, DataRecord) and isinstance(actual_value, DataRecord)
        assert (expected_value.type, expected_value.id, expected_value.value) == (
            actual_value.type,
            actual_value.id,
            actual_value.value,
        )
        assert asdict(expected_value) == asdict(actual_value)
    assert expected.run.workflow_declaration_uri == actual.run.workflow_declaration_uri == workflow_uri
    assert expected.run.source_id == actual.run.source_id
    assert expected.run.immutable_id == actual.run.immutable_id
    assert expected.run.immutable_id is None
    assert expected.run.id == actual.run.id
    assert asdict(expected.run) == asdict(actual.run)
    for side in ("inputs", "artifacts", "outputs"):
        expected_edges = tuple((edge.label, edge.entry_type, edge.entry_id) for edge in getattr(expected.run, side))
        actual_edges = tuple((edge.label, edge.entry_type, edge.entry_id) for edge in getattr(actual.run, side))
        assert expected_edges == actual_edges
        for edge in getattr(expected.run, side):
            if edge.label in expected.outputs:
                assert edge.entry_id == content_id(expected.outputs[edge.label])
    assert expected.products == actual.products
    assert len(expected.products) == 2
    assert expected.products[0].label == "first"
    assert expected.products[1].label == "second"


@pytest.mark.parametrize("mode", ["malformed", "wrong-job", "error", "unknown-entry", "bad-wrapper"])
def test_executable_response_failures_degrade_the_job(tmp_path: Path, mode: str) -> None:
    hook = _hook(
        tmp_path,
        f"import json, sys\nmode = {mode!r}\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    job_id = request['record']['job_id']\n"
        "    if mode == 'malformed': print('{{', flush=True); continue\n"
        "    if mode == 'wrong-job': job_id = 'other'\n"
        "    if mode == 'error': print(json.dumps({'job_id': job_id, 'error': 'hook failed'}), flush=True); continue\n"
        "    if mode == 'unknown-entry': value = {'entry': {'type': 'not-registered'}}\n"
        "    elif mode == 'bad-wrapper': value = {'nope': 1}\n"
        "    else: value = {'value': 1}\n"
        "    print(json.dumps({'job_id': job_id, 'outputs': {'answer': value}}), flush=True)",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert resolved == {}
    assert 0 in failures


def test_executable_midstream_exit_degrades_only_unanswered_jobs(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {'answer': {'value': 1}}}), flush=True)\n"
        "    raise SystemExit(1)",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={"answer": {"role": "answer"}})
    resolved, failures, _ = _run_executable_collector(
        [_record(tmp_path, "job-1"), _record(tmp_path, "job-2")], provider, tmp_path
    )
    assert 0 in resolved and 1 in failures


def test_declared_ref_validates_and_uses_definition(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    from httk.core import PropertyDefinition

    definition = PropertyDefinition.from_simple("_httk_answer", description="Test answers.", fulltype="list of integer")
    reference = definition.definition_id

    def load_definition(value: str) -> PropertyDefinition:
        assert value == reference
        return definition

    monkeypatch.setattr("httk.core.load_property_definition", load_definition)
    provider = SimpleNamespace(outputs={"answer": {"role": "answer", "ref": reference}})
    record = _record(tmp_path)
    value = _resolve_executable_output(record, provider, "answer", {"value": []})
    assert isinstance(value, DataRecord) and value.definition_id == definition.definition_id
    with pytest.raises(ValueError, match=definition.name):
        _resolve_executable_output(record, provider, "answer", {"value": "invalid"})


def test_declared_ref_requires_store_validation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    provider = SimpleNamespace(outputs={"answer": {"role": "answer", "ref": "https://example.org/answer"}})
    record = _record(tmp_path)

    def blocked_import(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] | None = None,
        level: int = 0,
    ) -> ModuleType:
        if name.startswith("httk.store"):
            raise ModuleNotFoundError("httk-store is absent", name="httk.store")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr("builtins.__import__", blocked_import)
    with pytest.raises(RuntimeError, match="pip install httk-store"):
        _resolve_executable_output(record, provider, "answer", {"value": []})


def test_collect_manifest_accepts_executable_and_describes_kind(tmp_path: Path) -> None:
    (tmp_path / "httk_workflow.toml").write_text(
        '[workflow]\nname = "tests.exec"\n'
        '[workflow.runner]\nsteps = ["start"]\n'
        '[workflow.collect]\nfile = "collect-hook"\n'
        '[workflow.outputs.answer]\nentry_type = "records"\n',
        encoding="utf-8",
    )
    (tmp_path / "run").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (tmp_path / "run").chmod(0o755)
    hook = _hook(tmp_path, "raise SystemExit(0)")
    provider = parse_workflow_manifest(tmp_path)
    assert provider.collector is None
    assert provider.collector_exec == hook.name
    description = _workflow_description(str(tmp_path))
    hooks = description["hooks"]
    assert isinstance(hooks, Mapping)
    collect = hooks["collect"]
    assert isinstance(collect, Mapping)
    assert collect["kind"] == "executable"


def test_collect_manifest_rejects_non_executable_non_python(tmp_path: Path) -> None:
    (tmp_path / "httk_workflow.toml").write_text(
        '[workflow]\nname = "tests.exec"\n'
        '[workflow.runner]\nsteps = ["start"]\n'
        '[workflow.collect]\nfile = "collect-hook"\n',
        encoding="utf-8",
    )
    (tmp_path / "run").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (tmp_path / "run").chmod(0o755)
    (tmp_path / "collect-hook").write_text("exit 0\n", encoding="utf-8")
    with pytest.raises(ValueError, match=r"\.py member or an executable member"):
        parse_workflow_manifest(tmp_path)


def test_truncated_outputs_document_degrades_the_job(tmp_path: Path) -> None:
    from httk.workflow.compat import LanguageOutputsMissingError, _load_outputs

    # A published-but-truncated JSON document must degrade this one job, not
    # abort the whole sweep with a bare JSONDecodeError.
    (tmp_path / "outputs.json").write_text('{"a":', encoding="utf-8")
    with pytest.raises(LanguageOutputsMissingError, match="missing or unreadable"):
        _load_outputs(_record(tmp_path), "outputs.json", "prefix")


def test_executable_exit_status_is_surfaced_after_complete_responses(tmp_path: Path) -> None:
    hook = _hook(
        tmp_path,
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    print(json.dumps({'job_id': request['record']['job_id'], 'outputs': {}}), flush=True)\n"
        "sys.exit(3)",
    )
    provider = SimpleNamespace(collector_exec=hook.name, directory=tmp_path, outputs={})
    resolved, failures, exit_status = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {} and resolved[0] == Collected({})
    assert exit_status == 3


_SILICON = "Si\n5.43\n0 0.5 0.5\n0.5 0 0.5\n0.5 0.5 0\nSi\n2\nDirect\n0 0 0\n0.25 0.25 0.25\n"


def test_an_executable_structure_entry_stores_like_the_python_collector(tmp_path: Path) -> None:
    import sys
    import warnings

    atomistic = pytest.importorskip("httk.atomistic")
    import httk.core
    from httk.core.storage.identity import project_storage_record, resolve_storage_record

    (tmp_path / "CONTCAR").write_text(_SILICON, encoding="utf-8")
    source = Path(__file__).parents[1] / "src"
    # The collector serves the fields a POSCAR states, in their served OPTIMADE form.
    hook = tmp_path / "collect-hook"
    hook.write_text(
        f"#!{sys.executable}\nimport sys, warnings; sys.path.insert(0, {str(source)!r})\n"
        "warnings.simplefilter('ignore')\n"
        "import httk.atomistic, httk.core\n"
        "from httk.atomistic.entries.structures import StructureEntryProvider\n"
        "from httk.workflow.hookapi import collect_main\n"
        "FIELDS = ('lattice_vectors', 'dimension_types', 'nperiodic_dimensions', 'species', 'species_at_sites',\n"
        "          'cartesian_site_positions', '_httk_basis_precision', '_httk_coordinate_precision')\n"
        "def collect(record):\n"
        "    structure = httk.atomistic.UnitcellStructureView(httk.core.load('CONTCAR'))\n"
        "    (served,) = StructureEntryProvider({'relaxed': structure}).records('structures')\n"
        "    return {'relaxed': {'entry': {'type': 'structures', **{name: served[name] for name in FIELDS}}}}\n"
        "collect_main(collect)\n",
        encoding="utf-8",
    )
    hook.chmod(0o755)
    provider = SimpleNamespace(
        collector_exec=hook.name,
        directory=tmp_path,
        outputs={"relaxed": {"role": "relaxed", "entry_type": "structures"}},
    )
    resolved, failures, _ = _run_executable_collector([_record(tmp_path)], provider, tmp_path)
    assert failures == {}
    collected = resolved[0].outputs["relaxed"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        expected = atomistic.UnitcellStructureView(httk.core.load(str(tmp_path / "CONTCAR")))
    record_type = resolve_storage_record(expected)
    assert resolve_storage_record(collected) is record_type
    assert project_storage_record(record_type, collected) == project_storage_record(record_type, expected)
    assert content_id(collected) == content_id(expected)


def test_an_entry_output_must_match_its_declared_entry_type(tmp_path: Path) -> None:
    provider = SimpleNamespace(outputs={"relaxed": {"role": "relaxed", "entry_type": "structures"}})
    with pytest.raises(ValueError, match="does not match the declared entry_type 'structures'"):
        _resolve_executable_output(
            _record(tmp_path), provider, "relaxed", {"entry": {"type": "files", "url": "x", "name": "x"}}
        )


def _served_silicon(tmp_path: Path) -> tuple[dict[str, object], object]:
    """Return the POSCAR-stated served fields of silicon and the structure they came from."""

    import warnings

    atomistic = pytest.importorskip("httk.atomistic")
    import httk.core
    from httk.atomistic.entries.structures import StructureEntryProvider  # pyright: ignore[reportMissingImports]

    (tmp_path / "POSCAR").write_text(_SILICON, encoding="utf-8")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        structure = atomistic.UnitcellStructureView(httk.core.load(str(tmp_path / "POSCAR")))
    (served,) = StructureEntryProvider({"silicon": structure}).records("structures")
    fields = (
        "lattice_vectors",
        "dimension_types",
        "nperiodic_dimensions",
        "species",
        "species_at_sites",
        "cartesian_site_positions",
        "_httk_basis_precision",
        "_httk_coordinate_precision",
    )
    payload = json.loads(json.dumps({"type": "structures", **{name: served[name] for name in fields}}))
    return payload, structure


def test_a_served_entry_id_must_be_its_content_id(tmp_path: Path) -> None:
    payload, _structure = _served_silicon(tmp_path)
    provider = SimpleNamespace(outputs={"relaxed": {"role": "relaxed", "entry_type": "structures"}})
    entry = _resolve_executable_output(_record(tmp_path), provider, "relaxed", {"entry": payload})
    identified = {**payload, "id": content_id(entry)}
    assert content_id(_resolve_executable_output(_record(tmp_path), provider, "relaxed", {"entry": identified})) == (
        content_id(entry)
    )
    with pytest.raises(ValueError, match="entry output id 'other' does not match the constructed entry"):
        _resolve_executable_output(_record(tmp_path), provider, "relaxed", {"entry": {**payload, "id": "other"}})


def test_an_unrelated_output_ref_is_ignored_with_a_warning(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    payload, _structure = _served_silicon(tmp_path)
    ref = "https://example.org/types/structure"
    provider = SimpleNamespace(outputs={"relaxed": {"role": "relaxed", "entry_type": "structures", "ref": ref}})
    with caplog.at_level("WARNING", logger="httk.workflow.collecting"):
        _resolve_executable_output(_record(tmp_path), provider, "relaxed", {"entry": payload})
    assert [record.getMessage() for record in caplog.records if record.name == "httk.workflow.collecting"] == [
        f"output ref {ref!r} names no registered structures definition; resolving the entry by its type alone"
    ]


def test_records_and_runs_entries_are_built_by_their_from_obj(tmp_path: Path) -> None:
    import httk.core

    data = DataRecord.from_value("https://example.org/p", "p", 3)
    # Both build from a ``records`` mapping; the envelope's keys pick the one it fits.
    derived = httk.core.DerivedDataRecord.from_value("https://example.org/p", "https://example.org/mean", "p", 3)
    run = httk.core.Run(
        workflow_declaration_uri=None,
        workflow_definition_uri=None,
        inputs=(),
        artifacts=(),
        outputs=(),
        source_id="source",
        last_modified=None,
    )
    provider = SimpleNamespace(outputs={"data": {"role": "data"}, "run": {"role": "run"}})
    for role, value in (("data", data), ("data", derived), ("run", run)):
        emitted = json.loads(json.dumps({"type": value.type, **asdict(value)}))
        assert _resolve_executable_output(_record(tmp_path), provider, role, {"entry": emitted}) == value
    with pytest.raises(ValueError, match="'records' entry fits none of records .*core-data-record"):
        _resolve_executable_output(_record(tmp_path), provider, "data", {"entry": {"type": "records", "x": 1}})


def test_a_malformed_served_entry_degrades_only_its_job(
    campaign: tuple[Workspace, dict[str, str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace, _ = campaign
    payload, _structure = _served_silicon(tmp_path)
    source_record = next(iter(collecting_module.job_records(workspace)))
    workflow_id = "tests.collect.exec-structure"
    records = [
        replace(source_record, job_id=job_id, job={**source_record.job, "workflow": workflow_id})
        for job_id in ("good", "bad")
    ]
    package = tmp_path / "collector-package"
    package.mkdir()
    bad = {"type": "structures", "lattice_vectors": "x"}
    hook = _hook(
        package,
        f"import json, sys\ngood = {json.dumps(payload)!r}\nbad = {json.dumps(bad)!r}\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    if 'record' not in request: continue\n"
        "    job_id = request['record']['job_id']\n"
        "    entry = json.loads(good if job_id == 'good' else bad)\n"
        "    print(json.dumps({'job_id': job_id, 'outputs': {'relaxed': {'entry': entry}}}), flush=True)",
    )

    def prepared_records(
        _workspace: Workspace,
        *,
        states: Iterable[str],
        placement: str | PurePosixPath | None,
        on_skipped: Callable[[str], None] | None = None,
        jobs: Iterable[str] | None = None,
        steps: Iterable[str] | None = None,
    ) -> Iterator[JobRecord]:
        del states, placement, on_skipped, jobs, steps
        yield from records

    provider = WorkflowProvider(
        workflow_id=workflow_id,
        declarations={
            "workflow": {
                "$id": "https://example.test/workflows/exec-structure",
                "outputs": [{"name": "relaxed", "entry_type": "structures"}],
            }
        },
        directory=package,
        outputs={"relaxed": {"entry_type": "structures", "role": "relaxed"}},
        collector_exec=hook.name,
    )
    monkeypatch.setitem(scaffold_module._WORKFLOW_PROVIDERS, workflow_id, provider)
    monkeypatch.setattr(collecting_module, "job_records", prepared_records)
    good, degraded = collecting_module.collect(workspace)
    assert good.missing_collector is None and set(good.outputs) == {"relaxed"}
    assert degraded.outputs == {} and degraded.unfulfilled == ("relaxed",)
    assert degraded.missing_collector is not None
    assert ":bad: executable collector output failed:" in degraded.missing_collector, degraded.missing_collector
