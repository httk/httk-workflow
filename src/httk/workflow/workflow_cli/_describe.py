"""The workflow list, show, install, upgrade, uninstall, fetch and forget commands: a workspace's store and this machine.

``list``, ``show``, ``install``, ``upgrade`` and ``uninstall`` act on the store of installed
workflows (``workflows/<slug>--<h16>/``) of the workspace every command
defaults to (the enclosing workspace, this project's workspace, or the per-user
default); a ``REMOTE:WS`` workspace is reached through the remote's adapter.
``list --available`` and ``show`` of a workflow the workspace does not hold read
this machine's *httk* setup, and ``fetch``/``forget`` manage this machine's
cache of git workflows.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import IO, Any, cast

from httk.core.git_sources import GitUri, parse_git_uri

from .. import _fs, _kernel, _landing, _store
from .._durations import TIME_RESOURCES, format_duration
from .._manager_scheduling import bound_workflows, effective_workflow
from .._resource_model import format_domain, requirement_json, validate_requirement
from ..adapters import probe_remote_workspace, resolve_remote, run_adapter
from ..errors import ResolutionMiss
from ..introspection import iter_jobs, read_job, read_state
from ..models import BUDGET_LIMITS, WORKSPACE_DIRECTORY
from ..packages import installed_plugin_workflow_owners, installed_plugin_workflows
from ..registry import LOCAL_REMOTE, WorkspaceBinding, _existing_default_workspace
from ..scaffold import (
    ResolvedWorkflow,
    WorkflowProvider,
    _provider_resolution,
    describe_package_runner,
    describe_runner,
    registered_workflows,
    resolve_workflow,
    workflow_provider,
)
from ..seals import require_cli_modifiable
from ..workspace import Workspace
from ._common import (
    _ERRORS,
    _add_adapter_timeout,
    _add_by_path_argument,
    _by_path,
    _leaf,
    _modifiable,
    _remote_workspace_read,
    _resolve_binding,
)

WORKFLOW_DESCRIPTION_FORMAT = "httk-workflow-workflow-description"


def _manifest_step_drift(workflow: ResolvedWorkflow) -> str | None:
    """Return a warning when a directory package's runner describes other steps.

    Resolving a package trusts the manifest and never executes anything. Describe
    is a report, not a parser, so here — and only here — the directory package's
    runner entry, or its declared command, is run with ``--describe`` (which
    strips any surrounding attempt context) and its actual steps are compared to
    the manifest's. A disagreement is surfaced but does not change describe's
    exit status. A command that needs ``{artifacts}`` is not run: describe has no
    workspace build registration, just as a ``run`` bridge into artifacts could
    not describe itself.

    :param workflow: The resolved workflow to check.
    :return: A drift warning, or ``None`` when nothing can be compared or they agree.
    """

    if workflow.directory is None or workflow.language is not None or not workflow.runnable:
        return None
    try:
        if workflow.command is not None:
            described = describe_package_runner(workflow.directory)
        else:
            described = describe_runner(workflow.directory / workflow.entry)
    except (ValueError, OSError):
        # A runner that will not describe itself is not a steps disagreement;
        # describe stays a manifest report and leaves that to precheck/run.
        return None
    steps = described.get("steps")
    described_steps = [str(item) for item in steps] if isinstance(steps, list) else []
    if sorted(workflow.steps) == sorted(described_steps):  # order is not semantic; initial_step is separate
        return None
    return (
        f"the manifest declares steps {list(workflow.steps)} but the runner "
        f"{'command' if workflow.command is not None else 'entry'} "
        f"{list(workflow.command) if workflow.command is not None else repr(workflow.entry)} describes {described_steps}"
    )


def _source_kind(target: str, workflow: ResolvedWorkflow) -> str:
    from .._pip_repositories import _pip_provider

    if (workflow.registration_id or "").startswith("git+"):
        return "pip" if _pip_provider(workflow.workflow_id) is not None else "installed"
    provider = workflow_provider(target)
    if provider is not None:
        return "registered-directory" if provider.directory is not None else "installed-package"
    return "directory" if workflow.directory is not None else "file"


def _input_document(workflow: ResolvedWorkflow) -> dict[str, dict[str, object]]:
    result: dict[str, dict[str, object]] = {}
    declaration = workflow.declarations.get("workflow", {})
    declared = declaration.get("inputs", []) if isinstance(declaration, Mapping) else []
    declared_inputs = [entry for entry in declared if isinstance(entry, Mapping)] if isinstance(declared, list) else []
    for name, destination in workflow.inputs.items():
        metadata = workflow._input_metadata.get(name, {})
        entry: dict[str, object] = {
            "destination": destination if destination is not None else "consumed by the instantiate hook"
        }
        for key in ("entry_type", "role", "description"):
            if key in metadata:
                entry[key] = metadata[key]
        if not any(key in metadata for key in ("entry_type", "role", "description")) and len(declared_inputs) == len(
            workflow.inputs
        ):
            declared_entry = declared_inputs[list(workflow.inputs).index(name)]
            if isinstance(declared_entry.get("entry_type"), str):
                entry["entry_type"] = declared_entry["entry_type"]
            if isinstance(declared_entry.get("name"), str):
                entry["role"] = declared_entry["name"]
            if isinstance(declared_entry.get("description"), str):
                entry["description"] = declared_entry["description"]
        result[name] = entry
    return result


def _output_document(workflow: ResolvedWorkflow) -> dict[str, dict[str, object]]:
    result: dict[str, dict[str, object]] = {}
    metadata_items: list[tuple[str, Mapping[str, object]]] = list(workflow.outputs.items())
    if not workflow.outputs:
        declaration = workflow.declarations.get("workflow", {})
        raw = declaration.get("outputs", []) if isinstance(declaration, Mapping) else []
        if isinstance(raw, list):
            for entry in raw:
                if isinstance(entry, Mapping) and isinstance(entry.get("name"), str):
                    metadata_items.append(
                        (str(entry["name"]), {key: value for key, value in entry.items() if key != "name"})
                    )
    for name, metadata in metadata_items:
        role = str(metadata.get("role", name))
        entry = {key: value for key, value in metadata.items() if key != "role"}
        entry["role"] = role
        result[role] = entry
    return result


def _declaration_document(workflow: ResolvedWorkflow) -> dict[str, object]:
    document = workflow.declarations.get("workflow")
    if document is None:
        return {"present": False, "id": None, "origin": "none"}
    if workflow.directory is not None:
        origin = "external declaration file" if workflow.declaration_file is not None else "generated from manifest"
    else:
        origin = "declared"
    return {"present": True, "id": document.get("$id"), "origin": origin}


def _calls_document(workflow: ResolvedWorkflow) -> dict[str, object]:
    """Return the fixed calls and the call slots, each slot with a summary of its interface."""

    slots: dict[str, object] = {}
    for alias, slot in (workflow.slots or {}).items():
        interface = {key: slot.interface[key] for key in ("$id", "title") if key in slot.interface}
        for kind, keys in (
            ("inputs", ("name", "entry_type", "ref")),
            ("outputs", ("name", "entry_type", "ref", "product_of")),
        ):
            entries = cast(list[Mapping[str, object]], slot.interface[kind])
            interface[kind] = [{key: entry[key] for key in keys} for entry in entries]
        slots[alias] = {
            "description": slot.description,
            "default": slot.default,
            "default_parameters": None if slot.default_parameters is None else dict(slot.default_parameters),
            "interface": interface,
        }
    return {"fixed": dict(workflow.calls or {}), "slots": slots}


def _workflow_description(target: str, format: str | None = None) -> dict[str, object]:
    from .._pip_repositories import _pip_owner

    workflow = resolve_workflow(target, format=format)
    source = workflow.directory if workflow.directory is not None else workflow.source
    source_document: dict[str, object] = {"kind": _source_kind(target, workflow), "path": str(source)}
    if source_document["kind"] in {"installed", "pip"}:
        uri = parse_git_uri(workflow.workflow_id)
        source_document.update(uri=workflow.workflow_id, commit=uri.ref, name=workflow.name)
    if source_document["kind"] == "pip":
        source_document["distribution"] = _pip_owner(workflow.workflow_id)
    return _description(workflow, source_document)


def _installed_description(installed: _store.Installed) -> dict[str, object]:
    """Describe one installation of a workspace's store."""

    source = {"kind": "workspace", "path": str(installed.package), **_installed_row(installed)}
    return _description(_provider_resolution(installed.provider()), source)


def _description(workflow: ResolvedWorkflow, source_document: Mapping[str, object]) -> dict[str, object]:
    return {
        "format": WORKFLOW_DESCRIPTION_FORMAT,
        "format_version": 2,
        "workflow": workflow.workflow_id,
        "alias": workflow.alias,
        "source": source_document,
        "summary": workflow.summary,
        "description": workflow.summary,
        "steps": [{"name": step, "initial": step == workflow.initial_step} for step in workflow.steps],
        "manifest_step_drift": _manifest_step_drift(workflow),
        "initial_step": workflow.initial_step,
        "resources": _requirement_json(workflow.resources),
        "step_resources": {step: _requirement_json(resources) for step, resources in workflow.step_resources.items()},
        # Only when set: the default keeps the description of a workflow that predates the setting.
        **({} if workflow.reselect_resources else {"reselect_resources": False}),
        "retry_policy": (
            None
            if workflow.retry_policy is None
            else {
                **{
                    name: getattr(workflow.retry_policy, name)
                    for name in BUDGET_LIMITS
                    if getattr(workflow.retry_policy, name) is not None
                },
                "retry_on": sorted(workflow.retry_policy.retry_on),
            }
        ),
        "build": (
            {
                "present": True,
                "command": workflow.build.command,
                "platform": workflow.build.platform,
                "artifacts": list(workflow.build.artifacts),
            }
            if workflow.build is not None
            else {"present": False}
        ),
        "inputs": _input_document(workflow),
        "parameters": {name: dict(metadata) for name, metadata in workflow.parameters.items()},
        "environment": {name: dict(metadata) for name, metadata in workflow.environment.items()},
        "settings": list(workflow.settings),
        "outputs": _output_document(workflow),
        "postprocess": {
            name: {**script, "outputs": script.get("outputs")} for name, script in workflow.postprocess_scripts.items()
        },
        "references": {label: dict(table) for label, table in workflow.references.items()},
        "calls": _calls_document(workflow),
        "declaration": _declaration_document(workflow),
        "recognize": (
            None
            if workflow.recognize is None
            else {
                "file": workflow.recognize.file,
                "priority": workflow.recognize.priority,
                "requires": list(workflow.recognize.requires),
            }
        ),
        "hooks": {
            "instantiate": {
                "present": workflow.instantiate or workflow.instantiate_file is not None,
                "file": workflow.instantiate_file,
                "kind": (
                    "executable"
                    if workflow.instantiate_exec is not None
                    else "python"
                    if workflow.instantiate_file is not None
                    else None
                ),
                "packaged": workflow.packaged is not None,
            },
            "collect": {
                "present": workflow.collect_file is not None or workflow.collector is not None,
                "file": workflow.collect_file,
                "kind": (
                    "executable"
                    if workflow.collector_exec is not None
                    else "python"
                    if workflow.collect_file is not None
                    else None
                ),
                "packaged": workflow.packaged is not None,
            },
        },
    }


def _value(value: object) -> str:
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True)


def _requirement_json(requirement: Mapping[str, object] | Sequence[Mapping[str, object]]) -> object:
    """Return one requirement, a mapping or a list of alternatives, as plain JSON (a domain as ``[min, max]``
    lists)."""

    return requirement_json(validate_requirement(requirement, "resources"))


def _resources_text(resources: Any) -> object:
    """Return one requirement for display: time labels as Slurm durations, domains as text (``"8-16,32-"``), and a
    list of alternatives as a list."""

    if isinstance(resources, list):
        return [_resources_text(item) for item in resources]
    return {
        name: format_duration(value)
        if name in TIME_RESOURCES
        else format_domain(value if isinstance(value, int) else tuple(tuple(pair) for pair in value))
        for name, value in resources.items()
    }


def _calls_text(calls: Any) -> list[str]:
    """Render the fixed calls and the call slots, one line per call and per slot entry."""

    if not isinstance(calls, Mapping) or not (calls["fixed"] or calls["slots"]):
        return ["calls: -"]
    lines = ["calls:"]
    lines.extend(f"  {alias}: {reference}" for alias, reference in calls["fixed"].items())
    for alias, slot in calls["slots"].items():
        interface = slot["interface"]
        name = interface.get("title") or interface.get("$id")
        lines.append(
            f"  {alias}: slot{f' {name!r}' if name else ''}, default={slot['default'] or '-'}"
            + (f" — {slot['description']}" if slot["description"] else "")
        )
        if slot.get("default_parameters"):
            lines.append(f"    default parameters: {_value(slot['default_parameters'])}")
        lines.extend(f"    in {entry['name']}: {entry['entry_type']} {entry['ref']}" for entry in interface["inputs"])
        lines.extend(
            f"    out {entry['name']}: {entry['entry_type']} {entry['ref']} (product_of {entry['product_of']})"
            for entry in interface["outputs"]
        )
    return lines


def _render_text(description: Mapping[str, object]) -> str:
    build = description["build"]
    assert isinstance(build, Mapping)
    build_line = (
        f"build: yes (command={build['command']}, platform={build['platform'] or '-'}, "
        f"artifacts={_value(build['artifacts'])})"
        if build["present"]
        else "build: no"
    )
    step_resources = description["step_resources"]
    assert isinstance(step_resources, Mapping)
    lines = [
        (
            f"described from: workspace {description['workspace']}"
            if description.get("described_from") == "workspace"
            else "described from: this machine"
        ),
        f"workflow: {description['workflow']}",
        f"alias: {description['alias'] or '-'}",
    ]
    source = description["source"]
    assert isinstance(source, Mapping)
    if source["kind"] == "installed":
        lines.append(f"source: installed {source['uri']} ({source['path']})")
    elif source["kind"] == "pip":
        lines.append(f"source: pip {source['distribution']} {source['uri']} ({source['path']})")
    elif source["kind"] == "workspace":
        lines.append(f"source: workspace installation {source['id']} of {source['source']} ({source['path']})")
    else:
        lines.append(f"source: {source['kind']} ({source['path']})")
    lines.extend(
        [
            f"summary: {description['summary'] or '-'}",
            build_line,
            f"resources: {_value(_resources_text(description['resources']))}" if description["resources"] else "",
            (
                f"step_resources: {_value({step: _resources_text(value) for step, value in step_resources.items()})}"
                if step_resources
                else ""
            ),
            f"retry_policy: {_value(description['retry_policy'])}" if description["retry_policy"] else "",
            "reselect_resources: false" if description.get("reselect_resources") is False else "",
            "steps:",
        ]
    )
    lines = [line for line in lines if line]
    recognize = description.get("recognize")
    if isinstance(recognize, Mapping):
        lines.append(
            f"recognize: collector only, never run (file={recognize['file']}, "
            f"priority={recognize['priority']}, requires={_value(recognize['requires'])})"
        )
    steps = description["steps"]
    assert isinstance(steps, list)
    for step in steps:
        assert isinstance(step, Mapping)
        lines.append(f"  {'*' if step['initial'] else '-'} {step['name']}")
    drift = description.get("manifest_step_drift")
    if isinstance(drift, str) and drift:
        lines.append(f"WARNING: step drift: {drift}")
    settings = description["settings"]
    for title, key in (
        ("inputs", "inputs"),
        ("parameters", "parameters"),
        ("environment", "environment"),
        ("outputs", "outputs"),
    ):
        if key == "outputs" and isinstance(settings, list) and settings:
            lines.append(f"settings: {', '.join(settings)}")
        lines.append(f"{title}:")
        values = description[key]
        assert isinstance(values, Mapping)
        if not values:
            lines.append("  -")
            continue
        for name, value in values.items():
            assert isinstance(value, Mapping)
            if key == "environment":
                value = {
                    field: value[field] for field in ("type", "setting", "default", "description") if field in value
                }
            details = ", ".join(f"{field}={_value(item)}" for field, item in value.items())
            lines.append(f"  {name}: {details}")
    lines.append("postprocess scripts:")
    scripts = description["postprocess"]
    assert isinstance(scripts, Mapping)
    if not scripts:
        lines.append("  -")
    for name, value in scripts.items():
        assert isinstance(value, Mapping)
        details = f"{name}: {value['file']}"
        if value["description"]:
            details += f" — {value['description']}"
        if value["outputs"] is not None:
            details += f" (outputs: {', '.join(value['outputs']) or '-'})"
        lines.append(f"  {details}")
    lines.append("references:")
    references = description["references"]
    assert isinstance(references, Mapping)
    if not references:
        lines.append("  -")
    for label, value in references.items():
        assert isinstance(value, Mapping)
        details = " — ".join(str(part) for part in (value.get("doi") or value.get("url"), value.get("title")) if part)
        lines.append(f"  {label}: {details}")
    lines.extend(_calls_text(description.get("calls")))
    declaration = description["declaration"]
    assert isinstance(declaration, Mapping)
    lines.append(f"declaration: {declaration['origin']} ({declaration['id'] or 'no $id'})")
    hooks = description["hooks"]
    assert isinstance(hooks, Mapping)
    for name in ("instantiate", "collect"):
        hook = hooks[name]
        assert isinstance(hook, Mapping)
        location = f" ({hook['file']})" if hook["file"] else ""
        kind = f", kind={hook['kind']}" if hook.get("kind") else ""
        lines.append(f"{name} hook: {'yes' if hook['present'] else 'no'}{location}{kind}")
    return "\n".join(lines)


_WORKFLOW_COMMAND = ("httk", "workflow")


@contextlib.contextmanager
def _stdout_to_stderr(enabled: bool) -> Iterator[None]:
    """Send what a build prints (it inherits standard output) to standard error, keeping JSON output clean."""

    if not enabled:
        yield
        return
    sys.stdout.flush()
    saved = os.dup(1)
    os.dup2(2, 1)
    try:
        yield
    finally:
        sys.stdout.flush()
        os.dup2(saved, 1)
        os.close(saved)


def _installed_row(installed: _store.Installed) -> dict[str, object]:
    record = installed.record
    builds = installed.directory / "builds"
    return {
        "id": installed.id,
        "name": installed.name,
        "source": record.get("source"),
        "reference": record.get("reference"),
        "tracks": record.get("tracks"),
        "tree_sha256": record.get("tree_sha256"),
        "installed_at": record.get("installed_at"),
        "builds": sorted(path.parent.name for path in builds.glob("*/build.json")),
    }


def _selector(row: Mapping[str, object]) -> str:
    return f"{row['name']}@{row['reference']}" if row.get("reference") else str(row["name"])


def _remote_relay(binding: WorkspaceBinding, context: Any, arguments: argparse.Namespace, verb: str, *tail: str) -> int:
    """Run ``httk workflow VERB … --workspace NAME`` on the remote that holds the workspace."""

    flags = [flag for flag in ("--json", "--check") if getattr(arguments, flag.lstrip("-"), False)]
    return _remote_workspace_read(
        binding,
        context,
        (*_WORKFLOW_COMMAND, verb),
        arguments,
        tail=(*flags, *tail, "--workspace"),
        unwrap_json_array=False,
    )


def _existing_binding(
    arguments: argparse.Namespace, context: Any
) -> tuple[WorkspaceBinding | None, Path | None] | None:
    """Resolve the workspace like every command, but never create the per-user default: ``None`` when none exists.

    The inspection commands (``list``, ``show``) use this, so that a fresh machine is left untouched.

    :param arguments: The parsed arguments, with ``workspace``.
    :param context: The invocation context.
    :return: ``(binding, path)`` as :func:`_resolve_binding` returns it, or ``None``.
    :raises httk.workflow.errors.ResolutionMiss: If a named or recorded default workspace does not resolve.
    """

    if arguments.workspace is not None or _by_path(arguments):
        return _resolve_binding(arguments, context)
    discovered = Workspace.discover(context.cwd)
    if discovered is not None:
        return None, discovered
    binding = _existing_default_workspace(context.cwd)
    if binding is None:
        return None
    if binding.remote == LOCAL_REMOTE:
        assert binding.path is not None
        return binding, Path(binding.path)
    return binding, None


def _print_rows(rows: Sequence[Mapping[str, object]], arguments: argparse.Namespace, text: Any) -> None:
    if arguments.json:
        print(json.dumps(list(rows), indent=2, sort_keys=True))
    else:
        for row in rows:
            print(text(row))


def handle_workflow_show(arguments: argparse.Namespace, context: Any) -> int:
    """Describe each target's installation in the workspace, else the target as resolved on this machine.

    Nothing is changed or created. Without ``--workspace``, the workspace is the enclosing one, the project's
    default, or an existing per-user default; when there is none, every target is left to this machine. Each
    description names where it came from (``described_from``).

    :param arguments: The parsed ``show`` arguments.
    :param context: The invocation context.
    :return: The process exit status.
    """

    try:
        resolved = _existing_binding(arguments, context)
    except ResolutionMiss:
        if arguments.workspace is not None:
            raise
        resolved = None
    binding, root = resolved or (None, None)
    if root is None and binding is not None:
        format_flags = () if arguments.format is None else ("--language", arguments.format)
        return _remote_relay(binding, context, arguments, "show", *format_flags, *arguments.targets)
    workspace = None if root is None else Workspace(root)
    label = None if root is None else binding.name if binding is not None else str(root)
    descriptions: list[dict[str, object]] = []
    failed = False
    for target in arguments.targets:
        try:
            installed = None if workspace is None else _store.lookup(workspace, target)
            if installed is None:
                description = {
                    **_workflow_description(target, arguments.format),
                    "described_from": "machine",
                    "workspace": None,
                }
            elif arguments.format is not None:
                raise ValueError(
                    "--language describes a bare document on this machine; an installation names its language"
                )
            else:
                description = {**_installed_description(installed), "described_from": "workspace", "workspace": label}
        except (OSError, ValueError, RuntimeError) as exc:
            failed = True
            print(f"{target}: {exc}", file=sys.stderr)
            continue
        descriptions.append(description)
        if not arguments.json:
            print(f"{target}:")
            print(_render_text(description))
    if arguments.json:
        print(json.dumps(descriptions, indent=2, sort_keys=True))
    return 1 if failed else 0


def handle_workflow_list(arguments: argparse.Namespace, context: Any) -> int:
    """List the workflows installed in the workspace, or with ``--available`` the workflows of this machine.

    The ``--available`` listing is the union a workflow name resolves against:
    the workflows ``register_workflow`` added in this process, the workflows
    installed plugins bundle, the workflows of pip-installed workflow
    repositories, then fetched git workflows by short name.

    :param arguments: The parsed ``list`` arguments.
    :param context: The invocation context.
    :return: The process exit status.
    """

    if arguments.available:
        if arguments.workspace is not None:
            raise ValueError("--available lists this machine's workflows and takes no --workspace")
        return _list_this_machine(arguments)
    hint = (
        "list this machine's workflows with httk workflow list --available, or create one with httk workspace init PATH"
    )
    try:
        resolved = _existing_binding(arguments, context)
    except ResolutionMiss as exc:
        if arguments.workspace is not None:
            raise
        raise ValueError(f"no workspace to list: {exc}; {hint}") from exc
    if resolved is None:
        raise ValueError(f"no workspace to list; {hint}")
    binding, root = resolved
    if root is None:
        assert binding is not None
        return _remote_relay(binding, context, arguments, "list")
    installations = _store.list_installed(Workspace(root))
    rows = [_installed_row(installed) for installed in installations]
    if not rows and not arguments.json:
        print(f"no workflows installed in {root}")
    # A recorded tag or branch shows as the NAME@REF selector of that installation.
    _print_rows(rows, arguments, lambda row: f"{row['id']}\t{_selector(row)}\t{row['source']}")
    return 0


def _list_this_machine(arguments: argparse.Namespace) -> int:
    """List the workflows a name selects on this machine."""

    from .._pip_repositories import _pip_names, _pip_owner, _pip_tag_uris

    plugin_providers = installed_plugin_workflows()
    owners = installed_plugin_workflow_owners()
    pip_winners = _pip_names()[0]
    rows: list[dict[str, object]] = []
    for workflow_id in registered_workflows():
        provider = workflow_provider(workflow_id)
        # A plugin-sourced id resolves to the very provider the plugin discovery
        # holds; an in-process registration of the same id shadows it, so an
        # identity check — not mere membership — decides the source.
        is_plugin = provider is not None and provider is plugin_providers.get(workflow_id)
        owner = owners.get(workflow_id) if is_plugin else None
        is_installed = provider is not None and provider.definition_uri is not None
        row_source: dict[str, object] = {
            "kind": "plugin" if is_plugin else "installed" if is_installed else "registered",
            "plugin": owner,
        }
        if provider is not None and is_installed:
            row_source["uri"] = provider.workflow_id
        if provider is not None and provider is pip_winners.get(workflow_id):
            row_source = {
                "kind": "pip",
                "distribution": _pip_owner(provider.workflow_id),
                "uri": provider.workflow_id,
                "tags": _pip_tag_uris(provider.workflow_id),
            }
        rows.append(
            {
                "workflow": workflow_id,
                "alias": provider.alias if provider is not None else None,
                "source": row_source,
                "summary": (provider.summary or None) if provider is not None else None,
            }
        )
    if arguments.json:
        print(json.dumps(rows, indent=2, sort_keys=True))
        return 0
    if not rows:
        print("no workflows registered")
        return 0
    for row in rows:
        source = row["source"]
        assert isinstance(source, dict)
        source_text = (
            f"plugin {source['plugin']}"
            if source["kind"] == "plugin"
            else f"pip {source['distribution']} {source['uri']}"
            if source["kind"] == "pip"
            else f"installed {source['uri']}"
            if source["kind"] == "installed"
            else "registered"
        )
        print(f"{row['workflow']}\t{row['alias'] or '-'}\t{source_text}\t{row['summary'] or '-'}")
    return 0


def handle_workflow_fetch(arguments: argparse.Namespace, context: Any) -> int:
    """Fetch git workflows into this machine's cache, without a workspace.

    :param arguments: The parsed ``fetch`` arguments.
    :param context: The invocation context.
    :return: The process exit status.
    """

    from ..git_workflows import fetch_workflows

    rows: list[dict[str, object]] = []
    failed = False
    for target in arguments.sources:
        try:
            if not target.startswith("git+"):
                raise ValueError(
                    "fetch takes a git+https://HOST/PATH[@REF][#SUBDIR] URI; install a package, runner file or "
                    "document into a workspace with httk workflow install"
                )
            providers = fetch_workflows(target)
        except (OSError, ValueError) as exc:
            failed = True
            print(f"{target}: {exc}", file=sys.stderr)
            continue
        for provider in providers:
            rows.append({"uri": provider.workflow_id, "name": provider.name, "alias": provider.alias})
            if not arguments.json:
                print(f"{provider.workflow_id}\t{provider.name}")
    if arguments.json:
        print(json.dumps(rows, indent=2, sort_keys=True))
    return 1 if failed else 0


def _consume(workspace: Workspace, source: str) -> None:
    """Remove a remote install's pushed copy, ``tmp/push.<hex>/<name>`` of this workspace, and nothing else."""

    parent = Path(source).resolve().parent
    tmp = (workspace.control / "tmp").resolve()
    if parent.parent != tmp or not parent.name.startswith("push."):
        raise ValueError(f"--consume removes only a pushed copy below {tmp}/push.*: {source}")
    _fs.discard(_fs.loc(parent), trash_dir=tmp, durable=workspace.durable)


def _install_targets(source: str) -> tuple[list[str], dict[str, WorkflowProvider] | None]:
    """Return what one install source installs, and for a git source the fetched providers by id, name and alias.

    The store installs those providers as fetched (with a plugin's merged ``requires``), and calls among
    them bind to each other.
    """

    from ..git_workflows import fetch_workflows

    if not source.startswith("git+"):
        return [source], None
    providers = fetch_workflows(source)
    siblings: dict[str, WorkflowProvider] = {}
    for provider in providers:
        for key in (provider.workflow_id, provider.name, provider.alias):
            if key is None:
                continue
            other = siblings.setdefault(key, provider)
            if other.workflow_id != provider.workflow_id:
                raise ValueError(
                    f"workflows {other.workflow_id} and {provider.workflow_id} both claim the name {key!r}"
                )
    return [provider.workflow_id for provider in providers], siblings


def install_copies(
    workspace: Workspace,
    *,
    stream: IO[bytes] | None = None,
    source_label: str | None = None,
    build: bool = False,
    also_build: Sequence[str] = (),
    finish: Callable[[], object] | None = None,
    progress: _landing.Progress | None = None,
) -> tuple[dict[str, object], int]:
    """Install copied store entries under their recorded ids, and build: the transfer session's ``install`` op.

    Each entry yields a row ``{"directory", "id", "status"}``, in order, with status ``installed``, ``present``
    (that id with the same tree), ``mismatch`` (that id with another tree, left as it is), ``refused`` (with
    ``reason``, and ``id`` null) or ``failed`` (it could not be made durable); all but a refused or failed row tell
    whether the installation has a ``[workflow.build]`` (``build``). With *build*, each row ``installed`` here with a
    ``[workflow.build]`` is built, adding ``build_status`` to every row (``built``, ``failed`` with
    ``build_reason``, or null when not built); *also_build* ids, installations already here, are built and reported
    as ``built``: ``[{"id", "status", "reason"?}]``. A failed build leaves the installation in place. A build's own
    output goes to standard error.

    The entries arrive as one tar stream (*stream*), extracted into a fresh ``tmp/push.<hex>/`` (which
    ``workspace gc`` sweeps) and always discarded afterwards. Without a stream, only the *also_build* ids are built:
    ``{"workflows": [], "built": [...]}``.

    Nothing is installed when this raises before its first install (*progress* is told ``install`` once the
    command's owner is registered); an error after that leaves the owner for recovery.

    :param workspace: The workspace to install into.
    :param stream: The binary tar stream of the entries.
    :param source_label: How the installations record their source.
    :param build: Build what this installed.
    :param also_build: Installed ids to build.
    :param finish: See :func:`httk.workflow._landing.receive_tar`.
    :param progress: Told the phases of :func:`httk.workflow._landing.receive_tar`, then ``install`` with the entries
        done, then ``build`` before the builds.
    :return: The document ``{"workflows": rows}`` (with ``"built"`` when *also_build* is given) and the exit status:
        1 when an entry or a build failed, else 0.
    """

    label = source_label or "a copied store entry"
    rows: list[dict[str, object]] = []
    built: list[dict[str, object]] = []
    landing = workspace.control / "tmp" / f"push.{uuid.uuid4().hex}"
    entries: list[str] = []
    try:
        require_cli_modifiable(workspace)
        if stream is not None:
            received = _landing.receive_tar(
                workspace,
                landing,
                stream,
                finish=finish,
                progress=progress,
            )
            entries = [str(landing / name) for name in received]
        with _kernel.register_owner(
            workspace, kind="cli", label="workflow install", allocation=None, advertised={}
        ) as owner:
            if progress is not None:
                progress("install", 0)
            for directory in entries:
                row: dict[str, object] = {"directory": directory}
                try:
                    status, installed = _store.install_copy(
                        workspace, owner, Path(directory).absolute(), source_label=label
                    )
                    row.update(id=installed.id, status=status, build=installed.record.get("build") is True)
                except _fs.SyncFailed as exc:
                    # Not a verdict on the copy: it could not be made durable, so nothing was installed.
                    row.update(id=None, status="failed", reason=str(exc))
                except _ERRORS as exc:
                    row.update(id=None, status="refused", reason=str(exc))
                rows.append(row)
                if progress is not None:
                    progress("install", len(rows))
            if progress is not None:
                progress("build", None)
            for row in rows if build else ():
                reason = None
                attempted = row["status"] == "installed" and row["build"] is True
                if attempted:
                    reason = _build_reason(workspace, owner, str(row["id"]))
                row["build_status"] = ("failed" if reason else "built") if attempted else None
                if reason is not None:
                    row["build_reason"] = reason
            for workflow_id in also_build:
                reason = _build_reason(workspace, owner, workflow_id)
                outcome: dict[str, object] = {"id": workflow_id, "status": "failed" if reason else "built"}
                built.append(outcome if reason is None else {**outcome, "reason": reason})
        document: dict[str, object] = {"workflows": rows}
        if also_build:
            document["built"] = built
    finally:
        if stream is not None:
            _fs.discard(_fs.loc(landing), trash_dir=workspace.control / "tmp", durable=workspace.durable)
    failed = any(row["status"] in ("refused", "failed") or row.get("build_status") == "failed" for row in rows)
    return document, 1 if failed or any(entry["status"] == "failed" for entry in built) else 0


def _build_reason(workspace: Workspace, owner: _kernel.Owner, workflow_id: str) -> str | None:
    """Build one installed workflow, its output kept off standard output: why it failed, or ``None``."""

    try:
        with _stdout_to_stderr(True):
            _store.build(workspace, owner, workflow_id)
    except _ERRORS as exc:
        return str(exc)
    return None


def handle_workflow_install(arguments: argparse.Namespace, context: Any) -> int:
    """Install workflows into the workspace's store."""

    try:
        binding, root = _resolve_binding(arguments, context)
    except ResolutionMiss as exc:
        if arguments.workspace is not None:
            raise
        raise ValueError(
            f"no workspace to install into: {exc}; fetch git workflows into this machine's cache with "
            "httk workflow fetch URI, or create a workspace with httk workspace init PATH"
        ) from exc
    if root is None:
        assert binding is not None
        return _install_remote(binding, context, arguments)
    workspace = _modifiable(arguments, context, action="install workflows into it")
    rows: list[dict[str, object]] = []
    done: list[_store.Installed] = []
    failed = False
    with _kernel.register_owner(
        workspace, kind="cli", label="workflow install", allocation=None, advertised={}
    ) as owner:
        present = {installed.id for installed in _store.list_installed(workspace)}
        for source in arguments.sources:
            try:
                # The members are installed by pinned id: the tag or branch given here is recorded for NAME@REF,
                # and the URI given here (a remote's client sends it with --tracks) is what workflow upgrade installs.
                tracks = _tracks_option(arguments, source) or _store.tracked_uri(source)
                reference = _store._git_reference(tracks or source)
                targets, siblings = _install_targets(source)
                for target in targets:  # a plugin root's members; stop at the first failure
                    with _stdout_to_stderr(arguments.json):
                        installed = _store.install(
                            workspace,
                            owner,
                            target,
                            calls=not arguments.no_calls,
                            build=not arguments.no_build,
                            language=arguments.format,
                            siblings=siblings,
                            reference=reference,
                            tracks=tracks,
                        )
                    rows.append(_installed_row(installed))
                    done.append(installed)
                    if installed.id in present:
                        _warn_reinstalled(workspace, installed.id)
            except _ERRORS as exc:
                failed = True
                print(f"{source}: {exc}", file=sys.stderr)
            finally:
                if arguments.consume:
                    _consume(workspace, source)
    # After every source, so a default installed by a later one gets no notice.
    for installed in done:
        for notice in _store.slot_default_notices(workspace, installed):
            print(f"notice: {notice}", file=sys.stderr)
    _print_rows(rows, arguments, lambda row: f"{row['id']}\t{row['name']}")
    return 1 if failed else 0


def _tracks_option(arguments: argparse.Namespace, source: str) -> str | None:
    """Return the checked ``--tracks`` URI a remote's client sends with the pinned git source it resolved."""

    if arguments.tracks is None:
        return None
    tracks = _store.tracked_uri(arguments.tracks)
    pinned = parse_git_uri(source) if source.startswith("git+") else None
    tracked = None if tracks is None else parse_git_uri(tracks)
    if (
        tracked is None
        or pinned is None
        or not pinned.pinned
        or (pinned.repository, pinned.subdir) != (tracked.repository, tracked.subdir)
    ):
        raise ValueError(f"--tracks {arguments.tracks} does not name a branch or tag of the pinned source {source}")
    return tracks


_UNTRACKED = (
    "tracks no branch or tag: it was installed from a commit, a package directory, a file or a workflow name, "
    "as a call of another workflow, or as a copy from another workspace; install it again by its git URI to track one"
)


def handle_workflow_upgrade(arguments: argparse.Namespace, context: Any) -> int:
    """Install again the git URI each tracking installation of the workspace was installed from.

    :param arguments: The parsed ``upgrade`` arguments.
    :param context: The invocation context.
    :return: The process exit status.
    """

    binding, root = _resolve_binding(arguments, context)
    if root is None:
        assert binding is not None
        # The remote resolves the tracked URIs itself, as it fetches the pinned URIs of an install.
        flags = [flag for flag in ("--no-calls", "--no-build") if getattr(arguments, flag[2:].replace("-", "_"))]
        return _remote_relay(binding, context, arguments, "upgrade", *flags, *arguments.selectors)
    workspace = _modifiable(arguments, context, action="upgrade workflows in it")
    installations = _store.list_installed(workspace)
    failed = False
    chosen: list[_store.Installed] = []
    for selector in arguments.selectors:
        found = _store.lookup(workspace, selector)
        # A short name or NAME@REF selects every installation of it that tracks a URI, not only the newest.
        tracking = [
            other
            for other in ([found] if found is not None and found.name != selector else [])
            + _store._candidates(installations, selector)
            if isinstance(other.record.get("tracks"), str)
        ]
        if not tracking:
            failed = True
            print(f"{selector}: {'is not installed' if found is None else f'{found.id} {_UNTRACKED}'}", file=sys.stderr)
        chosen.extend(tracking)
    if not arguments.selectors:
        chosen = [found for found in installations if isinstance(found.record.get("tracks"), str)]
        # A call is upgraded with its caller, whose new version binds its calls anew.
        called = {
            callee
            for found in installations
            if isinstance(calls := found.record.get("calls"), dict)
            for callee in calls.values()
        }
        untracked = [found.id for found in installations if found not in chosen and found.id not in called]
        if untracked:
            shown = ", ".join(untracked[:10]) + (f" and {len(untracked) - 10} more" if len(untracked) > 10 else "")
            print(f"notice: left as installed: {shown}; each {_UNTRACKED}", file=sys.stderr)
    # One install per tracked URI, in the order of its newest installation, so the short names keep their order.
    order: dict[str, tuple[float, str]] = {}
    for found in chosen:
        uri = cast(str, found.record["tracks"])
        order[uri] = max(order.get(uri, _store._installed_order(found)), _store._installed_order(found))
    before = {found.id: found.record.get("installed_at") for found in installations}
    rows: list[dict[str, object]] = []
    done: list[_store.Installed] = []
    warned: set[str] = set()
    with _kernel.register_owner(
        workspace, kind="cli", label="workflow upgrade", allocation=None, advertised={}
    ) as owner:
        for uri in sorted(order, key=order.__getitem__):
            try:
                targets, siblings = _install_targets(uri)
                for target in targets:  # a plugin root's members; stop at the first failure
                    with _stdout_to_stderr(arguments.json):
                        installed = _store.install(
                            workspace,
                            owner,
                            target,
                            calls=not arguments.no_calls,
                            build=not arguments.no_build,
                            siblings=siblings,
                            reference=_store._git_reference(uri),
                            tracks=uri,
                            upgrade=True,
                        )
                    unchanged = before.get(installed.id) == installed.record.get("installed_at")
                    if not unchanged and installed.id in before and installed.id not in warned:
                        warned.add(installed.id)
                        _warn_reinstalled(workspace, installed.id)
                    if all(row["id"] != installed.id for row in rows):  # several URIs may resolve to one commit
                        rows.append({**_installed_row(installed), "status": "unchanged" if unchanged else "installed"})
                        done.append(installed)
            except _ERRORS as exc:
                failed = True
                print(f"{uri}: {exc}", file=sys.stderr)
    for installed in done:
        for notice in _store.slot_default_notices(workspace, installed):
            print(f"notice: {notice}", file=sys.stderr)
    _print_rows(rows, arguments, lambda row: f"{row['id']}\t{row['name']}\t{row['status']}")
    return 1 if failed else 0


def _push_source(source: str) -> str | Path:
    """Resolve an install source here: the pinned git URI the remote installs, or the local tree or file to push."""

    from ..git_workflows import fetch_workflows

    path = Path(source).expanduser()
    if path.exists():
        return path.resolve()
    if source.startswith("git+"):
        # The source itself, pinned: the remote expands a plugin root with the same sibling binding.
        pinned = parse_git_uri(fetch_workflows(source)[0].workflow_id)
        return str(GitUri(pinned.repository, pinned.ref, parse_git_uri(source).subdir))
    provider = workflow_provider(source)
    if provider is None:
        raise ValueError(f"no workflow package, git URI, runner file or known workflow name: {source!r}")
    if provider.definition_uri is not None:
        return provider.definition_uri
    if provider.directory is None:
        raise ValueError(f"workflow {source!r} is registered in-process only and cannot be installed")
    return provider.directory


def _install_remote(binding: WorkspaceBinding, context: Any, arguments: argparse.Namespace) -> int:
    """Resolve each source here, push a local tree or file with the adapter, and install it on the remote.

    A git source is installed by its commit-pinned URI, which the remote fetches.
    """

    target = resolve_remote(binding.remote, project=context.cwd)
    name = binding.name.split(":", 1)[1]
    _, root = probe_remote_workspace(target, name, timeout=arguments.adapter_timeout)
    flags = [flag for flag in ("--no-calls", "--no-build", "--json") if getattr(arguments, flag[2:].replace("-", "_"))]
    if arguments.format is not None:
        flags += ["--language", arguments.format]
    status = 0
    for source in arguments.sources:
        try:
            local = _push_source(source)
            if isinstance(local, str):
                # The far side records the URI given here, so workflow upgrade there installs it again.
                tracks = _store.tracked_uri(source) if source.startswith("git+") else None
                tail = [local] if tracks is None else ["--tracks", tracks, local]
            else:
                destination = f"{root.rstrip('/')}/{WORKSPACE_DIRECTORY}/tmp/push.{uuid.uuid4().hex}/{local.name}"
                pushed = run_adapter(
                    target.bundle,
                    "push",
                    {"source": str(local), "destination": destination},
                    timeout=arguments.adapter_timeout,
                )
                tail = ["--consume", str(pushed.get("path", destination))]
            result = run_adapter(
                target.bundle,
                "invoke",
                {"argv": [*_WORKFLOW_COMMAND, "install", *flags, "--workspace", name, *tail]},
                timeout=arguments.adapter_timeout,
            )
        except _ERRORS as exc:
            status = 1
            print(f"{source}: {exc}", file=sys.stderr)
            continue
        sys.stdout.write(str(result.get("stdout", "")))
        sys.stderr.write(str(result.get("stderr", "")))
        if result.get("returncode") == 2 and "unrecognized arguments" in str(result.get("stderr", "")):
            sys.stderr.write("the remote may run an older httk-workflow; upgrade it\n")
        status = max(status, int(result.get("returncode", 0) or 0))
    return status


def _not_installable(selector: str) -> str | None:
    """Explain why a selector names a workflow uninstall cannot remove."""

    from .._pip_repositories import _pip_names, _pip_owner, _pip_provider
    from ..packages import installed_plugin_workflows
    from ..scaffold import _WORKFLOW_PROVIDERS

    def claims(providers: Mapping[str, Any]) -> bool:
        return selector in providers or any(provider.alias == selector for provider in providers.values())

    if claims(installed_plugin_workflows()):
        return f"{selector!r} is a plugin workflow; remove its plugin with httk plugin uninstall"
    if claims(_WORKFLOW_PROVIDERS):
        return f"{selector!r} is registered in-process and cannot be uninstalled"
    pip = _pip_provider(selector) if selector.startswith("git+") else _pip_names()[0].get(selector)
    if pip is not None:
        distribution = _pip_owner(pip.workflow_id)
        return f"{selector!r} is installed by the Python distribution {distribution!r}; remove it with pip uninstall {distribution}"
    return None


def _users(workspace: Workspace, workflow_id: str) -> list[str]:
    """Return the keys of the unfinished jobs that use one workflow: run it (their effective workflow, after
    set_workflow), bind a call slot to it, or call it from the workflow they embed."""

    states = ("ready", "waiting", "paused", "owned")
    return [
        ref.job_key
        for ref in iter_jobs(workspace, states)
        if (job := read_job(ref)[0]) is not None
        and (effective_workflow(job, read_state(ref)[0])[0] == workflow_id or workflow_id in bound_workflows(job))
    ]


def _warn_reinstalled(workspace: Workspace, workflow_id: str) -> None:
    """Warn on stderr when a reinstalled workflow is used by unfinished jobs (never refused: an id is one workflow)."""

    # ponytail: printed right after the replace (the id is only known once install resolved the source); the
    # list is the same either way. `job new --install` reinstalls without it; the manager's launch warning covers it.
    users = _users(workspace, workflow_id)
    if users:
        shown = ", ".join(users[:10]) + (f" and {len(users) - 10} more" if len(users) > 10 else "")
        print(
            f"warning: reinstalling {workflow_id} while {len(users)} unfinished jobs use it: {shown}; "
            "running attempts lose the old tree and later steps run the new one",
            file=sys.stderr,
        )


def handle_workflow_uninstall(arguments: argparse.Namespace, context: Any) -> int:
    """Remove workflows from the workspace's store."""

    binding, root = _resolve_binding(arguments, context)
    if root is None:
        assert binding is not None
        return _remote_relay(binding, context, arguments, "uninstall", *arguments.selectors)
    workspace = _modifiable(arguments, context, action="uninstall workflows from it")
    rows: list[dict[str, object]] = []
    failed = False
    with _kernel.register_owner(
        workspace, kind="cli", label="workflow uninstall", allocation=None, advertised={}
    ) as owner:
        for selector in arguments.selectors:
            try:
                installed = _store.lookup(workspace, selector)
                if arguments.check and installed is not None:
                    for job_key in _users(workspace, installed.id):
                        print(f"warning: unfinished job {job_key} uses {installed.id}", file=sys.stderr)
                removed = _store.uninstall(workspace, owner, selector)
            except _ERRORS as exc:
                failed = True
                print(f"{selector}: {exc}", file=sys.stderr)
                continue
            rows.append({"id": removed.id, "name": removed.name})
    _print_rows(rows, arguments, lambda row: f"{row['id']}\t{row['name']}")
    return 1 if failed else 0


def handle_workflow_forget(arguments: argparse.Namespace, context: Any) -> int:
    """Forget fetched git workflows on this machine by short name or URI.

    :param arguments: The parsed ``forget`` arguments.
    :param context: The invocation context.
    :return: The process exit status.
    """

    from ..git_workflows import _uninstall_workflows

    rows: list[dict[str, object]] = []
    failed = False
    for selector in arguments.selectors:
        try:
            removed = _uninstall_workflows(selector)
        except (OSError, ValueError) as exc:
            failed = True
            print(f"{selector}: {_not_installable(selector) or exc}", file=sys.stderr)
            continue
        for member in removed:
            rows.append({"uri": member.uri, "names": list(member.names)})
            if not arguments.json:
                print(f"{member.uri}\t{', '.join(member.names)}")
    if arguments.json:
        print(json.dumps(rows, indent=2, sort_keys=True))
    return 1 if failed else 0


def _add_store_options(parser: argparse.ArgumentParser, help_text: str, *, inspect: bool = False) -> None:
    default = (
        "the enclosing workspace, this project's workspace, or an existing per-user default; never created"
        if inspect
        else "the enclosing workspace, this project's workspace, or the per-user default"
    )
    parser.add_argument("-w", "--workspace", metavar="WORKSPACE", help=f"{help_text} (default: {default})")
    parser.add_argument("--json", action="store_true", help="print the result as one JSON array")
    _add_adapter_timeout(parser)


def build_list_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Declare the ``list`` workflow command."""

    listing = _leaf(
        subparsers,
        "list",
        summary="list the workspace's installed workflows, or this machine's",
        description=(
            "List the workflows installed in the workspace (REMOTE:WS through the remote's adapter). Without "
            "--workspace it is the enclosing workspace, this project's workspace, or an existing per-user default; "
            "nothing is created, and with none of them the command fails with a hint. With --available, list the "
            "workflows a name selects on this machine instead: those registered in this process, those installed "
            "plugins bundle, those of pip-installed workflow repositories, then fetched git workflows by short name"
        ),
        handler=handle_workflow_list,
    )
    _add_store_options(listing, "list the workflows installed in this workspace", inspect=True)
    listing.add_argument("--available", action="store_true", help="list the workflow names known on this machine")
    _add_by_path_argument(listing)


def build_show_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Declare the ``show`` workflow command."""

    show = _leaf(
        subparsers,
        "show",
        summary="describe a workflow, as installed in the workspace or as known on this machine",
        description=(
            "Describe the installation of each TARGET (id or short name) in the workspace: the enclosing workspace, "
            "this project's workspace, or an existing per-user default, never created. A TARGET the workspace does "
            "not hold, or every TARGET when there is no workspace, is described as resolved on this machine: a "
            "registered workflow, git workflow URI, runner file, or workflow package directory"
        ),
        handler=handle_workflow_show,
    )
    show.add_argument(
        "targets",
        metavar="TARGET",
        nargs="+",
        help="workflow id, alias, git+https://…@ref#subdir URI, runner file, or package directory",
    )
    show.add_argument(
        "--language",
        dest="format",
        metavar="LANGUAGE",
        help="force LANGUAGE (cwl, pwd, jobflow, httk-v1) for a bare workflow document or directory",
    )
    _add_store_options(show, "describe workflows installed in this workspace", inspect=True)


def build_install_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Declare the ``install``, ``upgrade``, ``uninstall``, ``fetch`` and ``forget`` workflow commands."""

    install = _leaf(
        subparsers,
        "install",
        summary="install workflows into the workspace",
        description=(
            "Install each SOURCE into the workspace's store: a package directory, a git+https://HOST/PATH[@REF]"
            "[#SUBDIR] URI, a runner file or workflow document (installed ad hoc), or a workflow name known on "
            "this machine. Its declared calls are installed too (call slot defaults are not; a notice names each one "
            "not installed), and a [workflow.build] package is built for "
            "this platform. A REMOTE:WS workspace gets the source pushed through the remote's adapter (a git "
            "source is fetched there by its pinned URI). A git URI without #SUBDIR whose repository root carries "
            "httk_plugin.toml installs every workflow that plugin lists. Without --workspace the workspace is the "
            "enclosing one, this project's, or the per-user default (created when missing); when this project's "
            "recorded default does not resolve, the error names workflow fetch and workspace init"
        ),
        handler=handle_workflow_install,
    )
    install.add_argument("sources", metavar="SOURCE", nargs="+", help="what to install")
    _add_store_options(install, "the workspace to install into")
    _add_by_path_argument(install)
    install.add_argument("--no-calls", action="store_true", help="do not install the declared calls")
    install.add_argument("--no-build", action="store_true", help="do not build a [workflow.build] package")
    install.add_argument(
        "--language", dest="format", metavar="LANGUAGE", help="force LANGUAGE for a bare workflow document or directory"
    )
    install.add_argument("--consume", action="store_true", help=argparse.SUPPRESS)
    install.add_argument("--tracks", metavar="URI", help=argparse.SUPPRESS)
    upgrade = _leaf(
        subparsers,
        "upgrade",
        summary="install workflows again from the branch or tag they track",
        description=(
            "Install again the git URI that each installation tracks: the branch, tag or default branch a git "
            "workflow was installed from (httk workflow list --json shows it as tracks). Without SELECTOR every "
            "installation that tracks one is upgraded, a plugin repository's workflows together. An installation "
            "whose tracked URI still resolves to an installed commit with the same sources is kept as it is; a new "
            "commit is installed beside the old installation, which its jobs keep using, and becomes the newest "
            "installation of its short name. Installations from a commit, a package directory, a file or a workflow name, calls installed "
            "with another workflow, and copies from other workspaces track nothing and are left as they are. A "
            "REMOTE:WS workspace is upgraded on the remote, which fetches the tracked URIs itself"
        ),
        handler=handle_workflow_upgrade,
    )
    upgrade.add_argument(
        "selectors",
        metavar="SELECTOR",
        nargs="*",
        help="an installed id, short name or NAME@REF (default: every installation that tracks a branch or tag)",
    )
    _add_store_options(upgrade, "the workspace to upgrade")
    upgrade.add_argument("--no-calls", action="store_true", help="do not install the declared calls")
    upgrade.add_argument("--no-build", action="store_true", help="do not build a [workflow.build] package")
    uninstall = _leaf(
        subparsers,
        "uninstall",
        summary="remove workflows from the workspace",
        description=(
            "Remove installed workflows, by id or short name, from the workspace's store; jobs are not checked "
            "unless --check is given"
        ),
        handler=handle_workflow_uninstall,
    )
    uninstall.add_argument("selectors", metavar="SELECTOR", nargs="+", help="an installed id or short name")
    _add_store_options(uninstall, "the workspace to uninstall from")
    uninstall.add_argument("--check", action="store_true", help="warn about unfinished jobs of the workflow")
    fetch = _leaf(
        subparsers,
        "fetch",
        summary="fetch git workflows into this machine's cache",
        description=(
            "Fetch each git+https://HOST/PATH[@REF][#SUBDIR] URI into this machine's cache of git workflows, "
            "where a workflow name resolves without installing it into a workspace"
        ),
        handler=handle_workflow_fetch,
    )
    fetch.add_argument("sources", metavar="URI", nargs="+", help="a git workflow URI")
    fetch.add_argument("--json", action="store_true", help="print the result as one JSON array")
    forget = _leaf(
        subparsers,
        "forget",
        summary="forget fetched git workflows on this machine",
        description=(
            "Forget fetched git workflows on this machine: a pinned URI removes that commit, an unpinned URI or "
            "a short name its whole lineage"
        ),
        handler=handle_workflow_forget,
    )
    forget.add_argument("selectors", metavar="SELECTOR", nargs="+", help="a short name or git workflow URI")
    forget.add_argument("--json", action="store_true", help="print the result as one JSON array")
