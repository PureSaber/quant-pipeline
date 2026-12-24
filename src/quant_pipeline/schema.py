"""Validate pipeline YAML configs against a JSON schema."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "configs" / "schema" / "pipeline.schema.json"


def load_schema() -> dict[str, Any]:
    return json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))


def validate_config(cfg: dict[str, Any], *, strict: bool = False) -> list[str]:
    """Return validation messages. Empty list means OK."""
    issues: list[str] = []
    allowed_top = {"name", "workspace", "cwd", "env", "steps", "run_id", "error_log_dir"}
    for key in cfg:
        if key not in allowed_top:
            msg = f"Unknown top-level key: {key!r}"
            issues.append(msg if strict else f"WARN: {msg}")

    for field in ("cwd", "workspace"):
        if field in cfg and (not isinstance(cfg[field], str) or not cfg[field].strip()):
            issues.append(f"{field} must be a nonempty string")
    steps = cfg.get("steps")
    if not isinstance(steps, list) or not steps:
        issues.append("steps must be a non-empty list")
        return issues

    for idx, step in enumerate(steps):
        if not isinstance(step, dict):
            issues.append(f"steps[{idx}] must be a mapping")
            continue
        if "cmd" not in step:
            issues.append(f"steps[{idx}] missing required key 'cmd'")
        else:
            cmd = step["cmd"]
            if isinstance(cmd, list):
                if not cmd or not all(isinstance(arg, str) for arg in cmd) or not cmd[0].strip():
                    issues.append(f"steps[{idx}] expected a nonempty argv list of strings")
                if step.get("shell"):
                    issues.append(f"steps[{idx}] shell requires a string command")
            elif not isinstance(cmd, str) or not cmd.strip():
                issues.append(f"steps[{idx}] command is empty or invalid")
        if not isinstance(step.get("shell", False), bool):
            issues.append(f"steps[{idx}] shell must be boolean")
        if "cwd" in step and (not isinstance(step["cwd"], str) or not step["cwd"].strip()):
            issues.append(f"steps[{idx}] cwd must be a nonempty string")
        if "name" not in step:
            issues.append(f"WARN: steps[{idx}] missing 'name'")
        for key in step:
            if key not in {"name", "cmd", "cwd", "shell", "isolation", "inputs", "output"}:
                msg = f"steps[{idx}] unknown key {key!r}"
                issues.append(msg if strict else f"WARN: {msg}")
        if "isolation" in step:
            from quant_pipeline.isolation import IsolationError, validate_policy

            try:
                validate_policy(step["isolation"])
            except IsolationError as exc:
                issues.append(f"steps[{idx}] invalid isolation: {exc}")
            if not isinstance(step.get("cmd"), list) or step.get("shell"):
                issues.append(f"steps[{idx}] isolation requires argv list and shell=false")
            for field in ("inputs", "output"):
                if not isinstance(step.get(field), str) or not step[field]:
                    issues.append(f"steps[{idx}] isolation requires {field} path")
    return issues


def validate_config_file(path: Path, *, strict: bool = False) -> list[str]:
    cfg = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return validate_config(cfg, strict=strict)
