from __future__ import annotations

import logging
import os
import re
import shlex
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from quant_pipeline.logging_util import write_step_failure_log
from quant_pipeline.schema import validate_config

logger = logging.getLogger(__name__)

_LOG_TAIL = 4000


@dataclass
class StepResult:
    name: str
    command: str
    exit_code: int
    duration_s: float
    stdout: str = ""
    stderr: str = ""
    cwd: str | None = None
    preview: bool = False


@dataclass
class PipelineResult:
    name: str
    steps: list[StepResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return bool(self.steps) and all(s.exit_code == 0 for s in self.steps)


class PipelineExpandError(KeyError):
    """Raised when a template key is missing during step expansion."""


def _expand(text: str, env: dict[str, str], *, step_name: str = "step") -> str:
    # Substitute named variables once. Literal braces in JSON or GUID paths are data.
    pattern = r"\$?\{([A-Za-z_]\w*)\}|\$([A-Za-z_]\w*)|%([A-Za-z_]\w*)%"

    def substitute(match: re.Match) -> str:
        key = next(value for value in match.groups() if value is not None)
        if key not in env and match[0].startswith(("$", "%")):
            return os.environ[key]
        return str(env[key])

    try:
        return re.sub(pattern, substitute, text)
    except KeyError as exc:
        missing = exc.args[0]
        raise PipelineExpandError(
            f"Step {step_name!r}: missing template key {missing!r} in {text!r}"
        ) from exc


def _working_directory(raw: str, env: dict[str, str], step_name: str) -> Path:
    expanded = _expand(raw, env, step_name=step_name)
    if not expanded.strip():
        raise ValueError(f"{step_name}: working directory is empty")
    return Path(expanded).resolve()


def _build_env(
    workspace_config: Path | None, extra: dict[str, str] | None = None
) -> dict[str, str]:
    env = dict(os.environ)
    if extra:
        env.update(extra)
    if workspace_config and not workspace_config.is_file():
        raise ValueError(f"Workspace config not found: {workspace_config}")
    if workspace_config:
        try:
            from quant_workspace.loader import load_workspace
        except ImportError as exc:
            raise ImportError(
                "quant-workspace is required when pipeline config sets `workspace`. "
                "Install with: pip install 'quant-pipeline[workspace]'"
            ) from exc

        ws = load_workspace(workspace_config, root_override=env.get("QUANT_WORKSPACE_ROOT"))
        env["QUANT_WORKSPACE_ROOT"] = str(ws.root)
        for name, proj in ws.projects.items():
            env[f"QW_{name.replace('-', '_').upper()}_REPO"] = str(proj.repo)
            for key in ("outputs", "state", "data", "notes", "reports"):
                val = getattr(proj, key, None)
                if val is not None:
                    suffix = key.upper()
                    env[f"QW_{name.replace('-', '_').upper()}_{suffix}"] = str(val)
    return env


def _resolve_argv(raw_step: dict[str, Any], command: str) -> tuple[list[str] | str, bool]:
    """Return subprocess argv. Shell mode is opt-in per step via shell: true."""
    cmd_raw = raw_step.get("cmd", command)
    use_shell = bool(raw_step.get("shell", False))

    if isinstance(cmd_raw, list):
        return [str(part) for part in cmd_raw], False

    if use_shell:
        return command, True

    return shlex.split(command, posix=(os.name != "nt")), False


def run_step(
    name: str,
    command: str,
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    raw_step: dict[str, Any] | None = None,
) -> StepResult:
    raw_step = raw_step or {"cmd": command}
    argv, use_shell = _resolve_argv(raw_step, command)
    start = time.perf_counter()
    if "isolation" in raw_step:
        from quant_pipeline.isolation import IsolationError, run_isolated

        if use_shell or not isinstance(raw_step.get("cmd"), list):
            raise IsolationError(
                "Isolated steps require an explicit cmd argument list, shell=false"
            )
        if not raw_step.get("inputs") or not raw_step.get("output"):
            raise IsolationError(
                "Isolated steps require explicit inputs and new output directories"
            )
        base = cwd or Path.cwd()
        result = run_isolated(
            argv, base / raw_step["inputs"], base / raw_step["output"], raw_step["isolation"]
        )
        output = base / raw_step["output"]
        return StepResult(
            name=name,
            command=" ".join(argv),
            exit_code=0 if result["status"] == "succeeded" else 2,
            duration_s=round(time.perf_counter() - start, 3),
            stdout=(output / "stdout.log").read_text("utf-8", errors="replace")[-_LOG_TAIL:]
            if (output / "stdout.log").exists()
            else "",
            stderr=result.get("error", "") or result["status"],
        )
    proc = subprocess.run(
        argv,
        shell=use_shell,
        cwd=str(cwd) if cwd else None,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    return StepResult(
        name=name,
        command=command if isinstance(argv, str) else " ".join(argv),
        exit_code=proc.returncode,
        duration_s=round(time.perf_counter() - start, 3),
        stdout=proc.stdout[-_LOG_TAIL:],
        stderr=proc.stderr[-_LOG_TAIL:],
    )


def run_pipeline(
    config_path: Path, *, dry_run: bool = False, stop_on_error: bool = True
) -> PipelineResult:
    cfg = yaml.safe_load(Path(config_path).read_text(encoding="utf-8")) or {}
    if not isinstance(cfg, dict):
        raise TypeError("Expected a pipeline mapping")
    if not isinstance(cfg.get("env", {}), dict) or any(
        not isinstance(key, str) or not isinstance(value, str)
        for key, value in cfg.get("env", {}).items()
    ):
        raise ValueError("Expected string environment variables")
    errors = [m for m in validate_config(cfg, strict=True) if not m.startswith("WARN:")]
    if errors:
        raise ValueError("; ".join(errors))
    name = str(cfg.get("name", config_path.stem))
    workspace_cfg = cfg.get("workspace")
    ws_path = Path(workspace_cfg) if workspace_cfg else None
    if ws_path and not ws_path.is_absolute():
        ws_path = (config_path.parent / ws_path).resolve()

    env = _build_env(ws_path, cfg.get("env"))
    run_id = _expand(str(cfg.get("run_id") or name), env, step_name="pipeline.run_id")
    env["QUANT_PIPELINE_RUN_ID"] = run_id
    cwd_raw = cfg.get("cwd")
    cwd = _working_directory(cwd_raw, env, "pipeline.cwd") if cwd_raw is not None else None

    error_log_dir = cfg.get("error_log_dir")
    result = PipelineResult(name=name)
    # Validate the whole plan before allowing any step to write.
    plan = []
    for raw_step in cfg["steps"]:
        step_name = str(raw_step.get("name", "step"))
        cmd = raw_step["cmd"]
        if isinstance(cmd, list):
            argv = [_expand(arg, env, step_name=step_name) for arg in cmd]
            raw_step = {**raw_step, "cmd": argv}
            command = subprocess.list2cmdline(argv) if os.name == "nt" else shlex.join(argv)
        else:
            command = _expand(cmd, env, step_name=step_name)
        resolved, use_shell = _resolve_argv(raw_step, command)
        if (
            not command.strip()
            or not resolved
            or (not use_shell and not resolved[0].strip().strip("\"'").strip())
        ):
            raise ValueError(f"{step_name}: command is empty")
        step_cwd = cwd or Path.cwd()
        if raw_step.get("cwd"):
            step_cwd = _working_directory(raw_step["cwd"], env, step_name)
        if not step_cwd.is_dir():
            raise ValueError(f"{step_name}: working directory not found: {step_cwd}")
        plan.append((step_name, command, step_cwd, raw_step))

    for step_name, command, step_cwd, raw_step in plan:
        if dry_run:
            result.steps.append(
                StepResult(step_name, command, 0, 0.0, cwd=str(step_cwd), preview=True)
            )
            continue
        step_result = run_step(
            step_name,
            command,
            cwd=step_cwd,
            env=env,
            raw_step=raw_step,
        )
        step_result.cwd = str(step_cwd)
        step_result.command = command
        result.steps.append(step_result)
        if stop_on_error and step_result.exit_code != 0:
            if error_log_dir:
                log_root = Path(_expand(str(error_log_dir), env, step_name=step_name))
                write_step_failure_log(
                    log_root,
                    run_id=run_id,
                    step_id=step_name,
                    result=step_result,
                )
            break
    return result


def load_pipeline_config(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}
