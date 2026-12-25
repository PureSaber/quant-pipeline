"""Reporting adapters for the sibling-repository paper fixture only."""

import argparse
import csv
import hashlib
import io
import json
import math
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

COLD_START = {
    "rule_id": "input_data_invalid",
    "severity": "critical",
    "message": "Risk is not evaluable: NAV risk is not evaluable: at least two observations are required",
    "details": {"error_type": "ValueError"},
}


def _first_observation(paper: Path, config: dict) -> bool:
    if config.get("nav") != {
        "source": "spread",
        "path": "../quant-paper-sim/state/nav.csv",
        "column": "nav",
    } or config.get("holdings") != {
        "path": "../quant-paper-sim/state/holdings.csv",
        "symbol_col": "symbol",
        "weight_col": "weight",
    }:
        return False
    result = subprocess.run(
        ["quant-paper", "verify", "--config", "configs/pipeline.yaml"],
        cwd=paper,
        check=True,
        stdout=subprocess.PIPE,
    )
    proof = json.loads(result.stdout)
    if proof["replay_verified"] is not True or proof["steps"] != 1:
        return False
    rows = {}
    for name in ("nav.csv", "holdings.csv"):
        data = (paper / "state" / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != proof["replay_digests"][name]:
            return False
        rows[name] = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))
    if len(rows["nav.csv"]) != 1:
        return False
    nav = rows["nav.csv"][0]
    datetime.fromisoformat(nav["date"])
    value = float(nav["nav"])
    weights = [float(row["weight"]) for row in rows["holdings.csv"]]
    limit = float(config["rules"]["single_name_weight"])
    return (
        math.isfinite(value)
        and value > 0
        and all(row["symbol"].strip() for row in rows["holdings.csv"])
        and all(0 <= weight < limit for weight in weights)
        and sum(weights) <= 1
    )


def risk_report() -> int:
    """Keep the critical report intact. Only a verified first day can continue reporting."""
    config = Path("configs/paper_smoke.yaml")
    target = Path("state/alerts.json")
    target.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as tmp:
        report = Path(tmp) / target.name
        code = subprocess.run(
            ["quant-risk", "check", "--config", str(config), "--out", str(report)], check=False
        ).returncode
        if not report.is_file():
            return code or 1
        payload = json.loads(report.read_bytes())
        report.replace(target)
    if (
        code == 2
        and payload.get("has_critical") is True
        and payload.get("count") == 1
        and payload.get("alerts") == [COLD_START]
        and payload.get("metrics") == {"evaluation_status": "unavailable"}
        and _first_observation(Path("../quant-paper-sim"), yaml.safe_load(config.read_bytes()))
    ):
        print("risk=warming_up evaluation=unavailable reporting_only=true", file=sys.stderr)
        return 0
    if payload.get("has_critical") is not False:
        return code or 1
    return code


def scan() -> int:
    raw = os.environ.get("QUANT_STUDIO_RUNS_ROOT")
    if raw is None:
        return subprocess.call(["quant-lab", "scan", "--workspace", "configs/default.yaml"])
    root = Path(raw)
    if not root.is_absolute() or not root.is_dir():
        raise ValueError("Expected an absolute Studio runs directory")
    root = root.resolve()
    # ETF studies keep one standard run per attempt. Limit discovery to the
    # two Studio layouts so unrelated archives and input copies stay out.
    paths = sorted(
        path
        for layout in ("*", "attempts/*")
        for path in root.glob(f"*/strategy-output/{layout}/standard/v2/run_manifest.json")
    )
    if not paths:
        raise ValueError("No standard v2 Studio outputs found")
    for path in paths:
        if path.resolve(strict=True) != path or not path.is_file():
            raise ValueError("Expected local Studio manifests without linked paths")
    for path in paths:
        subprocess.run(["quant-lab", "scan", "--root", str(path.parents[2])], check=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["risk-report", "scan"])
    return risk_report() if parser.parse_args().action == "risk-report" else scan()
