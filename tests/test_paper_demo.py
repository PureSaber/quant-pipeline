import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from quant_pipeline import paper_demo as demo


@pytest.mark.parametrize(
    "fault", ["", "modified", "second", "critical", "concentration", "missing"]
)
def test_only_verified_first_day_continues(tmp_path, monkeypatch, fault):
    risk = tmp_path / "risk"
    (risk / "configs").mkdir(parents=True)
    monkeypatch.chdir(risk)
    config = {
        "nav": {"source": "spread", "path": "../quant-paper-sim/state/nav.csv", "column": "nav"},
        "holdings": {
            "path": "../quant-paper-sim/state/holdings.csv",
            "symbol_col": "symbol",
            "weight_col": "weight",
        },
        "rules": {"single_name_weight": 0.35},
    }
    Path("configs/paper_smoke.yaml").write_text(json.dumps(config))
    state = tmp_path / "quant-paper-sim/state"
    state.mkdir(parents=True)
    weight = 0.8 if fault == "concentration" else 0.2
    (state / "nav.csv").write_text("date,nav\n2026-05-12,100\n")
    (state / "holdings.csv").write_text(f"symbol,weight\nABC,{weight}\n")
    proof = {
        "steps": 2 if fault == "second" else 1,
        "replay_verified": True,
        "replay_digests": {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in state.iterdir()
        },
    }
    if fault == "modified":
        (state / "nav.csv").write_text("date,nav\n2026-05-12,99\n")
    alert = {
        "alerts": [{} if fault == "critical" else demo.COLD_START],
        "count": 1,
        "has_critical": True,
        "metrics": {"evaluation_status": "unavailable"},
    }

    def run(args, **kwargs):
        if args[0] == "quant-risk":
            if fault != "missing":
                Path(args[-1]).write_text(json.dumps(alert))
            return subprocess.CompletedProcess(args, 2)
        assert args[:2] == ["quant-paper", "verify"]
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(proof))

    monkeypatch.setattr(demo.subprocess, "run", run)
    assert demo.risk_report() == (2 if fault else 0)
    if fault != "missing":
        assert json.loads(Path("state/alerts.json").read_text()) == alert


def test_explicit_studio_scan(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("QUANT_STUDIO_RUNS_ROOT", str(tmp_path))
    monkeypatch.setattr(demo.subprocess, "run", lambda cmd, **kw: calls.append(cmd))
    with pytest.raises(ValueError, match="No standard"):
        demo.scan()
    output = tmp_path / "one/strategy-output/study"
    manifest = output / "standard/v2/run_manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text("{}")
    assert demo.scan() == 0
    assert calls == [["quant-lab", "scan", "--root", str(output.resolve())]]


def test_scan_etf_attempts_and_mixed_studies(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("QUANT_STUDIO_RUNS_ROOT", str(tmp_path))
    monkeypatch.setattr(demo.subprocess, "run", lambda cmd, **kw: calls.append(cmd))

    def add(relative):
        run = tmp_path / relative
        manifest = run / "standard/v2/run_manifest.json"
        manifest.parent.mkdir(parents=True)
        manifest.write_text("{}")
        return ["quant-lab", "scan", "--root", str(run.resolve())]

    add("etf/strategy-output/archive/copy")
    second = add("etf/strategy-output/attempts/b")
    first = add("etf/strategy-output/attempts/a")
    assert demo.scan() == 0
    assert calls == [first, second]
    calls.clear()
    ordinary = add("stock/strategy-output/study")
    assert demo.scan() == 0
    assert calls == [first, second, ordinary]
