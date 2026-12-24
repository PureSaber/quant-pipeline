import json
import sys

import pytest
import yaml

from quant_pipeline.cli import main
from quant_pipeline.runner import run_pipeline


@pytest.mark.parametrize(
    "steps", [[], [{"cmd": []}], [{"cmd": " "}], [{"cmd": "echo", "shell": "false"}]]
)
def test_reject_empty(tmp_path, steps):
    cfg = tmp_path / "p.yaml"
    cfg.write_text(yaml.safe_dump({"steps": steps}))
    assert main(["run", "--config", str(cfg)]) == 2


def test_same_argv_and_workdir(tmp_path, capsys):
    cfg = tmp_path / "p.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "env": {"WORD": "two words"},
                "steps": [
                    {
                        "cmd": [sys.executable, "-c", "import sys; print(sys.argv[1])", "{WORD}"],
                        "cwd": str(tmp_path),
                    }
                ],
            }
        )
    )
    assert main(["run", "--config", str(cfg), "--dry-run", "--json"]) == 0
    preview = json.loads(capsys.readouterr().out)["steps"][0]
    assert preview["status"] == "preview" and preview["exit_code"] is None
    result = run_pipeline(cfg).steps[0]
    assert result.stdout.strip() == "two words"
    assert preview["cwd"] == result.cwd and preview["command"] == result.command


def test_invalid_late_directory_prevents_earlier_write(tmp_path):
    cfg = tmp_path / "p.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "cwd": str(tmp_path),
                "steps": [
                    {"cmd": [sys.executable, "-c", "open('side-effect','w').close()"]},
                    {"cmd": "echo ok", "cwd": str(tmp_path / "absent")},
                ],
            }
        )
    )
    for flags in [[], ["--dry-run"]]:
        assert main(["run", "--config", str(cfg), *flags]) == 2
        assert not (tmp_path / "side-effect").exists()


@pytest.mark.parametrize(
    "bad_step",
    [
        {"cmd": ["{EMPTY}", "arg"]},
        {"cmd": '"" arg'},
        {"cmd": "echo ok", "cwd": "{EMPTY}"},
    ],
)
def test_empty_expansion_is_rejected_before_any_step(tmp_path, bad_step, monkeypatch):
    cfg = tmp_path / "p.yaml"
    cfg.write_text(
        yaml.safe_dump({"env": {"EMPTY": ""}, "steps": [{"cmd": "echo first"}, bad_step]})
    )
    monkeypatch.setattr(
        "quant_pipeline.runner.run_step", lambda *a, **kw: pytest.fail("step executed")
    )
    for flags in [[], ["--dry-run"]]:
        assert main(["run", "--config", str(cfg), *flags]) == 2
