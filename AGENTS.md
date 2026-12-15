# quant-pipeline

YAML-driven post-run orchestration for the PureSaber quant stack.

## 开始维护

新环境从 [README](README.md) 的流程表选依赖组合，下面的命令用于基础开发。先设置 `QUANT_WORKSPACE_ROOT` 指向兄弟仓父目录。改动 DAG 或恢复行为时重点运行 `python -m pytest -q tests/test_dag_runner.py tests/test_continuous_validation.py`。

Studio 后台因子使用 [独立 Worker](docs/durable-research.md) 及共享快照。核对提交客户端和计算进程是否连接同一任务库。ETF 状态与执行在 `src/quant_pipeline/etf_operations.py` 中分开，验证界面时先查状态，测试数据与已有账户分开。

## Commands

```bash
python -m pip install --no-deps -r requirements.lock
python -m pip install -e . --no-deps --no-build-isolation
python -m pip check
quant-pipe run --config configs/daily_paper.yaml --dry-run
pytest -q
ruff check src tests
```

## Related

- [quant-workspace](../quant-workspace)
- [quant-lab](../quant-lab)
