"""Run one dbt layer and keep its results for the quality report.

Each layer is `dbt build --select tag:<layer>`: models and their tests run
together in DAG order, and a failing `error`-severity test makes dbt exit
non-zero, which fails the Airflow task and stops every downstream layer.
`--indirect-selection buildable` keeps a Gold test that also touches Silver
from running during the Silver step (its Gold parent would not exist yet).
"""
from __future__ import annotations

import os
import shutil
import subprocess

from rtv_pipeline.config import Settings
from rtv_pipeline.log import get_logger

log = get_logger("dbt")
LAYERS = ("seed", "silver", "gold")


def _dbt() -> str:
    return os.environ.get("RTV_DBT_BIN", "dbt")


def _run(settings: Settings, args: list[str]) -> None:
    cmd = [_dbt(), *args, "--project-dir", str(settings.dbt_dir), "--profiles-dir", str(settings.dbt_dir)]
    log.info("running: %s", " ".join(cmd))
    result = subprocess.run(cmd, cwd=settings.dbt_dir)
    if result.returncode != 0:
        raise RuntimeError(f"dbt failed (exit {result.returncode}): {' '.join(args)}")


def deps(settings: Settings) -> None:
    _run(settings, ["deps"])


def build_layer(settings: Settings, layer: str) -> None:
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}; expected one of {LAYERS}")
    try:
        _run(settings, ["build", "--select", f"tag:{layer}", "--indirect-selection", "buildable"])
    finally:
        # Keep results even on failure: the report explains *why* it stopped.
        results = settings.dbt_dir / "target" / "run_results.json"
        if results.exists():
            settings.reports_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy(results, settings.reports_dir / f"dbt_run_results_{layer}.json")
