"""RTV longitudinal survey pipeline - Bronze -> Silver -> Gold -> report.

Every task calls the same CLI (`rtv-pipeline <step>`) that can be run without
Airflow, so the orchestration layer holds no business logic: it only decides
order, retries and alerting.

Dependency order (linear on purpose - each layer is gated by its tests):

  catalog -> bronze_prepare -> bronze_publish -> dbt_deps -> seed
          -> silver (models + tests) -> gold (models + tests) -> report

A failing `error` test in silver makes `dbt build` exit non-zero, the task
fails, and gold/report never run on bad data.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PIPELINE = os.environ.get("RTV_PIPELINE_BIN", "rtv-pipeline")


def _log_failure(context) -> None:
    ti = context["task_instance"]
    # Hook point for Slack/email in production; the log line is enough locally.
    print(f"[ALERT] {ti.dag_id}.{ti.task_id} failed on try {ti.try_number}: {context.get('exception')}")


@dag(
    dag_id="rtv_survey_pipeline",
    description="Three-cycle SurveyCTO cohort -> Databricks Bronze/Silver/Gold + quality report",
    schedule=None,                      # exports are one-off files: manual trigger
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                  # no two runs writing the same tables
    default_args={
        "retries": 1,                   # transient warehouse/network errors only
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": _log_failure,
    },
    tags=["rtv", "databricks", "dbt"],
)
def rtv_survey_pipeline():
    def step(task_id: str, cli_step: str, timeout_min: int = 30, retries: int | None = None):
        kwargs = {"retries": retries} if retries is not None else {}
        return BashOperator(
            task_id=task_id,
            bash_command=f"{PIPELINE} {cli_step}",
            execution_timeout=timedelta(minutes=timeout_min),
            **kwargs,
        )

    catalog = step("catalog", "catalog", 10)
    bronze_prepare = step("bronze_prepare", "bronze-prepare", 20)
    bronze_publish = step("bronze_publish", "bronze-publish", 30)
    dbt_deps = step("dbt_deps", "dbt-deps", 10)
    # Data-test failures are deterministic; retrying them only delays the alert.
    seed = step("seed", "seed", 20, retries=0)
    silver = step("silver", "silver", 30, retries=0)
    gold = step("gold", "gold", 30, retries=0)
    quality_report = step("quality_report", "report", 10)

    catalog >> bronze_prepare >> bronze_publish >> dbt_deps >> seed >> silver >> gold >> quality_report


rtv_survey_pipeline()
