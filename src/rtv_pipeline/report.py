"""Pipeline health + data quality report (the "reports" step).

Writes, under reports/:
  data_quality_report.md   human-readable: row counts per layer and cycle,
                           dedup impact, test outcomes, warnings to follow up
  pipeline_health.json     machine-readable version of the same numbers

Inputs: Gold/Bronze tables on Databricks + the dbt run_results saved per layer.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from rtv_pipeline.config import Settings
from rtv_pipeline.log import get_logger

log = get_logger("report")


def summarise_dbt_results(settings: Settings) -> dict:
    summary: dict = {}
    for layer in ("seed", "silver", "gold"):
        path = settings.reports_dir / f"dbt_run_results_{layer}.json"
        if not path.exists():
            summary[layer] = {"status": "not_run"}
            continue
        results = json.loads(path.read_text())["results"]
        counts: dict[str, int] = {}
        attention = []
        for r in results:
            counts[r["status"]] = counts.get(r["status"], 0) + 1
            if r["status"] in ("warn", "fail", "error"):
                attention.append({"node": r["unique_id"].split(".")[2], "status": r["status"],
                                  "failures": r.get("failures"), "message": (r.get("message") or "")[:200]})
        summary[layer] = {"counts": counts, "attention": attention}
    return summary


def _md_table(df) -> str:
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in df.itertuples(index=False):
        lines.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    return "\n".join(lines)


def build_report(settings: Settings) -> None:
    from rtv_pipeline.databricks import DatabricksClient

    settings.require_databricks()
    db = DatabricksClient(settings)
    try:
        cat = settings.catalog

        ingest = db.query_df(f"""
            select survey_cycle, ingest_id, source_file, expected_row_count, loaded_row_count,
                source_column_count, renamed_column_count, status, ingested_at
            from {cat}.{settings.bronze_schema}._ingest_log
            order by survey_cycle, ingested_at""")
        ops = db.query_df(f"""
            select survey_cycle_key as cycle, raw_rows, rejected_rows, valid_submissions,
                deduplicated_households, duplicate_submissions_removed, dedup_impact_pct,
                duplicate_household_rate_pct, conflicting_duplicate_households,
                household_id_reentry_mismatches, missing_location_rate_pct, missing_gps_rate_pct,
                completion_rate_pct, consent_rate_pct, avg_interview_duration_min,
                median_interview_duration_min
            from {cat}.gold.rpt_field_operations order by cycle_order""")
        cohort = db.query_df(f"select * from {cat}.gold.rpt_longitudinal_cohort order by households desc")
        dbt_summary = summarise_dbt_results(settings)

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        healthy = all(
            not any(a["status"] in ("fail", "error") for a in s.get("attention", []))
            and s.get("status") != "not_run"
            for s in dbt_summary.values())

        settings.reports_dir.mkdir(parents=True, exist_ok=True)
        (settings.reports_dir / "pipeline_health.json").write_text(json.dumps({
            "generated_at": now,
            "healthy": healthy,
            "ingest_log": json.loads(ingest.to_json(orient="records", date_format="iso")),
            "field_operations": json.loads(ops.to_json(orient="records")),
            "dbt": dbt_summary,
        }, indent=2))

        lines = [
            "# Data quality and pipeline health report",
            f"_Generated {now} - pipeline status: **{'HEALTHY' if healthy else 'ATTENTION NEEDED'}**_",
            "", "## 1. Bronze ingest (row counts per cycle)", _md_table(ingest),
            "", "## 2. Silver/Gold reconciliation and field operations", _md_table(ops),
            "", "## 3. Longitudinal coverage", _md_table(cohort),
            "", "## 4. dbt tests by layer",
        ]
        for layer, s in dbt_summary.items():
            lines.append(f"- **{layer}**: {s.get('counts', s.get('status'))}")
            for a in s.get("attention", []):
                lines.append(f"  - `{a['node']}` -> {a['status']} ({a['failures']} rows)")
        (settings.reports_dir / "data_quality_report.md").write_text("\n".join(lines) + "\n")
        log.info("report written to %s (healthy=%s)", settings.reports_dir, healthy)
    finally:
        db.close()