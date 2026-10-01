"""Single entrypoint for every pipeline step.

    rtv-pipeline all              # catalog -> bronze -> seed -> silver -> gold -> report
    rtv-pipeline <step>           # one step (what each Airflow task calls)

Steps, in dependency order:
    catalog         parse the 3 form HTML files -> dbt/seeds/*_catalog.csv
    bronze-prepare  CSV -> Parquet + column map + manifest (local)
    bronze-publish  Volume upload + COPY INTO append-only Delta (Databricks)
    dbt-deps        install dbt packages
    seed            dbt build tag:seed   (reference data + schema-drift guard)
    silver          dbt build tag:silver (models + tests; stops on failure)
    gold            dbt build tag:gold   (models + tests; stops on failure)
    report          data quality + pipeline health report
"""
from __future__ import annotations

import argparse
import sys
import time

from rtv_pipeline import bronze, catalog, dbt_runner

from rtv_pipeline import report
from rtv_pipeline.config import load_settings
from rtv_pipeline.log import get_logger

log = get_logger("pipeline")

STEPS = {
    "catalog": lambda s: catalog.build_catalog(s.data_dir, s.dbt_dir / "seeds"),
    "bronze-prepare": bronze.prepare_all,
    "bronze-publish": bronze.publish_all,
    "dbt-deps": dbt_runner.deps,
    "seed": lambda s: dbt_runner.build_layer(s, "seed"),
    "silver": lambda s: dbt_runner.build_layer(s, "silver"),
    "gold": lambda s: dbt_runner.build_layer(s, "gold"),
    "report": report.build_report,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="rtv-pipeline", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=[*STEPS, "all"])
    args = parser.parse_args(argv)

    settings = load_settings()
    steps = list(STEPS) if args.step == "all" else [args.step]
    for name in steps:
        started = time.monotonic()
        log.info("=== step %s: start", name)
        try:
            STEPS[name](settings)
        except Exception:
            log.exception("=== step %s: FAILED after %.1fs", name, time.monotonic() - started)
            return 1
        log.info("=== step %s: ok (%.1fs)", name, time.monotonic() - started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
