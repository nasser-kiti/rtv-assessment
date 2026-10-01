"""Runtime settings, read once from environment variables.
Every credential comes from the environment (airflow/.env or the shell)- no secrets and token commits
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# The three cohort exports. `cycle` is the conformed key used in every layer.
CYCLES: dict[str, dict[str, str]] = {
    "baseline": {"csv": "01_baseline.csv", "form": "ahs_2021_baseline.html"},
    "year1": {"csv": "02_year_one.csv", "form": "ahs_2021_year1.html"},
    "year2": {"csv": "03_year_two.csv", "form": "ahs_2021_year2.html"},
}

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    build_dir: Path
    dbt_dir: Path
    reports_dir: Path
    catalog: str
    bronze_schema: str
    landing_schema: str
    volume: str
    host: str | None
    http_path: str | None
    token: str | None

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.landing_schema}/{self.volume}"

    def require_databricks(self) -> None:
        missing = [n for n, v in {
            "DATABRICKS_HOST": self.host,
            "DATABRICKS_HTTP_PATH": self.http_path,
            "DATABRICKS_TOKEN": self.token,
        }.items() if not v]
        if missing:
            raise RuntimeError(f"Missing environment variables: {', '.join(missing)} (see .env.example)")


def load_settings() -> Settings:
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/") or None
    return Settings(
        data_dir=Path(os.environ.get("RTV_DATA_DIR", REPO_ROOT / "src" / "data")),
        build_dir=Path(os.environ.get("RTV_BUILD_DIR", REPO_ROOT / "build")),
        dbt_dir=Path(os.environ.get("RTV_DBT_DIR", REPO_ROOT / "dbt")),
        reports_dir=Path(os.environ.get("RTV_REPORTS_DIR", REPO_ROOT / "reports")),
        catalog=os.environ.get("UC_CATALOG", "rtv"),
        bronze_schema=os.environ.get("UC_BRONZE_SCHEMA", "bronze"),
        landing_schema=os.environ.get("UC_LANDING_SCHEMA", "landing"),
        volume=os.environ.get("UC_VOLUME", "survey_exports"),
        host=host,
        http_path=os.environ.get("DATABRICKS_HTTP_PATH"),
        token=os.environ.get("DATABRICKS_TOKEN"),
    )
