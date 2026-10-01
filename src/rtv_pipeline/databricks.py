"""Thin wrapper over the Databricks SDK (Volume files) and SQL connector."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

from rtv_pipeline.config import Settings
from rtv_pipeline.log import get_logger

log = get_logger("databricks")


class DatabricksClient:
    def __init__(self, settings: Settings):
        self._settings = settings
        self._ws = WorkspaceClient(host=f"https://{settings.host}", token=settings.token)
        self._conn = sql.connect(server_hostname=settings.host, http_path=settings.http_path,
                                 access_token=settings.token)

    def execute(self, statement: str, params: dict[str, Any] | None = None) -> list[tuple]:
        with self._conn.cursor() as cur:
            cur.execute(statement, params or {})
            return cur.fetchall() if cur.description else []

    def scalar(self, statement: str, params: dict[str, Any] | None = None) -> Any:
        rows = self.execute(statement, params)
        return rows[0][0] if rows else None

    def query_df(self, statement: str):
        with self._conn.cursor() as cur:
            cur.execute(statement)
            return cur.fetchall_arrow().to_pandas()

    def upload_if_absent(self, local: Path, volume_path: str) -> bool:
        """Never overwrite: an object in the landing Volume is immutable."""
        try:
            self._ws.files.get_metadata(volume_path)
            log.info("exists, skipped: %s", volume_path)
            return False
        except NotFound:
            pass
        with local.open("rb") as fh:
            self._ws.files.upload(volume_path, fh, overwrite=False)
        log.info("uploaded %s -> %s", local.name, volume_path)
        return True

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            pass