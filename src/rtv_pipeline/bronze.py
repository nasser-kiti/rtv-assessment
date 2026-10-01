"""Bronze layer: land each survey export, unchanged, in Databricks.

Two steps, both idempotent:

1. prepare (local) CSV -> Parquet with every source column as STRING plus
                     ingest metadata, and a column map.
2. publish (remote) upload raw CSV + Parquet to a Unity Catalog Volume,
                     then `COPY INTO` an append-only Delta table per cycle.

Reason for using Parquet before Databricks instead of letting Databricks read the CSV:
the headers need deterministic renaming (reference: columns.py), and the raw file
needs a content hash/row hash computed once at the edge. Parquet keeps types
as STRING, so no value is reinterpreted in Bronze.

Immutability/repeatability:
  * ingest_id = first 16 hex chars of the file's SHA-256. Same file -> same
    ingest_id -> same Volume path -> COPY INTO skips files it already loaded.
    Re-running the pipeline never duplicates Bronze rows.
  * A changed export gets a new ingest_id and is appended as a new batch;
    earlier batches are never touched (`delta.appendOnly = true`).
  * Silver always reads the latest batch per cycle.
"""
from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from rtv_pipeline.columns import METADATA_COLUMNS, sanitize_headers
from rtv_pipeline.config import CYCLES, Settings
from rtv_pipeline.log import get_logger

log = get_logger("bronze")


@dataclass
class PreparedCycle:
    survey_cycle: str
    source_file: str
    source_file_sha256: str
    ingest_id: str
    ingested_at: str
    row_count: int
    source_column_count: int
    renamed_column_count: int
    parquet_path: str
    column_map_path: str


def file_sha256(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            digest.update(block)
    return digest.hexdigest()


def read_raw_header(path: Path) -> list[str]:
    """Read the header with the csv module: pandas would silently rename
    duplicate headers (hh_size -> hh_size.1), which hides the real source."""
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        return next(csv.reader(fh))


def row_hashes(df: pd.DataFrame) -> pd.Series:
    """64-bit content fingerprint per row, vectorised in C.

    A row-wise sha256 over 6,700 columns is far too slow in Python; this is a
    change-detection fingerprint, not a security control, so 64 bits is
    plenty for ~10k rows (collision odds ~1e-12)."""
    hashed = pd.util.hash_pandas_object(df, index=False)
    return hashed.map(lambda v: format(v, "016x"))


def prepare_cycle(cycle: str, data_dir: Path, out_dir: Path) -> PreparedCycle:
    csv_path = data_dir / CYCLES[cycle]["csv"]
    if not csv_path.exists():
        raise FileNotFoundError(f"[{cycle}] missing export: {csv_path}")

    sha = file_sha256(csv_path)
    ingest_id = sha[:16]
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0)

    headers = read_raw_header(csv_path)
    column_map = sanitize_headers(headers)
    names = [c["bronze_column"] for c in column_map]

    # dtype=str + keep_default_na=False: Bronze keeps values exactly as
    # exported. Only truly empty cells become NULL; literal "NA"/"nan"
    # strings stay text so nothing is reinterpreted before Silver.
    df = pd.read_csv(
        csv_path, header=None, skiprows=1, names=names, dtype=str,
        keep_default_na=False, na_values=[""], encoding="utf-8-sig", low_memory=False,
    )

    df["row_hash"] = row_hashes(df[names])
    df["ingest_id"] = ingest_id
    df["ingested_at"] = pd.Timestamp(ingested_at)
    df["source_file"] = csv_path.name
    df["source_file_sha256"] = sha
    df["source_row_number"] = range(1, len(df) + 1)   # 1 = first data row
    df["survey_cycle"] = cycle

    cycle_dir = out_dir / cycle / ingest_id
    cycle_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = cycle_dir / f"{cycle}__{ingest_id}.parquet"

    # Explicit schema: every source column STRING, metadata typed.
    fields = [pa.field(n, pa.string()) for n in names] + [
        pa.field("row_hash", pa.string()),
        pa.field("ingest_id", pa.string()),
        pa.field("ingested_at", pa.timestamp("us", tz="Africa/Nairobi")),
        pa.field("source_file", pa.string()),
        pa.field("source_file_sha256", pa.string()),
        pa.field("source_row_number", pa.int64()),
        pa.field("survey_cycle", pa.string()),
    ]
    assert {f.name for f in fields[-len(METADATA_COLUMNS):]} == set(METADATA_COLUMNS)
    table = pa.Table.from_pandas(df, schema=pa.schema(fields), preserve_index=False)
    pq.write_table(table, parquet_path, compression="zstd")

    map_path = cycle_dir / f"column_map__{cycle}__{ingest_id}.parquet"
    map_df = pd.DataFrame(column_map).assign(survey_cycle=cycle, ingest_id=ingest_id)
    map_df.to_parquet(map_path, index=False)

    prepared = PreparedCycle(
        survey_cycle=cycle,
        source_file=csv_path.name,
        source_file_sha256=sha,
        ingest_id=ingest_id,
        ingested_at=ingested_at.isoformat(),
        row_count=len(df),
        source_column_count=len(headers),
        renamed_column_count=int(map_df["was_renamed"].sum()),
        parquet_path=str(parquet_path),
        column_map_path=str(map_path),
    )
    log.info("[%s] prepared %d rows x %d source cols (ingest_id=%s, %d headers renamed)",
             cycle, prepared.row_count, prepared.source_column_count, ingest_id,
             prepared.renamed_column_count)
    return prepared


def prepare_all(settings: Settings) -> list[PreparedCycle]:
    out_dir = settings.build_dir / "bronze"
    prepared = [prepare_cycle(c, settings.data_dir, out_dir) for c in CYCLES]
    manifest = out_dir / "manifest.json"
    manifest.write_text(json.dumps([asdict(p) for p in prepared], indent=2))
    log.info("manifest written: %s", manifest)
    return prepared


def load_manifest(settings: Settings) -> list[PreparedCycle]:
    manifest = settings.build_dir / "bronze" / "manifest.json"
    if not manifest.exists():
        raise FileNotFoundError("No Bronze manifest - run `rtv-pipeline bronze-prepare` first")
    return [PreparedCycle(**row) for row in json.loads(manifest.read_text())]


# --------------------------------------------------------------------------
# publish: Volume upload + COPY INTO  Databricks SQL warehouse
# --------------------------------------------------------------------------

def publish_all(settings: Settings, prepared: list[PreparedCycle] | None = None) -> None:
    from rtv_pipeline.databricks import DatabricksClient   # lazy: tests need no SDK

    settings.require_databricks()
    prepared = prepared or load_manifest(settings)
    db = DatabricksClient(settings)
    try:
        cat, bronze, landing = settings.catalog, settings.bronze_schema, settings.landing_schema

        db.execute(f"CREATE SCHEMA IF NOT EXISTS {cat}.{landing}")
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {cat}.{bronze}")
        db.execute(f"CREATE VOLUME IF NOT EXISTS {cat}.{landing}.{settings.volume}")
        db.execute(f"""
            CREATE TABLE IF NOT EXISTS {cat}.{bronze}._ingest_log (
                ingest_id STRING, survey_cycle STRING, source_file STRING,
                source_file_sha256 STRING, ingested_at TIMESTAMP,
                expected_row_count BIGINT, loaded_row_count BIGINT,
                source_column_count INT, renamed_column_count INT,
                status STRING, logged_at TIMESTAMP
            )""")

        for p in prepared:
            cycle = p.survey_cycle
            raw_csv = settings.data_dir / p.source_file
            base = f"{settings.volume_root}"
            # 1) immutable archive of the untouched export (audit / replay)
            db.upload_if_absent(raw_csv, f"{base}/raw/{cycle}/{p.ingest_id}/{p.source_file}")
            # 2) the Parquet batch + its column map
            db.upload_if_absent(Path(p.parquet_path), f"{base}/bronze_parquet/{cycle}/{Path(p.parquet_path).name}")
            db.upload_if_absent(Path(p.column_map_path), f"{base}/column_map/{cycle}/{Path(p.column_map_path).name}")

            table = f"{cat}.{bronze}.survey_{cycle}"
            # Schemaless placeholder + COPY INTO with mergeSchema is the
            # Databricks-documented pattern for idempotent file ingestion:
            # COPY INTO remembers loaded files, so a re-run loads nothing new.
            db.execute(f"CREATE TABLE IF NOT EXISTS {table}")
            db.execute(f"""
                COPY INTO {table}
                FROM '{base}/bronze_parquet/{cycle}/'
                FILEFORMAT = PARQUET
                FORMAT_OPTIONS ('mergeSchema' = 'true')
                COPY_OPTIONS ('mergeSchema' = 'true')""")
            # Append-only = Bronze history can never be updated or deleted.
            # Stats on the metadata columns (they sit at the end of a 6,700-col
            # table, past Delta's default first-32-columns stats window).
            db.execute(f"""
                ALTER TABLE {table} SET TBLPROPERTIES (
                'delta.appendOnly' = 'true',
                'delta.dataSkippingStatsColumns' = 'ingest_id,ingested_at,survey_cycle,source_row_number'
                )""")

            map_table = f"{cat}.{bronze}._column_map"
            db.execute(f"CREATE TABLE IF NOT EXISTS {map_table}")
            db.execute(f"""
                COPY INTO {map_table}
                FROM '{base}/column_map/{cycle}/'
                FILEFORMAT = PARQUET
                FORMAT_OPTIONS ('mergeSchema' = 'true')
                COPY_OPTIONS ('mergeSchema' = 'true')""")

            loaded = db.scalar(
                f"SELECT count(*) FROM {table} WHERE ingest_id = :ingest_id", {"ingest_id": p.ingest_id})
            status = "loaded" if loaded == p.row_count else "row_count_mismatch"
            db.execute(f"""
                MERGE INTO {cat}.{bronze}._ingest_log t
                USING (SELECT :ingest_id AS ingest_id) s ON t.ingest_id = s.ingest_id
                WHEN NOT MATCHED THEN INSERT (ingest_id, survey_cycle, source_file, source_file_sha256,
                    ingested_at, expected_row_count, loaded_row_count, source_column_count,
                    renamed_column_count, status, logged_at)
                VALUES (:ingest_id, :cycle, :source_file, :sha, CAST(:ingested_at AS TIMESTAMP),
                    :expected, :loaded, :ncols, :nrenamed, :status, current_timestamp())""",
                {"ingest_id": p.ingest_id, "cycle": cycle, "source_file": p.source_file,
                "sha": p.source_file_sha256, "ingested_at": p.ingested_at, "expected": p.row_count,
                "loaded": loaded, "ncols": p.source_column_count, "nrenamed": p.renamed_column_count,
                "status": status})
            if status != "loaded":
                raise RuntimeError(f"[{cycle}] Bronze row count mismatch: file={p.row_count} delta={loaded}")
            log.info("[%s] Bronze OK: %s has %d rows for ingest_id=%s", cycle, table, loaded, p.ingest_id)
    finally:
        db.close()