"""Column-name handling for 4,500-6,700 column SurveyCTO exports.

The raw headers cannot be used as Delta column names as-is:
  * `status` (form field) and `Status` (analyst column) both exist; Delta
    column names are case-insensitive, so the table write would fail.
  * baseline has exact duplicate headers (`hh_size` x2) and 3 blank headers.
  * ~120-200 headers per file contain spaces, %, +, (), / which Delta only
    allows with column mapping enabled.

So every header is mapped to a deterministic, Delta-safe name, and the
mapping (source position + original text -> bronze name) is stored next to
the data. Nothing is dropped and all source columns are preserved, and any
bronze column can be traced back to its exact original header.
"""
from __future__ import annotations

import re

MAX_LEN = 120

# Ingest metadata columns appended to every Bronze row. Source headers must
# never collide with these (checked in `sanitize_headers`).
METADATA_COLUMNS = (
    "ingest_id",
    "ingested_at",
    "source_file",
    "source_file_sha256",
    "source_row_number",
    "survey_cycle",
    "row_hash",
)


def sanitize(name: str) -> str:
    """Lower-case snake_case, ASCII only, never empty, never digit-first."""
    s = name.strip().lower()
    s = re.sub(r"[^a-z0-9_]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    if not s:
        s = "unnamed"
    if s[0].isdigit():
        s = f"c_{s}"
    return s[:MAX_LEN]


def sanitize_headers(headers: list[str]) -> list[dict]:
    """Return one mapping row per source column, in source order.

    The first occurrence of a name keeps it; later collisions get `__2`,
    `__3`... so the original form field (which comes first in SurveyCTO
    exports) keeps the clean name, e.g. `status` vs `Status` -> `status__2`.
    """
    used: set[str] = set(METADATA_COLUMNS)
    rows = []
    for position, original in enumerate(headers, start=1):
        base = sanitize(original)
        candidate, n = base, 1
        while candidate in used:
            n += 1
            candidate = f"{base[: MAX_LEN - 5]}__{n}"
        used.add(candidate)
        rows.append({
            "source_position": position,
            "source_column": original,
            "bronze_column": candidate,
            "was_renamed": candidate != original,
        })
    return rows
