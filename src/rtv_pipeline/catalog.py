"""Parse the three SurveyCTO form exports (HTML) into a variable catalog.

Why: the brief says to use each cycle's collection tool as its data
dictionary, so code lists (status, consent, sex...) are *generated* from the
forms rather than hand-typed. Caveat found while profiling: the district
choice lists in the baseline and year-1 HTML do not match the codes in the
data (e.g. baseline code 1 is labelled Kyenjojo but every such row is a
Rukungiri household). District is therefore taken from the preloaded
`pre_district` text, and the form decode is kept only as a monitored check
(see dbt/tests/warn_form_district_code_mismatch.sql).

Outputs (all committed - they contain form metadata, never respondent data):
  dbt/seeds/variable_catalog.csv    one row per field per cycle
  dbt/seeds/choice_catalog.csv      one row per (cycle, field, code)

Run via:  rtv-pipeline catalog
"""
from __future__ import annotations

import csv
import re
from pathlib import Path

from bs4 import BeautifulSoup

from rtv_pipeline.config import CYCLES
from rtv_pipeline.log import get_logger

log = get_logger("catalog")


def _clean(text: str) -> str:
    # Straight apostrophes become typographic ones: seed loaders build
    # INSERT ... VALUES statements and some adapters do not escape quotes.
    return re.sub(r"\s+", " ", text or "").strip().replace("'", "\u2019")


def parse_form(path: Path, cycle: str) -> tuple[list[dict], list[dict]]:
    soup = BeautifulSoup(path.read_text(encoding="utf-8", errors="ignore"), "lxml")
    variables, choices = [], []
    group = None

    for row in soup.select("tr.entryRow"):
        field_cell = row.select_one("td.fieldCell")
        if field_cell is None:
            # Group/section header rows carry only a label spanning 3 columns.
            group = _clean(row.get_text(" "))
            continue

        name_span = field_cell.find("span")
        required = bool(field_cell.select_one("span.required"))
        if name_span is not None:
            for req in name_span.select("span.required"):
                req.decompose()
        field = _clean(name_span.get_text(" ") if name_span else field_cell.get_text(" "))
        if not field:
            continue

        question = row.select_one("td.questionCell")
        hint = question.select_one("p.hint") if question else None
        hint_text = _clean(hint.get_text(" ")) if hint else ""
        if hint:
            hint.decompose()
        label = _clean(question.get_text(" ")) if question else ""

        # Choice lists render as a nested bordered table of (code, label) rows.
        choice_table = row.select_one("table.table-bordered")
        n_choices = 0
        if choice_table is not None:
            for crow in choice_table.select("tr"):
                cells = crow.find_all("td")
                if len(cells) < 3:
                    continue
                code, choice_label = _clean(cells[1].get_text(" ")), _clean(cells[2].get_text(" "))
                if code == "":
                    continue
                choices.append({"survey_cycle": cycle, "field_name": field,
                                "code": code, "label": choice_label})
                n_choices += 1

        variables.append({
            "survey_cycle": cycle,
            "field_name": field,
            "field_label": label[:500],
            "hint": hint_text[:300],
            "is_required": required,
            "is_coded": n_choices > 0,
            "n_choices": n_choices,
            "form_group": (group or "")[:200],
        })
    return variables, choices


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def build_catalog(forms_dir: Path, out_dir: Path) -> tuple[int, int]:
    all_vars, all_choices = [], []
    for cycle, files in CYCLES.items():
        v, c = parse_form(forms_dir / files["form"], cycle)
        log.info("%s: %d fields, %d choice rows", cycle, len(v), len(c))
        all_vars += v
        all_choices += c

    # Fields repeated inside SurveyCTO repeat groups appear once per form row;
    # keep the first occurrence so (cycle, field) is a unique key.
    seen, uniq_vars = set(), []
    for v in all_vars:
        if (v["survey_cycle"], v["field_name"]) not in seen:
            seen.add((v["survey_cycle"], v["field_name"]))
            uniq_vars.append(v)
    seen, uniq_choices = set(), []
    for c in all_choices:
        key = (c["survey_cycle"], c["field_name"], c["code"])
        if key not in seen:
            seen.add(key)
            uniq_choices.append(c)

    write_csv(out_dir / "variable_catalog.csv", uniq_vars)
    write_csv(out_dir / "choice_catalog.csv", uniq_choices)
    log.info("wrote %d variables, %d choices to %s", len(uniq_vars), len(uniq_choices), out_dir)
    return len(uniq_vars), len(uniq_choices)
