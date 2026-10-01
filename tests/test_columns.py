"""Header sanitising: every rule here comes from a real problem in the exports."""
from rtv_pipeline.columns import METADATA_COLUMNS, sanitize, sanitize_headers


def test_special_characters_become_snake_case():
    assert sanitize("GPS-Latitude") == "gps_latitude"
    assert sanitize("HH Income + Consumption / Day (USD_PPP)") == "hh_income_consumption_day_usd_ppp"
    assert sanitize("WASH (%)") == "wash"


def test_blank_and_digit_first_headers_are_valid_identifiers():
    assert sanitize("") == "unnamed"
    assert sanitize("#1-Total Household Members") == "c_1_total_household_members"


def test_case_insensitive_collision_keeps_first_and_suffixes_later():
    # `status` (form field) and `Status` (analyst column) are both in every export.
    mapped = [m["bronze_column"] for m in sanitize_headers(["status", "x", "Status"])]
    assert mapped == ["status", "x", "status__2"]


def test_exact_duplicate_and_blank_headers_are_all_preserved():
    # baseline has `hh_size` twice and three blank headers.
    rows = sanitize_headers(["", "hh_size", "", "hh_size", ""])
    assert [r["bronze_column"] for r in rows] == ["unnamed", "hh_size", "unnamed__2", "hh_size__2", "unnamed__3"]
    assert [r["source_position"] for r in rows] == [1, 2, 3, 4, 5]
    assert len({r["bronze_column"] for r in rows}) == len(rows)


def test_source_columns_never_collide_with_ingest_metadata():
    rows = sanitize_headers(["row_hash", "survey_cycle", "KEY"])
    names = [r["bronze_column"] for r in rows]
    assert not set(names) & set(METADATA_COLUMNS)
    assert names[0] == "row_hash__2"
