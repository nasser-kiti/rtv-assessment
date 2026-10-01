"""Bronze prepare on a tiny synthetic export (never the confidential data)."""
import pyarrow.parquet as pq

from rtv_pipeline.bronze import prepare_cycle

CSV = (
    ",SubmissionDate,status,hhid_2,Status,hh_size,hh_size\n"
    "0,6/30/2020 6:49:56 PM,1,KAN-KAY-ABC-K1,RTV,4,4\n"
    "1,6/30/2020 7:00:00 PM,1,kan-kay-abc-k2 ,RTV,NA,\n"
)


def _write(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    (data / "01_baseline.csv").write_text(CSV, encoding="utf-8")
    return data


def test_prepare_preserves_rows_columns_and_values(tmp_path):
    p = prepare_cycle("baseline", _write(tmp_path), tmp_path / "out")
    table = pq.read_table(p.parquet_path).to_pandas()

    assert p.row_count == 2 and len(table) == 2
    assert p.source_column_count == 7
    # every source column kept, renamed deterministically
    for col in ["unnamed", "submissiondate", "status", "hhid_2", "status__2", "hh_size", "hh_size__2"]:
        assert col in table.columns
    # values untouched: whitespace kept, literal "NA" stays text, empty -> null
    assert table.loc[1, "hhid_2"] == "kan-kay-abc-k2 "
    assert table.loc[1, "hh_size"] == "NA"
    assert table["hh_size__2"].isna().tolist() == [False, True]


def test_ingest_metadata_present_and_typed(tmp_path):
    p = prepare_cycle("baseline", _write(tmp_path), tmp_path / "out")
    table = pq.read_table(p.parquet_path)
    for col in ["ingest_id", "ingested_at", "source_file", "source_file_sha256",
                "source_row_number", "survey_cycle", "row_hash"]:
        assert col in table.column_names
    df = table.to_pandas()
    assert set(df["survey_cycle"]) == {"baseline"}
    assert df["source_row_number"].tolist() == [1, 2]
    assert df["row_hash"].nunique() == 2


def test_same_file_gives_same_ingest_id_and_row_hashes(tmp_path):
    data = _write(tmp_path)
    a = prepare_cycle("baseline", data, tmp_path / "a")
    b = prepare_cycle("baseline", data, tmp_path / "b")
    assert a.ingest_id == b.ingest_id                      # idempotent re-ingest
    ha = pq.read_table(a.parquet_path).column("row_hash").to_pylist()
    hb = pq.read_table(b.parquet_path).column("row_hash").to_pylist()
    assert ha == hb


def test_changed_file_gets_new_ingest_id(tmp_path):
    data = _write(tmp_path)
    a = prepare_cycle("baseline", data, tmp_path / "a")
    (data / "01_baseline.csv").write_text(CSV + "2,7/1/2020 8:00:00 AM,1,KAN-X,RTV,1,1\n")
    b = prepare_cycle("baseline", data, tmp_path / "b")
    assert a.ingest_id != b.ingest_id and b.row_count == 3
