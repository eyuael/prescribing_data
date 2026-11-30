"""Round-trip the real Parquet writer. Needs pandas + pyarrow (present on Databricks, optional locally)."""
import datetime as dt
import random

import pytest

pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

import pyarrow.parquet as pq  # noqa: E402

from ingestion.export_map import ROW_GROUP_ROWS, write_parquet  # noqa: E402


def frame(codes=30, lads=40, months=3):
    random.seed(1)
    rows = [(f"{c:04d}", dt.date(2026, m, 1), f"E07{l:06d}", random.randint(1, 500), random.random() * 900)
            for c in range(codes) for m in range(1, months + 1) for l in range(lads)]
    return pd.DataFrame(rows, columns=["bnf_code", "year_month", "lad_code", "items", "actual_cost"])


def test_parquet_has_stats_small_row_groups_and_types(tmp_path, monkeypatch):
    monkeypatch.setattr("ingestion.export_map.ROW_GROUP_ROWS", 500)
    import ingestion.export_map as em
    pdf = frame()
    path = str(tmp_path / "x.parquet")
    em.write_parquet(pdf, path)
    f = pq.ParquetFile(path)
    assert f.metadata.num_rows == len(pdf) and f.metadata.num_row_groups == 8        # 3,600 rows / 500
    assert str(f.schema_arrow.field("year_month").type) == "date32[day]"
    assert f.metadata.row_group(0).column(0).statistics.has_min_max                # needed for pruning
    assert f.metadata.row_group(0).column(0).compression == "ZSTD"


def test_sorted_codes_give_disjoint_row_group_ranges(tmp_path, monkeypatch):
    import ingestion.export_map as em
    monkeypatch.setattr(em, "ROW_GROUP_ROWS", 500)
    pdf = frame().sort_values(["bnf_code", "year_month", "lad_code"])
    path = str(tmp_path / "x.parquet")
    em.write_parquet(pdf, path)
    md = pq.ParquetFile(path).metadata
    ranges = [(md.row_group(i).column(0).statistics.min, md.row_group(i).column(0).statistics.max)
              for i in range(md.num_row_groups)]
    hits = [i for i, (lo, hi) in enumerate(ranges) if lo <= "0017" <= hi]
    assert len(hits) <= 2                                   # one code touches at most two of eight row groups
    assert ROW_GROUP_ROWS == 100_000
