from datetime import date

from ingestion.export import build_manifest
from ingestion.export_map import (LEVEL_NAMES, bnf_group_records, lad_bnf_frame, lad_bnf_key,
                                  lad_bnf_manifest, plan_publish)


def test_keys_and_manifest_cover_every_level_and_year():
    assert lad_bnf_key("paragraph", 2026) == "lad_bnf/paragraph_2026.parquet"
    m = lad_bnf_manifest([2025, 2026])
    assert set(m) == set(LEVEL_NAMES) == {"chapter", "section", "paragraph", "chemical_substance"}
    assert m["chemical_substance"] == {"2025": "lad_bnf/chemical_substance_2025.parquet",
                                       "2026": "lad_bnf/chemical_substance_2026.parquet"}


def test_plan_publish_rewrites_touched_years_and_fills_missing_ones():
    in_bucket = {lad_bnf_key(level, 2025) for level in LEVEL_NAMES}       # 2025 already published
    plan = plan_publish([2025, 2026], touched_years={2026}, exists=lambda k: k in in_bucket)
    assert plan == {(level, 2026) for level in LEVEL_NAMES}               # only 2026 is (re)written


def test_plan_publish_publishes_a_year_the_bucket_lacks_even_if_untouched():
    plan = plan_publish([2025, 2026], touched_years={2026}, exists=lambda k: False)
    assert plan == {(level, y) for level in LEVEL_NAMES for y in (2025, 2026)}


def test_plan_publish_with_no_bucket_only_writes_touched_years():
    plan = plan_publish([2025, 2026], touched_years={2026}, exists=lambda k: True)
    assert {y for _, y in plan} == {2026}


def test_lad_bnf_frame_filters_level_and_year_and_sorts_for_pruning(spark):
    df = spark.createDataFrame([
        ("E2", date(2026, 2, 1), "chapter", "04", 1, 1.0), ("E1", date(2026, 1, 1), "chapter", "04", 2, 2.0),
        ("E1", date(2026, 1, 1), "chapter", "01", 3, 3.0), ("E1", date(2025, 12, 1), "chapter", "01", 9, 9.0),
        ("E1", date(2026, 1, 1), "section", "0401", 7, 7.0),
    ], "lad_code string, year_month date, bnf_level string, bnf_code string, items bigint, actual_cost double")
    out = lad_bnf_frame(df, "chapter", 2026)
    assert out.columns == ["bnf_code", "year_month", "lad_code", "items", "actual_cost"]   # level is implicit in the file
    assert [(r.bnf_code, r.year_month, r.lad_code) for r in out.collect()] == [
        ("01", date(2026, 1, 1), "E1"), ("04", date(2026, 1, 1), "E1"), ("04", date(2026, 2, 1), "E2")]


def test_bnf_group_records_are_ordered_by_level_then_code(spark):
    df = spark.createDataFrame([
        ("chemical_substance", "0402010B0", "Olanzapine", "04", "0402", "040201"),
        ("chapter", "04", "CNS", None, None, None), ("paragraph", "040201", "Antipsychotics", "04", "0402", None),
        ("chapter", "01", "GI", None, None, None)],
        "bnf_level string, bnf_code string, bnf_name string, chapter_code string, section_code string, paragraph_code string")
    got = [(r["bnf_level"], r["bnf_code"]) for r in bnf_group_records(df)]
    assert got == [("chapter", "01"), ("chapter", "04"), ("paragraph", "040201"), ("chemical_substance", "0402010B0")]


def test_manifest_carries_the_year_index_at_top_level_and_flat_files():
    m = build_manifest(["2026-09"], 10, "t", {"areas": "areas.json", "lad_month": "lad_month.parquet"},
                       {"lad_bnf": lad_bnf_manifest([2026])})
    assert m["files"] == {"practice_month": "practice_month.parquet", "areas": "areas.json",
                          "lad_month": "lad_month.parquet"}
    assert m["lad_bnf"]["chapter"]["2026"] == "lad_bnf/chapter_2026.parquet"
    assert build_manifest(["2026-09"], 10, "t")["files"] == {"practice_month": "practice_month.parquet"}   # old shape still works
