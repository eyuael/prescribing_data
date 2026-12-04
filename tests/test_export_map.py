from datetime import date

from ingestion.export import build_manifest
from ingestion.export_map import (LEVEL_NAMES, bnf_group_records, bnf_product_records, lad_bnf_frame,
                                  lad_bnf_key, lad_bnf_manifest, plan_publish, write_parquet_spark)


def test_keys_and_manifest_cover_every_level_and_year():
    assert lad_bnf_key("paragraph", 2026) == "lad_bnf/paragraph_2026.parquet"
    m = lad_bnf_manifest([2025, 2026])
    assert set(m) == set(LEVEL_NAMES) == {"chapter", "section", "paragraph", "chemical_substance", "product"}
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


GROUP_SCHEMA = ("bnf_level string, bnf_code string, bnf_name string, chapter_code string, section_code string, "
                "paragraph_code string, chemical_substance_code string, is_current boolean")


def test_groups_file_leaves_out_products(spark):
    df = spark.createDataFrame([
        ("chapter", "04", "CNS", None, None, None, None, True),
        ("product", "0403030Q0BB", "Lustral", "04", "0403", "040303", "0403030Q0", True)], GROUP_SCHEMA)
    assert [r["bnf_code"] for r in bnf_group_records(df)] == ["04"]


def test_product_records_are_compact_and_only_cover_products_in_the_data(spark):
    groups = spark.createDataFrame([
        ("product", "0403030Q0BB", "Lustral", "04", "0403", "040303", "0403030Q0", True),
        ("product", "0403030Q0AA", "Sertraline hydrochloride", "04", "0403", "040303", "0403030Q0", True),
        ("product", "9999999Z9ZZ", "Never dispensed", "04", "0403", "040303", "9999999Z9", True),
        ("chapter", "04", "CNS", None, None, None, None, True)], GROUP_SCHEMA)
    gold = spark.createDataFrame([("E1", date(2026, 9, 1), "product", "0403030Q0BB", 5, 1.0),
                                  ("E2", date(2026, 9, 1), "product", "0403030Q0BB", 7, 1.0),
                                  ("E1", date(2026, 9, 1), "product", "0403030Q0AA", 9, 1.0)],
        "lad_code string, year_month date, bnf_level string, bnf_code string, items bigint, actual_cost double")
    recs = bnf_product_records(groups, gold)
    assert recs == [{"c": "0403030Q0AA", "n": "Sertraline hydrochloride", "p": "0403030Q0", "cur": True},
                    {"c": "0403030Q0BB", "n": "Lustral", "p": "0403030Q0", "cur": True}]


def test_spark_writer_produces_one_sorted_file(spark, tmp_path):
    import os
    df = spark.createDataFrame(
        [("B", date(2026, 1, 1), "E2", 1, 1.0), ("A", date(2026, 2, 1), "E1", 2, 2.0), ("A", date(2026, 1, 1), "E2", 3, 3.0),
         ("C", date(2026, 1, 1), "E1", 4, 4.0), ("A", date(2026, 1, 1), "E1", 5, 5.0)],
        "bnf_code string, year_month date, lad_code string, items bigint, actual_cost double")
    ordered = df.orderBy("bnf_code", "year_month", "lad_code")
    path = str(tmp_path / "product_2026.parquet")
    write_parquet_spark(ordered, path)
    assert os.path.isfile(path) and not os.path.exists(path + ".spark")          # temp directory cleaned up
    back = spark.read.parquet(path).collect()
    assert [(r.bnf_code, r.year_month.month, r.lad_code) for r in back] == [
        ("A", 1, "E1"), ("A", 1, "E2"), ("A", 2, "E1"), ("B", 1, "E2"), ("C", 1, "E1")]   # global sort survives coalesce(1)
