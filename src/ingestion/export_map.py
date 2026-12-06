"""Export for the map page: LAD x month x BNF group, as Parquet the browser can query in place.

Layout (object keys in R2, and under <vol>/export/ in the volume):
    lad_bnf/<level>_<year>.parquet   one file per BNF level and year; levels are chapter, section,
                                     paragraph, chemical_substance and product
    lad_month.parquet                denominators (list size, items) per LAD-month, all months
    bnf_groups.json                  names and parent codes for every group above product (pickers, labels)
    bnf_products.json                the products that appear in the data: {c, n, p = chemical code, cur}
    manifest.json                    lists every file, written last (see export.py)

Why one file per level-year, sorted by group code, read with range requests:
  * The map asks for ONE group (e.g. paragraph 040201) across 296 LADs for a month, or
    one group over time. Rows are sorted by (bnf_code, year_month, lad_code) and written
    in 100,000-row groups, so Parquet min/max statistics let DuckDB-WASM fetch only the
    row groups holding the chosen code: a few hundred KB, not the whole file.
  * A whole-file download would not scale: the chemical level is about 3.5 million rows a
    year (roughly 10 MB), and 2020 onwards is six years of it.
  * Past years never change, so each run only rewrites the years it touched (plus any year
    missing from the bucket), instead of re-uploading the whole history.

Rates are not stored. The browser computes sum(items in group) / sum(list_size) x 1,000
from lad_month_bnf and lad_month, so any aggregation (a council, a region, England) is
correct by construction.
"""
import json
import os
import shutil

from pyspark.sql import DataFrame, SparkSession, functions as F

from .config import Config
from .gold_area import LEVELS

ROW_GROUP_ROWS = 100_000
# The product level is about 0.86M rows a month (10M+ a year): too many to pull into the driver with pandas,
# so Spark writes that file itself. Row groups are sized in bytes there (Spark has no row-count setting), and the
# effect is not linear (measured on 10M synthetic rows: 1 MB -> ~170k rows per group, 512 KB -> ~11k, 256 KB -> ~5k,
# because of dictionary-page limits). Real data has more entropy than synthetic: 1 MB gave ~41k rows per group, 176 groups
# and a 69 KB footer on the real 7.7M-row file, and one product lookup is 6-7 range requests (164-427 KB). Fine as is.
BIG_LEVELS = {"product"}
ROW_GROUP_BYTES = 1024 * 1024
LEVEL_NAMES = [level for level, _ in LEVELS]
# Products are published separately (bnf_products.json) and loaded by the page in the background: there are
# about 15,000 dispensed products against 3,900 other groups, and most visitors never open them.


def lad_bnf_key(level: str, year: int) -> str:
    return f"lad_bnf/{level}_{year}.parquet"


def lad_bnf_frame(gold_lad_month_bnf: DataFrame, level: str, year: int) -> DataFrame:
    """One level, one calendar year, sorted so row-group statistics prune by group code."""
    return (gold_lad_month_bnf
            .where((F.col("bnf_level") == level)
                   & (F.col("year_month") >= F.lit(f"{year}-01-01").cast("date"))
                   & (F.col("year_month") < F.lit(f"{year + 1}-01-01").cast("date")))
            .select("bnf_code", "year_month", "lad_code", "items", "actual_cost")
            .orderBy("bnf_code", "year_month", "lad_code"))


def write_parquet(pdf, path: str) -> None:
    """pandas -> Parquet with column statistics and fixed-size row groups.
    zstd for size; dictionary encoding suits the repetitive code columns."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.Table.from_pandas(pdf, preserve_index=False), path,
                   row_group_size=ROW_GROUP_ROWS, compression="zstd",
                   use_dictionary=True, write_statistics=True)


def write_parquet_spark(df: DataFrame, path: str) -> None:
    """Write an already-sorted DataFrame as ONE Parquet file without collecting it on the driver.

    coalesce(1) after a global sort keeps the order (partitions are concatenated in order), and the task
    streams rows to disk. Spark writes a directory holding a single part file; move that file into place.
    """
    tmp = f"{path}.spark"
    shutil.rmtree(tmp, ignore_errors=True)
    (df.coalesce(1).write.mode("overwrite").option("compression", "zstd")
       .option("parquet.block.size", ROW_GROUP_BYTES).parquet(tmp))
    parts = [f for f in os.listdir(tmp) if f.endswith(".parquet")]
    if len(parts) != 1:
        raise RuntimeError(f"expected one Parquet part file in {tmp}, found {parts}")
    shutil.move(f"{tmp}/{parts[0]}", path)
    shutil.rmtree(tmp, ignore_errors=True)


def bnf_group_records(dim_bnf_group: DataFrame) -> list[dict]:
    """Every group below product level with its name and parents, ordered for display (level, then code)."""
    order = {name: i for i, name in enumerate(LEVEL_NAMES)}
    rows = [r.asDict() for r in dim_bnf_group.where(~F.col("bnf_level").isin(*BIG_LEVELS)).collect()]
    return sorted(rows, key=lambda r: (order.get(r["bnf_level"], 99), r["bnf_code"]))


def bnf_product_records(dim_bnf_group: DataFrame, gold_lad_month_bnf: DataFrame) -> list[dict]:
    """Products that actually appear in the published data, as compact records: c = code, n = name,
    p = parent chemical substance code, cur = still current. Everything above the chemical is looked up
    from the chemical's own record in bnf_groups.json."""
    used = gold_lad_month_bnf.where("bnf_level = 'product'").select(F.col("bnf_code").alias("c")).distinct()
    prods = (dim_bnf_group.where("bnf_level = 'product'")
             .select(F.col("bnf_code").alias("c"), F.col("bnf_name").alias("n"),
                     F.col("chemical_substance_code").alias("p"), F.col("is_current").alias("cur")))
    return [r.asDict() for r in prods.join(used, "c").orderBy("p", "c").collect()]


def years_in_table(spark: SparkSession, cfg: Config) -> list[int]:
    rows = (spark.table(cfg.gold_lad_month_bnf).select(F.year("year_month").alias("y"))
                 .distinct().orderBy("y").collect())
    return [r["y"] for r in rows]


def plan_publish(all_years: list[int], touched_years: set[int], exists) -> set[tuple[str, int]]:
    """Which (level, year) files to (re)write: every year this run touched, plus any file the
    bucket doesn't have yet (first run, or a year published before this export existed).
    `exists(key) -> bool` asks the bucket; pass `lambda key: True` when there is no bucket."""
    out = set()
    for level in LEVEL_NAMES:
        for year in all_years:
            if year in touched_years or not exists(lad_bnf_key(level, year)):
                out.add((level, year))
    return out


def lad_bnf_manifest(all_years: list[int]) -> dict:
    """{'chapter': {'2026': 'lad_bnf/chapter_2026.parquet', ...}, ...}: every year in the table."""
    return {level: {str(y): lad_bnf_key(level, y) for y in all_years} for level in LEVEL_NAMES}


def stage_map_files(spark: SparkSession, cfg: Config, out: str, touched_years: set[int],
                    exists=lambda key: True) -> tuple[list[tuple[str, str, str]], dict]:
    """Write the map files under `out`. Returns ([(local_path, object_key, content_type)], manifest extras: {'files': {...}, 'lad_bnf': {...}})."""
    needed = [cfg.gold_lad_month_bnf, cfg.gold_lad_month, cfg.dim_bnf_group]
    missing = [t for t in needed if not spark.catalog.tableExists(t)]
    if missing:
        print(f"export: map tables not built yet ({', '.join(missing)}), skipping map files")
        return [], {}

    os.makedirs(f"{out}/lad_bnf", exist_ok=True)
    files = []

    lm = spark.table(cfg.gold_lad_month).orderBy("year_month", "lad_code").toPandas()
    for c in ("practices", "list_size", "items"):
        lm[c] = lm[c].astype("int64")
    path = f"{out}/lad_month.parquet"
    write_parquet(lm, path)
    files.append((path, "lad_month.parquet", "application/octet-stream"))

    path = f"{out}/bnf_groups.json"
    with open(path, "w") as f:
        json.dump(bnf_group_records(spark.table(cfg.dim_bnf_group)), f, separators=(",", ":"))
    files.append((path, "bnf_groups.json", "application/json"))

    path = f"{out}/bnf_products.json"
    with open(path, "w") as f:
        json.dump(bnf_product_records(spark.table(cfg.dim_bnf_group), spark.table(cfg.gold_lad_month_bnf)),
                  f, separators=(",", ":"))
    files.append((path, "bnf_products.json", "application/json"))
    print(f"export: bnf_products.json {os.path.getsize(path):,} bytes")

    all_years = years_in_table(spark, cfg)
    for level, year in sorted(plan_publish(all_years, touched_years, exists)):
        frame = lad_bnf_frame(spark.table(cfg.gold_lad_month_bnf), level, year)
        key = lad_bnf_key(level, year)
        path = f"{out}/{key}"
        if level in BIG_LEVELS:
            write_parquet_spark(frame, path)
        else:
            pdf = frame.toPandas()
            pdf["items"] = pdf["items"].astype("int64")
            write_parquet(pdf, path)
        files.append((path, key, "application/octet-stream"))
        print(f"export: {key}: {os.path.getsize(path):,} bytes")

    extras = {"files": {"lad_month": "lad_month.parquet", "bnf_groups": "bnf_groups.json",
                        "bnf_products": "bnf_products.json"},
              "lad_bnf": lad_bnf_manifest(all_years)}
    return files, extras
