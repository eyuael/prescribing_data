"""Export: publish gold data as static files for the browser (DuckDB-WASM).

The web app queries Parquet directly in the browser, so there is no API and no
Databricks compute at view time. Gold is tiny (about 9,000 practice rows a
month), so the whole table is rewritten on every run: one file, no
incremental logic, and it stays correct when a month is republished.

Files (in the volume at <vol>/export/, and in the R2 bucket if configured):
    practice_month.parquet   one row per practice per month, only the columns the charts use
    areas.json               dim_area: LAD -> upper-tier council -> region, with names
    lad_month.parquet, bnf_groups.json, lad_bnf/<level>_<year>.parquet   the map data (see export_map.py)
    boundaries_<level>.geojson   England shapes for lad / utla / region
    manifest.json            written LAST, so it never points at data that isn't there yet

Names stay out of the fact file (join on codes, names live in dimensions).
Rates are NOT exported: the browser computes sum(items) / sum(list_size) per
group. Averaging per-practice rates would weight a 1,000-patient practice the
same as a 20,000-patient one.

R2 credentials come from env vars or the Databricks secret scope `epd`:
    r2_account_id, r2_access_key_id, r2_secret_access_key, r2_bucket
Without them the files are still written to the volume and upload is skipped
(download them with `databricks fs cp` and upload by hand).
"""
import json
import os
import shutil
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

from .config import Config
from .export_map import stage_map_files

EXPORT_COLUMNS = ["year_month", "practice_code", "imd_decile", "list_size", "items", "actual_cost"]
SECRET_SCOPE = "epd"
SECRET_KEYS = ["r2_account_id", "r2_access_key_id", "r2_secret_access_key", "r2_bucket"]
CACHE_CONTROL = "public, max-age=300"   # five minutes: fresh enough, and cheap


def practice_month_export(gold: DataFrame) -> DataFrame:
    """The columns the charts need, in a stable order (stable order compresses better)."""
    return gold.select(*EXPORT_COLUMNS).orderBy("year_month", "practice_code")


def build_manifest(months: list[str], rows: int, generated_at: str, extra_files: dict | None = None,
                   extra: dict | None = None) -> dict:
    """`extra_files` joins the flat `files` map; `extra` adds top-level keys (e.g. the lad_bnf year index)."""
    return {"generated_at": generated_at, "rows": rows, "months": months,
            "files": {"practice_month": "practice_month.parquet", **(extra_files or {})}, **(extra or {})}


def area_records(dim_area: DataFrame) -> list[dict]:
    """dim_area as a compact list for the browser: names live here, not in the fact file."""
    cols = ["lad_code", "lad_name", "utla_code", "utla_name", "region_code", "region_name"]
    return [r.asDict() for r in dim_area.select(*cols).orderBy("lad_code").collect()]


def stage_area_files(spark: SparkSession, cfg: Config, out: str) -> list[tuple[str, str, str]]:
    """Write areas.json and copy the boundary GeoJSON next to the Parquet.
    Returns [(local_path, object_key, content_type)]; empty if the areas stage hasn't run."""
    files = []
    if not spark.catalog.tableExists(cfg.dim_area):
        print("export: dim_area not built yet, skipping areas and boundaries")
        return files
    areas_path = f"{out}/areas.json"
    with open(areas_path, "w") as f:
        json.dump(area_records(spark.table(cfg.dim_area)), f, separators=(",", ":"))
    files.append((areas_path, "areas.json", "application/json"))
    from .areas import AREA_SERVICES, boundary_path
    for level in AREA_SERVICES:
        src = boundary_path(cfg, level)
        if not os.path.exists(src):
            raise RuntimeError(f"{src} missing; run the areas stage")
        dst = f"{out}/boundaries_{level}.geojson"
        shutil.copyfile(src, dst)
        files.append((dst, f"boundaries_{level}.geojson", "application/geo+json"))
    return files


def _setting(spark: SparkSession, key: str) -> str | None:
    value = os.environ.get(key.upper())
    if value:
        return value
    try:   # Databricks secrets; unavailable (or scope missing) when running locally
        from pyspark.dbutils import DBUtils
        return DBUtils(spark).secrets.get(scope=SECRET_SCOPE, key=key)
    except Exception:
        return None


def r2_client(account_id: str, key_id: str, secret: str):
    import boto3

    return boto3.client("s3", endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
                        aws_access_key_id=key_id, aws_secret_access_key=secret, region_name="auto")


def r2_exists(s3, bucket: str, key: str) -> bool:
    from botocore.exceptions import ClientError

    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def upload_to_r2(files: list[tuple[str, str, str]], s3, bucket: str) -> None:
    """files = [(local_path, object_key, content_type)], uploaded in the order given."""
    for path, key, content_type in files:
        s3.upload_file(path, bucket, key,
                       ExtraArgs={"ContentType": content_type, "CacheControl": CACHE_CONTROL})
        print(f"uploaded {key} ({os.path.getsize(path):,} bytes)")


def export(spark: SparkSession, cfg: Config) -> None:
    out = f"{cfg.vol}/export"
    os.makedirs(out, exist_ok=True)

    pdf = practice_month_export(spark.table(cfg.gold_practice_month)).toPandas()
    if pdf.empty:
        raise RuntimeError(f"{cfg.gold_practice_month} is empty; nothing to export")
    # Spark nulls come through as floats; keep whole numbers whole.
    for c in ("imd_decile", "list_size", "items"):
        pdf[c] = pdf[c].astype("Int64")

    parquet_path = f"{out}/practice_month.parquet"
    pdf.to_parquet(parquet_path, index=False)

    creds = {k: _setting(spark, k) for k in SECRET_KEYS}
    s3 = bucket = None
    if all(creds.values()):
        s3 = r2_client(creds["r2_account_id"], creds["r2_access_key_id"], creds["r2_secret_access_key"])
        bucket = creds["r2_bucket"]

    months = sorted(pd_month.strftime("%Y-%m") for pd_month in pdf["year_month"].unique())
    area_files = stage_area_files(spark, cfg, out)
    # Map files: rewrite the years this run touched, and any year the bucket is missing.
    touched = {int(m[:4]) for m in cfg.months()}
    exists = (lambda key: r2_exists(s3, bucket, key)) if s3 else (lambda key: True)
    map_files, map_extras = stage_map_files(spark, cfg, out, touched, exists)

    manifest_path = f"{out}/manifest.json"
    area_keys = {os.path.splitext(key)[0]: key for _, key, _ in area_files}
    with open(manifest_path, "w") as f:
        json.dump(build_manifest(months, len(pdf), datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                 {**area_keys, **map_extras.get("files", {})},
                                 {"lad_bnf": map_extras["lad_bnf"]} if "lad_bnf" in map_extras else None),
                  f, indent=2)
    print(f"export: {len(pdf):,} practice rows, {len(months)} months ({months[0]}..{months[-1]}), "
          f"{len(map_files)} map files -> {out}")

    if s3 is None:
        missing = [k for k, v in creds.items() if not v]
        print(f"export: R2 not configured (missing {', '.join(missing)}); upload skipped. "
              f"Files are in {out}")
        return
    upload_to_r2(
        [(parquet_path, "practice_month.parquet", "application/octet-stream"), *area_files, *map_files,
         (manifest_path, "manifest.json", "application/json")],   # manifest last
        s3, bucket)
