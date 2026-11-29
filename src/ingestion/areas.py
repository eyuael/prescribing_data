"""Area dimension and boundaries for the map: English LAD -> upper-tier council -> region.

Two inputs, both already proven to line up (296 LADs, 153 UTLAs, 9 regions):
  * hierarchy   from ONSPD (silver_onspd): every postcode carries its LAD, county and
                region code, and each LAD maps to exactly one of each;
  * names + shapes from the ONS Open Geography boundary services (ArcGIS), in BUC form
                (ultra-generalised, a few hundred KB per level, fine for a browser).

Upper-tier council (UTLA) = the county where one exists (two-tier areas such as Kent),
otherwise the LAD itself (unitaries, metropolitan districts, London boroughs). ONSPD
marks "no county" with E99999999.

Codes change when councils are reorganised, so the boundary release and the ONSPD
release must use the same code vintage. `silver_areas` checks that every English LAD
in ONSPD has a boundary and raises if not; fix it by bumping AREA_SERVICES.

Files:
    landing/areas/area_names.csv      level,code,name,release     -> bronze_area_names (Auto Loader)
    landing/boundaries/<level>__<service>.geojson                -> published to R2 by `export`
    dim_area                          one row per English LAD
"""
import csv
import json
import os
import shutil
import urllib.parse

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .autoloader import load_to_bronze
from .config import Config

ARCGIS = "https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services"
# Newest releases whose code vintage matches the ONSPD we load (lad26cd / cty26cd / rgn26cd).
AREA_SERVICES = {
    "lad": {"service": "Local_Authority_Districts_May_2026_Boundaries_UK_BUC", "code": "LAD26CD", "name": "LAD26NM"},
    "utla": {"service": "Counties_and_Unitary_Authorities_December_2025_Boundaries_UK_BUC",
             "code": "CTYUA25CD", "name": "CTYUA25NM"},
    "region": {"service": "Regions_December_2025_Boundaries_EN_BUC", "code": "RGN25CD", "name": "RGN25NM"},
}
NO_COUNTY = "E99999999"
PAGE = 500
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; epd-pipeline)"}


# ---- landing -------------------------------------------------------------

def boundary_path(cfg: Config, level: str) -> str:
    return f"{cfg.landing('boundaries')}/{level}__{AREA_SERVICES[level]['service']}.geojson"


def fetch_geojson(session, level: str) -> dict:
    """England features for one level, geometry precision 4 (about 10 m), WGS84, paged."""
    spec = AREA_SERVICES[level]
    features, offset = [], 0
    while True:
        params = {"where": f"{spec['code']} LIKE 'E%'", "outFields": f"{spec['code']},{spec['name']}",
                  "outSR": 4326, "geometryPrecision": 4, "f": "geojson",
                  "resultOffset": offset, "resultRecordCount": PAGE, "orderByFields": spec["code"]}
        r = session.get(f"{ARCGIS}/{spec['service']}/FeatureServer/0/query?{urllib.parse.urlencode(params)}", timeout=120)
        r.raise_for_status()
        body = r.json()
        if "error" in body:
            raise RuntimeError(f"{spec['service']}: {body['error']}")
        features += body["features"]
        if len(body["features"]) < PAGE and not body.get("exceededTransferLimit"):
            return {"type": "FeatureCollection", "features": features}
        offset += len(body["features"])


def names_rows(level: str, collection: dict) -> list[dict]:
    spec = AREA_SERVICES[level]
    return [{"level": level, "code": f["properties"][spec["code"]], "name": f["properties"][spec["name"]],
             "release": spec["service"]} for f in collection["features"]]


def ingest_areas(cfg: Config) -> None:
    import requests

    for d in (cfg.landing("areas"), cfg.landing("boundaries"), f"{cfg.vol}/_staging"):
        os.makedirs(d, exist_ok=True)
    session = requests.Session()
    session.headers.update(HEADERS)
    rows = []
    for level in AREA_SERVICES:
        path = boundary_path(cfg, level)
        if os.path.exists(path):
            collection = json.load(open(path))
        else:
            collection = fetch_geojson(session, level)
            tmp = f"{cfg.vol}/_staging/{os.path.basename(path)}"
            with open(tmp, "w") as f:
                json.dump(collection, f, separators=(",", ":"))
            shutil.move(tmp, path)
            print(f"areas: {level} {len(collection['features'])} features downloaded")
        rows += names_rows(level, collection)

    tmp = f"{cfg.vol}/_staging/area_names.csv"
    with open(tmp, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["level", "code", "name", "release"])
        w.writeheader()
        w.writerows(rows)
    shutil.move(tmp, f"{cfg.landing('areas')}/area_names.csv")


# ---- dimension (pure DataFrame function) ---------------------------------

def build_dim_area(onspd: DataFrame, names: DataFrame) -> DataFrame:
    """One row per English LAD with its upper-tier council and region.

    `onspd` needs lad_code, county_code, region_code; `names` is level/code/name/release.
    A LAD's hierarchy is the most common (county, region) over its live postcodes, so a
    stray postcode can't move a whole council.
    """
    lads = (onspd.where(F.col("lad_code").startswith("E") & F.col("date_terminated").isNull())
                 .groupBy("lad_code", "county_code", "region_code").count())
    w = Window.partitionBy("lad_code").orderBy(F.col("count").desc(), F.col("county_code").asc_nulls_last())
    top = lads.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "count")
    top = top.withColumn("utla_code",
                         F.coalesce(F.when(F.col("county_code") != NO_COUNTY, F.col("county_code")), F.col("lad_code")))

    def named(level, code_col, name_col, extra=()):
        n = names.where(F.col("level") == level).select(
            F.col("code").alias(code_col), F.col("name").alias(name_col), *extra)
        return n

    out = (top.join(named("lad", "lad_code", "lad_name", [F.col("release").alias("boundary_release")]), "lad_code", "left")
              .join(named("utla", "utla_code", "utla_name"), "utla_code", "left")
              .join(named("region", "region_code", "region_name"), "region_code", "left"))
    return out.select("lad_code", "lad_name", "utla_code", "utla_name", "region_code", "region_name",
                      "boundary_release")


# ---- tables --------------------------------------------------------------

def silver_areas(spark: SparkSession, cfg: Config) -> None:
    for t in (cfg.silver_onspd, cfg.bronze_area_names):
        if not spark.catalog.tableExists(t):
            raise RuntimeError(f"{t} missing; run the geography stage and the areas ingest first")
    names = spark.table(cfg.bronze_area_names)
    onspd = spark.table(cfg.silver_onspd)
    if "county_code" not in onspd.columns or "region_code" not in onspd.columns:
        raise RuntimeError("silver_onspd has no county_code/region_code; rerun the geography stage")

    dim = build_dim_area(onspd, names)
    # Code-vintage check: every English LAD in ONSPD must have a boundary and names.
    unnamed = dim.where(F.col("lad_name").isNull()).select("lad_code").collect()
    if unnamed:
        raise RuntimeError(f"{len(unnamed)} English LADs in ONSPD have no boundary (e.g. "
                           f"{[r.lad_code for r in unnamed[:5]]}): the boundary release is older than the ONSPD "
                           f"code vintage. Bump AREA_SERVICES in areas.py.")
    (dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(cfg.dim_area))
    d = spark.table(cfg.dim_area)
    print(f"dim_area: {d.count():,} LADs, {d.select('utla_code').distinct().count()} upper-tier councils, "
          f"{d.select('region_code').distinct().count()} regions")
    if d.count() < 250:    # England has 296 LADs
        raise RuntimeError("dim_area has too few LADs; partial load?")
    missing = d.where("utla_name IS NULL OR region_name IS NULL").count()
    if missing:
        raise RuntimeError(f"{missing} LADs lack an upper-tier or region name")


def areas(spark: SparkSession, cfg: Config) -> None:
    """Boundaries + names -> bronze_area_names -> dim_area."""
    ingest_areas(cfg)
    load_to_bronze(spark, cfg, name="bronze_area_names", landing=cfg.landing("areas"),
                   table=cfg.bronze_area_names)
    silver_areas(spark, cfg)
