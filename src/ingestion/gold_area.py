"""Gold for the map: prescribing by local authority district (LAD) x month x BNF group.

Tables
    gold_lad_month        lad_code, year_month, practices, list_size, items, actual_cost
                          the denominator: registered patients in each LAD-month
    gold_lad_month_bnf    lad_code, year_month, bnf_level, bnf_code, items, actual_cost
                          long format: one row per LAD-month-group, for five levels
                          (chapter, section, paragraph, chemical_substance, product)
    dim_bnf_group         bnf_level, bnf_code, bnf_name + parent codes, for pickers and labels
                          (product rows carry the chemical_substance_code parent as well)

Rate = items in a group / list_size in the LAD x 1,000, computed by the reader
(sum then divide, never an average of rates).

Rules that make the numbers comparable
  * Population: only practices that have a LAD AND a list size count, on BOTH sides of
    the ratio. Otherwise a practice with no list size would add items but no patients.
  * Groups follow TODAY's BNF classification: a presentation is placed using
    dim_bnf, whose hierarchy comes from the successor code when a code was retired and
    recoded (e.g. the Fostair inhaler move in 2026), so a group's history is unbroken.
  * Presentations that are not in dim_bnf (unmapped) are left out of the group rows and
    reported, never silently bucketed. The stage fails if too many items are unmapped.
  * Items are per presentation, so a LAD's chapter rows sum to its mapped items and the
    section/paragraph/chemical rows roll up the same way (tests check this).
"""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .config import Config
from .gold import _replace_months

# (level name, column in dim_bnf holding that level's code)
LEVELS = [("chapter", "chapter_code"), ("section", "section_code"),
          ("paragraph", "paragraph_code"), ("chemical_substance", "chemical_substance_code"),
          ("product", "product_code")]
# A product is one brand (or the generic) of a chemical substance: sertraline -> Lustral, Contulen, generic.
PARENT_COLS = ["chapter_code", "section_code", "paragraph_code", "chemical_substance_code"]
PARENTS = {"chapter": [], "section": ["chapter_code"], "paragraph": ["chapter_code", "section_code"],
           "chemical_substance": ["chapter_code", "section_code", "paragraph_code"],
           "product": ["chapter_code", "section_code", "paragraph_code", "chemical_substance_code"]}
MIN_MAPPED = 0.95   # below this share of items mapped to a BNF group, something is wrong (e.g. null bnf_code)


def population(practice_month: DataFrame) -> DataFrame:
    """Practice-months that can be placed on the map and have a denominator."""
    return (practice_month
            .where(F.col("lad_code").isNotNull() & (F.col("list_size") > 0))
            .select("year_month", "practice_code", "lad_code", "list_size", "items", "actual_cost"))


def lad_month(practice_month: DataFrame) -> DataFrame:
    return (population(practice_month).groupBy("lad_code", "year_month").agg(
        F.countDistinct("practice_code").alias("practices"),
        F.sum("list_size").alias("list_size"),
        F.sum("items").alias("items"),
        F.sum("actual_cost").alias("actual_cost")))


def lad_month_bnf(silver: DataFrame, practice_month: DataFrame, dim_bnf: DataFrame) -> DataFrame:
    """Aggregate EPD rows to LAD x month x BNF group at all five levels.

    Aggregates once at the finest grain, then rolls up, so the large EPD table is read
    and shuffled a single time. The finest grain is the product: every presentation belongs to exactly one
    product, and product -> chemical -> paragraph -> section -> chapter is a strict hierarchy.
    """
    pm = population(practice_month).select("year_month", "practice_code", "lad_code")
    d = dim_bnf.select(F.col("presentation_code").alias("_code"), *[c for _, c in LEVELS])
    fine = (silver.select("year_month", "practice_code", "bnf_code", "items", "actual_cost")
                  .join(F.broadcast(pm), ["year_month", "practice_code"])
                  .join(F.broadcast(d), F.col("bnf_code") == F.col("_code"), "left")
                  .groupBy("lad_code", "year_month", *[c for _, c in LEVELS])
                  .agg(F.sum("items").alias("items"), F.sum("actual_cost").alias("actual_cost")))
    parts = []
    for level, col in LEVELS:
        parts.append(fine.where(F.col(col).isNotNull())
                         .groupBy("lad_code", "year_month", col)
                         .agg(F.sum("items").alias("items"), F.sum("actual_cost").alias("actual_cost"))
                         .select("lad_code", "year_month", F.lit(level).alias("bnf_level"),
                                 F.col(col).alias("bnf_code"), "items", "actual_cost"))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def bnf_groups(dim_bnf: DataFrame) -> DataFrame:
    """Names and parents for every group at every level (small; drives the pickers)."""
    out = None
    for level, col in LEVELS:
        parents = [F.col(c) if c in PARENTS[level] else F.lit(None).cast("string").alias(c)
                   for c in PARENT_COLS]
        part = (dim_bnf.where(F.col(col).isNotNull())
                       .select(F.lit(level).alias("bnf_level"), F.col(col).alias("bnf_code"),
                               F.col(f"{level}_name").alias("bnf_name"), *parents,
                               "is_current", "last_seen_snapshot"))
        out = part if out is None else out.unionByName(part)
    # A code can appear on many rows (and, for retired ones, with older names): prefer current, then newest.
    w = Window.partitionBy("bnf_level", "bnf_code").orderBy(
        F.col("is_current").desc(), F.col("last_seen_snapshot").desc(), F.col("bnf_name").asc_nulls_last())
    # is_current: the group still has a current presentation. Pickers can hide the rest by default;
    # retired groups stay so old months still have labels.
    return (out.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
               .drop("_rn", "last_seen_snapshot")
               .select("bnf_level", "bnf_code", "bnf_name", *PARENT_COLS, "is_current"))


def mapped_share(lad_month_df: DataFrame, bnf_df: DataFrame) -> list:
    """Per month: items in the population vs items that reached a BNF group (chapter level)."""
    total = lad_month_df.groupBy("year_month").agg(F.sum("items").alias("total"))
    mapped = (bnf_df.where("bnf_level = 'chapter'").groupBy("year_month").agg(F.sum("items").alias("mapped")))
    return (total.join(mapped, "year_month", "left").orderBy("year_month").collect())


def gold_area(spark: SparkSession, cfg: Config) -> None:
    for t in (cfg.gold_practice_month, cfg.dim_bnf):
        if not spark.catalog.tableExists(t):
            raise RuntimeError(f"{t} missing; run gold and bnf first")
    months = cfg.months()
    dates = [F.lit(f"{m[:4]}-{m[4:]}-01").cast("date") for m in months]
    silver = spark.table(cfg.silver).where(F.col("year_month").isin(dates))
    pm = spark.table(cfg.gold_practice_month).where(F.col("year_month").isin(dates))
    dim = spark.table(cfg.dim_bnf)

    lm, bnf = lad_month(pm), lad_month_bnf(silver, pm, dim)
    # Materialise before writing so the check below reads what will be written.
    _replace_months(spark, lm, cfg.gold_lad_month, months)
    _replace_months(spark, bnf, cfg.gold_lad_month_bnf, months)
    (bnf_groups(dim).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(cfg.dim_bnf_group))

    in_dates = "year_month IN (" + ", ".join(f"DATE'{m[:4]}-{m[4:]}-01'" for m in months) + ")"
    bad = []
    for r in mapped_share(spark.table(cfg.gold_lad_month).where(in_dates),
                          spark.table(cfg.gold_lad_month_bnf).where(in_dates)):
        share = (r["mapped"] or 0) / max(r["total"] or 0, 1)
        print(f"gold_area {r['year_month']}: {share:.2%} of items mapped to a BNF group")
        if share < MIN_MAPPED:
            bad.append(f"{r['year_month']}: {share:.2%}")
    n = spark.table(cfg.gold_lad_month_bnf).where(in_dates).count()
    print(f"gold_lad_month_bnf: {n:,} rows for {len(months)} month(s); "
          f"dim_bnf_group: {spark.table(cfg.dim_bnf_group).count():,} groups")
    if bad:
        raise RuntimeError("Too few items mapped to BNF groups (limit "
                           f"{MIN_MAPPED:.0%}): {', '.join(bad)}. Is bnf_code null for that month, "
                           "or is dim_bnf stale?")
