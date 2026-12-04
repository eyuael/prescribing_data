from datetime import date

from ingestion.gold_area import bnf_groups, lad_month, lad_month_bnf, mapped_share

M = date(2026, 9, 1)

PM = ("year_month date, practice_code string, lad_code string, list_size bigint, items bigint, actual_cost double")
SILVER = "year_month date, practice_code string, bnf_code string, items bigint, actual_cost double"
DIM = ("presentation_code string, chapter_code string, chapter_name string, section_code string, section_name string, "
       "paragraph_code string, paragraph_name string, chemical_substance_code string, chemical_substance_name string, "
       "product_code string, product_name string, is_current boolean, last_seen_snapshot string")


def dim(spark):
    return spark.createDataFrame([
        # two antipsychotics and an antidepressant; one recoded old presentation pointing at today's product
        ("0402010A0AAAAAA", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010A0", "Haloperidol", "0402010A0AA", "Haloperidol", True, "2026-10"),
        ("0402010B0AAAAAA", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010B0", "Olanzapine", "0402010B0AA", "Olanzapine", True, "2026-10"),
        ("0402010B0BBAAAA", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010B0", "Olanzapine", "0402010B0BB", "Zyprexa", True, "2026-10"),
        ("0403010A0AAAAAA", "04", "CNS", "0403", "Depression", "040301", "Tricyclics", "0403010A0", "Amitriptyline", "0403010A0AA", "Amitriptyline", True, "2026-10"),
        ("OLDCODE00000000", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010B0", "Olanzapine", "0402010B0AA", "Olanzapine", False, "2025-12"),
    ], DIM)


def pm(spark):
    return spark.createDataFrame([
        (M, "A1", "E07000001", 1000, 0, 0.0), (M, "A2", "E07000001", 3000, 0, 0.0),
        (M, "B1", "E07000002", 2000, 0, 0.0),
        (M, "N1", None, 5000, 0, 0.0),              # no LAD: cannot be placed
        (M, "Z1", "E07000002", None, 0, 0.0),       # no list size: no denominator
    ], PM)


def silver(spark):
    return spark.createDataFrame([
        (M, "A1", "0402010A0AAAAAA", 10, 100.0), (M, "A1", "0403010A0AAAAAA", 5, 20.0),
        (M, "A2", "0402010B0AAAAAA", 20, 200.0), (M, "A2", "OLDCODE00000000", 4, 40.0),   # retired code, same product
        (M, "A2", "0402010B0BBAAAA", 6, 60.0),                                            # a brand of the same chemical
        (M, "B1", "0402010A0AAAAAA", 7, 70.0), (M, "B1", "UNKNOWN00000000", 3, 30.0),     # unmapped
        (M, "N1", "0402010A0AAAAAA", 99, 990.0), (M, "Z1", "0402010A0AAAAAA", 98, 980.0),
    ], SILVER)


def rows(df):
    return {(r.lad_code, r.bnf_level, r.bnf_code): r for r in df.collect()}


def test_lad_month_counts_only_the_placeable_population(spark):
    r = {x.lad_code: x for x in lad_month(pm(spark)).collect()}
    assert set(r) == {"E07000001", "E07000002"}                # null-LAD practice dropped
    assert (r["E07000001"].practices, r["E07000001"].list_size) == (2, 4000)
    assert (r["E07000002"].practices, r["E07000002"].list_size) == (1, 2000)   # Z1 has no list size


def test_bnf_rows_use_the_same_population_as_the_denominator(spark):
    out = rows(lad_month_bnf(silver(spark), pm(spark), dim(spark)))
    # N1 (no LAD) and Z1 (no list size) never appear, even though they have items
    assert out[("E07000002", "chapter", "04")].items == 7
    assert ("E07000002", "paragraph", "040201") in out and out[("E07000002", "paragraph", "040201")].items == 7


def test_levels_roll_up_consistently(spark):
    out = rows(lad_month_bnf(silver(spark), pm(spark), dim(spark)))
    a = "E07000001"
    assert out[(a, "product", "0402010A0AA")].items == 10
    assert out[(a, "product", "0402010B0AA")].items == 24                 # 20 + 4 on the retired code
    assert out[(a, "product", "0402010B0BB")].items == 6                  # the brand, separately
    assert out[(a, "chemical_substance", "0402010A0")].items == 10
    assert out[(a, "chemical_substance", "0402010B0")].items == 30        # generic 24 + brand 6
    assert out[(a, "paragraph", "040201")].items == 40                    # 10 + 30
    assert out[(a, "section", "0402")].items == 40 and out[(a, "section", "0403")].items == 5
    assert out[(a, "chapter", "04")].items == 45                          # 40 + 5
    assert out[(a, "chapter", "04")].actual_cost == 420.0


def test_every_level_sums_to_the_same_total_per_lad(spark):
    out = lad_month_bnf(silver(spark), pm(spark), dim(spark)).collect()
    totals = {}
    for r in out:
        totals.setdefault((r.lad_code, r.bnf_level), 0)
        totals[(r.lad_code, r.bnf_level)] += r.items
    for lad in ("E07000001", "E07000002"):
        assert len({totals[(lad, lvl)] for lvl in ("chapter", "section", "paragraph", "chemical_substance", "product")}) == 1


def test_retired_code_is_counted_in_todays_group(spark):
    out = rows(lad_month_bnf(silver(spark), pm(spark), dim(spark)))
    # OLDCODE... carries dim_bnf's (successor) hierarchy, so it sits with Olanzapine, not as its own group
    assert not any(k[2] == "OLDCODE00000000" for k in out)


def test_mapped_share_reconciles_against_practice_month_items(spark):
    pmf = spark.createDataFrame([
        (M, "A1", "E07000001", 1000, 15, 120.0), (M, "A2", "E07000001", 3000, 30, 300.0),
        (M, "B1", "E07000002", 2000, 10, 100.0)], PM)
    lm, bnf = lad_month(pmf), lad_month_bnf(silver(spark), pmf, dim(spark))
    r = mapped_share(lm, bnf)[0]
    assert (r.total, r.mapped) == (55, 52)                # the 3 unmapped items are the gap
    assert round(r.mapped / r.total, 4) == 0.9455


def test_bnf_groups_names_parents_and_prefers_current(spark):
    d = spark.createDataFrame([
        ("0402010B0AAAAAA", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010B0", "Olanzapine", "0402010B0AA", "Olanzapine", True, "2026-10"),
        ("OLDCODE00000000", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010B0", "Olanzapine (old name)", "0402010B0AA", "Olanzapine (old)", False, "2025-12"),
    ], DIM)
    g = {(r.bnf_level, r.bnf_code): r for r in bnf_groups(d).collect()}
    assert g[("chemical_substance", "0402010B0")].bnf_name == "Olanzapine"             # current beats retired
    assert g[("chemical_substance", "0402010B0")].paragraph_code == "040201"
    assert g[("chemical_substance", "0402010B0")].chemical_substance_code is None       # a chemical is not its own parent
    assert g[("paragraph", "040201")].bnf_name == "Antipsychotic drugs" and g[("paragraph", "040201")].section_code == "0402"
    assert g[("chapter", "04")].chapter_code is None and g[("chapter", "04")].bnf_name == "CNS"
    assert len(g) == 5
    assert g[("chemical_substance", "0402010B0")].is_current is True


def test_bnf_groups_products_know_their_chemical(spark):
    g = {(r.bnf_level, r.bnf_code): r for r in bnf_groups(dim(spark)).collect()}
    brand = g[("product", "0402010B0BB")]
    assert brand.bnf_name == "Zyprexa"
    assert (brand.chemical_substance_code, brand.paragraph_code, brand.section_code, brand.chapter_code) == \
        ("0402010B0", "040201", "0402", "04")


def test_bnf_groups_marks_groups_with_no_current_presentation(spark):
    d = spark.createDataFrame([
        ("OLDCODE00000000", "04", "CNS", "0402", "Psychoses", "040201", "Antipsychotic drugs", "0402010Z0", "Retired drug", "0402010Z0AA", "Retired drug", False, "2025-12"),
    ], DIM)
    g = {(r.bnf_level, r.bnf_code): r for r in bnf_groups(d).collect()}
    assert g[("chemical_substance", "0402010Z0")].is_current is False
