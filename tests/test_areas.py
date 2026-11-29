from datetime import date

from ingestion.areas import AREA_SERVICES, PAGE, build_dim_area, fetch_geojson, names_rows
from ingestion.geography import latest_onspd_release, to_silver_onspd

ONSPD = "lad_code string, county_code string, region_code string, date_terminated date"
NAMES = "level string, code string, name string, release string"


def names(spark):
    return spark.createDataFrame([
        ("lad", "E07000105", "Ashford", "r"), ("lad", "E06000002", "Middlesbrough", "r"),
        ("lad", "E09000001", "City of London", "r"), ("lad", "W06000001", "Anglesey", "r"),
        ("utla", "E10000016", "Kent", "r"), ("utla", "E06000002", "Middlesbrough", "r"),
        ("utla", "E09000001", "City of London", "r"),
        ("region", "E12000008", "South East", "r"), ("region", "E12000001", "North East", "r"),
        ("region", "E12000007", "London", "r")], NAMES)


def test_dim_area_uses_county_for_two_tier_and_lad_for_unitary(spark):
    onspd = spark.createDataFrame([
        ("E07000105", "E10000016", "E12000008", None),            # Ashford, in Kent
        ("E06000002", "E99999999", "E12000001", None),            # Middlesbrough: unitary, no county
        ("E09000001", "E99999999", "E12000007", None),
        ("W06000001", "E99999999", "W99999999", None),            # Welsh: excluded
    ], ONSPD)
    rows = {r.lad_code: r for r in build_dim_area(onspd, names(spark)).collect()}
    assert set(rows) == {"E07000105", "E06000002", "E09000001"}
    assert (rows["E07000105"].utla_code, rows["E07000105"].utla_name) == ("E10000016", "Kent")
    assert (rows["E06000002"].utla_code, rows["E06000002"].utla_name) == ("E06000002", "Middlesbrough")
    assert rows["E07000105"].region_name == "South East" and rows["E07000105"].lad_name == "Ashford"
    assert rows["E07000105"].boundary_release == "r"


def test_dim_area_hierarchy_is_the_most_common_combination_and_ignores_terminated(spark):
    onspd = spark.createDataFrame([
        ("E07000105", "E10000016", "E12000008", None), ("E07000105", "E10000016", "E12000008", None),
        ("E07000105", "E99999999", "E12000001", None),                 # one stray live postcode
        ("E07000105", "E99999999", "E12000001", date(2000, 1, 1)),     # terminated, ignored
        ("E07000105", "E99999999", "E12000001", date(2000, 1, 1)),
        ("E07000105", "E99999999", "E12000001", date(2000, 1, 1)),
    ], ONSPD)
    r = build_dim_area(onspd, names(spark)).first()
    assert (r.utla_code, r.region_code) == ("E10000016", "E12000008")


def test_dim_area_one_row_per_lad_and_unmatched_lad_has_null_name(spark):
    onspd = spark.createDataFrame([("E07009999", "E99999999", "E12000008", None)], ONSPD)   # code not in boundaries
    rows = build_dim_area(onspd, names(spark)).collect()
    assert len(rows) == 1 and rows[0].lad_name is None      # silver_areas turns this into a loud error


def test_names_rows_reads_the_configured_property_names():
    coll = {"features": [{"properties": {"LAD26CD": "E07000105", "LAD26NM": "Ashford"}}]}
    assert names_rows("lad", coll) == [{"level": "lad", "code": "E07000105", "name": "Ashford",
                                        "release": AREA_SERVICES["lad"]["service"]}]


class FakeResponse:
    def __init__(self, body): self.body = body
    def raise_for_status(self): pass
    def json(self): return self.body


class FakeSession:
    """Serves 'pages' of features, like the ArcGIS query endpoint with resultOffset."""
    def __init__(self, total): self.total, self.calls = total, []
    def get(self, url, timeout=None):
        offset = int(url.split("resultOffset=")[1].split("&")[0])
        self.calls.append(offset)
        n = min(PAGE, self.total - offset)
        return FakeResponse({"features": [{"properties": {}}] * n})


def test_fetch_geojson_pages_until_a_short_page():
    s = FakeSession(PAGE * 2 + 7)
    assert len(fetch_geojson(s, "lad")["features"]) == PAGE * 2 + 7
    assert s.calls == [0, PAGE, PAGE * 2]


def test_fetch_geojson_stops_on_an_error_body():
    class Err(FakeSession):
        def get(self, url, timeout=None): return FakeResponse({"error": {"code": 400}})
    try:
        fetch_geojson(Err(1), "lad")
    except RuntimeError as e:
        assert "400" in str(e)
    else:
        raise AssertionError("expected RuntimeError")


def test_silver_onspd_carries_county_and_region_with_year_drift(spark):
    df = spark.createDataFrame([("TS18 1HU", "", "", "E06000004", "QHM", "E10000099", "E12000001", "E01012000",
                                 "/v/ONSPD_AUG_2026_UK_TS.csv")],
        "pcds string, dointr string, doterm string, lad26cd string, icb26cd string, cty26cd string, "
        "rgn26cd string, lsoa21cd string, _source_file string")
    r = to_silver_onspd(latest_onspd_release(df)).first()
    assert (r.lad_code, r.county_code, r.region_code) == ("E06000004", "E10000099", "E12000001")
