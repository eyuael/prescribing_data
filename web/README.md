# Web app: prescriptions per 1,000 patients by deprivation decile

Static page. DuckDB-WASM reads `practice_month.parquet` in the browser, so there is no API and no
Databricks compute at view time. The pipeline's `export` stage publishes the data.

## Data location

The page loads `manifest.json` and `practice_month.parquet` from `./data` by default, or from
`?data=https://<your-r2-domain>`.

## Run locally with real data

```
databricks fs cp dbfs:/Volumes/workspace/epd/raw/export/practice_month.parquet web/data/
databricks fs cp dbfs:/Volumes/workspace/epd/raw/export/manifest.json web/data/
python3 -m http.server 8000 --directory web      # then open http://localhost:8000
```
(`web/data/` is git-ignored. Don't deploy it to Pages; data belongs in R2.)

## Publish to Cloudflare

1. **R2 bucket**: create one, then make it readable: a custom domain, or the `r2.dev` subdomain for testing.
2. **CORS** on the bucket, so the page may fetch from it. The map reads large Parquet files with HTTP
   range requests, and DuckDB-WASM opens a file with a `HEAD` request, so `HEAD` must be allowed and the
   range headers exposed (without these the browser blocks the read: "NetworkError ... XMLHttpRequest"):
   ```
   wrangler r2 bucket cors set <bucket> --file cors.json
   ```
   ```json
   {"rules": [{"allowed": {"origins": ["https://<project>.pages.dev", "https://*.<project>.pages.dev", "http://localhost:8000"],
                           "methods": ["GET", "HEAD"], "headers": ["*"]},
               "exposeHeaders": ["Content-Length", "Content-Range", "Accept-Ranges", "ETag"],
               "maxAgeSeconds": 3600}]}
   ```
3. **API token**: R2 token with Object Read & Write, scoped to that bucket.
4. **Databricks secrets** (the `export` stage reads scope `epd`):
   ```
   databricks secrets create-scope epd
   databricks secrets put-secret epd r2_account_id        --string-value <account id>
   databricks secrets put-secret epd r2_access_key_id     --string-value <key id>
   databricks secrets put-secret epd r2_secret_access_key --string-value <secret>
   databricks secrets put-secret epd r2_bucket            --string-value <bucket name>
   ```
   Without these the stage still writes the files to the volume and skips the upload.
5. **Pages**: `npx wrangler pages deploy web --project-name <name>`, then open
   `https://<project>.pages.dev/?data=https://<your-r2-domain>`. To drop the query string, change
   the `DATA_BASE` default at the top of `app.js`.

Files are cached for five minutes (`Cache-Control: max-age=300`), so a new export shows up quickly.

## Map data layout (published by the `export` stage)

| File | Contents |
|---|---|
| `lad_bnf/<level>_<year>.parquet` | LAD x month x BNF group; levels `chapter`, `section`, `paragraph`, `chemical_substance`, `product`; sorted by `(bnf_code, year_month, lad_code)`; about 100,000-row groups (the product file is written by Spark, about 170,000) |
| `lad_month.parquet` | the denominator per LAD-month: `practices`, `list_size`, `items`, `actual_cost` |
| `bnf_groups.json` | names and parent codes for every group above product |
| `bnf_products.json` | the products in the data, compact: `{c: code, n: name, p: chemical code, cur}`; the page loads it in the background |
| `areas.json`, `boundaries_{lad,utla,region}.geojson` | LAD -> upper-tier council -> region, and England shapes |
| `manifest.json` | every file, plus `lad_bnf[level][year]` -> key; written last |

Query one group with a `WHERE bnf_code = ...` filter: Parquet statistics then let DuckDB-WASM fetch only
the matching row groups (measured on the real published files, from the Pages origin: one medicine over a year =
6 range requests and 376 KB of a 26.5 MB file in about 0.8 s; one product over a year = 6-7 requests and 164-427 KB of a
49 MB file in about 0.6 s).
Avoid unfiltered scans of the big levels (chemical file unfiltered: 9.3 MB, 110 requests, 7 s; product file unfiltered:
17.9 MB, 534 requests, 31 s).
Compute rates in the page as `sum(items) / sum(list_size) * 1000`, never as an average of rates.

## Pages

| Page | What it shows |
|---|---|
| `index.html` + `app.js` | items per 1,000 patients by deprivation decile over time (`practice_month.parquet`) |
| `map.html` + `map.js` | choropleth by local authority district: pick any BNF chapter, section, group or medicine, a month and a measure (items or cost); click an area for its trend against England and what the group is made of |

`shared.js` holds the DuckDB-WASM loader and helpers both pages use; `ticks.js` is the dependency-free axis-tick helper
(unit-tested: `node --test web/`). Publish all of `index.html app.js shared.js ticks.js map.html map.js`.

### Map page: how it works
- **Loaded once:** `areas.json`, `boundaries_lad.geojson`, `bnf_groups.json`, `lad_month.parquet` (about 1.3 MB).
- **On choosing a group:** one filtered query, `WHERE bnf_code = ...`, over that level's year files returns the group's
  items and cost for every LAD and month (a few hundred KB of range reads). Changing month, measure, area or zoom
  afterwards needs no further download.
- **Clicking an area:** one more filtered query on the child level (e.g. a group's chemical substances) for that LAD and month.
- **Colours:** five equal-count classes pooled over all months, so a colour means the same in every month. The ramp is
  one blue, validated with the dataviz ordinal check in light and dark (dark flips: lighter = more).
- **Volume floor:** areas with fewer than 20 items in the group that month are grey, not coloured (rates from tiny
  counts are noise).
- **All medicines and drill-down:** the default view is *All medicines* (total per area, from `lad_month.parquet`; no
  extra download). The panel's "what makes it up" rows are clickable: All medicines -> chapter -> section -> group ->
  medicine -> product (a brand, or the generic), with breadcrumbs to step back up. The product list loads in the
  background, so searching for a brand works a moment after the page opens. `g=all:ALL` is the root.
- **Shareable URL:** `map.html?g=<level>:<code>&m=YYYY-MM&metric=items|cost&a=<LAD code>`, e.g.
  `?g=paragraph:040201&m=2026-09&a=E07000062` (antipsychotic drugs, Hastings).
- **Table view** is the accessible twin of the map: every area, ranked, with items and registered patients.
- **Preview before publishing:** `wrangler pages deploy <dir> --project-name <project> --branch staging` gives
  `https://staging.<project>.pages.dev`. The bucket's CORS rule must also allow `https://*.<project>.pages.dev`.

### Medicines with no prescriptions
The BNF lists medicines nobody was prescribed in the months we hold (e.g. nandrolone decanoate). Choosing one shows an
explicit "no prescriptions recorded" caption, a "no data" legend and a note instead of a trend chart, and the page
stays usable. (A zero-valued series used to freeze the page: `niceTicks(0)` looped forever. It is now covered by
`ticks.test.mjs`.)
