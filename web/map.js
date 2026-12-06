// Prescribing by local authority district: choropleth + detail panel.
//
// Data (all published by the `export` stage, see web/README.md):
//   areas.json, boundaries_lad.geojson, bnf_groups.json, lad_month.parquet      small, loaded once
//   lad_bnf/<level>_<year>.parquet                                              big, read by HTTP range
//
// Choosing a group loads that group's values for ALL LADs and ALL months in one filtered query (a few
// hundred KB of range reads). Month, measure, area and zoom changes afterwards are instant and local.
import { duckdb, DATA_BASE, fmt, monthLabel, monthLong, ord, el, niceTicks, openDb, getJSON, sqlStr }
  from "./shared.js";

const LEVELS = ["chapter", "section", "paragraph", "chemical_substance", "product"];
// A "medicine" is a chemical substance (sertraline); a "product" is one brand or the generic of it (Lustral).
const LEVEL_LABEL = { all: "All", chapter: "Chapter", section: "Section", paragraph: "Group", chemical_substance: "Medicine", product: "Product" };
const CHILD = { all: "chapter", chapter: "section", section: "paragraph", paragraph: "chemical_substance", chemical_substance: "product" };
// "All medicines" is not a BNF group: it is the total for every district-month, taken from lad_month.parquet.
const ALL_GROUP = { bnf_level: "all", bnf_code: "ALL", bnf_name: "All medicines", is_current: true,
                    chapter_code: null, section_code: null, paragraph_code: null };
const PARENT_FIELD = { section: "chapter_code", paragraph: "section_code", chemical_substance: "paragraph_code", product: "chemical_substance_code" };
const MIN_ITEMS = 20;              // below this a rate is too noisy to colour
const DEFAULT_GROUP = "all:ALL";
const NS = 5;                      // map classes

const $ = (id) => document.getElementById(id);
const state = { group: null, month: null, metric: "items", lad: null, level: "all", retired: false, zoom: "all", empty: false };
const ctx = {};                    // loaded data
let groupData = new Map();         // month -> Map(lad -> {items, cost})
let breaks = [];                   // class boundaries for the current group + measure
let nodataClass = "nodata";
const registered = new Set();
let groupToken = 0, breakToken = 0;

// ---- helpers ------------------------------------------------------------

const fmtRate = (v) => (v === 0 ? "0" : v >= 100 ? fmt(v) : v >= 10 ? v.toFixed(1) : v >= 1 ? v.toFixed(2) : v.toFixed(3));
const fmtVal = (v, metric = state.metric) => (metric === "cost" ? "£" + fmtRate(v) : fmtRate(v));
const metricName = (m = state.metric) => (m === "cost" ? "Cost" : "Items");
const unitText = (m = state.metric) => (m === "cost" ? "£ of cost per 1,000 patients" : "items per 1,000 patients");
const key = (g) => `${g.bnf_level}:${g.bnf_code}`;

function setStatus(text, error = false) {
  const s = $("status");
  s.hidden = !text; s.textContent = text || ""; s.className = error ? "error" : "";
}

function syncUrl() {
  const p = new URLSearchParams(location.search);
  p.set("g", key(state.group)); p.set("m", state.month); p.set("metric", state.metric);
  state.lad ? p.set("a", state.lad) : p.delete("a");
  history.replaceState(null, "", `${location.pathname}?${p}`);
}

// ---- data ---------------------------------------------------------------

async function loadAll() {
  ctx.manifest = await getJSON("manifest.json");
  const f = ctx.manifest.files;
  if (!f.bnf_groups || !f.areas || !f.boundaries_lad || !f.lad_month || !ctx.manifest.lad_bnf) {
    throw new Error("The published data has no map files yet (run the export stage).");
  }
  const [areas, groups, geo] = await Promise.all([getJSON(f.areas), getJSON(f.bnf_groups), getJSON(f.boundaries_lad)]);
  ctx.geo = geo;
  ctx.areas = new Map(areas.map((a) => [a.lad_code, a]));
  prepGroups(groups);
  // Start now so it overlaps with starting DuckDB; a failure only costs the product level.
  ctx.productsReady = loadProducts().catch((e) => console.warn("products unavailable:", e));

  ctx.db = await openDb();
  ctx.conn = await ctx.db.connect();
  // Denominators: small, so a plain GET into memory.
  const res = await fetch(`${DATA_BASE}/${f.lad_month}`);
  if (!res.ok) throw new Error(`${f.lad_month}: HTTP ${res.status}`);
  await ctx.db.registerFileBuffer("lad_month.parquet", new Uint8Array(await res.arrayBuffer()));
  const rows = (await ctx.conn.query(`
    SELECT strftime(year_month, '%Y-%m') AS m, lad_code, CAST(list_size AS DOUBLE) AS list_size,
           CAST(items AS DOUBLE) AS items, CAST(actual_cost AS DOUBLE) AS cost
    FROM read_parquet('lad_month.parquet')`)).toArray().map((r) => r.toJSON());
  ctx.lm = new Map();
  ctx.totals = new Map();          // month -> Map(lad -> {items, cost}) for "All medicines"
  for (const r of rows) {
    if (!ctx.lm.has(r.m)) { ctx.lm.set(r.m, new Map()); ctx.totals.set(r.m, new Map()); }
    ctx.lm.get(r.m).set(r.lad_code, r.list_size);
    ctx.totals.get(r.m).set(r.lad_code, { items: r.items, cost: r.cost });
  }
  ctx.months = [...ctx.lm.keys()].sort();
  if (!ctx.months.length) throw new Error("No months with registered-patient data.");
}

function prepGroups(groups) {
  const order = Object.fromEntries(LEVELS.map((l, i) => [l, i]));
  ctx.byKey = new Map();
  for (const g of groups) ctx.byKey.set(key(g), g);
  const name = (level, code) => ctx.byKey.get(`${level}:${code}`)?.bnf_name || null;
  for (const g of groups) {
    g.name_l = (g.bnf_name || "").toLowerCase();
    g.order = order[g.bnf_level] ?? 9;
    g.path = [name("chapter", g.chapter_code), name("section", g.section_code), name("paragraph", g.paragraph_code)]
      .filter(Boolean).join(" › ");
  }
  Object.assign(ALL_GROUP, { name_l: "all medicines", order: -1, path: "" });
  ctx.byKey.set(key(ALL_GROUP), ALL_GROUP);
  groups.unshift(ALL_GROUP);
  ctx.groups = groups;
  ctx.children = new Map();      // "level:code" -> child groups
  ctx.children.set(key(ALL_GROUP), groups.filter((g) => g.bnf_level === "chapter"));
  for (const g of groups) {
    const field = PARENT_FIELD[g.bnf_level];
    if (!field || !g[field]) continue;
    const parentLevel = LEVELS[order[g.bnf_level] - 1];
    const k = `${parentLevel}:${g[field]}`;
    if (!ctx.children.has(k)) ctx.children.set(k, []);
    ctx.children.get(k).push(g);
  }
}

/** Products (brands and generics) are a separate, larger file, so they load after the page is up.
 *  Searching and drilling into a medicine wait for `ctx.productsReady`. */
async function loadProducts() {
  const file = ctx.manifest.files.bnf_products;
  if (!file) return;
  const recs = await getJSON(file);                 // [{c: code, n: name, p: chemical code, cur: bool}]
  const order = LEVELS.indexOf("product");
  for (const r of recs) {
    const chem = ctx.byKey.get(`chemical_substance:${r.p}`);
    // The BNF names the generic product exactly like its chemical (code ends AA): say so, it reads as a duplicate otherwise.
    const generic = r.c.slice(9) === "AA" && chem && chem.bnf_name.toLowerCase() === r.n.toLowerCase();
    const g = { bnf_level: "product", bnf_code: r.c, bnf_name: generic ? `${r.n} (generic)` : r.n, is_current: r.cur,
                chapter_code: chem?.chapter_code ?? null, section_code: chem?.section_code ?? null,
                paragraph_code: chem?.paragraph_code ?? null, chemical_substance_code: r.p, order };
    g.name_l = g.bnf_name.toLowerCase();
    g.path = [chem?.path, chem?.bnf_name].filter(Boolean).join(" › ");
    ctx.byKey.set(key(g), g);
    ctx.groups.push(g);
    const k = `chemical_substance:${r.p}`;
    if (!ctx.children.has(k)) ctx.children.set(k, []);
    ctx.children.get(k).push(g);
  }
}

async function remoteFiles(level) {
  const names = [];
  for (const [year, k] of Object.entries(ctx.manifest.lad_bnf[level] || {})) {
    const name = `${level}_${year}.parquet`;
    if (!registered.has(name)) {
      await ctx.db.registerFileURL(name, `${DATA_BASE}/${k}`, duckdb.DuckDBDataProtocol.HTTP, false);
      registered.add(name);
    }
    names.push(sqlStr(name));
  }
  return names.join(", ");
}

/** One filtered query: this group's items and cost for every LAD and month. */
async function loadGroupData(group) {
  if (group.bnf_level === "all") return ctx.totals;        // already in memory, nothing to fetch
  const files = await remoteFiles(group.bnf_level);
  const res = await ctx.conn.query(`
    SELECT strftime(year_month, '%Y-%m') AS m, lad_code,
           CAST(items AS DOUBLE) AS items, CAST(actual_cost AS DOUBLE) AS cost
    FROM read_parquet([${files}]) WHERE bnf_code = ${sqlStr(group.bnf_code)}`);
  const out = new Map();
  for (const r of res.toArray().map((x) => x.toJSON())) {
    if (!out.has(r.m)) out.set(r.m, new Map());
    out.get(r.m).set(r.lad_code, { items: r.items, cost: r.cost });
  }
  return out;
}

// ---- numbers ------------------------------------------------------------

/** value per LAD for a month: null when below the volume floor or without registered patients. */
function areaValue(month, lad, metric = state.metric) {
  const list = ctx.lm.get(month)?.get(lad);
  if (!list) return { value: null, items: 0, cost: 0, list: 0, reason: "No registered-patient data" };
  const d = groupData.get(month)?.get(lad) || { items: 0, cost: 0 };
  if (d.items < MIN_ITEMS) return { value: null, items: d.items, cost: d.cost, list, reason: `Fewer than ${MIN_ITEMS} items` };
  return { value: ((metric === "cost" ? d.cost : d.items) / list) * 1000, items: d.items, cost: d.cost, list };
}

/** England = sum over all LADs, then divide (never an average of area rates). */
function englandValue(month, metric = state.metric) {
  const lm = ctx.lm.get(month);
  if (!lm) return null;
  let x = 0, list = 0;
  for (const [lad, l] of lm) {
    list += l;
    const d = groupData.get(month)?.get(lad);
    if (d) x += metric === "cost" ? d.cost : d.items;
  }
  return list ? (x / list) * 1000 : null;
}

/** Equal-count class boundaries pooled over every month, so a colour means the same in all months. */
function computeBreaks(metric) {
  const vals = [];
  for (const m of ctx.months) for (const lad of ctx.lm.get(m).keys()) {
    const v = areaValue(m, lad, metric).value;
    if (v != null) vals.push(v);
  }
  vals.sort((a, b) => a - b);
  if (vals.length < NS) return [];
  const round = (v) => +(v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v >= 1 ? v.toFixed(2) : v.toFixed(3));
  const out = [];
  for (let i = 1; i < NS; i++) {
    const b = round(vals[Math.floor((i / NS) * vals.length)]);
    if (!out.length || b > out[out.length - 1]) out.push(b);
  }
  return out;
}

const classOf = (v) => breaks.filter((b) => v >= b).length;                       // 0 .. breaks.length
const rampIndex = (i, n) => (n <= 1 ? 3 : Math.round((i * (NS - 1)) / (n - 1)) + 1);   // spread classes over c1..c5

// ---- map ----------------------------------------------------------------

const paths = new Map();           // lad code -> <path>
let svg, bboxAll;
const ladBox = new Map();

function buildMap() {
  svg = $("mapsvg");
  const k = Math.cos((53.5 * Math.PI) / 180);       // equirectangular, centred near England's latitude
  const proj = ([lon, lat]) => [lon * k, -lat];
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  const rings = (geom) => (geom.type === "Polygon" ? [geom.coordinates] : geom.coordinates);
  for (const f of ctx.geo.features) for (const poly of rings(f.geometry)) for (const ring of poly) for (const c of ring) {
    const [x, y] = proj(c);
    if (x < minX) minX = x; if (x > maxX) maxX = x; if (y < minY) minY = y; if (y > maxY) maxY = y;
  }
  const S = 600 / (maxX - minX);
  const P = (c) => { const [x, y] = proj(c); return [(x - minX) * S, (y - minY) * S]; };
  const H = (maxY - minY) * S;
  bboxAll = [0, 0, 600, H];
  svg.setAttribute("viewBox", bboxAll.join(" "));
  svg.replaceChildren();
  for (const f of ctx.geo.features) {
    const code = f.properties.LAD26CD || f.properties.LAD25CD || Object.values(f.properties)[0];
    let d = "", x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    for (const poly of rings(f.geometry)) for (const ring of poly) {
      ring.forEach((c, i) => {
        const [x, y] = P(c);
        d += `${i ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`;
        if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y;
      });
      d += "Z";
    }
    ladBox.set(code, [x0, y0, x1, y1]);
    const path = el("path", { class: "lad", d, "data-code": code }, svg);
    paths.set(code, path);
  }
  svg.addEventListener("pointermove", (e) => { const p = e.target.closest?.(".lad"); onHover(p ? p.dataset.code : null, e); });
  svg.addEventListener("pointerleave", () => onHover(null));
  svg.addEventListener("click", (e) => {            // clicking the selected area again clears it
    const p = e.target.closest?.(".lad");
    if (p) setLad(p.dataset.code === state.lad ? null : p.dataset.code);
  });
}

function zoomTo(regionCode) {
  state.zoom = regionCode;
  if (regionCode === "all") return svg.setAttribute("viewBox", bboxAll.join(" "));
  let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
  for (const [lad, a] of ctx.areas) if (a.region_code === regionCode && ladBox.has(lad)) {
    const b = ladBox.get(lad);
    x0 = Math.min(x0, b[0]); y0 = Math.min(y0, b[1]); x1 = Math.max(x1, b[2]); y1 = Math.max(y1, b[3]);
  }
  const padX = (x1 - x0) * 0.05, padY = (y1 - y0) * 0.05;
  svg.setAttribute("viewBox", `${x0 - padX} ${y0 - padY} ${x1 - x0 + 2 * padX} ${y1 - y0 + 2 * padY}`);
}

function paintMap() {
  const n = breaks.length + 1;
  for (const [lad, path] of paths) {
    const v = areaValue(state.month, lad).value;
    path.setAttribute("class", "lad" + (v == null ? "" : ` c${rampIndex(classOf(v), n)}`) + (lad === state.lad ? " sel" : ""));
  }
  if (state.lad && paths.has(state.lad)) svg.appendChild(paths.get(state.lad));   // keep the outline on top
  drawLegend();
  const e = englandValue(state.month);
  $("map-title").textContent = `${state.group.bnf_name}: ${unitText()}`;
  let hidden = 0;
  for (const lad of paths.keys()) if (areaValue(state.month, lad).value == null) hidden++;
  const isAll = state.group.bnf_level === "all";
  const head = isAll ? "Everything prescribed in the community" : `${LEVEL_LABEL[state.group.bnf_level]} ${state.group.bnf_code}`;
  $("map-cap").textContent = state.empty
    ? `${head} · No prescriptions recorded in any month shown (${monthLabel(ctx.months[0])} to ${monthLabel(ctx.months.at(-1))}). ` +
      `It is in the BNF, but nothing was dispensed in the community in these months.`
    : `${head} · ${monthLong(state.month)}` + (e != null ? ` · England ${fmtVal(e)}` : "") +
      (hidden > paths.size * 0.25 ? ` · ${hidden} of ${paths.size} areas are grey: fewer than ${MIN_ITEMS} items` : "");
  drawCrumbs();
  svg.setAttribute("aria-label", `Map of England by local authority district showing ${state.group.bnf_name}, ` +
    `${unitText()}, ${monthLong(state.month)}. Use the table view or the area list for exact values.`);
}

function drawLegend() {
  const lg = $("legend");
  lg.replaceChildren();
  const n = breaks.length + 1;
  const add = (cls, text) => {
    const s = document.createElement("span");
    const sw = document.createElement("i");
    sw.className = "sw"; sw.style.background = cls ? `var(--c${cls})` : "var(--nodata)";
    s.append(sw, document.createTextNode(text)); lg.appendChild(s);
  };
  if (state.empty) { add(null, "No data: no items in any month shown"); lg.hidden = false; return; }
  if (!breaks.length) add(null, "Not enough areas with data to classify");
  else for (let i = 0; i < n; i++) {
    const lo = i === 0 ? null : breaks[i - 1], hi = i === n - 1 ? null : breaks[i];
    const text = lo == null ? `under ${fmtVal(hi)}` : hi == null ? `${fmtVal(lo)} and over` : `${fmtVal(lo)} to ${fmtVal(hi)}`;
    add(rampIndex(i, n), text);
  }
  add(null, `No data: fewer than ${MIN_ITEMS} items`);
  lg.hidden = false;
}

function onHover(lad, e) {
  const tip = $("tip");
  if (!lad) { tip.hidden = true; return; }
  const a = ctx.areas.get(lad), r = areaValue(state.month, lad);
  tip.replaceChildren();
  const add = (cls, text) => { const d = document.createElement("div"); d.className = cls; d.textContent = text; tip.appendChild(d); return d; };
  add("name", a?.lad_name || lad);
  add("sub2", [a?.utla_name !== a?.lad_name ? a?.utla_name : null, a?.region_name].filter(Boolean).join(" · "));
  add("v", r.value == null ? "Not shown" : `${fmtVal(r.value)} per 1,000`);
  if (r.value == null) add("sub2", r.reason);
  for (const [l, v] of [["Items", fmt(r.items)], ["Registered patients", fmt(r.list)]]) {
    const row = document.createElement("div"); row.className = "row";
    const s = document.createElement("span"); s.textContent = l;
    const b = document.createElement("b"); b.textContent = v;
    row.append(s, b); tip.appendChild(row);
  }
  tip.hidden = false;
  const wrap = $("mapwrap").getBoundingClientRect();
  const w = tip.offsetWidth, h = tip.offsetHeight;
  let x = e.clientX - wrap.left + 14, y = e.clientY - wrap.top + 14;
  if (x + w > wrap.width) x = e.clientX - wrap.left - w - 14;
  if (y + h > wrap.height) y = Math.max(0, wrap.height - h);
  tip.style.left = `${Math.max(0, x)}px`; tip.style.top = `${y}px`;
}

// ---- breadcrumbs and drill-down -----------------------------------------

/** All medicines > chapter > section > group > (this group): each ancestor is a way back up. */
function ancestry(g) {
  const out = [ALL_GROUP];
  const at = (level, code) => (code ? ctx.byKey.get(`${level}:${code}`) : null);
  const chain = [["chapter", g.chapter_code], ["section", g.section_code], ["paragraph", g.paragraph_code],
                 ["chemical_substance", g.chemical_substance_code]];
  for (const [level, code] of chain) {
    const a = at(level, code);
    if (a && a.order < g.order && key(a) !== key(g)) out.push(a);
  }
  return out;
}

function drawCrumbs() {
  const nav = $("crumbs");
  nav.replaceChildren();
  const g = state.group;
  const items = g.bnf_level === "all" ? [] : ancestry(g);
  for (const a of items) {
    const b = document.createElement("button"); b.type = "button"; b.className = "crumb"; b.textContent = a.bnf_name;
    b.title = `Show ${a.bnf_name} on the map`;
    b.addEventListener("click", () => selectGroup(a));
    nav.appendChild(b);
    const sep = document.createElement("span"); sep.className = "sep"; sep.setAttribute("aria-hidden", "true"); sep.textContent = "›";
    nav.appendChild(sep);
  }
  const here = document.createElement("span"); here.className = "here"; here.textContent = g.bnf_name; here.setAttribute("aria-current", "true");
  nav.appendChild(here);
  nav.setAttribute("aria-label", "Where you are in the medicine hierarchy");
}

// ---- panel --------------------------------------------------------------

function setLad(lad) {
  state.lad = lad || null;
  $("area-select").value = state.lad || "";
  paintMap(); renderPanel(); syncUrl(); markTable();
}

function renderPanel() {
  const lad = state.lad, a = lad ? ctx.areas.get(lad) : null, m = state.month;
  $("p-title").textContent = a ? a.lad_name : "England";
  $("p-sub").textContent = a ? [a.utla_name !== a.lad_name ? a.utla_name : null, a.region_name].filter(Boolean).join(" · ")
                             : "Click an area on the map to compare it with England";
  $("clear").hidden = !a;
  const e = englandValue(m);
  const r = lad ? areaValue(m, lad) : null;
  const val = lad ? r.value : e;
  $("p-hero").textContent = state.empty ? "0" : val == null ? "–" : fmtVal(val);
  $("p-unit").textContent = `${unitText()}, ${monthLong(m)}`;
  const cmp = $("p-compare");
  if (state.empty) cmp.textContent = "No prescriptions recorded in any month shown.";
  else if (lad && r.value == null) cmp.textContent = `${r.reason} in this area, so no rate is shown.`;
  else if (lad && e) {
    const pct = (r.value / e - 1) * 100;
    cmp.textContent = `England: ${fmtVal(e)} · ${Math.abs(pct) < 0.5 ? "about the same as England" :
      `${Math.abs(pct).toFixed(0)}% ${pct > 0 ? "above" : "below"} England`}`;
  } else cmp.textContent = "All GP practices in England with a registered list";
  drawTrend();
  renderBreakdown();
}

function drawTrend() {
  const box = $("trend");
  box.replaceChildren();
  if (state.empty) {
    $("trend-legend").replaceChildren();
    const p = document.createElement("p"); p.className = "note";
    p.textContent = "No items recorded for this medicine in any month shown, so there is no trend to draw.";
    box.appendChild(p);
    return;
  }
  const months = ctx.months, lad = state.lad;
  const series = [{ name: "England", cls: "eng", color: "var(--muted)", vals: months.map((m) => englandValue(m)) }];
  if (lad) series.unshift({ name: ctx.areas.get(lad).lad_name, cls: "area", color: "var(--s1)",
                            vals: months.map((m) => areaValue(m, lad).value) });
  const tl = $("trend-legend"); tl.replaceChildren();
  for (const s of series) {
    const sp = document.createElement("span"), k = document.createElement("i");
    k.className = "line"; k.style.borderTopColor = s.color;
    sp.append(k, document.createTextNode(s.name)); tl.appendChild(sp);
  }
  const all = series.flatMap((s) => s.vals).filter((v) => v != null);
  if (!all.length) { box.textContent = "No data for this selection."; return; }
  const W = Math.max(box.clientWidth, 260), H = 170, M = { top: 8, right: 10, bottom: 22, left: 40 };
  const pw = W - M.left - M.right, ph = H - M.top - M.bottom;
  const ticks = niceTicks(Math.max(...all) * 1.08), yMax = ticks.at(-1);
  const o0 = ord(months[0]), o1 = ord(months.at(-1));
  const x = (i) => M.left + (o1 === o0 ? pw / 2 : ((ord(months[i]) - o0) / (o1 - o0)) * pw);
  const y = (v) => M.top + ph - (v / yMax) * ph;
  const s = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label":
    `Line chart of ${unitText()} over time for ${lad ? ctx.areas.get(lad).lad_name + " and " : ""}England.` }, box);
  const grid = el("g", { class: "grid" }, s);
  for (const v of ticks) {
    el("line", { x1: M.left, x2: W - M.right, y1: y(v), y2: y(v) }, grid);
    el("text", { x: M.left - 6, y: y(v) + 4, "text-anchor": "end" }, s).textContent =
      v === 0 ? "0" : state.metric === "cost" ? "£" + fmtRate(v) : fmtRate(v);
  }
  el("line", { class: "axis", x1: M.left, x2: W - M.right, y1: y(0), y2: y(0) }, s);
  let last = -Infinity;
  months.forEach((mo, i) => {
    if (x(i) - last < 54) return; last = x(i);
    el("text", { x: x(i), y: H - 6, "text-anchor": "middle" }, s).textContent = monthLabel(mo);
  });
  const ci = months.indexOf(state.month);
  if (ci >= 0) el("line", { x1: x(ci), x2: x(ci), y1: M.top, y2: M.top + ph, stroke: "var(--axis)", "stroke-width": 1 }, s);
  const gap = (vals, i) => vals[i] == null || (i > 0 && ord(months[i]) - ord(months[i - 1]) > 1);
  for (const sr of series.slice().reverse()) {          // England behind, area in front
    let d = "", pen = false;
    sr.vals.forEach((v, i) => {
      if (v == null) { pen = false; return; }
      if (i > 0 && ord(months[i]) - ord(months[i - 1]) > 1) pen = false;
      d += `${pen ? "L" : "M"}${x(i)},${y(v)}`; pen = true;
    });
    el("path", { d, fill: "none", stroke: sr.color, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, s);
    if (ci >= 0 && sr.vals[ci] != null)
      el("circle", { cx: x(ci), cy: y(sr.vals[ci]), r: 4, fill: sr.color, stroke: "var(--surface)", "stroke-width": 2 }, s);
  }
  // Hover: nearest month, one tooltip listing every series.
  const tip = $("ttip");
  const nearest = (clientX) => {
    const b = s.getBoundingClientRect(), px = ((clientX - b.left) / b.width) * W;
    let best = 0; months.forEach((_, i) => { if (Math.abs(x(i) - px) < Math.abs(x(best) - px)) best = i; });
    return best;
  };
  s.addEventListener("pointermove", (ev) => {
    const i = nearest(ev.clientX);
    tip.replaceChildren();
    const h = document.createElement("div"); h.className = "name"; h.textContent = monthLabel(months[i]); tip.appendChild(h);
    for (const sr of series) {
      const row = document.createElement("div"); row.className = "row";
      const l = document.createElement("span"); l.textContent = sr.name;
      const b2 = document.createElement("b"); b2.textContent = sr.vals[i] == null ? "no data" : fmtVal(sr.vals[i]);
      row.append(l, b2); tip.appendChild(row);
    }
    tip.hidden = false;
    const wb = $("trendwrap").getBoundingClientRect(), sb = s.getBoundingClientRect();
    const left = sb.left - wb.left + (x(i) / W) * sb.width;
    tip.style.left = `${Math.min(Math.max(0, left - 100), Math.max(0, wb.width - 210))}px`; tip.style.top = `${sb.top - wb.top + 6}px`;
  });
  s.addEventListener("pointerleave", () => { tip.hidden = true; });
}

/** What the selected group is made of: its child groups for the selected area (or England) and month. */
async function renderBreakdown() {
  const token = ++breakToken, g = state.group, childLevel = CHILD[g.bnf_level];
  const h = $("break-h"), rows = $("breakdown");
  const where = state.lad ? ctx.areas.get(state.lad).lad_name : "England";
  if (!childLevel) {
    h.textContent = ""; rows.replaceChildren();
    const p = document.createElement("p"); p.className = "note";
    p.textContent = "This is the most detailed level: one brand, or the generic, of a medicine."; rows.appendChild(p);
    return;
  }
  if (childLevel === "product") { rows.textContent = "Loading…"; await ctx.productsReady; if (token !== breakToken) return; }
  const kids = (ctx.children.get(key(g)) || []).filter((k) => state.retired || k.is_current);
  h.textContent = `What makes it up: ${LEVEL_LABEL[childLevel].toLowerCase()}s, ${where}`;
  if (!kids.length) { rows.textContent = childLevel === "product" ? "No product detail for this medicine." : "No sub-groups."; return; }
  rows.textContent = "Loading…";
  const year = state.month.slice(0, 4), k = ctx.manifest.lad_bnf[childLevel]?.[year];
  if (!k) { rows.textContent = "No detail published for this year."; return; }
  const name = `${childLevel}_${year}.parquet`;
  if (!registered.has(name)) {
    await ctx.db.registerFileURL(name, `${DATA_BASE}/${k}`, duckdb.DuckDBDataProtocol.HTTP, false);
    registered.add(name);
  }
  const codes = kids.map((c) => sqlStr(c.bnf_code)).join(", ");
  const ladSql = state.lad ? `AND lad_code = ${sqlStr(state.lad)}` : "";
  let res;
  try {
    res = (await ctx.conn.query(`
      SELECT bnf_code, CAST(sum(items) AS DOUBLE) AS items, CAST(sum(actual_cost) AS DOUBLE) AS cost
      FROM read_parquet(${sqlStr(name)})
      WHERE year_month = DATE ${sqlStr(state.month + "-01")} ${ladSql} AND bnf_code IN (${codes})
      GROUP BY bnf_code`)).toArray().map((r) => r.toJSON());
  } catch (err) { if (token === breakToken) rows.textContent = `Couldn't load detail: ${err.message}`; return; }
  if (token !== breakToken) return;                                       // a newer request superseded this one
  const list = state.lad ? ctx.lm.get(state.month)?.get(state.lad)
                         : [...ctx.lm.get(state.month).values()].reduce((a, b) => a + b, 0);
  const names = new Map(kids.map((c) => [c.bnf_code, c.bnf_name]));
  const byCode = new Map(kids.map((c) => [c.bnf_code, c]));
  const data = res.map((r) => ({ code: r.bnf_code, name: names.get(r.bnf_code) || r.bnf_code, items: r.items,
                                 v: ((state.metric === "cost" ? r.cost : r.items) / list) * 1000 }))
                  .filter((r) => r.items > 0).sort((a, b) => b.v - a.v);
  rows.replaceChildren();
  if (!data.length) { rows.textContent = "No items in any sub-group."; return; }
  const top = data.slice(0, 10), max = top[0].v;
  for (const r of top) {
    const row = document.createElement("div"); row.className = "rowb click";
    row.tabIndex = 0; row.setAttribute("role", "button");
    row.setAttribute("aria-label", `${r.name}: ${fmtVal(r.v)}. Show on the map`);
    const kid = byCode.get(r.code);
    const go = () => { if (kid) selectGroup(kid); };
    row.addEventListener("click", go);
    row.addEventListener("keydown", (ev) => { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); go(); } });
    const l = document.createElement("span"); l.className = "lbl"; l.textContent = r.name; l.title = `${r.name} (${r.code}): show on the map`;
    const v = document.createElement("span"); v.className = "val"; v.textContent = fmtVal(r.v);
    const tr = document.createElement("div"); tr.className = "track";
    const b = document.createElement("div"); b.className = "bar"; b.style.width = `${Math.max(1, (r.v / max) * 100)}%`;
    tr.appendChild(b); row.append(l, v, tr); rows.appendChild(row);
  }
  if (data.length > top.length) {
    const p = document.createElement("p"); p.className = "note";
    p.textContent = `Top ${top.length} of ${data.length} with items. Values are ${unitText()}. Click a row to show it on the map.`; rows.appendChild(p);
  } else {
    const p = document.createElement("p"); p.className = "note"; p.textContent = "Click a row to show it on the map."; rows.appendChild(p);
  }
}

// ---- table view ---------------------------------------------------------

function renderTable() {
  const wrap = $("tablewrap");
  if (wrap.hidden) return;
  const e = englandValue(state.month);
  const rows = [...ctx.areas.keys()].map((lad) => ({ lad, a: ctx.areas.get(lad), r: areaValue(state.month, lad) }))
    .sort((x, y) => (y.r.value ?? -1) - (x.r.value ?? -1));
  const table = document.createElement("table");
  const cap = document.createElement("caption"); cap.className = "sr";
  cap.textContent = `${state.group.bnf_name}, ${unitText()}, ${monthLong(state.month)}, by local authority district`;
  const head = document.createElement("tr");
  ["Rank", "Area", "Upper-tier council", unitText(), "Items", "Registered patients"].forEach((t) => {
    const th = document.createElement("th"); th.scope = "col"; th.textContent = t; head.appendChild(th);
  });
  const thead = document.createElement("thead"); thead.appendChild(head);
  const body = document.createElement("tbody");
  let rank = 0;
  for (const { lad, a, r } of rows) {
    const tr = document.createElement("tr"); tr.dataset.code = lad; tr.tabIndex = 0;
    if (lad === state.lad) tr.className = "sel";
    const cells = [r.value == null ? "" : ++rank, a.lad_name, a.utla_name, r.value == null ? "not shown" : fmtVal(r.value),
                   fmt(r.items), fmt(r.list)];
    cells.forEach((c) => { const td = document.createElement("td"); td.textContent = c; tr.appendChild(td); });
    tr.addEventListener("click", () => setLad(lad));
    tr.addEventListener("keydown", (ev) => { if (ev.key === "Enter") setLad(lad); });
    body.appendChild(tr);
  }
  table.append(cap, thead, body);
  wrap.replaceChildren(table);
  if (e != null) {
    const p = document.createElement("p"); p.className = "note"; p.style.margin = "8px 8px 0";
    p.textContent = `England: ${fmtVal(e)} ${unitText()}.`; wrap.appendChild(p);
  }
}

function markTable() {
  document.querySelectorAll("#tablewrap tbody tr").forEach((tr) => tr.classList.toggle("sel", tr.dataset.code === state.lad));
}

// ---- group picker -------------------------------------------------------

function searchGroups(query) {
  const q = query.trim().toLowerCase();
  let list = ctx.groups.filter((g) => (state.retired || g.is_current) &&
    (state.level === "all" || g.bnf_level === state.level) && (g.bnf_level !== "all" || state.level === "all"));
  if (!q) return (state.level === "all" ? list.filter((g) => g.bnf_level === "chapter" || g.bnf_level === "all") : list.filter((g) => g.bnf_level !== "all"))
    .sort((a, b) => a.order - b.order || a.bnf_code.localeCompare(b.bnf_code)).slice(0, 60);
  const scored = [];
  for (const g of list) {
    const n = g.name_l;
    let s = -1;
    if (n.startsWith(q)) s = 0;
    else if (n.split(/[\s/(),\-]+/).some((w) => w.startsWith(q))) s = 1;
    else if (g.bnf_code.toLowerCase().startsWith(q)) s = 1.5;
    else if (n.includes(q)) s = 2;
    if (s >= 0) scored.push([s, g]);
  }
  scored.sort((a, b) => a[0] - b[0] || a[1].order - b[1].order || a[1].name_l.localeCompare(b[1].name_l));
  return scored.slice(0, 40).map((x) => x[1]);
}

let active = -1;
function showResults() {
  const ul = $("group-list"), input = $("group-input");
  const results = searchGroups(input.dataset.dirty ? input.value : "");
  ul.replaceChildren(); active = -1;
  if (!results.length) {
    const li = document.createElement("li"); li.className = "empty"; li.textContent = "No match";
    ul.appendChild(li);
  }
  results.forEach((g, i) => {
    const li = document.createElement("li"); li.role = "option"; li.id = `opt-${i}`;
    const n = document.createElement("span"); n.className = "n"; n.textContent = g.bnf_name;
    const m = document.createElement("span"); m.className = "m";
    m.textContent = g.bnf_level === "all" ? "Every medicine, total for each area"
      : `${LEVEL_LABEL[g.bnf_level]} ${g.bnf_code}${g.path ? " · " + g.path : ""}${g.is_current ? "" : " · retired"}`;
    li.append(n, m);
    li.addEventListener("pointerdown", (e) => { e.preventDefault(); pick(g); });
    ul.appendChild(li);
  });
  ul.hidden = false; input.setAttribute("aria-expanded", "true");
}
function hideResults() { $("group-list").hidden = true; $("group-input").setAttribute("aria-expanded", "false"); }
function moveActive(d) {
  const opts = [...$("group-list").querySelectorAll("li[role=option]")];
  if (!opts.length) return;
  active = (active + d + opts.length) % opts.length;
  opts.forEach((o, i) => o.setAttribute("aria-selected", String(i === active)));
  opts[active].scrollIntoView({ block: "nearest" });
  $("group-input").setAttribute("aria-activedescendant", opts[active].id);
}
function pick(g) {
  $("group-input").value = g.bnf_name; delete $("group-input").dataset.dirty;
  hideResults();
  selectGroup(g);
}

// ---- state transitions --------------------------------------------------

async function selectGroup(group) {
  const token = ++groupToken, card = $("mapcard");
  card.classList.add("loading");
  try {
    const data = await loadGroupData(group);
    if (token !== groupToken) return;
    groupData = data; state.group = group;
    // A medicine in the BNF can have no prescriptions in the months we hold (e.g. nandrolone). Say so, don't chart zeros.
    state.empty = ![...data.values()].some((m) => [...m.values()].some((d) => d.items > 0));
    if (document.activeElement !== $("group-input")) $("group-input").value = group.bnf_name;
    breaks = computeBreaks(state.metric);
    setStatus("");
    $("mapwrap").hidden = false; $("panel").hidden = false;
    paintMap(); renderPanel(); renderTable(); syncUrl();
  } catch (err) {
    if (token !== groupToken) return;
    console.error(err);
    setStatus(`Couldn't load ${group.bnf_name}: ${err.message}`, true);
  } finally {
    if (token === groupToken) card.classList.remove("loading");
  }
}

function setMetric(metric) {
  state.metric = metric;
  document.querySelectorAll("[data-metric]").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.metric === metric)));
  breaks = computeBreaks(metric);
  paintMap(); renderPanel(); renderTable(); syncUrl();
}

function setMonth(m) {
  state.month = m; $("month").value = m;
  paintMap(); renderPanel(); renderTable(); syncUrl();
}

function buildControls() {
  const sel = $("month");
  for (const m of [...ctx.months].reverse()) { const o = document.createElement("option"); o.value = m; o.textContent = monthLong(m); sel.appendChild(o); }
  sel.addEventListener("change", () => setMonth(sel.value));

  const zoom = $("zoom");
  const regions = new Map([...ctx.areas.values()].map((a) => [a.region_code, a.region_name]));
  for (const [code, name] of [["all", "All England"], ...[...regions].sort((a, b) => a[1].localeCompare(b[1]))]) {
    const o = document.createElement("option"); o.value = code; o.textContent = name; zoom.appendChild(o);
  }
  zoom.addEventListener("change", () => zoomTo(zoom.value));

  const area = $("area-select");
  const blank = document.createElement("option"); blank.value = ""; blank.textContent = "England (no area selected)"; area.appendChild(blank);
  for (const a of [...ctx.areas.values()].sort((x, y) => x.lad_name.localeCompare(y.lad_name))) {
    const o = document.createElement("option"); o.value = a.lad_code; o.textContent = a.lad_name; area.appendChild(o);
  }
  area.addEventListener("change", () => setLad(area.value || null));
  $("clear").addEventListener("click", () => setLad(null));

  document.querySelectorAll("[data-metric]").forEach((b) => b.addEventListener("click", () => setMetric(b.dataset.metric)));
  $("toggle-table").addEventListener("click", (e) => {
    const on = e.currentTarget.getAttribute("aria-pressed") !== "true";
    e.currentTarget.setAttribute("aria-pressed", String(on)); $("tablewrap").hidden = !on; renderTable();
  });

  const input = $("group-input");
  input.addEventListener("focus", () => { input.select(); showResults(); });
  input.addEventListener("input", () => { input.dataset.dirty = "1"; showResults(); });
  input.addEventListener("blur", () => setTimeout(() => { hideResults(); if (state.group) input.value = state.group.bnf_name; delete input.dataset.dirty; }, 120));
  input.addEventListener("keydown", (e) => {
    if (e.key === "ArrowDown") { e.preventDefault(); if ($("group-list").hidden) showResults(); moveActive(1); }
    else if (e.key === "ArrowUp") { e.preventDefault(); moveActive(-1); }
    else if (e.key === "Enter") {
      const opts = [...$("group-list").querySelectorAll("li[role=option]")];
      if (opts[active]) { e.preventDefault(); const r = searchGroups(input.dataset.dirty ? input.value : ""); pick(r[active]); }
    } else if (e.key === "Escape") { hideResults(); input.blur(); }
  });
  document.querySelectorAll("[data-level]").forEach((b) => b.addEventListener("click", async () => {
    state.level = b.dataset.level;
    document.querySelectorAll("[data-level]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
    input.focus(); showResults();
    if (state.level === "product") { await ctx.productsReady; showResults(); }     // list fills in once loaded
  }));
  $("pick-all").addEventListener("click", () => { hideResults(); selectGroup(ALL_GROUP); });
  $("retired").addEventListener("change", (e) => { state.retired = e.target.checked; showResults(); if (state.group) renderBreakdown(); });
}

function readUrl() {
  const p = new URLSearchParams(location.search);
  const g = ctx.byKey.get(p.get("g") || "") || ctx.byKey.get(DEFAULT_GROUP) || ctx.groups.find((x) => x.bnf_level === "paragraph");
  state.group = g;
  const m = p.get("m");
  state.month = ctx.months.includes(m) ? m : ctx.months.at(-1);
  state.metric = p.get("metric") === "cost" ? "cost" : "items";
  state.lad = ctx.areas.has(p.get("a")) ? p.get("a") : null;
}

async function main() {
  try {
    await loadAll();
    buildMap(); buildControls();
    if ((new URLSearchParams(location.search).get("g") || "").startsWith("product:")) await ctx.productsReady;
    readUrl();
    $("month").value = state.month; $("group-input").value = state.group.bnf_name;
    document.querySelectorAll("[data-metric]").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.metric === state.metric)));
    $("area-select").value = state.lad || "";
    const first = state.group;
    state.group = null;
    await selectGroup(first);
    const f = ctx.manifest;
    $("meta").textContent = `Data: ${ctx.months.length} months (${monthLabel(ctx.months[0])} to ${monthLabel(ctx.months.at(-1))}), updated ${f.generated_at.slice(0, 10)}.`;
    document.body.dataset.ready = "1";
  } catch (err) {
    console.error(err);
    setStatus(`Couldn't load the map data: ${err.message}`, true);
    $("map-title").textContent = "Prescribing map";
  }
  let lastWidth = $("trend").clientWidth;
  new ResizeObserver(() => {                 // redraw on width changes only (our own redraw changes the height)
    if ($("trend").clientWidth === lastWidth) return;
    lastWidth = $("trend").clientWidth;
    if (state.group) drawTrend();
  }).observe($("trend"));
}

main();
