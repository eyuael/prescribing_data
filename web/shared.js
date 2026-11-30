// Helpers shared by the web pages that read the published data (see web/README.md).
import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.29.0/+esm";

export { duckdb };

// Published files live in R2; ?data=<url> overrides (e.g. ?data=./data for local files).
export const DEFAULT_DATA = "https://pub-6bfcdf18749d4d5a89ab83aacc61b042.r2.dev";
export const DATA_BASE = (new URLSearchParams(location.search).get("data") || DEFAULT_DATA).replace(/\/$/, "");

const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
  "October", "November", "December"];
export const fmt = (n) => Math.round(n).toLocaleString("en-GB");
export const monthLabel = (m) => `${MON[+m.slice(5, 7) - 1]} ${m.slice(2, 4)}`;          // 'Sep 26'
export const monthLong = (m) => `${MONTH_NAMES[+m.slice(5, 7) - 1]} ${m.slice(0, 4)}`;     // 'September 2026'
/** Calendar position of 'YYYY-MM', so time axes are true time and missing months show as gaps. */
export const ord = (m) => +m.slice(0, 4) * 12 + +m.slice(5, 7);

const SVG_NS = "http://www.w3.org/2000/svg";
export function el(name, attrs = {}, parent) {
  const node = document.createElementNS(SVG_NS, name);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (parent) parent.appendChild(node);
  return node;
}

/** Round tick values (steps of 1, 2, 2.5 or 5 x 10^n) covering 0..max with at most 5 ticks. */
export function niceTicks(max) {
  for (let p = 10 ** Math.floor(Math.log10(max / 5)); ; p *= 10) {
    for (const m of [1, 2, 2.5, 5]) {
      const step = m * p;
      if (Math.ceil(max / step) <= 5) return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
    }
  }
}

export async function getJSON(name) {
  const r = await fetch(`${DATA_BASE}/${name}`, { cache: "no-cache" });
  if (!r.ok) throw new Error(`${name}: HTTP ${r.status} from ${DATA_BASE}`);
  return r.json();
}

export async function openDb() {
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  // Workers can't be created cross-origin directly; wrap the CDN script in a blob.
  const workerUrl = URL.createObjectURL(
    new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" }));
  const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING), new Worker(workerUrl));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(workerUrl);
  return db;
}

/** A SQL string literal. Only ever fed codes that come from our own published files. */
export const sqlStr = (s) => `'${String(s).replace(/'/g, "''")}'`;
