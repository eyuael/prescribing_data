// Run with: node --test web/
import test from "node:test";
import assert from "node:assert/strict";
import { niceTicks } from "./ticks.js";

test("zero, negative and non-finite maxima terminate with a usable axis", () => {
  for (const bad of [0, -0, -5, NaN, Infinity, -Infinity, undefined, null]) {
    assert.deepEqual(niceTicks(bad), [0, 1], `niceTicks(${bad})`);
  }
});

test("ordinary values give round, increasing ticks that cover the maximum", () => {
  for (const max of [0.026, 0.5, 1, 7.3, 19.6, 133, 1728, 2031, 9500, 123456, 4.2e9]) {
    const t = niceTicks(max);
    assert.equal(t[0], 0);
    assert.ok(t.at(-1) >= max, `covers ${max}`);
    assert.ok(t.length >= 2 && t.length <= 6, `${max}: ${t.length} ticks`);
    assert.ok(t.every((v, i) => i === 0 || v > t[i - 1]), `${max} increasing`);
  }
});

test("known examples", () => {
  assert.deepEqual(niceTicks(1934), [0, 500, 1000, 1500, 2000]);
  assert.deepEqual(niceTicks(87), [0, 20, 40, 60, 80, 100]);
});

test("very small and very large maxima still terminate", () => {
  assert.ok(niceTicks(1e-300).at(-1) >= 1e-300);
  assert.ok(niceTicks(1e300).at(-1) >= 1e300);
});
