// Axis ticks. A tiny module with no imports so it can be unit-tested with plain Node (see ticks.test.mjs).

/**
 * Round tick values (steps of 1, 2, 2.5 or 5 x 10^n) covering 0..max with at most 5 intervals.
 * Always terminates: a maximum that is zero, negative or not finite (a medicine nobody was prescribed gives an
 * all-zero series) returns [0, 1]. The previous version looped forever on 0, which froze the page.
 */
export function niceTicks(max) {
  if (!Number.isFinite(max) || max <= 0) return [0, 1];
  let p = 10 ** Math.floor(Math.log10(max / 5));
  for (let guard = 0; guard < 400; guard++, p *= 10) {
    for (const m of [1, 2, 2.5, 5]) {
      const step = m * p;
      if (Math.ceil(max / step) <= 5) return Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step);
    }
  }
  return [0, max];   // unreachable for any real input; a finite answer beats a hang
}
