// Waits that report instead of killing (the Python package's
// tests/integration/waits.py). A test has no hard time limit on a real
// clock: a slow run is still a run, and a limit that fires on a loaded
// machine turns a healthy test red. Every wait here takes an expected time;
// past it, and at every further multiple of it, it prints what it is still
// waiting for and goes on waiting. The hang guard is the CI job's budget.
import process from "node:process";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

export { sleep };

export const EXPECTED_MS = 10_000;

/** Awaits `promise`, reporting on stderr at every multiple of `expectedMs`. */
export async function within(what, promise, expectedMs = EXPECTED_MS) {
  let n = 0;
  const timer = setInterval(() => {
    n += 1;
    process.stderr.write(`still waiting for ${what}: past ${n} x its expected ${expectedMs / 1000}s\n`);
  }, expectedMs);
  try {
    return await promise;
  } finally {
    clearInterval(timer);
  }
}

/** Waits until `condition()` holds, checking every few milliseconds (the
 * Python suite's `while ...: await asyncio.sleep(0.005)`). */
export async function until(condition) {
  while (!condition()) {
    await sleep(5);
  }
}

/** A test whose body is awaited `within` its name, with node:test's
 * options (`skip`) and no time limit. */
export function scenario(name, options, body) {
  if (typeof options === "function") {
    body = options;
    options = {};
  }
  test(name, options, () => within(name, body()));
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** The bytes of `s`. */
export const bytes = (s) => encoder.encode(s);

/** The text of `b`. */
export const textOf = (b) => decoder.decode(b);
