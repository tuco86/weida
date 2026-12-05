// Waits that report instead of killing (the Python package's
// tests/integration/waits.py). A test has no hard time limit on a real
// clock: a slow run is still a run, and a limit that fires on a loaded
// machine turns a healthy test red. Every wait here takes an expected time;
// past it, and at every further multiple of it, it prints what it is still
// waiting for and goes on waiting. The hang guard is the CI job's budget.
import process from "node:process";
import { test } from "node:test";

export const EXPECTED_MS = 10_000;

/** A request's mandatory reply window for a request that is expected to be
 * answered: an hour is more than any CI job lasts, so the job's own budget
 * is what ends a hang. */
export const PATIENT_MS = 3_600_000;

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

/** A test whose body is awaited `within` its name, with node:test's
 * options (`skip`) and no time limit. */
export function scenario(name, options, body) {
  if (typeof options === "function") {
    body = options;
    options = {};
  }
  test(name, options, () => within(name, body()));
}

/** A pause on the real clock, for a negative window ("nothing arrives
 * within it") or to let an event loop turn; never a bound on a test. */
export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
