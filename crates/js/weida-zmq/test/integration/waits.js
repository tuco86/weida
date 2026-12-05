// Waits that report instead of killing (the Python package's
// tests/integration/waits.py). A test has no hard time limit on a real
// clock: a slow run is still a run, and a limit that fires on a loaded
// machine turns a healthy test red. Every wait here takes an expected time;
// past it, and at every further multiple of it, it prints what it is still
// waiting for and goes on waiting. The hang guard is the CI job's budget.
import process from "node:process";
import { test } from "node:test";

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

/** A test whose body is awaited `within` its name, with node:test's
 * options (`skip`) and no time limit. */
export function scenario(name, options, body) {
  if (typeof options === "function") {
    body = options;
    options = {};
  }
  test(name, options, () => within(name, body()));
}

/** Calls `predicate()` (which may return a promise) every 10 ms until it is
 * true, reporting while it takes long: what another task must do first. */
export async function until(what, predicate, expectedMs = EXPECTED_MS) {
  await within(
    what,
    (async () => {
      while (!(await predicate())) {
        await sleep(10);
      }
    })(),
    expectedMs,
  );
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** `promise` and whether it has settled yet, for a test that checks a
 * receive is still parked; the rejection is handled here and still
 * reaches whoever awaits `promise`. */
export function track(promise) {
  const tracked = { promise, settled: false };
  promise.then(
    () => {
      tracked.settled = true;
    },
    () => {
      tracked.settled = true;
    },
  );
  return tracked;
}
