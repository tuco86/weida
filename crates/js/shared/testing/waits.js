// Waits that report instead of killing, for the integration tests of every
// package of crates/js (the Python packages' tests/integration/waits.py). A
// test has no hard time limit on a real clock: a slow run is still a run,
// and a limit that fires on a loaded machine turns a healthy test red. Every
// wait here takes an expected time; past it, and at every further multiple
// of it, it prints what it is still waiting for and goes on waiting. The
// hang guard is the CI job's budget.
//
// Test code, outside lib/: never copied into a package's lib/shared/ nor
// packed; a package's tests import it from here.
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

/** A promise and the function that resolves it: what a test holds back
 * until it releases it. */
export function deferred() {
  let resolve;
  const promise = new Promise((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

/** Lets the event loop run a few turns, none of them a real-clock wait, so
 * a started call reaches its wait. */
export async function turns(n = 20) {
  for (let i = 0; i < n; i++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}
