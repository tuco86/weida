// What this package's integration tests add to the shared waits
// (crates/js/shared/testing/waits.js): waiting for another task's effect
// and telling whether a parked call has settled.
import { EXPECTED_MS, within } from "../../../shared/testing/waits.js";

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
