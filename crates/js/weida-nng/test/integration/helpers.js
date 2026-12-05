// What this package's integration tests share beyond
// crates/js/shared/testing/waits.js: bodies as text, a negative window and a
// wait on a condition (the Python suite's `while ...: await
// asyncio.sleep(0.005)`), which the surrounding `scenario` reports on.
import { setTimeout as sleep } from "node:timers/promises";

export { sleep };

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** The bytes of `s`. */
export const bytes = (s) => encoder.encode(s);

/** The text of `b`. */
export const textOf = (b) => decoder.decode(b);

/** Waits until `condition()` holds, checking every few milliseconds. */
export async function until(condition) {
  while (!condition()) {
    await sleep(5);
  }
}
