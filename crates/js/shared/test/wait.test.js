// lib/wait.js over the stand-in addon of ../native.js: no I/O. Where a
// library's `_fd` function raises the descriptor it returns, a wait that asked
// for it on every round would wake itself and spin; a wait asks once.
import assert from "node:assert/strict";
import { test } from "node:test";

import native from "../native.js";
import { WAITS, call, op } from "../lib/wait.js";

function owner() {
  return { [WAITS]: new Set() };
}

/** An attempt that answers AGAIN `rounds` times and then `value`. */
function againFor(rounds, value) {
  const state = { tries: 0 };
  state.attempt = () => (state.tries++ < rounds ? native.AGAIN : value);
  return state;
}

function counting(fd) {
  const state = { asked: 0 };
  state.fdOf = () => {
    state.asked++;
    return fd;
  };
  return state;
}

test("a wait asks for the descriptor once over every round it waits", async () => {
  native.watched.length = 0;
  const attempt = againFor(4, "done");
  const fd = counting(7);
  assert.equal(await call(owner(), attempt.attempt, fd.fdOf), "done");
  assert.equal(attempt.tries, 5);
  assert.equal(fd.asked, 1);
  assert.deepEqual(native.watched, [7, 7, 7, 7], "each round watches the one descriptor");
});

test("a call that does not have to wait never asks for the descriptor", async () => {
  native.watched.length = 0;
  const fd = counting(7);
  assert.equal(await call(owner(), () => "at once", fd.fdOf), "at once");
  assert.equal(fd.asked, 0);
  assert.deepEqual(native.watched, []);
});

test("an op asks for its descriptor once and drops its handle", async () => {
  native.watched.length = 0;
  native.dropped.length = 0;
  const handle = { op: 1 };
  const attempt = againFor(3, "acknowledged");
  const fd = counting(9);
  const result = await op(
    owner(),
    () => handle,
    (h) => {
      assert.equal(h, handle);
      return attempt.attempt();
    },
    (h) => {
      assert.equal(h, handle);
      return fd.fdOf();
    },
  );
  assert.equal(result, "acknowledged");
  assert.equal(fd.asked, 1);
  assert.deepEqual(native.watched, [9, 9, 9]);
  assert.deepEqual(native.dropped, [handle]);
});
