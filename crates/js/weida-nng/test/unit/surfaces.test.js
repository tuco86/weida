// The surface: what waits and what does not, what each protocol has, and the
// context. The Python package's tests/unit/test_surfaces.py, for the half
// that has a JavaScript counterpart (docs/libraries/nng-js.md section 7:
// there is one surface, and it is asynchronous).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as nng from "../../lib/index.js";

const AsyncFunction = (async () => {}).constructor;
const SOCKETS = [
  "ReqSocket",
  "RepSocket",
  "PushSocket",
  "PullSocket",
  "PubSocket",
  "SubSocket",
  "Pair0Socket",
  "Pair1Socket",
  "SurveyorSocket",
  "RespondentSocket",
  "BusSocket",
];

const method = (name, key) => nng[name].prototype[key];

test("every method that waits is asynchronous", () => {
  const waiting = {
    ReqSocket: ["dial", "listen", "send", "recv"],
    RepSocket: ["dial", "listen", "send", "recv"],
    PushSocket: ["dial", "listen", "send"],
    PullSocket: ["dial", "listen", "recv"],
    PubSocket: ["dial", "listen", "send"],
    RawSocket: ["dial", "listen", "send", "sendTo", "recv"],
    ReqContext: ["send", "recv"],
    ReplyContext: ["send", "recv"],
    SurveyContext: ["send", "recv"],
    PipeEvents: ["nextEvent"],
  };
  for (const [name, methods] of Object.entries(waiting)) {
    for (const key of methods) {
      assert.ok(method(name, key) instanceof AsyncFunction, `${name}.${key}`);
    }
  }
  assert.ok(nng.Context.prototype.shutdown instanceof AsyncFunction);
  assert.ok(nng.device instanceof AsyncFunction);
  assert.equal(typeof nng.PipeEvents.prototype[Symbol.asyncIterator], "function");
});

test("what never waits is a plain method", () => {
  for (const name of ["PushSocket", "PullSocket", "PubSocket", "SubSocket", "BusSocket", "Pair0Socket"]) {
    for (const key of ["dialNowait", "close", "pipes", "pipeEvents"]) {
      assert.ok(!(method(name, key) instanceof AsyncFunction), `${name}.${key}`);
    }
  }
  assert.ok(!(method("PubSocket", "sendNowait") instanceof AsyncFunction));
  assert.ok(!(method("PullSocket", "recvNowait") instanceof AsyncFunction));
  assert.ok(!(method("RawSocket", "sendToAll") instanceof AsyncFunction));
});

test("a pub has no recv and a pull has no send", () => {
  // NNG's own direction table is a TypeError at the call (not a function),
  // not NNG_ENOTSUP on the wire.
  assert.ok(!("recv" in nng.PubSocket.prototype));
  assert.ok(!("recv" in nng.PushSocket.prototype));
  assert.ok(!("send" in nng.PullSocket.prototype));
  assert.ok(!("send" in nng.SubSocket.prototype));
});

test("only the four protocols that have them open contexts", () => {
  for (const name of ["ReqSocket", "RepSocket", "SurveyorSocket", "RespondentSocket"]) {
    assert.equal(typeof method(name, "context"), "function", name);
    assert.equal(typeof method(name, "implicitContext"), "function", name);
  }
  for (const name of ["PushSocket", "PullSocket", "PubSocket", "SubSocket", "Pair0Socket", "Pair1Socket", "BusSocket"]) {
    assert.ok(!("context" in nng[name].prototype), name);
  }
  assert.ok(!("context" in nng.RawSocket.prototype), "a raw socket holds no protocol state");
});

test("only sub subscribes", () => {
  assert.equal(typeof method("SubSocket", "subscribe"), "function");
  assert.ok(!("subscribe" in nng.PullSocket.prototype));
});

test("the classes made by the package have no public constructor", () => {
  for (const Class of [
    nng.PipeEvents,
    nng.PipeEvent,
    nng.PipeInfo,
    nng.NngOption,
    nng.ReqContext,
    nng.ReplyContext,
    nng.SurveyContext,
  ]) {
    assert.throws(() => new Class(), TypeError, Class.name);
  }
});

test("the ambient reactor is absent", () => {
  // libweida_nng owns its reactor and has no constructor that joins an
  // ambient one, so this throws rather than quietly starting another.
  assert.throws(
    () => nng.Context.current(),
    (failed) => failed.kind === "ESTATE" && failed.message !== "",
  );
});

test("sharing a reactor is refused with a reason", () => {
  const context = new nng.Context({ workerThreads: 1 });
  assert.throws(
    () => nng.Context.sharing(context),
    (failed) => failed.kind === "ENOTSUP" && /reactor/.test(failed.message),
  );
  context.drop();
});

test("a context reads its configuration back", () => {
  const context = new nng.Context({ maxSockets: 7, workerThreads: 2, closeBudgetMs: 250 });
  assert.deepEqual([context.maxSockets, context.workerThreads, context.closeBudgetMs], [7, 2, 250]);
  assert.equal(context.socketCount, 0);
  assert.equal(context.closed, false);
  assert.equal(context.maxInprocNameBytes, nng.CONSTANTS.WEIDA_NNG_MAX_INPROC_NAME_BYTES);
  context.drop();
});

test("the defaults are the library's", () => {
  const context = new nng.Context({ workerThreads: 1 });
  assert.equal(context.maxSockets, nng.DEFAULT_MAX_SOCKETS);
  assert.equal(context.closeBudgetMs, nng.DEFAULT_CLOSE_BUDGET_MS);
  context.drop();
});

test("owned is the constructor by name", () => {
  const context = nng.Context.owned({ workerThreads: 1 });
  assert.ok(context instanceof nng.Context);
  context.drop();
});

test("the context's numbers are integers", () => {
  assert.throws(() => new nng.Context({ workerThreads: 1.5 }), TypeError);
  assert.throws(() => new nng.Context({ maxSockets: -1 }), RangeError);
  assert.throws(() => new nng.Context({ threads: 1 }), TypeError, "an unknown option is refused");
});

test("a socket needs a context and its options need to be options", () => {
  const context = new nng.Context({ workerThreads: 1 });
  assert.throws(() => new nng.PullSocket("not a context"), TypeError);
  assert.throws(() => new nng.PullSocket(context, { recvTimeoutMs: 1000 }), TypeError);
  context.drop();
});

test("a dropped context refuses a socket with Closed", () => {
  const context = new nng.Context({ workerThreads: 1 });
  context.drop();
  assert.throws(() => new nng.PullSocket(context), (failed) => failed.kind === "Closed");
});

test("every socket class is disposable and refuses use once dropped", () => {
  const context = new nng.Context({ workerThreads: 1 });
  for (const name of SOCKETS) {
    const socket = new nng[name](context);
    assert.equal(socket.pipeCount, 0);
    socket[Symbol.dispose]();
    assert.throws(() => socket.pipeCount, (failed) => failed.kind === "Closed", name);
  }
  context.drop();
});
