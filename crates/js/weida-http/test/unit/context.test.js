// The context, the handles, and what every surface shares. The Python
// package's tests/unit/test_surfaces.py, for the half that has a
// JavaScript counterpart (docs/libraries/http-js.md section 8: there is one
// surface, and it is asynchronous).
import assert from "node:assert/strict";
import { test } from "node:test";

import * as http from "../../lib/index.js";

const AsyncFunction = (async () => {}).constructor;

test("every method that waits is asynchronous and the getters are not", () => {
  const waiting = {
    Client: ["request", "open"],
    OpenRequest: ["write", "finish"],
    BodyWriter: ["write", "finish"],
    Exchange: ["respond", "respondStream", "read"],
    Response: ["read"],
    Body: ["recv", "read"],
    Server: ["bindTcp", "bindTls", "bindQuic", "accept", "close"],
  };
  for (const [name, methods] of Object.entries(waiting)) {
    for (const method of methods) {
      assert.ok(http[name].prototype[method] instanceof AsyncFunction, `${name}.${method}`);
    }
  }
  for (const name of ["Server", "Body", "Response", "Exchange"]) {
    assert.equal(typeof http[name].prototype[Symbol.asyncIterator], "function", name);
  }
});

test("the handle classes have no public constructor", () => {
  for (const Class of [http.Response, http.Exchange, http.Body, http.OpenRequest, http.BodyWriter]) {
    assert.throws(() => new Class(), TypeError, Class.name);
  }
});

test("the ambient reactor is absent", () => {
  // libweida_http owns its reactor and has no constructor that joins an
  // ambient one, so this throws rather than quietly starting another.
  assert.throws(
    () => http.Context.current(),
    (error) => error.kind === "Runtime" && error.code === "WEIDA_HTTP_ERUNTIME" && error.message !== "",
  );
});

test("a context owns a reactor and shares it", () => {
  const first = new http.Context({ workerThreads: 1 });
  const second = http.Context.sharing(first);
  assert.ok(second instanceof http.Context);
  assert.ok(http.Context.owned(1) instanceof http.Context);
  // One reactor under two names: dropping either drops it.
  second.drop();
  assert.throws(() => new http.Client(null, { context: first }), { kind: "Closed" });
});

test("the worker threads are at least one", () => {
  assert.throws(() => new http.Context({ workerThreads: 0 }), RangeError);
  assert.throws(() => new http.Context({ workerThreads: 1.5 }), TypeError);
  assert.throws(() => new http.Context({ threads: 1 }), TypeError);
});

test("a client and a server can share one context", () => {
  const context = new http.Context({ workerThreads: 1 });
  const client = new http.Client(null, { context });
  const server = new http.Server(null, { context });
  // The two hold the reactor: the context's own handle can go first.
  context.drop();
  assert.throws(() => new http.Client(null, { context }), { kind: "Closed" });
  client.drop();
  server.drop();
});

test("a server nobody bound closes at once", async () => {
  const server = new http.Server(null, { context: new http.Context({ workerThreads: 1 }) });
  await server.close();
  server.drop();
});

test("a dropped handle refuses with closed and dropping twice is fine", async () => {
  const server = new http.Server(null, { context: new http.Context({ workerThreads: 1 }) });
  server.drop();
  server.drop();
  await assert.rejects(server.accept(), { kind: "Closed" });
  await assert.rejects(server.bindTcp("127.0.0.1:0"), { kind: "Closed" });
});

test("a handle is disposable", async () => {
  const context = new http.Context({ workerThreads: 1 });
  const client = new http.Client(null, { context });
  client[Symbol.dispose ?? Symbol.for("Symbol.dispose")]();
  await assert.rejects(client.request("GET", "http://127.0.0.1:1/"), { kind: "Closed" });
  context.drop();
});

test("the constants are the header's", () => {
  assert.ok(Object.isFrozen(http.CONSTANTS));
  assert.equal(http.CONSTANTS.WEIDA_HTTP_ETOO_LARGE, 11);
  assert.equal(http.CONSTANTS.WEIDA_HTTP_STATUS_NOT_IMPLEMENTED, 501);
  assert.equal(http.DEFAULT_MAX_HEAD_BYTES, http.CONSTANTS.WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES);
});
