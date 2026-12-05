// Aborting a wait, and many waits at once. The Python package's
// tests/integration/test_cancel.py (its two loop kinds are one path here:
// the addon's waiter thread watches every descriptor) and the deadlines of
// test_sync.py, which are a `signal` here (docs/libraries/http-js.md
// section 4). Where a wait must not have finished, the peer withholds its
// answer until the test released it, so the outcome is certain.
import assert from "node:assert/strict";

import * as http from "../../lib/index.js";
import * as apps from "./apps.js";
import { deferred, scenario, turns, within } from "../../../shared/testing/waits.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const utf8 = (data) => decoder.decode(data);

/** Lets `promise` reach its wait and says it has not settled. */
async function pending(promise) {
  let settled = false;
  promise.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await turns();
  assert.equal(settled, false, "the wait had not finished");
}

/** Aborts the wait `start(signal)` began once it is waiting, and says it
 * rejected with the abort's reason. */
async function aborted(start) {
  const stop = new AbortController();
  const waiting = start(stop.signal);
  await pending(waiting);
  stop.abort(new Error("aborted by the test"));
  await assert.rejects(waiting, /aborted by the test/);
}

scenario("a round trip runs over the waiter", async () => {
  const { server, app, base } = await apps.start();
  const client = new http.Client();
  const response = await client.request("POST", `${base}/echo`, { body: encoder.encode("abc".repeat(1000)) });
  assert.equal(utf8(await response.read(1 << 16)), "abc".repeat(1000));
  const chunks = [];
  for await (const chunk of await client.request("GET", `${base}/stream`)) {
    chunks.push(utf8(chunk));
  }
  assert.equal(chunks.join(""), "onetwothree");
  await app.stop();
  assert.deepEqual(app.errors, []);
  client.drop();
  server.drop();
});

scenario("two hundred requests in flight all finish", async () => {
  // Every request waits for a reply the server of this process has to make,
  // and the server's own waits are as many, all on one waiter thread. No
  // assertion about time: it ends or it hangs.
  const { server, app, base } = await apps.start();
  const client = new http.Client();
  const sent = Array.from({ length: 200 }, (_, n) => apps.pattern(1000 + n));
  const echoed = await Promise.all(
    sent.map(async (data) => (await client.request("POST", `${base}/echo`, { body: data })).read(1 << 20)),
  );
  assert.deepEqual(echoed, sent);
  await app.stop();
  assert.deepEqual(app.errors, []);
  client.drop();
  server.drop();
});

scenario("a hundred receives waiting leave room for the next accept", async () => {
  // A hundred response bodies each wait for a chunk (one take each), and
  // then a second server has to accept one request, a take that starts
  // only now. No assertion about time: it ends or it hangs.
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  const base = `http://127.0.0.1:${address.port}`;
  const release = deferred();
  const handle = async (exchange) => {
    try {
      if (exchange.path === "/hold") {
        const writer = await exchange.respondStream(200);
        await release.promise;
        await writer.write(encoder.encode("x"));
        await writer.finish();
      } else {
        await exchange.respond(200, { body: encoder.encode("ok") });
      }
    } finally {
      exchange.drop();
    }
  };
  const serving = (async () => {
    const handlers = [];
    for await (const exchange of server) {
      handlers.push(handle(exchange));
    }
    await Promise.all(handlers);
  })();
  const client = new http.Client();
  const responses = await Promise.all(Array.from({ length: 100 }, () => client.request("GET", `${base}/hold`)));
  const takes = responses.map((response) => response.body.recv());
  await pending(takes[takes.length - 1]);

  const other = new http.Server();
  const where = await other.bindTcp("127.0.0.1:0");
  const accepted = other.accept();
  const quick = client.request("GET", `http://127.0.0.1:${where.port}/quick`);
  const exchange = await accepted;
  await exchange.respond(200, { body: encoder.encode("ok") });
  exchange.drop();
  assert.equal((await quick).status, 200);
  await other.close();

  release.resolve();
  assert.deepEqual((await Promise.all(takes)).map(utf8), Array(100).fill("x"));
  await server.close();
  await within("the server loop to end", serving);
  for (const handle of [client, server, other]) {
    handle.drop();
  }
});

scenario("an aborted receive of a chunk loses nothing", async () => {
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  const held = deferred();
  const serving = (async () => {
    const exchange = await server.accept();
    const writer = await exchange.respondStream(200);
    await writer.write(encoder.encode("first"));
    await held.promise;
    await writer.write(encoder.encode("second"));
    await writer.finish();
    exchange.drop();
  })();
  const client = new http.Client();
  const { body } = await client.request("GET", `http://127.0.0.1:${address.port}/`);
  assert.equal(utf8(await body.recv()), "first");
  for (let i = 0; i < 3; i++) {
    await aborted((signal) => body.recv({ signal }));
  }
  held.resolve();
  assert.equal(utf8(await body.recv()), "second");
  assert.equal(await body.recv(), null);
  await serving;
  await server.close();
  client.drop();
  server.drop();
});

scenario("an aborted accept loses nothing", async () => {
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  for (let i = 0; i < 3; i++) {
    await aborted((signal) => server.accept({ signal }));
  }
  const client = new http.Client();
  const request = client.request("GET", `http://127.0.0.1:${address.port}/`);
  const exchange = await server.accept();
  await exchange.respond(200, { body: encoder.encode("found") });
  assert.equal(utf8(await (await request).read(10)), "found");
  await server.close();
  client.drop();
  server.drop();
});

scenario("an aborted request leaves the client usable", async () => {
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  const url = `http://127.0.0.1:${address.port}/`;
  const client = new http.Client();
  const stop = new AbortController();
  const slow = client.request("GET", url, { signal: stop.signal });
  const held = await server.accept(); // the server has the request and says nothing
  await pending(slow);
  stop.abort(new Error("aborted by the test"));
  await assert.rejects(slow, /aborted by the test/);
  held.drop();

  const follow = client.request("GET", url);
  const exchange = await server.accept();
  await exchange.respond(200, { body: encoder.encode("served") });
  assert.equal(utf8(await (await follow).read(10)), "served");
  await server.close();
  client.drop();
  server.drop();
});

scenario("a timeout of the caller is a cancel and the client serves on", async () => {
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  const url = `http://127.0.0.1:${address.port}/`;
  const client = new http.Client();
  const first = client.request("GET", url, { signal: AbortSignal.timeout(50) });
  const held = await server.accept();
  await assert.rejects(first, { name: "TimeoutError" });
  // The client abandoned it; its connection may be gone.
  await held.respond(200, { body: encoder.encode("too late") }).catch(() => {});
  held.drop();
  const second = client.request("GET", url);
  const exchange = await server.accept();
  await exchange.respond(200, { body: encoder.encode("served") });
  assert.equal(utf8(await (await second).read(100)), "served");
  await server.close();
  client.drop();
  server.drop();
});

scenario("a receive that times out leaves the body alone", async () => {
  // The server holds the second chunk back until the client saw its
  // receive time out, so the timeout is certain.
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  const held = deferred();
  const serving = (async () => {
    const exchange = await server.accept();
    const writer = await exchange.respondStream(200);
    await writer.write(encoder.encode("first"));
    await held.promise;
    await writer.write(encoder.encode("second"));
    await writer.finish();
    exchange.drop();
  })();
  const client = new http.Client();
  const response = await client.request("GET", `http://127.0.0.1:${address.port}/`);
  assert.equal(utf8(await response.body.recv()), "first");
  await assert.rejects(response.body.recv({ signal: AbortSignal.timeout(10) }), { name: "TimeoutError" });
  held.resolve();
  assert.equal(utf8(await response.read(100)), "second");
  await serving;
  await server.close();
  client.drop();
  server.drop();
});

scenario("an accept that times out loses nothing", async () => {
  const server = new http.Server();
  const address = await server.bindTcp("127.0.0.1:0");
  await assert.rejects(server.accept({ signal: AbortSignal.timeout(0) }), { name: "TimeoutError" });
  const client = new http.Client();
  const request = client.request("GET", `http://127.0.0.1:${address.port}/`);
  const exchange = await server.accept();
  await exchange.respond(200, { body: encoder.encode("late") });
  assert.equal(utf8(await (await request).read(10)), "late");
  await server.close();
  client.drop();
  server.drop();
});

scenario("a server closed under a waiting accept ends the iteration", async () => {
  const server = new http.Server();
  await server.bindTcp("127.0.0.1:0");
  const drained = (async () => {
    const seen = [];
    for await (const exchange of server) {
      seen.push(exchange);
    }
    return seen;
  })();
  await pending(drained);
  await server.close();
  assert.deepEqual(await drained, []);
  server.drop();
});

scenario("a handle dropped while a wait is pending ends the wait with closed", async () => {
  const server = new http.Server();
  await server.bindTcp("127.0.0.1:0");
  const accepting = server.accept();
  await pending(accepting);
  server.drop();
  await assert.rejects(accepting, { kind: "Closed" });
});
