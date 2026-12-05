// The package's own client against its own server on loopback, plain
// HTTP/1.1. The Python package's tests/integration/test_asyncio.py and the
// round trips of test_sync.py, which are the same calls on the blocking
// surface (docs/libraries/http-js.md section 8).
import assert from "node:assert/strict";
import net from "node:net";

import * as http from "../../lib/index.js";
import * as apps from "./apps.js";
import { scenario } from "../../../shared/testing/waits.js";

const { Fields, Method, Status, Version } = http;
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const utf8 = (data) => decoder.decode(data);

/** A test against a running application: `body(base, client, app)`, then
 * the application stopped, the handles dropped, and nothing unexpected seen
 * by the application. */
function play(name, body, { clientOptions = null, serverOptions = null } = {}) {
  scenario(name, async () => {
    const { server, app, base } = await apps.start(serverOptions);
    const client = new http.Client(clientOptions);
    try {
      await body(base, client, app);
    } finally {
      await app.stop();
      client.drop();
      server.drop();
    }
    assert.deepEqual(app.errors, []);
  });
}

play("a plain request reads back its head fields and body", async (base, client) => {
  const response = await client.request("GET", `${base}/three`, { headers: { "x-extra": "1" } });
  assert.equal(response.status, Status.OK);
  assert.equal(response.status, 200);
  assert.equal(response.version, Version.HTTP11);
  assert.equal(response.headers.get("x-method"), "GET");
  assert.equal(response.headers.get("x-path"), "/three");
  assert.equal(response.headers.get("x-version"), "HTTP/1.1");
  assert.equal(response.headers.get("x-scheme"), "http");
  assert.equal(response.headers.get("content-length"), "3");
  assert.ok(response.headers.has("date"));
  assert.equal(response.contentLength, 3);
  assert.equal(utf8(await response.read(1024)), "abc");
});

play("a megabyte posted is echoed and a request field comes back", async (base, client) => {
  const sent = apps.pattern(1 << 20);
  const response = await client.request("POST", `${base}/echo`, { headers: { "x-in": "hello" }, body: sent });
  assert.equal(response.headers.get("x-out"), "hello");
  assert.deepEqual(await response.read(2 << 20), sent);
});

play("a body is a stream of chunks", async (base, client) => {
  const response = await client.request("GET", `${base}/stream`);
  assert.equal(response.contentLength, null, "a response with no length is chunked");
  assert.equal(response.trailers, null, "the body has not ended");
  const chunks = [];
  for await (const chunk of response) {
    chunks.push(chunk);
  }
  assert.equal(chunks.map(utf8).join(""), "onetwothree");
  assert.ok(chunks.every((chunk) => chunk instanceof Uint8Array && chunk.length > 0));
  assert.ok(response.trailers.equals(new Fields({ "x-end": "done" })));
  for await (const chunk of response) {
    assert.fail(`an ended body stays ended, not ${chunk}`);
  }
  assert.equal(await response.body.recv(), null, "the end of the body, as recv says it");
});

play("a body is a web stream too", async (base, client) => {
  const response = await client.request("GET", `${base}/stream`);
  const reader = response.body.stream().getReader();
  const parts = [];
  for (let next = await reader.read(); !next.done; next = await reader.read()) {
    parts.push(utf8(next.value));
  }
  assert.equal(parts.join(""), "onetwothree");
  assert.equal(response.trailers.get("x-end"), "done");
});

play("a streamed upload carries its trailers to the server", async (base, client) => {
  const request = await client.open("PUT", `${base}/trailers`, {
    headers: { "content-type": "application/octet-stream" },
  });
  await request.write(encoder.encode("part one "));
  await request.write(new Uint8Array(0));
  await request.write(apps.pattern(100_000));
  const response = await request.finish({ trailers: { "x-in": "from the client" } });
  assert.equal(response.status, 200);
  assert.equal(utf8(await response.read(100)), "from the client");
});

play("a streamed upload without trailers", async (base, client) => {
  const request = await client.open("POST", `${base}/echo`);
  let response;
  try {
    await request.write(encoder.encode("abc"));
    response = await request.finish();
  } finally {
    request.drop();
  }
  assert.equal(utf8(await response.read(100)), "abc");
});

play("a body past the cap is refused with the cap recorded", async (base, client) => {
  const response = await client.request("GET", `${base}/stream`);
  await assert.rejects(response.read(4), { kind: "TooLarge", max: 4 });
});

play("a declared length past the cap is refused before anything is read", async (base, client) => {
  const response = await client.request("POST", `${base}/echo`, { body: apps.pattern(1000) });
  await assert.rejects(response.read(10), { kind: "TooLarge", max: 10 });
});

play("no cap is asked for by name", async (base, client) => {
  const response = await client.request("POST", `${base}/echo`, { body: apps.pattern(5000) });
  assert.deepEqual(await response.read(null), apps.pattern(5000));
  await assert.rejects((await client.request("GET", `${base}/three`)).read(), TypeError);
});

play("a read after some chunks collects the rest and loses no byte", async (base, client) => {
  const response = await client.request("POST", `${base}/echo`, { body: apps.pattern(300_000) });
  const first = await response.body.recv();
  const rest = await response.read(1 << 20);
  const whole = new Uint8Array(first.length + rest.length);
  whole.set(first);
  whole.set(rest, first.length);
  assert.deepEqual(whole, apps.pattern(300_000));
});

play("a cap counts the chunks already taken", async (base, client) => {
  const response = await client.request("POST", `${base}/echo`, { body: apps.pattern(300_000) });
  const taken = await response.body.recv();
  await assert.rejects(response.read(taken.length + 10), { kind: "TooLarge" });
});

play("a status and a method are what the peer wrote", async (base, client) => {
  const missing = await client.request(Method.check("GET"), `${base}/nowhere`);
  assert.equal(missing.status, Status.NOT_FOUND);
  assert.equal(Status.isSuccess(missing.status), false);
  assert.equal((await missing.read(10)).length, 0);
  assert.equal(missing.contentLength, 0);
  const head = await client.request(Method.HEAD, `${base}/three`);
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("x-method"), "HEAD");
  assert.equal((await head.read(10)).length, 0);
});

play("an exchange nobody answers is answered 500", async (base, client) => {
  const response = await client.request("GET", `${base}/forget`);
  assert.equal(response.status, Status.INTERNAL_SERVER_ERROR);
});

play("a status the library refuses fails the respond and spends the exchange", async (base, client, app) => {
  const response = await client.request("GET", `${base}/refuse`);
  assert.equal(response.status, 500);
  await app.refusal.promise;
  assert.equal(app.refused.length, 1);
  assert.equal(app.refused[0].kind, "ProtocolError");
});

scenario("an exchange is answered once", async () => {
  // A server of our own, so that the handler is the test's.
  const server = new http.Server();
  const where = await server.bindTcp({ host: "127.0.0.1", port: 0 });
  assert.equal(where.host, "127.0.0.1");
  assert.ok(where.port > 0);
  const client = new http.Client();
  const request = client.request("GET", `http://127.0.0.1:${where.port}/`);
  const exchange = await server.accept();
  assert.deepEqual([exchange.method, exchange.path, exchange.scheme], ["GET", "/", "http"]);
  assert.equal(exchange.version, Version.HTTP11);
  assert.ok(exchange.peer.startsWith("127.0.0.1:"));
  assert.equal(exchange.authority, `127.0.0.1:${where.port}`);
  await exchange.respond(204);
  await assert.rejects(exchange.respond(200), { kind: "Closed" });
  assert.equal((await request).status, Status.NO_CONTENT);
  await server.close();
  client.drop();
  server.drop();
});

play("fifty requests in flight at once are each answered", async (base, client) => {
  const sent = Array.from({ length: 50 }, (_, n) => apps.pattern(1000 + n));
  const echoed = await Promise.all(
    sent.map(async (data) => (await client.request("POST", `${base}/echo`, { body: data })).read(1 << 20)),
  );
  assert.deepEqual(echoed, sent);
});

scenario("closing the server ends the iteration and refuses accept", async () => {
  const { server, app } = await apps.start();
  await app.stop();
  await assert.rejects(server.accept(), { kind: "ConnectionClosed" });
  for await (const exchange of server) {
    assert.fail(`an exchange after close: ${exchange.path}`);
  }
  server.drop();
});

scenario("a connect to a port nobody listens on fails with the transport", async () => {
  const probe = net.createServer();
  await new Promise((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address();
  await new Promise((resolve) => probe.close(resolve));
  const client = new http.Client();
  await assert.rejects(client.request("GET", `http://127.0.0.1:${port}/`), (error) => {
    assert.equal(error.kind, "Io");
    assert.ok(error.osCode, "the OS error is carried");
    return true;
  });
  client.drop();
});

play("a client is usable after a failure and after a refusal", async (base, client) => {
  await assert.rejects(client.request("GET", "ftp://x/"), { kind: "InvalidUrl" });
  await assert.rejects(client.request("CONNECT", base), { kind: "Unsupported" });
  assert.equal((await client.request("GET", `${base}/three`)).status, 200);
});

play("sockets are reused between requests and released with the response", async (base, client) => {
  for (let i = 0; i < 5; i++) {
    const response = await client.request("GET", `${base}/three`);
    assert.equal(utf8(await response.read(10)), "abc");
  }
  // A response nobody reads is released with its body.
  for (let i = 0; i < 3; i++) {
    (await client.request("GET", `${base}/three`)).drop();
  }
  assert.equal((await client.request("GET", `${base}/three`)).status, 200);
});

scenario("dropping a client releases its handle", async () => {
  const client = new http.Client();
  client.drop();
  await assert.rejects(client.request("GET", "http://127.0.0.1:1/"), { kind: "Closed" });
});
