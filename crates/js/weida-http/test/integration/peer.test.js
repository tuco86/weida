// Scripted peers: what the package's own server would never send, read by
// its client, and what its own client would never send, read by its server.
// The Python package's tests/integration/test_peer.py.
import assert from "node:assert/strict";
import { after } from "node:test";

import * as http from "../../lib/index.js";
import * as apps from "./apps.js";
import * as peer from "./peer.js";
import { scenario } from "../../../shared/testing/waits.js";

const { Fields, Limits, Version } = http;
const decoder = new TextDecoder();
const utf8 = (data) => decoder.decode(data);

const context = new http.Context({ workerThreads: 2 });
after(() => context.drop());

/** A client on this file's context. */
function client(options = null) {
  return new http.Client(options, { context });
}

/** One request to a peer that answers with `script`: the response and the
 * body it read under the cap `read`. */
async function fetch(script, { options = null, read = 100, method = "GET", ...rest } = {}) {
  const server = await peer.Server.start(script);
  const c = client(options);
  try {
    const response = await c.request(method, server.url, rest);
    return { response, body: await response.read(read) };
  } finally {
    c.drop();
    server.close();
  }
}

// ---- our client reads what it would never send ----

scenario("a chunked body with trailers", async () => {
  const { response, body } = await fetch(
    "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n" +
      "3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n",
  );
  assert.deepEqual([response.status, response.version, utf8(body)], [200, Version.HTTP11, "abcde"]);
  assert.equal(response.contentLength, null);
  assert.ok(response.trailers.equals(new Fields({ "x-end": "done" })));
});

scenario("a chunked body arrives as the chunks the peer framed", async () => {
  const server = await peer.Server.start([
    "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n",
    "3\r\nabc\r\n",
    "0\r\n\r\n",
  ]);
  const c = client();
  const response = await c.request("GET", server.url);
  const chunks = [];
  for await (const chunk of response) {
    chunks.push(utf8(chunk));
  }
  assert.deepEqual(chunks, ["abc"]);
  assert.equal(response.trailers.size, 0, "a chunked body that ends with no trailers has none");
  c.drop();
  server.close();
});

scenario("an http 1.0 body ends where the connection does", async () => {
  const { response, body } = await fetch("HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello");
  assert.deepEqual([response.status, utf8(body)], [200, "hello"]);
  assert.equal(response.version, Version.HTTP11, "the only HTTP/1 version a Version names");
});

scenario("interim responses are skipped", async () => {
  const { response, body } = await fetch("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
  assert.deepEqual([response.status, utf8(body)], [200, "ok"]);
});

scenario("a switch of protocols is refused", async () => {
  await assert.rejects(fetch("HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n"), {
    kind: "ProtocolError",
  });
});

scenario("repeated fields arrive in order", async () => {
  const { response } = await fetch(
    "HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n",
  );
  assert.deepEqual(response.headers.getAll("set-cookie"), ["a=1", "b=2"]);
  assert.deepEqual(
    [...response.headers].map(([name]) => name),
    ["set-cookie", "x", "set-cookie", "content-length"],
  );
});

scenario("a response that is not http is a decode failure", async () => {
  await assert.rejects(fetch("this is not http\r\n\r\n"), (error) => {
    assert.ok(["DecodeError", "ProtocolError"].includes(error.kind), error.kind);
    return true;
  });
});

scenario("a connection that drops mid-body fails the read", async () => {
  await assert.rejects(fetch("HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc"), (error) => {
    assert.ok(error instanceof http.HttpError);
    assert.notEqual(error.kind, "TooLarge");
    return true;
  });
});

scenario("a connection that drops before the head fails the request", async () => {
  await assert.rejects(fetch(""), http.HttpError);
});

scenario("a head past the limit is refused", async () => {
  const options = new http.ClientOptions({ limits: new Limits({ maxHeadBytes: 256 }) });
  await assert.rejects(
    fetch(`HTTP/1.1 200 OK\r\nx-big: ${"a".repeat(1000)}\r\ncontent-length: 0\r\n\r\n`, { options }),
    (error) => {
      assert.ok(["TooLarge", "DecodeError"].includes(error.kind), error.kind);
      return true;
    },
  );
});

scenario("a request is sent as the wire expects it", async () => {
  const server = await peer.Server.start("HTTP/1.1 204 No Content\r\n\r\n");
  const c = client();
  await c.request("POST", `${server.url}x?y=1`, {
    headers: new Fields([
      ["X-Thing", "1"],
      ["x-thing", "2"],
    ]),
    body: new TextEncoder().encode("data"),
  });
  c.drop();
  server.close();
  const head = server.requests[0];
  assert.ok(head.startsWith("POST /x?y=1 HTTP/1.1\r\n"), head);
  assert.equal(peer.header(head, "host"), `127.0.0.1:${server.port}`);
  assert.equal(peer.header(head, "content-length"), "4");
  assert.equal(head.split("x-thing:").length - 1, 2);
});

// ---- our server reads what its client would never send ----

/** A test against the application on a plain server, read by a raw client:
 * `body(port)`, then the application stopped and nothing unexpected seen. */
function raw(name, body, serverOptions = null) {
  scenario(name, async () => {
    const { server, app, address } = await apps.start(serverOptions, context);
    try {
      await body(address.port);
    } finally {
      await app.stop();
      server.drop();
    }
    assert.deepEqual(app.errors, []);
  });
}

raw("a plain request", async (port) => {
  const answer = await peer.rawExchange(port, "GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
  assert.ok(answer.startsWith("HTTP/1.1 200 OK\r\n"), answer);
  assert.equal(peer.header(answer, "content-length"), "3");
  assert.ok(peer.header(answer, "date"));
  assert.ok(answer.endsWith("\r\n\r\nabc"));
});

raw("http 1.0 is answered and closed", async (port) => {
  const answer = await peer.rawExchange(port, "GET /three HTTP/1.0\r\n\r\n");
  assert.ok(answer.startsWith("HTTP/1.1 200"), answer);
  assert.ok(answer.endsWith("abc"));
});

raw("pipelined requests are answered in order", async (port) => {
  const answer = await peer.rawExchange(
    port,
    "GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n",
  );
  assert.ok(answer.indexOf("HTTP/1.1 200") < answer.indexOf("HTTP/1.1 404"), answer);
});

raw("a malformed request is refused and never reaches the application", async (port) => {
  const answer = await peer.rawExchange(port, "NOT A REQUEST\r\n\r\n");
  assert.ok(answer === "" || answer.startsWith("HTTP/1.1 400") || answer.startsWith("HTTP/1.1 505"), answer);
});

raw("a transfer coding other than chunked is refused", async (port) => {
  const answer = await peer.rawExchange(
    port,
    "POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n",
  );
  assert.ok(answer === "" || answer.startsWith("HTTP/1.1 501") || answer.startsWith("HTTP/1.1 400"), answer);
});

raw(
  "a request head past the limit never reaches the application",
  async (port) => {
    const answer = await peer.rawExchange(port, `GET /three HTTP/1.1\r\nhost: x\r\nx-big: ${"a".repeat(2000)}\r\n\r\n`);
    assert.ok(!answer.includes("200 OK"), answer);
  },
  new http.ServerOptions({ limits: new Limits({ maxHeadBytes: 512 }) }),
);

scenario("the request head is what the client wrote", async () => {
  const server = new http.Server(null, { context });
  const address = await server.bindTcp("127.0.0.1:0");
  const seen = (async () => {
    const exchange = await server.accept();
    const head = [exchange.method, exchange.path, exchange.authority, exchange.headers.getAll("x-a"), exchange.scheme];
    await exchange.respond(200);
    exchange.drop();
    return head;
  })();
  await peer.rawExchange(
    address.port,
    "PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n",
  );
  assert.deepEqual(await seen, ["PROPFIND", "/a/b?c=d", "example.test:81", ["1", "2"], "http"]);
  await server.close();
  server.drop();
});
