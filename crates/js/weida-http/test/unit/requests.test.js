// What the library refuses before a request reaches a connection, and what
// the arguments refuse before the library sees them. Nothing here connects.
// The Python package's tests/unit/test_requests.py.
import assert from "node:assert/strict";
import { after, test } from "node:test";

import * as http from "../../lib/index.js";

const URL_TEXT = "http://127.0.0.1:9/";
const context = new http.Context({ workerThreads: 1 });
const client = new http.Client(null, { context });
after(() => {
  client.drop();
  context.drop();
});

// ---- what the library refuses ----

test("a method that is not a token", async () => {
  await assert.rejects(client.request("GE T", URL_TEXT), { kind: "EncodeError" });
});

test("a url the client cannot request", async () => {
  for (const url of ["ftp://127.0.0.1/", "127.0.0.1/", "http://user:pw@127.0.0.1/"]) {
    await assert.rejects(client.request("GET", url), { kind: "InvalidUrl" }, url);
  }
});

test("connect is a method and is refused naming the feature", async () => {
  await assert.rejects(client.request(http.Method.CONNECT, URL_TEXT), { kind: "Unsupported", condition: "CONNECT" });
});

test("https needs tls terms on the options", async () => {
  await assert.rejects(client.request("GET", "https://127.0.0.1:1/"), { kind: "Configuration" });
});

test("a connection-specific field is refused", async () => {
  await assert.rejects(client.request("GET", URL_TEXT, { headers: { connection: "close" } }), {
    kind: "Configuration",
  });
});

test("the client serves on after refusals", async () => {
  for (let i = 0; i < 2; i++) {
    await assert.rejects(client.request("GET", "ftp://x/"), { kind: "InvalidUrl" });
  }
});

test("a refused open is refused as a request is", async () => {
  await assert.rejects(client.open("PUT", "ftp://x/"), { kind: "InvalidUrl" });
});

// ---- what the arguments refuse ----

test("a string body is refused because the encoding is the caller's", async () => {
  await assert.rejects(client.request("POST", URL_TEXT, { body: "text" }), (error) => {
    assert.ok(error instanceof TypeError);
    assert.match(error.message, /bytes/);
    return true;
  });
});

test("a value of the wrong kind", async () => {
  for (const options of [{ headers: 1 }, { headers: "a: b" }, { headers: [["a"]] }, { body: 1 }, { header: {} }]) {
    await assert.rejects(client.request("GET", URL_TEXT, options), TypeError, JSON.stringify(options));
  }
  await assert.rejects(client.request("GET", URL_TEXT, new http.Fields({ a: "1" })), TypeError, "fields are not the options");
});

test("a method and a url are strings", async () => {
  await assert.rejects(client.request(new TextEncoder().encode("GET"), URL_TEXT), TypeError);
  await assert.rejects(client.request("GET", 1), TypeError);
  await assert.rejects(client.request("GE\0T", URL_TEXT), RangeError);
});

test("headers are fields an object or pairs and a url is a url", async () => {
  // Each of these reaches the library, which refuses the CONNECT.
  for (const headers of [new http.Fields({ a: "1" }), { a: "1" }, [["a", "1"], ["a", "2"]], null]) {
    for (const url of [new http.Url(URL_TEXT), new URL(URL_TEXT), URL_TEXT]) {
      await assert.rejects(client.request("CONNECT", url, { headers }), { kind: "Unsupported" });
    }
  }
});

test("an aborted signal is checked before anything starts", async () => {
  const reason = new Error("stopped");
  await assert.rejects(client.request("GET", URL_TEXT, { signal: AbortSignal.abort(reason) }), /stopped/);
  await assert.rejects(client.open("GET", URL_TEXT, { signal: AbortSignal.abort(reason) }), /stopped/);
});

test("a client takes options or null", () => {
  new http.Client(null, { context }).drop();
  new http.Client(new http.ClientOptions(), { context }).drop();
  assert.throws(() => new http.Client("options", { context }), TypeError);
  assert.throws(() => new http.Client(null, { context: "not a context" }), TypeError);
  assert.throws(() => new http.Client(null, { contexts: context }), TypeError);
});

// ---- a server nobody bound yet ----

test("an address that is not ip and port", async () => {
  const server = new http.Server(null, { context });
  for (const address of ["localhost:80", "127.0.0.1", ""]) {
    await assert.rejects(server.bindTcp(address), { kind: "InvalidArgument" }, address);
  }
  server.drop();
});

test("an address is text or an address", async () => {
  const server = new http.Server(null, { context });
  for (const address of [80, { host: "127.0.0.1" }, { host: "127.0.0.1", port: "80" }, null]) {
    await assert.rejects(server.bindTcp(address), TypeError, JSON.stringify(address));
  }
  server.drop();
});

test("tls terms are server terms", async () => {
  const server = new http.Server(null, { context });
  for (const bind of [server.bindTls, server.bindQuic]) {
    await assert.rejects(bind.call(server, "127.0.0.1:0", null), TypeError);
    await assert.rejects(bind.call(server, "127.0.0.1:0", new http.ClientTls({ verify: false })), TypeError);
  }
  server.drop();
});

test("an aborted accept loses nothing", async () => {
  // The take stays in flight in the library: aborting the wait for it
  // twice leaves the server as it was.
  const server = new http.Server(null, { context });
  for (let i = 0; i < 2; i++) {
    const stop = new AbortController();
    const accepting = server.accept({ signal: stop.signal });
    stop.abort(new Error("no time to wait"));
    await assert.rejects(accepting, /no time to wait/);
  }
  await assert.rejects(server.accept({ signal: AbortSignal.abort(new Error("already")) }), /already/);
  server.drop();
});
