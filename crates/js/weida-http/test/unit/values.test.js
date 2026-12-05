// The value classes: fields, methods, statuses, versions, URLs, addresses.
// The Python package's tests/unit/test_values.py.
import assert from "node:assert/strict";
import { test } from "node:test";
import { inspect } from "node:util";

import * as http from "../../lib/index.js";

const { Address, Fields, Method, Status, Url, Version } = http;
const bytes = (...values) => Uint8Array.from(values);

// ---- Fields ----

test("names are case-insensitive and kept lowercased", () => {
  const fields = new Fields();
  fields.add("Content-Type", "text/plain");
  assert.equal(fields.get("CONTENT-type"), "text/plain");
  assert.equal(fields.has("content-TYPE"), true);
  assert.deepEqual([...fields], [["content-type", "text/plain"]]);
});

test("a name may repeat and order is kept", () => {
  const fields = new Fields([
    ["set-cookie", "a=1"],
    ["accept", "*/*"],
    ["Set-Cookie", "b=2"],
  ]);
  assert.equal(fields.get("set-cookie"), "a=1", "get is the first value");
  assert.deepEqual(fields.getAll("SET-COOKIE"), ["a=1", "b=2"]);
  assert.deepEqual(
    [...fields].map(([name]) => name),
    ["set-cookie", "accept", "set-cookie"],
  );
  assert.equal(fields.size, 3);
});

test("a missing name", () => {
  const fields = new Fields({ a: "1" });
  assert.equal(fields.get("b"), null);
  assert.equal(fields.get("b", "x"), "x");
  assert.deepEqual(fields.getAll("b"), []);
  assert.equal(fields.has("b"), false);
});

test("set replaces every value of the name", () => {
  const fields = new Fields([
    ["a", "1"],
    ["b", "x"],
    ["A", "2"],
  ]);
  fields.set("a", "3");
  assert.deepEqual(fields.getAll("a"), ["3"]);
  assert.equal(fields.get("b"), "x");
});

test("remove says whether there was one", () => {
  const fields = new Fields({ a: "1" });
  assert.equal(fields.remove("A"), true);
  assert.equal(fields.remove("a"), false);
  assert.equal(fields.size, 0);
});

test("an object, pairs, a Map, Headers and fields convert", () => {
  assert.deepEqual(new Fields({ a: "1", b: bytes(0x32) }).raw(), [
    ["a", bytes(0x31)],
    ["b", bytes(0x32)],
  ]);
  assert.deepEqual([...new Fields(new Map([["x", "1"]]))], [["x", "1"]]);
  if (typeof Headers === "function") {
    assert.deepEqual([...new Fields(new Headers({ "X-A": "1" }))], [["x-a", "1"]]);
  }
  const original = new Fields([["a", "1"]]);
  const copy = new Fields(original);
  copy.add("b", "2");
  assert.equal(original.size, 1, "a copy is independent");
  assert.ok(original.equals(new Fields({ a: "1" })));
  assert.ok(original.copy().equals(original));
});

test("values are octets read as iso-8859-1", () => {
  const fields = new Fields();
  fields.add("x", "caf\xe9");
  assert.deepEqual(fields.raw(), [["x", bytes(0x63, 0x61, 0x66, 0xe9)]]);
  assert.equal(fields.get("x"), "caf\xe9");
  fields.add("y", bytes(0xff, 0xfe));
  assert.equal(fields.get("y"), "\xff\xfe");
  assert.throws(() => fields.add("z", "\u2603"), RangeError);
});

test("the bytes of a value are kept as they were added", () => {
  const value = bytes(0x61);
  const fields = new Fields();
  fields.add("a", value);
  value[0] = 0x62;
  assert.equal(fields.get("a"), "a");
  fields.raw()[0][1][0] = 0x63;
  assert.equal(fields.get("a"), "a");
});

test("the library judges what the wire cannot carry", () => {
  const fields = new Fields();
  for (const [name, value] of [
    ["bad name", "x"],
    ["", "x"],
    ["a", "line\r\nbreak"],
    ["a", " padded "],
  ]) {
    assert.throws(() => fields.add(name, value), { kind: "EncodeError", code: "WEIDA_HTTP_EENCODE" }, `${name}: ${value}`);
  }
  assert.throws(() => fields.add("a", "nul\0"), (error) => error.kind === "EncodeError" || error instanceof RangeError);
  assert.equal(fields.size, 0, "a refused field is not added");
  assert.throws(() => fields.set("bad name", "x"), { kind: "EncodeError" });
  assert.throws(() => new Fields({ "bad name": "x" }), { kind: "EncodeError" });
});

test("a wrong kind is a type error", () => {
  assert.throws(() => new Fields().add(1, "x"), TypeError);
  assert.throws(() => new Fields().add("a", 1), TypeError);
  assert.throws(() => new Fields().add("a", null), TypeError);
  assert.throws(() => new Fields(["not a pair"]), TypeError);
  assert.throws(() => new Fields("a: b"), TypeError);
});

test("a sensitive value never prints", () => {
  const fields = new Fields();
  fields.add("authorization", "Bearer secret", { sensitive: true });
  fields.add("accept", "*/*");
  for (const shown of [String(fields), inspect(fields)]) {
    assert.doesNotMatch(shown, /secret/);
    assert.match(shown, /<redacted>/);
    assert.match(shown, /\*\/\*/);
  }
  assert.equal(fields.get("authorization"), "Bearer secret", "the value is still there to send");
});

test("fields compare by content", () => {
  assert.ok(new Fields({ a: "1" }).equals(new Fields([["A", "1"]])));
  assert.ok(!new Fields({ a: "1" }).equals(new Fields({ a: "2" })));
  assert.ok(!new Fields({ a: "1" }).equals({ a: "1" }));
});

// ---- methods, statuses, versions ----

test("the nine methods are strings", () => {
  assert.equal(Method.GET, "GET");
  for (const name of ["GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "TRACE", "CONNECT"]) {
    assert.equal(Method[name], name);
  }
  assert.ok(Object.isFrozen(Method));
});

test("any token is a method", () => {
  assert.equal(Method.check("PROPFIND"), "PROPFIND");
  assert.equal(Method.check("get"), "get", "methods are case-sensitive tokens");
  assert.equal(Method.check("M-SEARCH"), "M-SEARCH");
});

test("a non-token is refused as the library refuses it", () => {
  for (const bad of ["", "GE T", "GET\r\n", "G(T", "caf\xe9"]) {
    assert.throws(() => Method.check(bad), { kind: "EncodeError" }, JSON.stringify(bad));
  }
  assert.throws(() => Method.check(new TextEncoder().encode("GET")), TypeError);
});

test("the six statuses are the library's", () => {
  assert.deepEqual(
    [Status.OK, Status.NO_CONTENT, Status.BAD_REQUEST, Status.NOT_FOUND, Status.INTERNAL_SERVER_ERROR, Status.NOT_IMPLEMENTED],
    [200, 204, 400, 404, 500, 501],
  );
});

test("a status is classified by its hundreds", () => {
  for (const [code, informational, success, redirection] of [
    [100, true, false, false],
    [199, true, false, false],
    [200, false, true, false],
    [299, false, true, false],
    [301, false, false, true],
    [404, false, false, false],
    [999, false, false, false],
  ]) {
    assert.deepEqual(
      [Status.isInformational(code), Status.isSuccess(code), Status.isRedirection(code)],
      [informational, success, redirection],
      String(code),
    );
  }
});

test("a status outside three digits is refused", () => {
  for (const code of [0, 99, 1000, -1]) {
    assert.throws(() => Status.check(code), { kind: "ProtocolError" }, String(code));
    assert.throws(() => Status.isSuccess(code), { kind: "ProtocolError" }, String(code));
  }
  assert.equal(Status.check(204), 204);
});

test("a non-integer status is a type error", () => {
  for (const bad of ["200", 200.5, true, 200n]) {
    assert.throws(() => Status.check(bad), TypeError, String(bad));
  }
});

test("a version is spelled as the python package spells it", () => {
  assert.equal(Version.HTTP11, "HTTP/1.1");
  assert.equal(Version.HTTP2, "HTTP/2");
  assert.equal(Version.HTTP3, "HTTP/3");
});

test("the protocols and client authentications are named", () => {
  assert.deepEqual(Object.values(http.Protocol), ["auto", "http1", "http2", "http3"]);
  assert.deepEqual(Object.values(http.ClientAuth), ["none", "optional", "required"]);
});

test("the default limits are the rust library's", () => {
  // `Limits::DEFAULT`, asserted equal in the C crate.
  assert.equal(http.DEFAULT_MAX_HEAD_BYTES, 64 * 1024);
  assert.equal(http.DEFAULT_MAX_FIELDS, 128);
  assert.equal(http.DEFAULT_MAX_CHUNK_LINE, 1024);
  assert.equal(http.DEFAULT_MAX_FRAME_SIZE, 16384);
});

// ---- URLs ----

test("a url reads back its parts with the scheme's default port", () => {
  const url = new Url("http://example.test/a/b?c=d#frag");
  assert.deepEqual([url.scheme, url.host, url.port], ["http", "example.test", 80]);
  assert.equal(url.pathAndQuery, "/a/b?c=d", "a fragment is dropped");
  assert.equal(url.authority, "example.test");
  assert.equal(Url.parse("https://example.test").port, 443);
  assert.equal(new Url("https://example.test").pathAndQuery, "/");
});

test("a port that is not the default is in the authority", () => {
  const url = new Url("http://127.0.0.1:8080/x");
  assert.deepEqual([url.port, url.authority], [8080, "127.0.0.1:8080"]);
  assert.equal(String(url), "http://127.0.0.1:8080/x");
  assert.equal(JSON.stringify({ url }), '{"url":"http://127.0.0.1:8080/x"}');
});

test("an ipv6 host is without brackets and in brackets in the authority", () => {
  const url = new Url("https://[::1]:8443/");
  assert.equal(url.host, "::1");
  assert.equal(url.authority, "[::1]:8443");
});

test("a url the client cannot request is refused naming the rule", () => {
  for (const bad of ["ftp://example.test/", "http://user:pw@example.test/", "example.test", "http://exa mple.test/", ""]) {
    assert.throws(
      () => new Url(bad),
      (error) => error.kind === "InvalidUrl" && error.message !== "",
      JSON.stringify(bad),
    );
  }
});

test("a url is an immutable value", () => {
  const url = new Url("http://example.test/");
  assert.throws(() => {
    url.host = "other.test";
  }, TypeError);
  assert.ok(url.equals(new Url("http://example.test/")));
  assert.ok(!url.equals(new Url("http://example.test/x")));
});

test("a non-string url is a type error", () => {
  assert.throws(() => new Url(new TextEncoder().encode("http://example.test/")), TypeError);
});

// ---- addresses ----

test("a bound address is host and port", () => {
  assert.deepEqual({ ...Address.parse("127.0.0.1:80") }, { host: "127.0.0.1", port: 80 });
  assert.deepEqual({ ...Address.parse("[::1]:443") }, { host: "::1", port: 443 });
  assert.equal(new Address("", 1).port, 1);
  assert.equal(String(new Address("::1", 443)), "[::1]:443");
  assert.equal(String(new Address("127.0.0.1", 0)), "127.0.0.1:0");
  assert.throws(() => new Address("127.0.0.1", 65536), RangeError);
  assert.throws(() => Address.parse("127.0.0.1"), RangeError);
  assert.ok(Object.isFrozen(new Address("127.0.0.1", 1)));
});
