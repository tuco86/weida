// The option table, from JavaScript: OPTIONS is all 98 rows of the
// library's own, and no row is a silence. An option this library implements
// can be set, and one it does not throws kind "EINVAL" where it is set, with
// the reason the table names. The Python package's
// tests/unit/test_option_table.py, with durations in libzmq's milliseconds
// where Python takes seconds.
import assert from "node:assert/strict";
import { test } from "node:test";

import * as zmq from "../../lib/index.js";

const bytes = (s) => new TextEncoder().encode(s);

const HONOURED_SOCKET_VALUES = {
  ZMQ_SNDHWM: 500,
  ZMQ_RCVHWM: 500,
  ZMQ_MAXMSGSIZE: 4096,
  ZMQ_SNDTIMEO: 250,
  ZMQ_RCVTIMEO: 250,
  ZMQ_RECONNECT_IVL: 100,
  ZMQ_RECONNECT_IVL_MAX: 1000,
  ZMQ_HANDSHAKE_IVL: 5000,
  ZMQ_CONNECT_TIMEOUT: 2000,
  ZMQ_HEARTBEAT_IVL: 1000,
  ZMQ_HEARTBEAT_TIMEOUT: 3000,
  ZMQ_HEARTBEAT_TTL: 4000,
  ZMQ_TCP_KEEPALIVE: true,
  ZMQ_TCP_KEEPALIVE_IDLE: 60,
  ZMQ_TCP_KEEPALIVE_INTVL: 10,
  ZMQ_TCP_KEEPALIVE_CNT: 5,
  ZMQ_IMMEDIATE: true,
  ZMQ_BACKLOG: 42,
  ZMQ_ROUTING_ID: bytes("worker-3"),
  ZMQ_IDENTITY: bytes("worker-3"),
  ZMQ_ROUTER_MANDATORY: true,
  ZMQ_ROUTER_HANDOVER: true,
  ZMQ_PROBE_ROUTER: true,
  ZMQ_REQ_CORRELATE: true,
  ZMQ_REQ_RELAXED: false,
  ZMQ_SUBSCRIBE: bytes("topic"),
  ZMQ_UNSUBSCRIBE: bytes("topic"),
  ZMQ_XPUB_VERBOSE: true,
  ZMQ_XPUB_VERBOSER: true,
  ZMQ_XPUB_MANUAL: true,
  ZMQ_XPUB_WELCOME_MSG: bytes("hello"),
  ZMQ_PLAIN_SERVER: true,
  ZMQ_PLAIN_USERNAME: "admin",
  ZMQ_PLAIN_PASSWORD: "secret",
  ZMQ_CURVE_SERVER: true,
  ZMQ_CURVE_PUBLICKEY: bytes("0".repeat(32)),
  ZMQ_CURVE_SECRETKEY: bytes("1".repeat(32)),
  ZMQ_CURVE_SERVERKEY: bytes("2".repeat(32)),
  ZMQ_ZAP_DOMAIN: "global",
  ZMQ_ZAP_ENFORCE_DOMAIN: true,
};

const HONOURED_CONTEXT_VALUES = {
  ZMQ_MAX_SOCKETS: 64,
  ZMQ_LINGER: 500,
};

const FIVE_REASONS = new Set([
  "no transport",
  "draft only",
  "deprecated in favour of ZAP",
  "replaced by a weida-runtime construct",
  "absent",
]);

function refusal(run) {
  try {
    run();
  } catch (error) {
    return error;
  }
  assert.fail("it was not refused");
}

test("the whole table is reachable", () => {
  assert.equal(zmq.OPTIONS.length, 98);
  assert.ok(Object.isFrozen(zmq.OPTIONS));
  for (const row of zmq.OPTIONS) {
    assert.ok(row instanceof zmq.ZmqOption);
    assert.equal(zmq.option(row.name), row);
    assert.ok(["socket", "context"].includes(row.scope), row.name);
    if (row.honoured) {
      assert.ok(row.binding, row.name);
      assert.equal(row.reason, null, row.name);
      assert.equal(row.refusal, null, row.name);
    } else {
      assert.ok(FIVE_REASONS.has(row.reason), `${row.name}: ${row.reason}`);
      assert.ok(row.refusal, row.name);
    }
  }
  assert.equal(zmq.option("ZMQ_NOT_AN_OPTION"), null);
  // A read-only libzmq option is not in the table, because it is not set.
  assert.equal(zmq.option("ZMQ_LAST_ENDPOINT"), null);
});

test("every row is honoured or refused and never ignored", () => {
  const seen = new Set();
  for (const row of zmq.OPTIONS) {
    // ZMQ_LINGER's home here is the context, whatever libzmq's scope for it
    // is; the binding says so and this asserts it.
    const contextScope = row.scope === "context" || row.name === "ZMQ_LINGER";
    const options = contextScope ? new zmq.ContextOptions() : new zmq.SocketOptions();
    if (row.honoured) {
      const values = contextScope ? HONOURED_CONTEXT_VALUES : HONOURED_SOCKET_VALUES;
      assert.ok(row.name in values, `${row.name} is honoured but this test has no value`);
      options.set(row.name, values[row.name]);
      continue;
    }
    const refused = refusal(() => options.set(row.name, 1));
    assert.ok(refused instanceof zmq.ZmqError, row.name);
    assert.equal(refused.kind, "EINVAL", row.name);
    assert.ok(refused.message.includes(row.name), refused.message);
    assert.ok(refused.message.includes(row.reason.split(":")[0]), refused.message);
    seen.add(row.reason);
  }
  // One row of each refusal reason, which the walk has now covered.
  assert.deepEqual(seen, FIVE_REASONS);
});

test("one row of each refusal reason names its reason", () => {
  for (const [name, reason] of [
    ["ZMQ_TOS", "absent"],
    ["ZMQ_WSS_TRUST_SYSTEM", "no transport"],
    ["ZMQ_ROUTER_NOTIFY", "draft only"],
    ["ZMQ_IPC_FILTER_UID", "deprecated in favour of ZAP"],
    ["ZMQ_IO_THREADS", "replaced by a weida-runtime construct"],
  ]) {
    const row = zmq.option(name);
    assert.ok(row, name);
    assert.equal(row.reason, reason, name);
    const options = row.scope === "socket" ? new zmq.SocketOptions() : new zmq.ContextOptions();
    const refused = refusal(() => options.set(name, 1));
    assert.equal(refused.kind, "EINVAL", name);
    assert.equal(refused.zmqErrno, "EINVAL", name);
    assert.ok(refused.message.includes(name), refused.message);
  }
});

test("the two deliberate default changes are readable as such", () => {
  // 1. ZMQ_LINGER: libzmq's default is -1, infinite. Here it is finite, and
  // the row says so in the binding it names.
  const linger = zmq.option("ZMQ_LINGER");
  assert.ok(linger.honoured);
  assert.match(linger.binding, /finite/);
  assert.match(linger.binding, /close_budget/);
  assert.equal(zmq.DEFAULT_CLOSE_BUDGET_MS, 1000);
  const plain = new zmq.Context();
  assert.equal(plain.closeBudgetMs, zmq.DEFAULT_CLOSE_BUDGET_MS);
  plain.drop();

  // 2. ZMQ_MAXMSGSIZE: libzmq's default is -1, no limit. Here it is a number.
  const maxmsgsize = zmq.option("ZMQ_MAXMSGSIZE");
  assert.ok(maxmsgsize.honoured);
  assert.match(maxmsgsize.binding, /bounded by default/);
  assert.equal(zmq.DEFAULT_MAX_MESSAGE_SIZE, 1024 * 1024);

  // And neither is a silence: both are settable back through the table.
  new zmq.SocketOptions().set("ZMQ_MAXMSGSIZE", 8 * 1024 * 1024);
  const contextOptions = new zmq.ContextOptions();
  contextOptions.set("ZMQ_LINGER", 30_000);
  const long = new zmq.Context({ options: contextOptions });
  assert.equal(long.closeBudgetMs, 30_000);
  long.drop();

  // libzmq's "wait forever" is the value this library refuses to have.
  const forever = refusal(() => contextOptions.set("ZMQ_LINGER", null));
  assert.equal(forever.kind, "EINVAL");
  assert.match(forever.message, /finite/);
});

test("a context option on a socket says where it lives", () => {
  const wrongScope = refusal(() => new zmq.SocketOptions().set("ZMQ_MAX_SOCKETS", 10));
  assert.equal(wrongScope.kind, "EINVAL");
  assert.match(wrongScope.message, /ContextOptions/);
  const alsoWrong = refusal(() => new zmq.ContextOptions().set("ZMQ_SNDHWM", 10));
  assert.equal(alsoWrong.kind, "EINVAL");
  assert.match(alsoWrong.message, /SocketOptions/);
});

test("a value the option cannot take is refused where it is given", () => {
  const options = new zmq.SocketOptions();
  for (const [name, value] of [
    ["ZMQ_SNDHWM", "many"],
    ["ZMQ_SNDHWM", -1],
    ["ZMQ_SNDHWM", 1.5],
    ["ZMQ_IMMEDIATE", "yes"],
    ["ZMQ_RCVTIMEO", -1],
    ["ZMQ_RCVTIMEO", Infinity],
    ["ZMQ_TCP_KEEPALIVE_IDLE", 1.5],
    ["ZMQ_ROUTING_ID", new Uint8Array(0)],
    ["ZMQ_ROUTING_ID", 42],
    ["ZMQ_CURVE_PUBLICKEY", bytes("too short")],
    ["ZMQ_PLAIN_USERNAME", bytes("admin")],
    ["ZMQ_NOT_AN_OPTION", 1],
  ]) {
    const refused = refusal(() => options.set(name, value));
    assert.equal(refused.kind, "EINVAL", `${name} = ${String(value)}`);
  }
  assert.throws(() => options.set(42, 1), TypeError, "a name is a string");
});

test("the context options and the named options agree", () => {
  const contextOptions = new zmq.ContextOptions();
  contextOptions.set("ZMQ_MAX_SOCKETS", 7);
  assert.equal(contextOptions.maxSockets, 7);
  const fromOptions = new zmq.Context({ options: contextOptions });
  assert.equal(fromOptions.maxSockets, 7);
  // The named option is written at the call site, so it wins.
  const named = new zmq.Context({ options: contextOptions, maxSockets: 9 });
  assert.equal(named.maxSockets, 9);
  assert.throws(() => new zmq.Context({ options: { maxSockets: 7 } }), TypeError);
  fromOptions.drop();
  named.drop();
});

test("a keepalive tuning option without the keepalive is refused at construction", () => {
  // libzmq ignores _IDLE, _INTVL and _CNT unless ZMQ_TCP_KEEPALIVE is 1;
  // this library refuses the combination where the socket is made.
  const context = new zmq.Context();
  const options = new zmq.SocketOptions();
  options.set("ZMQ_TCP_KEEPALIVE_IDLE", 60);
  const refused = refusal(() => new zmq.PullSocket(context, options));
  assert.equal(refused.kind, "EINVAL");
  assert.match(refused.message, /ZMQ_TCP_KEEPALIVE/);

  options.set("ZMQ_TCP_KEEPALIVE", true);
  new zmq.PullSocket(context, options).drop();

  // The sentinels are libzmq's: -1 and null leave it to the OS, 0 is off.
  for (const value of [null, -1, 0, false, 1, true]) {
    new zmq.SocketOptions().set("ZMQ_TCP_KEEPALIVE", value);
  }
  assert.equal(refusal(() => new zmq.SocketOptions().set("ZMQ_TCP_KEEPALIVE", 2)).kind, "EINVAL");
  context.drop();
});

test("a subscription set as an option is refused by a socket without subscriptions", () => {
  // The integration tier proves the accepted half (a message arrives); a
  // socket type that has no subscriptions refuses the same options where
  // they are used, which is what libzmq does too.
  const context = new zmq.Context();
  const options = new zmq.SocketOptions();
  options.set("ZMQ_SUBSCRIBE", bytes("weather."));
  assert.deepEqual(
    options.subscriptions.map((s) => [new TextDecoder().decode(s.prefix), s.subscribe]),
    [["weather.", true]],
  );
  const refused = refusal(() => new zmq.PushSocket(context, options));
  assert.equal(refused.kind, "EINVAL");
  assert.match(refused.message, /ZMQ_SUBSCRIBE/);
  assert.equal(context.socketCount, 0, "the refused socket was released");
  new zmq.SubSocket(context, options).drop();
  context.drop();
});
