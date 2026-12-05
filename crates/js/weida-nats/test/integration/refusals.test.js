// What the server refuses after the call returned: the connection's
// refusals, the refusal that ends a subscription, and what a full queue
// drops. The Python package's tests/integration/test_refusals.py.
//
// Publishing succeeds when the operation was queued for the driver, and
// nothing more, so an -ERR that leaves the connection alone arrives later and
// elsewhere: on a reader made by `refusals()`, and on the subscription it
// ended.
import assert from "node:assert/strict";

import * as nats from "../../lib/index.js";
import { Server, bytes, textOf } from "./scripted.js";
import { scenario } from "../../../shared/testing/waits.js";

const PUBLISH_DENIED = `-ERR 'Permissions Violation for Publish to "secret.x"'\r\n`;
const SUBSCRIBE_DENIED = `-ERR 'Permissions Violation for Subscription to "secret.>" (sid "1")'\r\n`;

async function withConnection(options, body) {
  const server = await Server.start();
  try {
    const conn = await nats.connect("127.0.0.1", server.port, options);
    return await body(server, conn);
  } finally {
    server.stop();
  }
}

scenario("a refused publish arrives on the reader", () =>
  withConnection({}, async (server, conn) => {
    const refusals = conn.refusals();
    assert.equal(refusals.tryNext(), null);
    await conn.publish("secret.x", bytes("nope"));
    server.send(PUBLISH_DENIED);
    const refusal = await refusals.next();
    assert.ok(refusal instanceof nats.Refusal);
    assert.ok(Object.isFrozen(refusal));
    assert.equal(refusal.kind, nats.RefusalKind.PERMISSION_VIOLATION);
    assert.equal(refusal.subject, "secret.x");
    assert.match(refusal.reason, /^Permissions Violation for Publish/);
    // The connection is left alone: nothing ended.
    assert.equal(conn.state().isUsable, true);
    await conn.close();
  }),
);

scenario("an invalid subject names no subject", () =>
  withConnection({}, async (server, conn) => {
    const refusals = conn.refusals();
    server.send("-ERR 'Invalid Subject'\r\n");
    const refusal = await refusals.next();
    assert.equal(refusal.kind, nats.RefusalKind.INVALID_SUBJECT);
    assert.equal(refusal.subject, null);
    await conn.close();
  }),
);

scenario("the subscription limit is its own kind", () =>
  withConnection({}, async (server, conn) => {
    const refusals = conn.refusals();
    server.send("-ERR 'Maximum Subscriptions Exceeded'\r\n");
    assert.equal((await refusals.next()).kind, nats.RefusalKind.SUBSCRIPTION_LIMIT);
    await conn.close();
  }),
);

scenario("the reader is an async iterator that ends with the connection", () =>
  withConnection({}, async (server, conn) => {
    const refusals = conn.refusals();
    server.send(PUBLISH_DENIED);
    const seen = [];
    for await (const refusal of refusals) {
      seen.push(refusal.kind);
      await conn.close();
    }
    assert.deepEqual(seen, [nats.RefusalKind.PERMISSION_VIOLATION]);
  }),
);

scenario("the reader waits with a deadline and ends with the connection", () =>
  withConnection({}, async (server, conn) => {
    // The Python package's blocking `Refusals.next(timeout)`: here the
    // deadline is the caller's signal.
    const refusals = conn.refusals();
    assert.equal(refusals.tryNext(), null);
    await assert.rejects(refusals.next({ signal: AbortSignal.timeout(100) }), { name: "TimeoutError" });
    server.send(PUBLISH_DENIED);
    assert.equal((await refusals.next()).subject, "secret.x");
    await conn.close();
    assert.equal(await refusals.next(), null);
  }),
);

scenario("a refusal that ends a subscription is on the subscription", () =>
  withConnection({}, async (server, conn) => {
    const refusals = conn.refusals();
    const secret = await conn.subscribe("secret.>");
    assert.equal(secret.sid(), 1);
    assert.equal(secret.refusal(), null);
    server.send(SUBSCRIBE_DENIED);

    // The subscription ended, and says why.
    assert.equal(await secret.next(), null);
    const refusal = secret.refusal();
    assert.equal(refusal.kind, nats.RefusalKind.PERMISSION_VIOLATION);
    assert.equal(refusal.subject, "secret.>");
    // The connection's reader saw it too.
    assert.equal((await refusals.next()).subject, "secret.>");
    await conn.close();
  }),
);

scenario("a reader that falls behind counts what it lost", () =>
  withConnection({ refusalQueue: 1 }, async (server, conn) => {
    const refusals = conn.refusals();
    assert.equal(refusals.lost(), 0);
    for (let i = 0; i < 3; i++) {
      server.send(PUBLISH_DENIED);
    }
    await conn.flush();
    assert.equal((await refusals.next()).subject, "secret.x");
    assert.equal(refusals.lost(), 2);
    await conn.close();
  }),
);

scenario("a full queue drops a copy and counts it", () =>
  withConnection({ subscriptionQueue: 1 }, async (server, conn) => {
    const orders = await conn.subscribe("orders.>");
    assert.equal(orders.dropped(), 0);
    for (let i = 0; i < 3; i++) {
      server.sendMsg("orders.a", orders.sid(), bytes(String(i)));
    }
    await conn.flush();
    // Core NATS is at-most-once: the first copy fit, the others are gone.
    assert.equal(orders.dropped(), 2);
    assert.equal(textOf((await orders.next()).payload), "0");
    assert.equal(orders.tryNext(), null);
    await conn.close();
  }),
);
