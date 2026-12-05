// The connection against the scripted server of scripted.js: the Python
// package's tests/integration/test_asyncio.py, the cases of test_sync.py
// that have a JavaScript meaning (a receive with a deadline, the server's
// own responders), and the two of test_proactor.py that are about what an
// aborted wait leaves behind.
//
// What is asserted beyond "a message crossed": the two wildcards reach the
// subscription that asked for them, delivered by a server that routes; a
// queue group's name is on the wire, in the SUB line; `request` has three
// outcomes and they are three kinds (a reply, "NoResponders" for the 503 that
// says nobody was listening now, "RequestTimeout" for a window that closed on
// a subject somebody was listening to); `unsubscribeAfter(1)` ends the
// subscription; headers cross in both directions, names and order kept; an
// aborted receive leaves the subscription usable and loses nothing.
import assert from "node:assert/strict";

import * as nats from "../../lib/index.js";
import { scenario, turns } from "../../../shared/testing/waits.js";
import { FULL_INFO, PATIENT_MS, Server, bytes, textOf } from "./scripted.js";

/** Runs `body(server)` against a scripted server started with `info`,
 * stopped on every path. */
async function withServer(info, body) {
  if (typeof info === "function") {
    body = info;
    info = FULL_INFO;
  }
  const server = await Server.start(info);
  try {
    return await body(server);
  } finally {
    server.stop();
  }
}

const connected = (server, options = {}) => nats.connect("127.0.0.1", server.port, options);
const payloadOf = (message) => textOf(message.payload);

// ---- publish and subscribe ----

scenario("a publish reaches a subscription", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    assert.equal(conn.state().name, "connected");
    assert.equal(conn.headersSupported(), true);
    assert.equal(conn.maxPayload(), 1048576);
    assert.equal(conn.info().serverName, "scripted");

    const orders = await conn.subscribe("orders.created");
    await conn.publish("orders.created", bytes("one"));
    const message = await orders.next();

    assert.deepEqual(message.subject, bytes("orders.created"));
    assert.equal(message.subjectStr, "orders.created");
    assert.equal(payloadOf(message), "one");
    assert.equal(message.sid, orders.sid());
    assert.equal(message.replyTo, null);
    assert.equal(message.headers, null);
    assert.equal(message.status, null);
    assert.equal(message.isNoResponders, false);
    assert.ok(message instanceof nats.Message);
    assert.ok(Object.isFrozen(message));
    await conn.close();
    assert.equal(conn.state().name, "closed");
    assert.deepEqual(
      (await server.opsUntil("PUB")).map((op) => op.render()),
      ["CONNECT", "PING", "SUB orders.created - 1", "PUB orders.created - one"],
    );
  }),
);

scenario("the two wildcards reach the right subscription", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const oneToken = await conn.subscribe("orders.*");
    const theRest = await conn.subscribe("orders.>");
    const exact = await conn.subscribe("orders.created");

    await conn.publish("orders.created", bytes("shallow"));
    await conn.publish("orders.eu.created", bytes("deep"));

    // `*` is exactly one token, so only the shallow subject reaches it.
    assert.equal(payloadOf(await oneToken.next()), "shallow");
    // `>` is one or more, so both do, in the order they were published.
    assert.equal(payloadOf(await theRest.next()), "shallow");
    assert.equal(payloadOf(await theRest.next()), "deep");
    // A literal subject is not a pattern at all.
    assert.equal(payloadOf(await exact.next()), "shallow");
    await conn.flush();
    assert.equal(oneToken.tryNext(), null);
    assert.equal(exact.tryNext(), null);
    await conn.close();
    const lines = (await server.opsUntil("SUB")).map((op) => op.render());
    assert.equal(lines.at(-1), "SUB orders.* - 1");
  }),
);

scenario("a queue group travels in the sub line", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const workers = await conn.subscribeWithQueueGroup("work.>", "builders");
    assert.deepEqual(workers.queueGroup(), bytes("builders"));
    assert.deepEqual(workers.subject(), bytes("work.>"));
    // A second member of the same group: the server sends one copy between
    // them, which is what a queue group is.
    const second = await conn.subscribeWithQueueGroup("work.>", "builders");
    const loner = await conn.subscribe("work.>");
    assert.equal(loner.queueGroup(), null);

    await conn.publish("work.item", bytes("job"));
    assert.equal(payloadOf(await workers.next()), "job");
    // An ordinary subscription beside a group still gets its own copy.
    assert.equal(payloadOf(await loner.next()), "job");
    await conn.flush();
    assert.equal(second.tryNext(), null);
    await conn.close();
    const subs = (await server.opsUntil("PUB")).filter((op) => op.verb === "SUB").map((op) => op.render());
    assert.deepEqual(subs, ["SUB work.> builders 1", "SUB work.> builders 2", "SUB work.> - 3"]);
  }),
);

scenario("a subscription is an async iterator", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.>");
    await conn.publish("orders.a", bytes("1"));
    await conn.publish("orders.b", bytes("2"));
    await conn.flush();

    const seen = [];
    for await (const message of orders) {
      seen.push(payloadOf(message));
      if (seen.length === 2) {
        await orders.unsubscribe();
      }
    }
    // The loop ends by itself once the subscription does: an ended
    // subscription is not a failure.
    assert.deepEqual(seen, ["1", "2"]);
    await conn.close();
  }),
);

scenario("unsubscribe after one ends the subscription", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.>");
    await orders.unsubscribeAfter(1);
    // The flush makes the UNSUB a fact on the server before anything is
    // published: PING/PONG is the protocol's only round trip.
    await conn.flush();

    await conn.publish("orders.a", bytes("1"));
    assert.equal(payloadOf(await orders.next()), "1");
    // The count is the client's too, so the subscription is over whether or
    // not the server sends more.
    assert.equal(await orders.next(), null);
    assert.deepEqual(await orders[Symbol.asyncIterator]().next(), { value: undefined, done: true });
    await conn.close();
    assert.ok((await server.opsUntil("PUB")).map((op) => op.render()).includes("UNSUB 1 1"));
  }),
);

// ---- request and reply ----

scenario("a request is answered", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const echo = await conn.subscribe("service.echo");
    const answering = (async () => {
      const request = await echo.next();
      assert.notEqual(request.replyTo, null);
      await conn.publish(request.replyTo, bytes(`pong:${payloadOf(request)}`));
    })();
    const reply = await conn.request("service.echo", bytes("ping"), PATIENT_MS);
    await answering;
    assert.equal(payloadOf(reply), "pong:ping");
    assert.ok(reply.subjectStr.startsWith("_INBOX."));
    await conn.close();
  }),
);

scenario("a request answered by the server's own responder", () =>
  withServer(async (server) => {
    // The responder is the server here (the Python package's synchronous
    // surface, whose request parks the calling thread).
    server.respondTo("service.echo", bytes("pong"));
    const conn = await connected(server);
    const reply = await conn.request("service.echo", bytes("ping"), PATIENT_MS);
    assert.equal(payloadOf(reply), "pong");
    assert.ok(reply.subjectStr.startsWith(nats.INBOX_PREFIX));
    await conn.close();
  }),
);

scenario("a request without a responder times out", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    // Somebody is subscribed, so there is no 503: the window simply closes,
    // which is the other fact entirely. The handle is the subscription's
    // lifetime, so it is kept: dropping it unsubscribes.
    const listening = await conn.subscribe("service.slow");
    await conn.flush();
    await assert.rejects(conn.request("service.slow", bytes("ping"), 200), (error) => {
      assert.equal(error.kind, "RequestTimeout");
      assert.equal(error.code, "WEIDA_NATS_EREQUEST_TIMEOUT");
      return true;
    });
    assert.equal(listening.sid(), 1);
    await conn.close();
  }),
);

scenario("a 503 is no responders and not the timeout kind", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    // A window nobody reaches: the answer does not wait for it. 503 means
    // "nobody was listening, now".
    await assert.rejects(conn.request("nobody.listening", bytes("ping"), PATIENT_MS), (error) => {
      assert.ok(error instanceof nats.NatsError);
      assert.equal(error.kind, "NoResponders");
      assert.equal(error.code, "WEIDA_NATS_ENO_RESPONDERS");
      return true;
    });
    await conn.close();
  }),
);

scenario("request many collects what arrived in the window", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const fan = await conn.subscribe("service.fan");
    const answering = (async () => {
      const request = await fan.next();
      await conn.publish(request.replyTo, bytes("first"));
      await conn.publish(request.replyTo, bytes("second"));
    })();
    const replies = await conn.requestMany("service.fan", bytes("ping"), PATIENT_MS, 2);
    await answering;
    assert.deepEqual(replies.map(payloadOf), ["first", "second"]);
    assert.ok(Object.isFrozen(replies));
    await conn.close();
  }),
);

scenario("request many collects the server's responders' replies", () =>
  withServer(async (server) => {
    server.respondTo("service.fan", bytes("one"));
    server.respondTo("service.fan", bytes("two"));
    const conn = await connected(server);
    const replies = await conn.requestMany("service.fan", bytes("ping"), PATIENT_MS, 2);
    assert.deepEqual(replies.map(payloadOf), ["one", "two"]);
    await conn.close();
  }),
);

// ---- headers ----

scenario("headers cross in both directions", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const traced = await conn.subscribe("orders.>");
    await conn.publishWith("orders.created", {
      headers: [
        ["Trace-Id", "abc"],
        ["Link", "a"],
        ["Link", "b"],
      ],
      payload: bytes("body"),
    });
    const message = await traced.next();
    // Order and duplicates survive, because the block is a list of pairs and
    // not a mapping: names may repeat with different values.
    assert.deepEqual(message.headers, [
      ["Trace-Id", "abc"],
      ["Link", "a"],
      ["Link", "b"],
    ]);
    assert.equal(payloadOf(message), "body");
    assert.equal(message.status, null);

    // An object is the convenience spelling of the same thing.
    await conn.publishWith("orders.created", { headers: { X: "1" }, payload: new Uint8Array(0) });
    assert.deepEqual((await traced.next()).headers, [["X", "1"]]);
    await conn.close();
    const written = (await server.opsUntil("HPUB")).filter((op) => op.verb === "HPUB");
    assert.deepEqual(written[0].headers, [
      ["Trace-Id", "abc"],
      ["Link", "a"],
      ["Link", "b"],
    ]);
    assert.equal(textOf(written[0].payload), "body");
  }),
);

// ---- one reader at a time, and an abort gives the subscription back ----

scenario("an aborted next leaves the subscription usable", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.>");
    const abort = new AbortController();
    const waiting = orders.next({ signal: abort.signal });
    await turns();
    // While one reader holds the subscription, a call that was told not to
    // wait says so rather than reporting "no message".
    assert.throws(() => orders.tryNext(), { code: "EAGAIN" });
    abort.abort();
    await assert.rejects(waiting, { name: "AbortError" });

    // The subscription came back: the next reader gets it, and the message
    // that arrives afterwards is delivered to it.
    await conn.publish("orders.a", bytes("after"));
    assert.equal(payloadOf(await orders.next()), "after");
    await conn.close();
  }),
);

scenario("a message taken by an aborted next is not lost", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.created");
    const abort = new AbortController();
    const waiting = orders.next({ signal: abort.signal });
    await turns();
    // The take stays in flight in the library: the message that arrives
    // after the abort is taken by it and kept for the next receive.
    abort.abort();
    server.sendMsg("orders.created", orders.sid(), bytes("kept"));
    await assert.rejects(waiting, { name: "AbortError" });
    assert.equal(payloadOf(await orders.next()), "kept");
    await conn.close();
  }),
);

scenario("a receive with a deadline rejects rather than blocking forever", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const quiet = await conn.subscribe("orders.>");
    await assert.rejects(quiet.next({ signal: AbortSignal.timeout(250) }), { name: "TimeoutError" });
    await conn.close();
  }),
);

scenario("a receive that times out loses nothing", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.created");
    for (let i = 0; i < 3; i++) {
      await assert.rejects(orders.next({ signal: AbortSignal.timeout(150) }), { name: "TimeoutError" });
    }
    await conn.publish("orders.created", bytes("after the timeouts"));
    assert.equal(payloadOf(await orders.next()), "after the timeouts");
    await conn.close();
  }),
);

scenario("an aborted request leaves the connection usable", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const listening = await conn.subscribe("service.slow");
    const abort = new AbortController();
    const asking = conn.request("service.slow", bytes("x"), PATIENT_MS, { signal: abort.signal });
    // Withdrawn after its PUB reached the server, so the listener has it.
    const published = (await server.opsUntil("PUB")).at(-1);
    assert.equal(textOf(published.subject), "service.slow");
    assert.ok(textOf(published.replyTo).startsWith(nats.INBOX_PREFIX));
    abort.abort();
    await assert.rejects(asking, { name: "AbortError" });
    await conn.flush();
    await conn.publish("service.slow", bytes("y"));
    assert.equal(payloadOf(await listening.next()), "x");
    assert.equal(payloadOf(await listening.next()), "y");
    await conn.close();
  }),
);

scenario("dropping a connection ends its pending waits with Closed", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const notice = conn.lameDuckNotice();
    await turns();
    conn.drop();
    await assert.rejects(notice, { kind: "Closed" });
    assert.throws(() => conn.state(), { kind: "Closed" });
  }),
);

// ---- bounds and refusals, all of them the library's ----

scenario("a payload above max payload is refused before the wire", () =>
  withServer({ ...FULL_INFO, max_payload: 16 }, async (small) => {
    const conn = await connected(small);
    assert.equal(conn.maxPayload(), 16);
    await assert.rejects(conn.publish("orders.created", new Uint8Array(17)), (error) => {
      assert.equal(error.kind, "PayloadTooLarge");
      assert.match(error.message, /17/);
      assert.equal(error.max, 16);
      return true;
    });
    // The connection is still usable, which is the point of checking
    // locally: the server would have answered -ERR and closed.
    await conn.publish("orders.created", new Uint8Array(16));
    await conn.close();
  }),
);

scenario("a subject this client will not send is refused", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    for (const subject of ["", "a..b", "orders.*", "orders.>.created"]) {
      await assert.rejects(conn.publish(subject, bytes("x")), { kind: "InvalidSubject" }, subject);
    }
    await assert.rejects(conn.subscribe("orders.>.created"), { kind: "InvalidSubject" });
    await conn.close();
  }),
);

scenario("an unknown connection option is refused", () =>
  withServer(async (server) => {
    await assert.rejects(connected(server, { pingIntervallMs: 5000 }), (error) => {
      assert.equal(error.kind, "Configuration");
      assert.match(error.message, /pingIntervallMs/);
      assert.match(error.message, /pingIntervalMs/);
      return true;
    });
  }),
);

scenario("no responders needs headers", () =>
  withServer(async (server) => {
    await assert.rejects(connected(server, { headers: false, noResponders: true }), { kind: "Configuration" });
  }),
);

scenario("a connection option reaches the connect line", () =>
  withServer(async (server) => {
    const conn = await connected(server, { name: "javascript", echo: false, verbose: false });
    await conn.flush();
    await conn.close();
    assert.equal(server.connect.name, "javascript");
    assert.equal(server.connect.echo, false);
  }),
);

scenario("a later info carries the lame duck notice", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    assert.equal(conn.isLameDuck(), false);
    const notified = conn.lameDuckNotice();
    await turns();
    // An asynchronous INFO, which is how a draining server says so. It
    // mentions nothing else, and nothing else changes: a topology notice that
    // omitted `headers` must not revoke header support.
    server.sendInfo({ ldm: true });
    assert.equal(await notified, true);
    assert.equal(conn.isLameDuck(), true);
    assert.equal(conn.headersSupported(), true);
    assert.equal(conn.maxPayload(), 1048576);
    assert.equal(conn.info().lameDuck, true);
    await conn.close();
  }),
);

scenario("a bad window is a configuration error", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    for (const window of [1e30, -1, NaN]) {
      await assert.rejects(conn.request("service.echo", new Uint8Array(0), window), { kind: "Configuration" });
    }
    await assert.rejects(conn.request("service.echo", new Uint8Array(0), Infinity), { kind: "Configuration" });
    await conn.close();
  }),
);

scenario("an unbounded queue is a configuration error", () =>
  withServer(async (server) => {
    await assert.rejects(connected(server, { subscriptionQueue: 2 ** 62 }), { kind: "Configuration" });
    const conn = await connected(server);
    await assert.rejects(conn.requestMany("service.echo", new Uint8Array(0), 100, 2 ** 62), {
      kind: "Configuration",
    });
    await conn.close();
  }),
);

// ---- the reactor ----

scenario("the ambient reactor is absent", () =>
  withServer(async (server) => {
    await assert.rejects(nats.Connection.connectCurrent("127.0.0.1", server.port), (error) => {
      assert.equal(error.kind, "Runtime");
      assert.match(error.message, /ambient/);
      return true;
    });
  }),
);

scenario("a second connection can share the first one's reactor", () =>
  withServer(async (server) => {
    const other = await Server.start();
    try {
      const first = await connected(server);
      const second = await nats.Connection.connectSharing(first, "127.0.0.1", other.port);
      const subscription = await second.subscribe("orders.>");
      await second.publish("orders.a", bytes("shared"));
      assert.equal(payloadOf(await subscription.next()), "shared");
      await second.close();
      await first.close();
      await assert.rejects(nats.Connection.connectSharing(first, "127.0.0.1", other.port, { workerThreads: 2 }), {
        kind: "Configuration",
      });
    } finally {
      other.stop();
    }
  }),
);

// ---- the end of a connection ----

scenario("the connection ends when the server goes away", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const ending = conn.closed();
    server.stop();
    const state = await ending;
    assert.ok(state instanceof nats.State);
    assert.equal(state.isUsable, false);
    assert.ok(["closed", "failed"].includes(state.name));
    // Nothing further can be sent on it, and saying so is not a hang.
    await assert.rejects(conn.publish("orders.a", bytes("late")), nats.NatsError);
  }),
);

scenario("a failed connection keeps the reason in its state", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const ending = conn.closed();
    await conn.flush();
    server.send("-ERR 'Authorization Violation'\r\n");
    const state = await ending;
    assert.equal(state.name, "failed");
    assert.ok(state.why);
    assert.equal(state.isUsable, false);
    assert.equal(conn.state().why, state.why);
  }),
);

scenario("closing twice is not a failure", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    await conn.close();
    await conn.close();
    assert.equal(conn.state().name, "closed");
    await assert.rejects(conn.publish("orders.a", bytes("late")), nats.NatsError);
  }),
);

// ---- what the connection reads off the server, and how long things live ----

scenario("info is a snapshot of every field the server sent", () =>
  withServer(
    {
      ...FULL_INFO,
      host: "0.0.0.0",
      port: 4222,
      auth_required: true,
      tls_available: true,
      connect_urls: ["10.0.0.2:4222", "10.0.0.3:4222"],
    },
    async (full) => {
      const conn = await connected(full, { token: "t" });
      const info = conn.info();
      assert.ok(info instanceof nats.RemoteInfo);
      assert.deepEqual([info.serverId, info.serverName, info.version], ["SCRIPTED", "scripted", "2.14.0"]);
      assert.deepEqual([info.proto, info.host, info.port, info.maxPayload], [1, "0.0.0.0", 4222, 1048576]);
      assert.equal(info.headers, true);
      assert.equal(info.authRequired, true);
      assert.equal(info.tlsAvailable, true);
      assert.equal(info.tlsRequired, false);
      assert.equal(info.tlsVerify, false);
      assert.equal(info.nonce, null);
      assert.deepEqual(info.connectUrls, ["10.0.0.2:4222", "10.0.0.3:4222"]);
      assert.equal(info.lameDuck, false);
      // A later INFO merges into it: the snapshot taken before does not move.
      full.sendInfo({ connect_urls: ["10.0.0.4:4222"] });
      await conn.flush();
      assert.deepEqual(info.connectUrls, ["10.0.0.2:4222", "10.0.0.3:4222"]);
      assert.deepEqual(conn.info().connectUrls, ["10.0.0.4:4222"]);
      await conn.close();
    },
  ),
);

scenario("a subscription outlives the caller's connection object", () =>
  withServer(async (server) => {
    let conn = await connected(server);
    const orders = await conn.subscribe("orders.>");
    const sid = orders.sid();
    conn = null;
    server.sendMsg("orders.a", sid, bytes("still here"));
    assert.equal(payloadOf(await orders.next()), "still here");
  }),
);

scenario("message bytes are one object per message", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.created");
    await conn.publish("orders.created", bytes("one"));
    const message = await orders.next();
    assert.equal(message.payload, message.payload);
    assert.equal(message.subject, message.subject);
    assert.equal(payloadOf(message), "one");
    await conn.close();
  }),
);

scenario("empty bytes arrive as empty bytes", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe("orders.created");
    await conn.publish("orders.created", new Uint8Array(0));
    const message = await orders.next();
    assert.ok(message.payload instanceof Uint8Array);
    assert.equal(message.payload.length, 0);
    await conn.close();
    assert.equal((await server.opsUntil("PUB")).at(-1).render(), "PUB orders.created - ");
  }),
);

scenario("a publish with a reply subject carries it", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const listening = await conn.subscribe("service.echo");
    await conn.publishWith("service.echo", { replyTo: "replies.here", payload: bytes("ask") });
    const message = await listening.next();
    assert.deepEqual(message.replyTo, bytes("replies.here"));
    assert.equal(payloadOf(message), "ask");
    await conn.close();
  }),
);

scenario("a subject may be octets and a payload any bytes", () =>
  withServer(async (server) => {
    const conn = await connected(server);
    const orders = await conn.subscribe(bytes("orders.>"));
    assert.deepEqual(orders.subject(), bytes("orders.>"));
    await conn.publish(bytes("orders.a"), Buffer.from("one"));
    await conn.publish("orders.b", new DataView(bytes("two").buffer));
    await conn.publish("orders.c", bytes("three").buffer);
    assert.equal(payloadOf(await orders.next()), "one");
    assert.equal(payloadOf(await orders.next()), "two");
    assert.equal(payloadOf(await orders.next()), "three");
    await assert.rejects(conn.publish("orders.d", "not bytes"), TypeError);
    await assert.rejects(conn.publish(Uint8Array.of(...bytes("orders."), 0xff), bytes("x")), {
      kind: "InvalidArgument",
    });
    await conn.close();
  }),
);
