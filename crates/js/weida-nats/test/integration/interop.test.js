// Interop: this client against a real nats-server (the Python package's
// tests/integration/test_interop.py). scripted.js proves the sequence, what
// this client puts on the wire and in what order; it cannot prove
// interoperability, since a server this repository wrote agrees with a
// client this repository wrote by construction. Only the real binary can.
//
// Every test starts its own nats-server on a port it chooses (`-p -1`), read
// from the server's log, and stops it on every path. Where `nats-server` is
// not on PATH, the tests skip with the ways to install it.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";

import * as nats from "../../lib/index.js";
import { scenario, within } from "../../../shared/testing/waits.js";
import { PATIENT_MS, bytes, textOf } from "./scripted.js";

const NEEDS_SERVER =
  "needs nats-server on PATH: `brew install nats-server`, `pacman -S nats-server`, a release archive " +
  "from github.com/nats-io/nats-server/releases, or `go install github.com/nats-io/nats-server/v2@latest`";

const present = !spawnSync("nats-server", ["--version"]).error;
const needsServer = present ? {} : { skip: NEEDS_SERVER };

/** Runs `body(port)` against a fresh nats-server: Core NATS only, no
 * cluster, no JetStream, no monitoring, listening on 127.0.0.1. Readiness is
 * observed, not slept on: the server says so in its log. */
async function withNatsServer(body) {
  const child = spawn("nats-server", ["-a", "127.0.0.1", "-p", "-1"], { stdio: ["ignore", "ignore", "pipe"] });
  try {
    const port = await within(
      "nats-server to be ready",
      new Promise((resolve, reject) => {
        let log = "";
        let found = null;
        child.stderr.on("data", (chunk) => {
          log += chunk;
          found ??= log.match(/Listening for client connections on [^\s]*:(\d+)/)?.[1] ?? null;
          if (found !== null && log.includes("Server is ready")) {
            resolve(Number(found));
          }
        });
        child.once("exit", (code) => reject(new Error(`nats-server exited (${code}) before it was ready:\n${log}`)));
      }),
    );
    return await body(port);
  } finally {
    child.kill();
  }
}

const payloadOf = (message) => textOf(message.payload);

scenario("the round trip against nats-server", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    assert.equal(conn.headersSupported(), true);
    const info = conn.info();
    assert.ok(info.serverId);
    assert.equal(info.proto, 1);
    assert.equal(conn.maxPayload(), info.maxPayload);

    const orders = await conn.subscribe("orders.>");
    await conn.publish("orders.created", bytes("one"));
    assert.equal(payloadOf(await orders.next()), "one");

    const echo = await conn.subscribe("service.echo");
    const answering = (async () => {
      const request = await echo.next();
      await conn.publish(request.replyTo, bytes("pong"));
    })();
    assert.equal(payloadOf(await conn.request("service.echo", bytes("ping"), PATIENT_MS)), "pong");
    await answering;

    await assert.rejects(conn.request("nobody.listening", bytes("?"), PATIENT_MS), { kind: "NoResponders" });
    await conn.close();
    assert.equal(conn.state().name, "closed");
  }),
);

scenario("a responder on one connection answers a requester on another", needsServer, () =>
  withNatsServer(async (port) => {
    const responder = await nats.connect("127.0.0.1", port);
    const echo = await responder.subscribe("service.echo");
    await responder.flush();
    const answering = (async () => {
      const request = await echo.next();
      await responder.publish(request.replyTo, bytes("pong"));
    })();
    const client = await nats.Connection.connectSharing(responder, "127.0.0.1", port);
    assert.equal(payloadOf(await client.request("service.echo", bytes("ping"), PATIENT_MS)), "pong");
    await answering;
    await assert.rejects(client.request("nobody.listening", bytes("?"), PATIENT_MS), { kind: "NoResponders" });
    await client.close();
    await responder.close();
  }),
);

scenario("headers and a reply subject cross nats-server", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    const traced = await conn.subscribe("orders.>");
    await conn.publishWith("orders.created", {
      replyTo: "replies.here",
      headers: [
        ["Trace-Id", "abc"],
        ["Link", "a"],
        ["Link", "b"],
      ],
      payload: bytes("body"),
    });
    const message = await traced.next();
    assert.deepEqual(message.headers, [
      ["Trace-Id", "abc"],
      ["Link", "a"],
      ["Link", "b"],
    ]);
    assert.deepEqual(message.replyTo, bytes("replies.here"));
    assert.equal(payloadOf(message), "body");
    await conn.close();
  }),
);

scenario("a queue group gets one copy per publication from nats-server", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    const first = await conn.subscribeWithQueueGroup("work.>", "builders");
    const second = await conn.subscribeWithQueueGroup("work.>", "builders");
    const loner = await conn.subscribe("work.>");
    for (let i = 0; i < 4; i++) {
      await conn.publish(`work.${i}`, bytes(String(i)));
    }
    await conn.flush();
    const lonerSeen = [];
    for (let i = 0; i < 4; i++) {
      lonerSeen.push(payloadOf(await loner.next()));
    }
    assert.deepEqual(lonerSeen, ["0", "1", "2", "3"]);
    let grouped = 0;
    for (const member of [first, second]) {
      while (member.tryNext() !== null) {
        grouped += 1;
      }
    }
    assert.equal(grouped, 4, "each publication reached exactly one member of the group");
    await conn.close();
  }),
);

scenario("unsubscribe after a count is honoured by nats-server and the client", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    const orders = await conn.subscribe("orders.>");
    await orders.unsubscribeAfter(2);
    await conn.flush();
    for (let i = 0; i < 3; i++) {
      await conn.publish(`orders.${i}`, bytes(String(i)));
    }
    assert.equal(payloadOf(await orders.next()), "0");
    assert.equal(payloadOf(await orders.next()), "1");
    assert.equal(await orders.next(), null);
    await conn.close();
  }),
);

scenario("request many collects every responder of nats-server", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    const answering = [];
    for (const name of ["a", "b"]) {
      const responder = await conn.subscribe("service.fan");
      answering.push(
        (async () => {
          const request = await responder.next();
          await conn.publish(request.replyTo, bytes(name));
        })(),
      );
    }
    await conn.flush();
    const replies = await conn.requestMany("service.fan", bytes("ping"), PATIENT_MS, 2);
    await Promise.all(answering);
    assert.deepEqual(replies.map(payloadOf).sort(), ["a", "b"]);
    await conn.close();
  }),
);

scenario("a payload above nats-server's max payload is refused before the wire", needsServer, () =>
  withNatsServer(async (port) => {
    const conn = await nats.connect("127.0.0.1", port);
    const max = conn.maxPayload();
    await assert.rejects(conn.publish("orders.big", new Uint8Array(max + 1)), (error) => {
      assert.equal(error.kind, "PayloadTooLarge");
      assert.equal(error.max, max);
      return true;
    });
    await conn.flush();
    assert.equal(conn.state().isUsable, true);
    await conn.close();
  }),
);

scenario("the connection ends when nats-server goes away", needsServer, async () => {
  let conn;
  let ending;
  await withNatsServer(async (port) => {
    conn = await nats.connect("127.0.0.1", port);
    ending = conn.closed();
    await conn.flush();
  });
  const state = await ending;
  assert.equal(state.isUsable, false);
  assert.ok(["closed", "failed"].includes(state.name));
  await assert.rejects(conn.publish("orders.late", bytes("late")), nats.NatsError);
});
