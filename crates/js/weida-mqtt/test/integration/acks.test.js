// What an acknowledgement, a delivery and the CONNACK carry, read back from
// a scripted broker, so every platform's job checks it with no broker
// installed: the codes of a SUBACK and an UNSUBACK, the packet identifier of
// a QoS 1 delivery and the server's Maximum Packet Size. Each is a value the
// addon reads through an out-pointer; read in the same argument list as the
// call that writes it, gcc on x86-64 read it before the call (an empty array
// of codes, a packet identifier and a packet size of 0), which only the
// linux-amd64 job showed.
import assert from "node:assert/strict";

import * as mqtt from "../../lib/index.js";
import * as peer from "./peer.js";
import { scenario } from "../../../shared/testing/waits.js";

scenario("the codes of an acknowledgement and the identifiers of a delivery reach javascript", async () => {
  let finished;
  const done = new Promise((resolve) => {
    finished = resolve;
  });
  const seen = { puback: null };
  const server = await peer.Server.start(async (connection) => {
    try {
      await connection.read();
      // Maximum Packet Size (3.2.2.3.6), 4096.
      connection.send(peer.connack({ props: peer.properties([0x27, Uint8Array.of(0, 0, 0x10, 0)]) }));
      for (;;) {
        let p;
        try {
          p = await connection.read();
        } catch {
          return;
        }
        if (p.kind === peer.SUBSCRIBE) {
          connection.send(peer.suback(p.body.readUInt16BE(0), 1, 0x87));
          connection.send(peer.publish("a/b", peer.bytes("one"), { qos: 1, packetId: 7 }));
        } else if (p.kind === peer.PUBACK) {
          seen.puback = p.body.readUInt16BE(0);
        } else if (p.kind === peer.UNSUBSCRIBE) {
          connection.send(peer.unsuback(p.body.readUInt16BE(0), 0, 0x11));
        }
      }
    } finally {
      finished();
    }
  });
  const context = new mqtt.Context();
  let connection = null;
  try {
    connection = await context.connect(server.address, new mqtt.ConnectOptions({ clientId: "acks-1" }));
    const { client, events } = connection;
    assert.equal(client.server.maximumPacketSize, 4096);
    const granted = await client.subscribe([
      new mqtt.Subscription("a/+", { qos: 1 }),
      new mqtt.Subscription("b", { qos: 1 }),
    ]);
    assert.deepEqual(granted, [1, 0x87], "one code per filter, a refusal among them");
    const delivery = await events.recv();
    assert.equal(delivery.topic, "a/b");
    assert.equal(delivery.qos, 1);
    assert.equal(delivery.packetId, 7);
    assert.deepEqual(await client.unsubscribe(["a/+", "b"]), [0, 0x11]);
    await client.disconnect();
    assert.equal(await events.recv(), null);
    await done;
    assert.equal(seen.puback, 7, "the delivery was acknowledged with its identifier");
    assert.deepEqual(server.failures, []);
  } finally {
    // A failed assertion leaves the connection open: dropping it ends it, so
    // the file's process can exit.
    connection?.client.drop();
    connection?.events.drop();
    server.close();
    context.drop();
  }
});
