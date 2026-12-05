// This client against fe2o3-amqp 0.18.4, a foreign peer and not a script
// (the Python package's tests/integration/test_interop.py): a send awaited
// to "accepted" and a receive settled from JavaScript are checked against
// that peer, because a client checked only against a server written by the
// same hand is checked against one opinion twice. The peer is the Rust
// example crates/amqp/weida-amqp/examples/fe2o3_peer.rs (fe2o3.js); where it
// has not been built, these skip with the command that builds it.
import assert from "node:assert/strict";

import * as amqp from "../../lib/index.js";
import { Fe2o3, needsPeer } from "./fe2o3.js";
import { scenario, within } from "../../../shared/testing/waits.js";

const bytes = (s) => new TextEncoder().encode(s);

/** Runs `body(peer)` against a fe2o3 peer in `role`, killing it on every
 * path; the peer's own exit status is the test's last assertion. */
async function against(role, body) {
  const peer = await Fe2o3.start(role);
  try {
    await body(peer);
    await peer.finish();
  } finally {
    peer.kill();
  }
}

scenario("a send is accepted by a fe2o3 receiver", needsPeer, () =>
  against("receiver", async (peer) => {
    // A foreign implementation's disposition, as an Outcome.
    const connection = await within("the connection", amqp.connect("127.0.0.1", peer.port));
    const session = await connection.begin();
    const sender = await session.attach("js-sender", "sender", "q1");
    const outcome = await within("the outcome", sender.send(bytes("from weida-amqp-js")));
    assert.equal(outcome.name, "accepted");
    assert.equal(outcome.mayBeRedelivered, false);
    await connection.close();
  }),
);

scenario("a delivery from a fe2o3 sender is settled from javascript", needsPeer, () =>
  against("sender", async (peer) => {
    // The other direction: credit granted from JavaScript, the peer's
    // message arriving with its sections, and accept reaching it as a
    // disposition: the peer's own send returns only once that outcome has
    // landed, so the assertion is the peer's, not ours.
    const connection = await within("the connection", amqp.connect("127.0.0.1", peer.port));
    const session = await connection.begin();
    const receiver = await session.attach("js-receiver", "receiver", "q1");
    await receiver.grantCredit(1);
    const delivery = await within("a delivery", receiver.nextDelivery());
    assert.ok(delivery instanceof amqp.Delivery);
    assert.equal(delivery.body(), "from fe2o3-amqp");
    await receiver.accept(delivery.deliveryId);
    await connection.close();
  }),
);

scenario("a pipelined send is settled by the same peer", needsPeer, () =>
  against("receiver", async (peer) => {
    // Python's third case runs the first on its synchronous surface; this
    // package has one surface, so the third runs its other way of sending:
    // the delivery handed back at once, its outcome waited for apart.
    const connection = await within("the connection", amqp.connect("127.0.0.1", peer.port));
    const session = await connection.begin();
    const sender = await session.attach("js-sender", "sender", "q1");
    const { deliveryId } = await within("the send", sender.sendNowait(bytes("from weida-amqp-js")));
    const outcome = await within("the outcome", sender.settled(deliveryId));
    assert.equal(outcome.name, "accepted");
    assert.deepEqual(await sender.unsettled(), []);
    await connection.close();
  }),
);
