// Sending and receiving with all eleven socket types. The Python package's
// tests/integration/test_messages.py, and the message's round trip through
// a C handle of tests/unit/test_convert.py. What is asserted beyond "a
// message crossed":
//
// - a Multipart is one value, sent and received atomically: all frames or
//   none, which is 37/ZMTP's rule and not an accident of this binding;
// - the Nowait calls are ZMQ_DONTWAIT, so they throw EAGAIN rather than
//   waiting;
// - `timeoutMs` bounds one call, and expiring is EAGAIN;
// - an aborted receive leaves the socket usable, which is proved by
//   receiving the next message on that same socket rather than by the
//   absence of an error.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { sleep, track } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);

/** A bound socket and a connected one, in that order. */
async function connected(context, Server, Client, endpoint) {
  const server = new Server(context);
  const client = new Client(context);
  await client.connect(await server.bind(endpoint));
  return [server, client];
}

/** Publishes until a subscriber's queue took a copy, the zguide's slow
 * joiner, which a Published is the only way to know. */
async function publishedOnce(publisher, message) {
  for (;;) {
    const published = await publisher.send(message);
    if (published.delivered === 1) {
      return published;
    }
    await sleep(10);
  }
}

// ---- the message value ----

scenario("a message crosses a c handle whole", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://whole");
  const binary = new Uint8Array(2000).map((_, i) => (i % 2 === 0 ? 0x00 : 0xff));
  for (const frames of [
    [bytes("one")],
    [bytes("one"), bytes(""), bytes("three")],
    [bytes("")],
    [binary, bytes("x")],
  ]) {
    await source.send(frames);
    const received = await sink.recv();
    assert.ok(received.equals(frames), String(received));
  }
  context.drop();
});

scenario("a multipart message crosses whole or not at all", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://atomic");
  await source.send(new zmq.Multipart(bytes("header"), bytes(""), bytes("body")));
  const received = await sink.recv();
  assert.ok(received instanceof zmq.Multipart);
  assert.ok(received.equals([bytes("header"), bytes(""), bytes("body")]));
  // Nothing arrived frame by frame: one receive took the whole message,
  // three frames and all, and a second receive has nothing to take.
  assert.throws(() => sink.recvNowait(), { kind: "EAGAIN" });
  context.drop();
});

// ---- every pattern, both directions ----

scenario("req rep", async () => {
  const context = new zmq.Context();
  const [server, client] = await connected(context, zmq.RepSocket, zmq.ReqSocket, "inproc://req-rep");
  await client.send(bytes("question"));
  assert.ok((await server.recv()).equals([bytes("question")]));
  const report = await server.send(bytes("answer"));
  assert.ok(report.queued && !report.dropped);
  assert.ok((await client.recv()).equals([bytes("answer")]));
  context.drop();
});

scenario("dealer router carry the routing id", async () => {
  const context = new zmq.Context();
  const [router, dealer] = await connected(context, zmq.RouterSocket, zmq.DealerSocket, "inproc://dealer-router");
  await dealer.send(bytes("work"));
  const request = await router.recv();
  assert.equal(request.length, 2, "ROUTER prepends the peer's routing id");
  const [routingId, body] = request;
  assert.deepEqual(body, bytes("work"));
  const report = await router.send([routingId, bytes("result")]);
  assert.ok(report.queued);
  assert.ok((await dealer.recv()).equals([bytes("result")]));
  context.drop();
});

scenario("push pull", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://pipeline");
  await source.send(bytes("task"));
  assert.ok((await sink.recv()).equals([bytes("task")]));
  assert.equal(sink.send, undefined, "a PULL socket does not send");
  assert.equal(source.recv, undefined, "a PUSH socket does not receive");
  context.drop();
});

scenario("pub sub with prefix matching", async () => {
  const context = new zmq.Context();
  const [publisher, subscriber] = await connected(context, zmq.PubSocket, zmq.SubSocket, "inproc://pub-sub");
  await subscriber.subscribe(bytes("weather."));
  const published = await publishedOnce(publisher, [bytes("weather.eu"), bytes("rain")]);
  assert.equal(published.dropped, 0);
  assert.ok((await subscriber.recv()).equals([bytes("weather.eu"), bytes("rain")]));
  // A topic nobody subscribed to reaches nobody, rather than being filtered
  // after it crossed.
  assert.equal((await publisher.send([bytes("sports.eu"), bytes("goal")])).delivered, 0);
  assert.equal(publisher.recv, undefined, "a PUB socket does not receive");
  context.drop();
});

scenario("xpub xsub carry the subscription itself", async () => {
  const context = new zmq.Context();
  const [xpub, xsub] = await connected(context, zmq.XPubSocket, zmq.XSubSocket, "inproc://xpub-xsub");
  await xsub.subscribe(bytes("topic"));
  // An XPUB is given its subscribers' subscriptions as messages, in libzmq's
  // 1/0 form: that is what makes a pub/sub proxy possible.
  assert.ok((await xpub.recv()).equals([bytes("\x01topic")]));
  await publishedOnce(xpub, [bytes("topic"), bytes("payload")]);
  assert.ok((await xsub.recv()).equals([bytes("topic"), bytes("payload")]));
  context.drop();
});

scenario("pair", async () => {
  const context = new zmq.Context();
  const [left, right] = await connected(context, zmq.PairSocket, zmq.PairSocket, "inproc://pair");
  await left.send(bytes("ping"));
  assert.ok((await right.recv()).equals([bytes("ping")]));
  await right.send(bytes("pong"));
  assert.ok((await left.recv()).equals([bytes("pong")]));
  context.drop();
});

// ---- ZMQ_DONTWAIT and the timeouts ----

scenario("recv nowait reports eagain rather than waiting", async () => {
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  await sink.bind("inproc://nowait");
  assert.throws(() => sink.recvNowait(), { kind: "EAGAIN", zmqErrno: "EAGAIN" });
  context.drop();
});

scenario("send nowait reports eagain with nowhere to send", async () => {
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  await source.bind("inproc://nowait-send");
  assert.throws(() => source.sendNowait(bytes("task")), { kind: "EAGAIN" });
  context.drop();
});

scenario("nowait takes what is already there", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://nowait-queued");
  await source.send(bytes("task"));
  for (;;) {
    try {
      assert.ok(sink.recvNowait().equals([bytes("task")]));
      break;
    } catch (error) {
      if (error.kind !== "EAGAIN") {
        throw error;
      }
      await sleep(10);
    }
  }
  context.drop();
});

scenario("a timeout expires as eagain", async () => {
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  await sink.bind("inproc://timeout");
  await assert.rejects(sink.recv({ timeoutMs: 50 }), { kind: "EAGAIN", expired: true });
  // And the socket still works afterwards.
  const source = new zmq.PushSocket(context);
  await source.connect("inproc://timeout");
  await source.send(bytes("late"));
  assert.ok((await sink.recv()).equals([bytes("late")]));
  context.drop();
});

scenario("a timeout that is not a bound is refused where it is given", async () => {
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  await assert.rejects(sink.recv({ timeoutMs: -1 }), RangeError);
  await assert.rejects(sink.recv({ timeoutMs: Infinity }), RangeError);
  context.drop();
});

// ---- cancellation ----

scenario("an aborted receive leaves the socket usable", async () => {
  // The proof is the next message, not the absence of an error.
  const context = new zmq.Context();
  const [server, client] = await connected(context, zmq.RepSocket, zmq.ReqSocket, "inproc://cancelled");
  const abort = new AbortController();
  const waiting = track(server.recv({ signal: abort.signal }));
  await sleep(50);
  assert.equal(waiting.settled, false);
  abort.abort();
  await assert.rejects(waiting.promise, { name: "AbortError" });
  // The socket is not half-used: the request sent now is received on it.
  await client.send(bytes("after the abort"));
  assert.ok((await server.recv()).equals([bytes("after the abort")]));
  await server.send(bytes("still working"));
  assert.ok((await client.recv()).equals([bytes("still working")]));
  context.drop();
});

scenario("an aborted receive does not swallow the message it did not take", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://cancel-queued");
  const abort = new AbortController();
  const waiting = sink.recv({ signal: abort.signal });
  abort.abort();
  await assert.rejects(waiting, { name: "AbortError" });
  await source.send(bytes("one"));
  await source.send(bytes("two"));
  assert.ok((await sink.recv()).equals([bytes("one")]));
  assert.ok((await sink.recv()).equals([bytes("two")]));
  context.drop();
});

scenario("two receives parked on one socket share it", async () => {
  // Queueing on one socket is serialisation, not a deadlock.
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://two-receivers");
  const first = sink.recv();
  const second = sink.recv();
  await sleep(50);
  await source.send(bytes("one"));
  await source.send(bytes("two"));
  const got = new Set((await Promise.all([first, second])).map((m) => new TextDecoder().decode(m.at(0))));
  assert.deepEqual(got, new Set(["one", "two"]));
  context.drop();
});

scenario("a socket is an async iterator of its messages until it is closed", async () => {
  const context = new zmq.Context();
  const [sink, source] = await connected(context, zmq.PullSocket, zmq.PushSocket, "inproc://iterated");
  for (const n of ["1", "2", "3"]) {
    await source.send(bytes(n));
  }
  const seen = [];
  for await (const message of sink) {
    seen.push(new TextDecoder().decode(message.at(0)));
    if (seen.length === 3) {
      break;
    }
  }
  assert.deepEqual(seen, ["1", "2", "3"]);
  // Leaving the loop early left the socket usable, and closing it ends a
  // loop that waits.
  const rest = (async () => {
    const more = [];
    for await (const message of sink) {
      more.push(message);
    }
    return more;
  })();
  await sleep(50);
  await sink.close();
  assert.deepEqual(await rest, []);
  context.drop();
});
