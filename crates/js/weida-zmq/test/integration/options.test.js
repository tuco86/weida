// What an option changes once a socket runs on it. The Python package's
// tests/integration/test_options.py.
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { sleep, track } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);

scenario("an honoured row changes what the socket does", async () => {
  // ZMQ_RCVTIMEO set through the table, observed through a receive.
  const options = new zmq.SocketOptions();
  options.set("ZMQ_RCVTIMEO", 50);
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context, options);
  await sink.bind("inproc://rcvtimeo");
  await assert.rejects(sink.recv(), { kind: "EAGAIN", expired: false });

  // And without it, the same receive waits: long enough to be aborted
  // rather than expiring on its own.
  const plain = new zmq.PullSocket(context);
  await plain.bind("inproc://no-rcvtimeo");
  const abort = new AbortController();
  const waiting = track(plain.recv({ signal: abort.signal }));
  await sleep(100);
  assert.equal(waiting.settled, false);
  abort.abort();
  await assert.rejects(waiting.promise, { name: "AbortError" });
  context.drop();
});

scenario("a subscription set as an option is applied at construction", async () => {
  const options = new zmq.SocketOptions();
  options.set("ZMQ_SUBSCRIBE", bytes("weather."));
  const context = new zmq.Context();
  const publisher = new zmq.PubSocket(context);
  const subscriber = new zmq.SubSocket(context, options);
  await subscriber.connect(await publisher.bind("inproc://option-subscribe"));
  assert.deepEqual(await subscriber.subscriptions(), [bytes("weather.")]);

  for (;;) {
    if ((await publisher.send([bytes("weather.eu"), bytes("rain")])).delivered === 1) {
      break;
    }
    await sleep(10);
  }
  assert.ok((await subscriber.recv()).equals([bytes("weather.eu"), bytes("rain")]));

  // A socket type with no subscriptions refuses the same options where they
  // are used, which is what libzmq does too.
  assert.throws(() => new zmq.PushSocket(context, options), (error) => {
    assert.equal(error.kind, "EINVAL");
    assert.match(error.message, /ZMQ_SUBSCRIBE/);
    return true;
  });
  context.drop();
});
