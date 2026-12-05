// What a wait on the C ABI promises a caller of this package: what one call
// does while another waits on the same socket, what a send that is given up
// on leaves behind, and the timeouts. The Python package's
// tests/integration/test_waits.py, with the cases of test_sync.py and
// test_proactor.py that have a JavaScript meaning
// (docs/libraries/zmq-js.md section 8).
import assert from "node:assert/strict";

import * as zmq from "../../lib/index.js";
import { scenario, within } from "../../../shared/testing/waits.js";
import { sleep, track } from "./settle.js";

const bytes = (s) => new TextEncoder().encode(s);
const text = (b) => new TextDecoder().decode(b);

async function publishedOnce(publisher, message) {
  for (;;) {
    if ((await publisher.send(message)).delivered === 1) {
      return;
    }
    await sleep(10);
  }
}

scenario("a parked receive does not stop connect or subscribe on the same socket", async () => {
  // The C layer cancels a receive that waits for any other plain call on the
  // socket and the next try resumes it, so a receive may park while another
  // call connects or subscribes.
  const context = new zmq.Context();
  const publisher = new zmq.PubSocket(context);
  const endpoint = await publisher.bind("inproc://parked-then-connected");
  const subscriber = new zmq.SubSocket(context);
  const parked = track(subscriber.recv());
  await sleep(50);
  assert.equal(parked.settled, false);
  await subscriber.subscribe(bytes("weather."));
  await subscriber.connect(endpoint);
  await publishedOnce(publisher, [bytes("weather.eu"), bytes("rain")]);
  const message = await within("the parked receive", parked.promise);
  assert.ok(message.equals([bytes("weather.eu"), bytes("rain")]));
  context.drop();
});

scenario("a send is not held up by a receive parked on the same socket", async () => {
  // A receive is polled and not held, so the DEALER that waits for its
  // answer can still send its next request: a send that needs the socket
  // goes first (docs/c/zmq.md, "Sockets and threads").
  const context = new zmq.Context();
  const router = new zmq.RouterSocket(context);
  const endpoint = await router.bind("inproc://not-held-up");
  const dealer = new zmq.DealerSocket(context);
  await dealer.connect(endpoint);

  const parked = track(dealer.recv());
  await sleep(50);
  assert.equal(parked.settled, false);
  await dealer.send(bytes("ask"));
  const request = await router.recv();
  assert.deepEqual(request.frames.slice(1), [bytes("ask")]);
  await router.send([request.at(0), bytes("answer")]);
  assert.ok((await within("the parked receive", parked.promise)).equals([bytes("answer")]));
  context.drop();
});

scenario("sends get through a receive that is parked again and again", async () => {
  // The JavaScript form of the Python package's "a send from another thread
  // goes through a blocking receive": five rounds of a receive parked
  // before the send that its answer needs.
  for (let round = 0; round < 5; round++) {
    const context = new zmq.Context();
    const router = new zmq.RouterSocket(context);
    const dealer = new zmq.DealerSocket(context);
    await dealer.connect(await router.bind(`inproc://behind-a-receive-${round}`));
    const parked = track(dealer.recv());
    await sleep(20);
    await dealer.send(bytes("ask"));
    const request = await router.recv();
    await router.send([request.at(0), bytes("answer")]);
    assert.ok((await within("the parked receive", parked.promise)).equals([bytes("answer")]), String(round));
    context.drop();
  }
});

scenario("a timeout on a send that has no room is eagain and the message is still the caller's", async () => {
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  await source.bind("inproc://no-room");
  const message = new zmq.Multipart(bytes("mine"));
  await assert.rejects(source.send(message, { timeoutMs: 50 }), { kind: "EAGAIN", expired: true });
  assert.ok(message.equals([bytes("mine")]));
  context.drop();
});

scenario("a send that waited zmq_sndtimeo is the library's eagain", async () => {
  const options = new zmq.SocketOptions();
  options.set("ZMQ_SNDTIMEO", 50);
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context, options);
  await source.bind("inproc://sndtimeo");
  // The library's own EAGAIN, not the caller giving up.
  await assert.rejects(source.send(bytes("nowhere")), { kind: "EAGAIN", expired: false, zmqErrno: "EAGAIN" });
  context.drop();
});

scenario("a receive's own timeout is an eagain that says it expired", async () => {
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  await sink.bind("inproc://both-eagain");
  await assert.rejects(sink.recv({ timeoutMs: 50 }), { kind: "EAGAIN", expired: true, zmqErrno: null });
  // A timeout of 0 tries once and gives up at once.
  await assert.rejects(sink.recv({ timeoutMs: 0 }), { kind: "EAGAIN", expired: true });
  // And ZMQ_RCVTIMEO is the library's, through the same receive.
  const options = new zmq.SocketOptions();
  options.set("ZMQ_RCVTIMEO", 100);
  const bounded = new zmq.PullSocket(context, options);
  await bounded.bind("inproc://rcvtimeo-async");
  await assert.rejects(bounded.recv(), { kind: "EAGAIN", expired: false });
  context.drop();
});

scenario("a receive loop and a send loop run at once", async () => {
  // The Python package runs one thread per socket; here one task receives
  // while another sends, on one thread, in order.
  const context = new zmq.Context({ workerThreads: 2 });
  const sink = new zmq.PullSocket(context);
  const source = new zmq.PushSocket(context);
  await source.connect(await sink.bind("tcp://127.0.0.1:0"));
  const consumed = (async () => {
    const received = [];
    for (let n = 0; n < 100; n++) {
      received.push(text((await sink.recv()).at(0)));
    }
    return received;
  })();
  for (let n = 0; n < 100; n++) {
    await source.send(bytes(String(n)));
  }
  assert.deepEqual(await within("the consumer", consumed), Array.from({ length: 100 }, (_, n) => String(n)));
  context.drop();
});

scenario("the event loop runs while a receive waits", async () => {
  // The Python package's "the GIL is released while a call blocks": no
  // native call blocks the JavaScript thread, so a timer fires while a
  // receive waits, and the receive still gets what is sent after it.
  const context = new zmq.Context();
  const [sink, source] = [new zmq.PullSocket(context), new zmq.PushSocket(context)];
  await source.connect(await sink.bind("inproc://loop-runs"));
  const waiting = track(sink.recv());
  let ticks = 0;
  for (let n = 0; n < 5; n++) {
    await sleep(10);
    ticks += 1;
  }
  assert.equal(ticks, 5);
  assert.equal(waiting.settled, false);
  await source.send(bytes("after the ticks"));
  assert.ok((await waiting.promise).equals([bytes("after the ticks")]));
  context.drop();
});

scenario("an aborted send is not sent", async () => {
  // The Python package's test_proactor.py "a cancelled send is not sent":
  // aborting a send that waits for room drops its op, which withdraws it.
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  await source.bind("inproc://aborted-send"); // no worker yet: nowhere to send
  const abort = new AbortController();
  const sending = source.send(bytes("never sent"), { signal: abort.signal });
  await sleep(50);
  abort.abort();
  await assert.rejects(sending, { name: "AbortError" });
  const sink = new zmq.PullSocket(context);
  await sink.connect("inproc://aborted-send");
  await source.send(bytes("sent"));
  assert.ok((await sink.recv()).equals([bytes("sent")]));
  await assert.rejects(sink.recv({ timeoutMs: 200 }), { kind: "EAGAIN", expired: true });
  context.drop();
});

scenario("a receive that times out loses nothing", async () => {
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  const source = new zmq.PushSocket(context);
  await source.connect(await sink.bind("inproc://timeouts-lose-nothing"));
  for (let n = 0; n < 3; n++) {
    await assert.rejects(sink.recv({ timeoutMs: 50 }), { kind: "EAGAIN" });
  }
  await source.send(bytes("after the timeouts"));
  assert.ok((await sink.recv()).equals([bytes("after the timeouts")]));
  context.drop();
});

/** The zguide's Lazy Pirate client: send, wait with a timeout, and on
 * expiry throw the socket away and open a new one ("the only way to recover
 * is to close and reopen the socket"). Each attempt carries its own number,
 * so a reply to an earlier attempt is recognisable as the stale reply it is.
 * Resolves with the attempt that got a reply and the reply, or nulls when
 * the retries are spent. */
async function lazyPirate(open, request, retries, timeoutMs) {
  let client = await open();
  for (let attempt = 1; attempt <= retries; attempt++) {
    const sent = `${request}-attempt-${attempt}`;
    await client.send(bytes(sent));
    try {
      return [sent, await client.recv({ timeoutMs })];
    } catch (error) {
      if (error.kind !== "EAGAIN") {
        throw error;
      }
      // A REQ socket that timed out is out of step; the recipe discards it
      // rather than trying to use it again.
      client.drop();
      client = await open();
    }
  }
  client.drop();
  return [null, null];
}

scenario("lazy pirate gets the reply to its own request", async () => {
  // The guide's claim: an in-order reply, or abandonment; never a stale one.
  const context = new zmq.Context({ workerThreads: 2 });
  const server = new zmq.RepSocket(context);
  const endpoint = await server.bind("tcp://127.0.0.1:0");
  const open = async () => {
    const socket = new zmq.ReqSocket(context);
    await socket.connect(endpoint);
    return socket;
  };
  // The zguide's unreliable server, as a server that answers too late: the
  // first reply is addressed to a socket the client has already thrown
  // away, so if anything of it reached the retry it would be a stale reply.
  const timeoutMs = 500;
  const serving = (async () => {
    for (let answer = 0; answer < 2; answer++) {
      const request = await server.recv();
      if (answer === 0) {
        await sleep(timeoutMs * 1.5);
      }
      await server.send(bytes(`reply-to-${text(request.at(0))}`));
    }
  })();
  const [sent, reply] = await lazyPirate(open, "request", 3, timeoutMs);
  await serving;
  assert.notEqual(reply, null, "three retries against one late answer must succeed");
  // The reply answers the attempt this client last sent, not an earlier one.
  assert.ok(reply.equals([bytes(`reply-to-${sent}`)]));
  assert.equal(sent, "request-attempt-2");
  context.drop();
});

scenario("lazy pirate abandons rather than hanging", async () => {
  const context = new zmq.Context();
  const server = new zmq.RepSocket(context); // bound, never answering
  const endpoint = await server.bind("tcp://127.0.0.1:0");
  const open = async () => {
    const socket = new zmq.ReqSocket(context);
    await socket.connect(endpoint);
    return socket;
  };
  const [sent, reply] = await lazyPirate(open, "into the void", 2, 200);
  assert.equal(reply, null, "a server that never answers is abandoned");
  assert.equal(sent, null);
  context.drop();
});

scenario("close ends a receive parked on the socket with enotsock", async () => {
  // The reader shutdown pattern: a receive parked on a quiet socket, and
  // close() to stop it, which libzmq answers with ENOTSOCK there.
  const context = new zmq.Context();
  const sink = new zmq.PullSocket(context);
  await sink.bind("inproc://close-parked-recv");
  const parked = track(sink.recv());
  await sleep(50);
  assert.equal(parked.settled, false);
  await sink.close();
  await assert.rejects(within("the parked receive to end", parked.promise), { kind: "ENOTSOCK" });
  // And the socket stays what it is: closed.
  await assert.rejects(sink.recv({ timeoutMs: 500 }), { kind: "ENOTSOCK" });
  assert.throws(() => sink.recvNowait(), { kind: "ENOTSOCK" });
  context.drop();
});

scenario("close ends a send that has no room with enotsock", async () => {
  const context = new zmq.Context();
  const source = new zmq.PushSocket(context);
  await source.bind("inproc://close-parked-send"); // no worker, so nowhere to send
  const parked = track(source.send(bytes("nobody takes this")));
  await sleep(50);
  assert.equal(parked.settled, false);
  await within("close() to return", source.close());
  await assert.rejects(within("the parked send to end", parked.promise), { kind: "ENOTSOCK" });
  await assert.rejects(source.send(bytes("after the close")), { kind: "ENOTSOCK" });
  context.drop();
});
