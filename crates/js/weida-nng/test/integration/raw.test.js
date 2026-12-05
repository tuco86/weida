// Raw sockets and `device`: the protocol header is the application's, and a
// forwarder is two raw sockets and one call. A raw REP hands out the request
// with the tag stack the protocol put in front of it (the request id, with
// its high bit set), and an answer is sent back with that header on it, to
// the pipe the request came in on. The Python package's
// tests/integration/test_raw.py.
import assert from "node:assert/strict";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, sleep, textOf, until } from "./helpers.js";

scenario("a raw rep sees the request id a cooked req put in front of the body", async () => {
  const ctx = new nng.Context();
  const raw = new nng.RawSocket(ctx, "rep");
  const client = new nng.ReqSocket(ctx);
  const url = await raw.listen("tcp://127.0.0.1:0");
  await client.dial(url);

  await client.send(bytes("ping"));
  const { pipe, message } = await raw.recv();
  // A raw receive is the body exactly as it arrived: the request id, one
  // 32-bit word with its high bit set (the end of the tag stack), and the
  // payload behind it.
  assert.equal(message.body.length, 4 + 4);
  assert.equal(textOf(message.body.subarray(4)), "ping");
  assert.ok(message.body[0] & 0x80);
  assert.equal(message.header.length, 0);

  // The answer carries the id back, to the pipe the request came in on.
  await raw.sendTo(pipe, new nng.Message(Uint8Array.from([...message.body.subarray(0, 4), ...bytes("pong")])));
  assert.equal(textOf(await client.recv()), "pong");
  assert.ok(raw.pipes().some((info) => info.id === pipe));
  await ctx.shutdown();
});

scenario("a raw send names the pipe it chose", async () => {
  const ctx = new nng.Context();
  const raw = new nng.RawSocket(ctx, "push");
  const pull = new nng.PullSocket(ctx);
  const url = await pull.listen("tcp://127.0.0.1:0");
  await raw.dial(url);
  const chosen = await raw.send(new nng.Message(bytes("task")));
  assert.equal(chosen, raw.pipes()[0].id);
  assert.equal(textOf(await pull.recv()), "task");
  await ctx.shutdown();
});

scenario("a raw pub sends to every pipe or all but one", async () => {
  const ctx = new nng.Context();
  const raw = new nng.RawSocket(ctx, "pub");
  const url = await raw.listen("tcp://127.0.0.1:0");
  const subscribers = [0, 1].map(() => new nng.SubSocket(ctx, new nng.SocketOptions({ subscribe: new Uint8Array(0) })));
  for (const subscriber of subscribers) {
    await subscriber.dial(url);
  }
  await until(() => raw.pipeCount >= 2);

  assert.deepEqual(raw.sendToAll(new nng.Message(bytes("all"))), new nng.Broadcast(2, 0));
  const [first] = raw.pipes();
  assert.deepEqual(raw.sendToAllExcluding(first.id, new nng.Message(bytes("not the first"))), new nng.Broadcast(1, 0));
  for (const subscriber of subscribers) {
    assert.equal(textOf(await subscriber.recv()), "all");
  }
  // Exactly one of the two got the second publication.
  const arrived = [];
  const take = () => {
    for (const subscriber of subscribers) {
      try {
        arrived.push(textOf(subscriber.recvNowait()));
      } catch (error) {
        if (error.kind !== "EAGAIN") {
          throw error;
        }
      }
    }
  };
  take();
  await sleep(50);
  take();
  assert.deepEqual(arrived, ["not the first"]);
  await ctx.shutdown();
});

scenario("a device forwards a request and its answer between two raw sockets", async () => {
  const ctx = new nng.Context();
  const front = new nng.RawSocket(ctx, "rep");
  const back = new nng.RawSocket(ctx, "req");
  const frontUrl = await front.listen("tcp://127.0.0.1:0");
  const backUrl = await back.listen("tcp://127.0.0.1:0");
  const forwarding = nng.device(front, back);

  const client = new nng.ReqSocket(ctx);
  const worker = new nng.RepSocket(ctx);
  await client.dial(frontUrl);
  await worker.dial(backUrl);
  await until(() => front.pipeCount > 0 && back.pipeCount > 0);

  await client.send(bytes("through the broker"));
  assert.equal(textOf(await worker.recv()), "through the broker");
  await worker.send(bytes("and back"));
  assert.equal(textOf(await client.recv()), "and back");

  front.close();
  const { forwarded, dropped } = await forwarding;
  assert.ok(forwarded >= 2, String(forwarded));
  assert.equal(dropped, 0);
  await ctx.shutdown();
});

scenario("a device refuses protocols that do not pair", async () => {
  const ctx = new nng.Context();
  const first = new nng.RawSocket(ctx, "req");
  const second = new nng.RawSocket(ctx, "req");
  await assert.rejects(nng.device(first, second), { kind: "ENOTSUP" });
  await ctx.shutdown();
});

scenario("a device stops when it is aborted", async () => {
  const ctx = new nng.Context();
  const front = new nng.RawSocket(ctx, "rep");
  const back = new nng.RawSocket(ctx, "req");
  const abort = new AbortController();
  const forwarding = nng.device(front, back, { signal: abort.signal });
  await sleep(50);
  abort.abort();
  await assert.rejects(forwarding, { name: "AbortError" });
  front.close();
  back.close();
  await ctx.shutdown();
});

scenario("a raw socket is made of a protocol the library has", async () => {
  const ctx = new nng.Context();
  assert.throws(() => new nng.RawSocket(ctx, "no-such-protocol"), (error) => error instanceof RangeError && /protocol/.test(error.message));
  assert.throws(() => new nng.RawSocket(ctx, 12345), (error) => error instanceof RangeError && /protocol/.test(error.message));
  assert.equal(new nng.RawSocket(ctx, nng.PROTOCOLS.bus).protocol, "bus");
  await ctx.shutdown();
});

scenario("a raw socket takes messages and not bodies", async () => {
  const ctx = new nng.Context();
  const raw = new nng.RawSocket(ctx, "push");
  await assert.rejects(raw.send(bytes("a body")), (error) => error instanceof TypeError && /message/.test(error.message));
  await assert.rejects(nng.device(raw, new nng.PullSocket(ctx)), TypeError);
  await ctx.shutdown();
});
