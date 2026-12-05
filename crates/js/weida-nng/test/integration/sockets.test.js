// The eleven protocols over real connections. The first test is a REQ/REP
// round trip between two sockets of this package over each of the three
// transports the package exposes; the rest assert the sentence each
// protocol's manual page claims (PUSH never discards, PUB is best effort and
// says how many copies it lost, SUB filters at the receiver, a surveyor's
// deadline starts at the send, BUS travels one hop) rather than merely that
// bytes moved. The Python package's tests/integration/test_sockets.py, and
// the two timeouts of test_sync.py.
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import process from "node:process";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, sleep, textOf, until } from "./helpers.js";

const endpoints = {
  tcp: () => "tcp://127.0.0.1:0",
  ipc: () => `ipc://${join(mkdtempSync(join(tmpdir(), "weida-nng-")), "round-trip.sock")}`,
  inproc: () => `inproc://round-trip-${crypto.randomUUID()}`,
};

for (const transport of ["tcp", "ipc", "inproc"]) {
  scenario(
    `a request reaches a replier and the reply comes back over ${transport}`,
    { skip: transport === "ipc" && process.platform === "win32" && "the engine carries no ipc transport on Windows" },
    async () => {
      const ctx = new nng.Context();
      const server = new nng.RepSocket(ctx);
      const client = new nng.ReqSocket(ctx);
      const url = await server.listen(endpoints[transport]());
      await client.dial(url);

      await client.send(bytes("ping"));
      assert.equal(textOf(await server.recv()), "ping");
      await server.send(bytes("pong"));
      assert.equal(textOf(await client.recv()), "pong");

      await ctx.shutdown();
    },
  );
}

scenario("a reply nobody asked for is refused by name", async () => {
  const ctx = new nng.Context();
  const server = new nng.RepSocket(ctx);
  await server.listen("tcp://127.0.0.1:0");
  await assert.rejects(server.send(bytes("unasked")), (refused) => {
    assert.ok(refused instanceof nng.NngError);
    assert.equal(refused.kind, "ESTATE");
    return true;
  });
  await ctx.shutdown();
});

scenario("work reaches a puller and a push without one times out", async () => {
  const ctx = new nng.Context();
  const puller = new nng.PullSocket(ctx);
  const pusher = new nng.PushSocket(ctx);
  const url = await puller.listen("tcp://127.0.0.1:0");
  await pusher.dial(url);

  await pusher.send(bytes("task"));
  assert.equal(textOf(await puller.recv()), "task");

  // A PUSH never discards: with no eligible peer it waits and then says so.
  const alone = new nng.PushSocket(ctx, new nng.SocketOptions({ sendTimeoutMs: 200 }));
  await assert.rejects(alone.send(bytes("nowhere")), { kind: "ETIMEDOUT" });

  await ctx.shutdown();
});

scenario("a stalled receive becomes an error rather than a hang", async () => {
  const ctx = new nng.Context();
  const puller = new nng.PullSocket(ctx, new nng.SocketOptions({ recvTimeoutMs: 200 }));
  await puller.listen("tcp://127.0.0.1:0");
  await assert.rejects(puller.recv(), { kind: "ETIMEDOUT" });
  await ctx.shutdown();
});

scenario("a subscriber is sent only what it asked for", async () => {
  const ctx = new nng.Context();
  const publisher = new nng.PubSocket(ctx);
  const subscriber = new nng.SubSocket(ctx, new nng.SocketOptions({ subscribe: bytes("weather.") }));
  const url = await publisher.listen("tcp://127.0.0.1:0");
  await subscriber.dial(url);
  await until(() => publisher.pipeCount > 0);

  assert.deepEqual(subscriber.subscriptions, [bytes("weather.")]);

  const published = await publisher.send(bytes("sports.result"));
  assert.equal(published.queued, 1, "the filter is the subscriber's, not the publisher's");
  await publisher.send(bytes("weather.rain"));

  assert.equal(textOf(await subscriber.recv()), "weather.rain");
  assert.equal(subscriber.discarded, 1, "the unsubscribed publication was dropped here");

  await ctx.shutdown();
});

scenario("a publication with no subscriber reaches nobody and succeeds", async () => {
  const ctx = new nng.Context();
  const publisher = new nng.PubSocket(ctx);
  await publisher.listen("tcp://127.0.0.1:0");
  assert.deepEqual(await publisher.send(bytes("nobody is listening")), new nng.Broadcast(0, 0));
  assert.deepEqual(publisher.sendNowait(bytes("still nobody")), new nng.Broadcast(0, 0));
  await ctx.shutdown();
});

scenario("a pair talks both ways", async () => {
  const ctx = new nng.Context();
  const first = new nng.Pair1Socket(ctx);
  const second = new nng.Pair1Socket(ctx);
  const url = await first.listen("tcp://127.0.0.1:0");
  await second.dial(url);

  await second.send(bytes("hello"));
  assert.equal(textOf(await first.recv()), "hello");
  await first.send(bytes("hello back"));
  assert.equal(textOf(await second.recv()), "hello back");

  await ctx.shutdown();
});

scenario("a survey reaches every respondent and the deadline ends it", async () => {
  const ctx = new nng.Context();
  // The answers must come inside the survey; the window is generous so a
  // slow machine still makes it, and the last collect waits it out.
  const surveyor = new nng.SurveyorSocket(ctx, new nng.SocketOptions({ surveyTimeMs: 2000 }));
  const url = await surveyor.listen("tcp://127.0.0.1:0");
  const respondents = [new nng.RespondentSocket(ctx), new nng.RespondentSocket(ctx)];
  for (const respondent of respondents) {
    await respondent.dial(url);
  }
  await until(() => surveyor.pipeCount >= 2);

  await surveyor.send(bytes("who is there"));
  for (const respondent of respondents) {
    assert.equal(textOf(await respondent.recv()), "who is there");
    await respondent.send(bytes("here"));
  }

  assert.equal(textOf(await surveyor.recv()), "here");
  assert.equal(textOf(await surveyor.recv()), "here");
  // The deadline started at the send, so the third collect ends it.
  await assert.rejects(surveyor.recv(), { kind: "ETIMEDOUT" });

  await ctx.shutdown();
});

scenario("a bus message reaches every directly connected peer", async () => {
  const ctx = new nng.Context();
  const hub = new nng.BusSocket(ctx);
  const url = await hub.listen("tcp://127.0.0.1:0");
  const spokes = [new nng.BusSocket(ctx), new nng.BusSocket(ctx)];
  for (const spoke of spokes) {
    await spoke.dial(url);
  }
  await until(() => hub.pipeCount >= 2);

  assert.deepEqual(await hub.send(bytes("to everyone")), new nng.Broadcast(2, 0));
  for (const spoke of spokes) {
    assert.equal(textOf(await spoke.recv()), "to everyone");
  }

  await ctx.shutdown();
});

scenario("a closed socket says so rather than hanging", async () => {
  const ctx = new nng.Context();
  const puller = new nng.PullSocket(ctx);
  await puller.listen("tcp://127.0.0.1:0");
  puller.close();
  await assert.rejects(puller.recv(), { kind: "ECLOSED" });
  await ctx.shutdown();
});

scenario("an aborted receive leaves the socket usable", async () => {
  const ctx = new nng.Context();
  const puller = new nng.PullSocket(ctx);
  const pusher = new nng.PushSocket(ctx);
  const url = await puller.listen("tcp://127.0.0.1:0");
  await pusher.dial(url);

  const abort = new AbortController();
  const waiting = puller.recv({ signal: abort.signal });
  await sleep(50);
  abort.abort();
  await assert.rejects(waiting, { name: "AbortError" });

  await pusher.send(bytes("after the abort"));
  assert.equal(textOf(await puller.recv()), "after the abort");

  await ctx.shutdown();
});

scenario("two calls may use one socket at once", async () => {
  // SP has no thread rule, so a parked receive does not hold the socket.
  const ctx = new nng.Context();
  const left = new nng.Pair0Socket(ctx);
  const right = new nng.Pair0Socket(ctx);
  const url = await left.listen("tcp://127.0.0.1:0");
  await right.dial(url);

  const receiving = left.recv();
  await sleep(50);
  // The receive above is parked on `left`; this send uses that socket.
  await left.send(bytes("outbound"));
  assert.equal(textOf(await right.recv()), "outbound");

  await right.send(bytes("inbound"));
  assert.equal(textOf(await receiving), "inbound");

  await ctx.shutdown();
});

scenario("a wildcard listen reports the port it got", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  const url = await socket.listen("tcp://127.0.0.1:0");
  assert.ok(url.startsWith("tcp://127.0.0.1:"), url);
  assert.notEqual(url, "tcp://127.0.0.1:0");
  await ctx.shutdown();
});

scenario("a message taken by an aborted receive is read by the next one", async () => {
  const ctx = new nng.Context();
  const pull = new nng.PullSocket(ctx);
  const push = new nng.PushSocket(ctx);
  const url = await pull.listen("tcp://127.0.0.1:0");
  await push.dial(url);

  const abort = new AbortController();
  const waiting = pull.recv({ signal: abort.signal });
  await sleep(50);
  abort.abort();
  push.sendNowait(bytes("m1"));
  await assert.rejects(waiting, { name: "AbortError" });
  await sleep(100);
  assert.equal(textOf(await pull.recv()), "m1");
  await ctx.shutdown();
});

scenario("a receive with a deadline of the caller's own loses nothing", async () => {
  // AbortSignal.timeout is the caller's own wait giving up (the ABI's
  // EAGAIN): the take stays in flight and the next receive gets the message.
  const ctx = new nng.Context();
  const pull = new nng.PullSocket(ctx);
  const push = new nng.PushSocket(ctx);
  const url = await pull.listen("tcp://127.0.0.1:0");
  await push.dial(url);
  await assert.rejects(pull.recv({ signal: AbortSignal.timeout(50) }), { name: "TimeoutError" });
  await push.send(bytes("after the deadline"));
  assert.equal(textOf(await pull.recv()), "after the deadline");
  await ctx.shutdown();
});
