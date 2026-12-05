// Pipes: what a socket knows of its connections, and the pipe-event stream
// that lets an application accept or reject one before it becomes a pipe.
// The stream is the library's PipeCallback with its answer given by the
// application (docs/c/nng.md, "The pipe-event queue"): an "addPre" event is
// a question, and the loop that iterates the stream answers it while the
// dial or listen that needs the answer is awaited. The Python package's
// tests/integration/test_pipes.py.
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import process from "node:process";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, sleep, textOf, until } from "./helpers.js";

/** `first` listening and `second` dialling, and the pipe on each. */
async function connected(first, second, url = "tcp://127.0.0.1:0") {
  const bound = await first.listen(url);
  await second.dial(bound);
  await until(() => first.pipeCount > 0 && second.pipeCount > 0);
  return bound;
}

scenario("a pipe says who it is and where it goes", async () => {
  const ctx = new nng.Context();
  const server = new nng.RepSocket(ctx);
  const client = new nng.ReqSocket(ctx);
  const url = await connected(server, client);

  const [dialled] = client.pipes();
  const [accepted] = server.pipes();
  assert.ok(dialled instanceof nng.PipeInfo);
  assert.equal(dialled.role, "dial");
  assert.equal(accepted.role, "listen");
  assert.equal(dialled.peer, "rep");
  assert.equal(accepted.peer, "req");
  assert.equal(dialled.url, url);
  assert.ok(dialled.remoteAddr && accepted.remoteAddr);
  assert.ok(dialled.id !== 0 && accepted.id !== 0);
  // A TCP pipe has no kernel credentials and no TLS.
  for (const pipe of [dialled, accepted]) {
    assert.deepEqual([pipe.uid, pipe.gid, pipe.pid], [null, null, null]);
    assert.equal(pipe.tlsVerified, null);
    assert.deepEqual(pipe.tlsAltNames, []);
    assert.ok(Object.isFrozen(pipe));
  }
  await ctx.shutdown();
});

scenario(
  "an ipc pipe carries the peer credentials the kernel reported",
  { skip: process.platform === "win32" && "ipc:// credentials are what the kernel says on Unix" },
  async () => {
    const ctx = new nng.Context();
    const server = new nng.PullSocket(ctx);
    const client = new nng.PushSocket(ctx);
    const path = join(mkdtempSync(join(tmpdir(), "weida-nng-")), "credentials.sock");
    await connected(server, client, `ipc://${path}`);

    const [accepted] = server.pipes();
    assert.equal(accepted.uid, process.getuid());
    assert.equal(accepted.gid, process.getgid());
    // The process id is an observation, never what to authorize on, but on
    // Linux it is this process.
    if (process.platform === "linux") {
      assert.equal(accepted.pid, process.pid);
    }
    await ctx.shutdown();
  },
);

scenario("the pipes of a socket are a snapshot in id order", async () => {
  const ctx = new nng.Context();
  const hub = new nng.BusSocket(ctx);
  const url = await hub.listen("tcp://127.0.0.1:0");
  const spokes = [new nng.BusSocket(ctx), new nng.BusSocket(ctx), new nng.BusSocket(ctx)];
  for (const spoke of spokes) {
    await spoke.dial(url);
  }
  await until(() => hub.pipeCount >= 3);

  const pipes = hub.pipes();
  assert.equal(pipes.length, 3);
  const ids = pipes.map((pipe) => pipe.id);
  assert.deepEqual(ids, [...ids].sort((a, b) => a - b));
  hub.close();
  assert.deepEqual(hub.pipes(), []);
  await ctx.shutdown();
});

scenario("an addPre question is answered and the pipe is told of afterwards", async () => {
  const ctx = new nng.Context();
  const server = new nng.PullSocket(ctx);
  const client = new nng.PushSocket(ctx);
  const events = server.pipeEvents();
  const url = await server.listen("tcp://127.0.0.1:0");

  const seen = [];
  const watching = (async () => {
    for await (const event of events) {
      seen.push([event.kind, event.pipe.role, event.pipe.peer]);
      if (event.kind === "addPre") {
        assert.equal(event.pipe.peer, "push");
        event.accept();
      }
    }
  })();
  await client.dial(url);
  await client.send(bytes("admitted"));
  assert.equal(textOf(await server.recv()), "admitted");
  client.close();
  await until(() => seen.some(([kind]) => kind === "remPost"));

  assert.deepEqual(seen, [
    ["addPre", "listen", "push"],
    ["addPost", "listen", "push"],
    ["remPost", "listen", "push"],
  ]);
  events.close();
  await watching;
  await ctx.shutdown();
});

scenario("a rejected pipe never becomes one and the dial says why", async () => {
  const ctx = new nng.Context();
  const gated = new nng.PushSocket(ctx);
  const server = new nng.PullSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  const events = gated.pipeEvents();

  // The stream is served while the dial is awaited: both descriptors are on
  // the waiter thread at once.
  const watching = (async () => {
    for await (const event of events) {
      if (event.kind === "addPre") {
        event.reject("this peer is not on the list");
      }
    }
  })();
  await assert.rejects(gated.dial(url), (refused) => {
    assert.equal(refused.kind, "EPEERAUTH");
    assert.match(refused.message, /this peer is not on the list/);
    return true;
  });
  assert.equal(gated.pipeCount, 0);
  events.close();
  await watching;
  await ctx.shutdown();
});

scenario("a question nobody answers rejects the pipe when its bound runs out", async () => {
  const ctx = new nng.Context();
  const gated = new nng.PushSocket(ctx);
  const server = new nng.PullSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  const events = gated.pipeEvents({ boundMs: 100 });
  await assert.rejects(gated.dial(url), { kind: "EPEERAUTH" });
  assert.equal(gated.pipeCount, 0);
  assert.equal(events.dropped, 0);
  await ctx.shutdown();
});

scenario("an event answers once", async () => {
  const ctx = new nng.Context();
  const server = new nng.PullSocket(ctx);
  const client = new nng.PushSocket(ctx);
  const events = server.pipeEvents();
  const url = await server.listen("tcp://127.0.0.1:0");
  const dialling = client.dial(url);
  const event = await events.nextEvent();
  assert.equal(event.kind, "addPre");
  assert.equal(event.answered, false);
  event.accept();
  assert.equal(event.answered, true);
  assert.throws(() => event.accept(), { kind: "Closed" });
  assert.throws(() => event.reject("too late"), { kind: "Closed" });
  await dialling;
  const told = await events.nextEvent();
  assert.equal(told.kind, "addPost");
  assert.equal(told.answered, true);
  assert.throws(() => told.accept(), { kind: "Closed" });
  events.close();
  await ctx.shutdown();
});

scenario("a socket has one gate until it is closed", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  const events = socket.pipeEvents();
  assert.throws(() => socket.pipeEvents(), { kind: "ESTATE" });
  events.close();
  const again = socket.pipeEvents();
  again.close();
  again.close(); // idempotent
  await ctx.shutdown();
});

scenario("an aborted wait for an event loses nothing", async () => {
  const ctx = new nng.Context();
  const server = new nng.PullSocket(ctx);
  const client = new nng.PushSocket(ctx);
  const events = server.pipeEvents();
  const url = await server.listen("tcp://127.0.0.1:0");

  const abort = new AbortController();
  const waiting = events.nextEvent({ signal: abort.signal });
  await sleep(50);
  abort.abort();
  await assert.rejects(waiting, { name: "AbortError" });

  const dialling = client.dial(url);
  const event = await events.nextEvent();
  assert.equal(event.kind, "addPre");
  event.accept();
  await dialling;
  events.close();
  await ctx.shutdown();
});

scenario("closing the stream ends a waiting iteration and a waiting nextEvent", async () => {
  // The blocking stream's case of the Python suite: the loop that serves
  // the gate ends with the stream, and a direct wait ends with Closed.
  const ctx = new nng.Context();
  const server = new nng.PullSocket(ctx);
  const events = server.pipeEvents();
  const seen = [];
  const watching = (async () => {
    for await (const event of events) {
      seen.push(event.kind);
    }
  })();
  const waiting = events.nextEvent();
  await sleep(50);
  events.close();
  await watching;
  await assert.rejects(waiting, { kind: "Closed" });
  assert.deepEqual(seen, []);
  // With the gate removed, a connection is admitted without a question.
  const client = new nng.PushSocket(ctx);
  await client.dial(await server.listen("tcp://127.0.0.1:0"));
  await ctx.shutdown();
});

scenario("a dropped socket closes its stream first", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  const events = socket.pipeEvents();
  const waiting = events.nextEvent();
  socket.drop();
  await assert.rejects(waiting, { kind: "Closed" });
  assert.throws(() => events.dropped, { kind: "Closed" });
  await ctx.shutdown();
});
