// One dialler or listener with options of its own: the receive limit of that
// endpoint, "set before endpoint creation, ideally per listener". The Python
// package's tests/integration/test_endpoints.py.
import assert from "node:assert/strict";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, textOf } from "./helpers.js";

scenario("a listener with a receive limit of its own ends a connection that exceeds it", async () => {
  const ctx = new nng.Context();
  // The socket allows a megabyte; this listener allows 64 bytes.
  const puller = new nng.PullSocket(ctx, new nng.SocketOptions({ recvTimeoutMs: 1000 }));
  const strict = await puller.listen("tcp://127.0.0.1:0", new nng.EndpointOptions({ recvMaxSize: 64 }));

  const pusher = new nng.PushSocket(ctx);
  await pusher.dial(strict);
  await pusher.send(bytes("x".repeat(128)));
  await assert.rejects(puller.recv(), { kind: "ETIMEDOUT" });

  // Another listener of the same socket has the socket's limit.
  const open = await puller.listen("tcp://127.0.0.1:0");
  const other = new nng.PushSocket(ctx);
  await other.dial(open);
  await other.send(bytes("y".repeat(128)));
  assert.equal(textOf(await puller.recv()), "y".repeat(128));
  await ctx.shutdown();
});

scenario("an unlimited endpoint is zero and options are checked by type", async () => {
  const ctx = new nng.Context();
  const puller = new nng.PullSocket(ctx, new nng.SocketOptions({ recvMaxSize: 16, recvTimeoutMs: 1000 }));
  const url = await puller.listen("tcp://127.0.0.1:0", new nng.EndpointOptions({ recvMaxSize: 0 }));
  const pusher = new nng.PushSocket(ctx);
  await pusher.dial(url);
  await pusher.send(bytes("z".repeat(4096)));
  assert.equal(textOf(await puller.recv()), "z".repeat(4096));

  await assert.rejects(
    pusher.dial(url, { recvMaxSize: 1 }),
    (error) => error instanceof TypeError && /EndpointOptions/.test(error.message),
  );
  await ctx.shutdown();
});

scenario("a dialler takes endpoint options too", async () => {
  // The blocking surface's case of the Python suite, on the dialling side:
  // a dialler's own limit ends a connection whose peer sends past it.
  const ctx = new nng.Context();
  const pusher = new nng.PushSocket(ctx);
  const url = await pusher.listen("tcp://127.0.0.1:0");
  const puller = new nng.PullSocket(ctx, new nng.SocketOptions({ recvTimeoutMs: 1000 }));
  await puller.dial(url, new nng.EndpointOptions({ recvMaxSize: 8 }));
  await pusher.send(bytes("too long for this dialler"));
  await assert.rejects(puller.recv(), { kind: "ETIMEDOUT" });
  await ctx.shutdown();
});
