// What a socket refuses when it is opened or told to dial: an option its
// protocol has no use for, a subscription on a socket with none, a transport
// the library does not speak, a TLS endpoint with no configuration. The
// Python package's tests/integration/test_refusals.py, and test_sync.py's
// refusal on the second surface.
import assert from "node:assert/strict";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes } from "./helpers.js";

scenario("a buffer a protocol does not have is refused when the socket opens", async () => {
  // REQ holds one transaction per context, so there is nothing to queue.
  const ctx = new nng.Context();
  const options = new nng.SocketOptions({ sendDepth: 4 });
  assert.throws(
    () => new nng.ReqSocket(ctx, options),
    (error) => error.kind === "ENOTSUP" && /NNG_OPT_SENDBUF/.test(error.message),
  );
  // The same options are fine on a socket type that has the buffer.
  new nng.PushSocket(ctx, options);
  await ctx.shutdown();
});

scenario("a refused socket does not hold a place in the context", async () => {
  const ctx = new nng.Context({ maxSockets: 1 });
  assert.throws(() => new nng.ReqSocket(ctx, new nng.SocketOptions({ sendDepth: 4 })), { kind: "ENOTSUP" });
  assert.throws(() => new nng.PushSocket(ctx, new nng.SocketOptions({ subscribe: bytes("x") })), { kind: "ENOTSUP" });
  const only = new nng.PullSocket(ctx);
  assert.equal(ctx.socketCount, 1);
  assert.throws(() => new nng.PullSocket(ctx), { kind: "ENOFILES" });
  only.close();
  await ctx.shutdown();
});

scenario("a subscription on a socket without subscriptions is refused by name", async () => {
  const ctx = new nng.Context();
  const options = new nng.SocketOptions({ subscribe: [bytes("weather.")] });
  assert.throws(
    () => new nng.PushSocket(ctx, options),
    (error) => error.kind === "ENOTSUP" && /NNG_OPT_SUB_SUBSCRIBE/.test(error.message),
  );
  new nng.SubSocket(ctx, options);
  await ctx.shutdown();
});

scenario("an unknown transport is refused with what this library speaks", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  await assert.rejects(
    socket.listen("ws://127.0.0.1:0"),
    (error) => error.kind === "ENOTSUP" && /websocket/i.test(error.message),
  );
  await ctx.shutdown();
});

scenario("a tls endpoint with no tls configured is refused", async () => {
  // A TLS transport with no configuration would be a TCP transport with a
  // different name, so the library refuses it rather than dialling.
  const ctx = new nng.Context();
  const socket = new nng.ReqSocket(ctx);
  await assert.rejects(
    socket.dial("tls+tcp://127.0.0.1:9"),
    (error) => error.kind === "EINVAL" && /tls/i.test(error.message),
  );
  await assert.rejects(socket.listen("tls+tcp://127.0.0.1:0"), { kind: "EINVAL" });
  await ctx.shutdown();
});

scenario("a url past nng_maxaddrlen is refused before it is parsed", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  const longName = `inproc://${"n".repeat(nng.NNG_MAXADDRLEN)}`;
  await assert.rejects(
    socket.listen(longName),
    (error) => error.kind === "EADDRINVAL" && error.message.includes(String(nng.NNG_MAXADDRLEN)),
  );
  await ctx.shutdown();
});

scenario("recvmaxsz is settable per socket and bounds a peer's declaration", async () => {
  const ctx = new nng.Context();
  const options = new nng.SocketOptions({ recvMaxSize: 64, recvTimeoutMs: 1000 });
  assert.equal(options.recvMaxSize, 64);
  const puller = new nng.PullSocket(ctx, options);
  const url = await puller.listen("tcp://127.0.0.1:0");

  const pusher = new nng.PushSocket(ctx);
  await pusher.dial(url);
  await pusher.send(bytes("x".repeat(128)));

  // The oversize message is refused from its declared length and the
  // connection ends; nothing arrives.
  await assert.rejects(puller.recv(), { kind: "ETIMEDOUT" });
  await ctx.shutdown();
});

scenario("a wrong protocol pairing is refused by the dial", async () => {
  const ctx = new nng.Context();
  const pull = new nng.PullSocket(ctx);
  const url = await pull.listen("tcp://127.0.0.1:0");
  const other = new nng.PullSocket(ctx);
  await assert.rejects(other.dial(url), { kind: "EPROTO" });
  await ctx.shutdown();
});

scenario("nothing listening is a refused connection", async () => {
  let ctx = new nng.Context();
  const listener = new nng.PullSocket(ctx);
  const url = await listener.listen("tcp://127.0.0.1:0");
  listener.close();
  await ctx.shutdown();

  ctx = new nng.Context();
  const dialer = new nng.PushSocket(ctx);
  await assert.rejects(dialer.dial(url), { kind: "ECONNREFUSED" });
  await ctx.shutdown();
});

scenario("a second listener on one address is in use", async () => {
  const ctx = new nng.Context();
  const first = new nng.PullSocket(ctx);
  const url = await first.listen("tcp://127.0.0.1:0");
  const second = new nng.PullSocket(ctx);
  await assert.rejects(second.listen(url), { kind: "EADDRINUSE" });
  await ctx.shutdown();
});
