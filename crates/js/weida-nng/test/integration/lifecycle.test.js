// How things end: a context's shutdown and the sockets it reports, a handle
// dropped under a wait, the objects that outlive the one they were made
// from, the protocol names and the counters. The Python package's
// tests/integration/test_lifecycle.py.
import assert from "node:assert/strict";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, sleep, textOf } from "./helpers.js";

scenario("a shutdown reports the sockets still open and refuses new ones", async () => {
  const ctx = new nng.Context({ closeBudgetMs: 50 });
  const held = new nng.PullSocket(ctx);
  assert.equal(ctx.socketCount, 1);
  assert.equal(ctx.closed, false);

  assert.equal(await ctx.shutdown(), 1, "the open socket outlived the budget");
  assert.equal(ctx.closed, true);
  assert.equal(await ctx.shutdown(), 1, "a second shutdown is the same answer");
  assert.throws(() => new nng.PushSocket(ctx), { kind: "ECLOSED" });
  assert.equal(held.protocol, "pull", "the socket made before is still an object");
});

scenario("a shutdown with every socket dropped reports none", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  socket.drop();
  assert.equal(ctx.socketCount, 0);
  assert.equal(await ctx.shutdown(), 0);
});

scenario("a context dropped first does not end the sockets made from it", async () => {
  const ctx = new nng.Context();
  const server = new nng.RepSocket(ctx);
  const client = new nng.ReqSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  await client.dial(url);
  ctx.drop();
  await client.send(bytes("still here"));
  assert.equal(textOf(await server.recv()), "still here");
  server.drop();
  client.drop();
});

scenario("a closed socket says so on every call that waits", async () => {
  const ctx = new nng.Context();
  const socket = new nng.Pair0Socket(ctx);
  socket.close();
  await assert.rejects(socket.recv(), { kind: "ECLOSED" });
  await assert.rejects(socket.send(bytes("to nobody")), { kind: "ECLOSED" });
  await ctx.shutdown();
});

scenario("a dropped handle is closed and not undefined", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  socket.drop();
  assert.throws(() => socket.pipeCount, { kind: "Closed" });
  await assert.rejects(socket.recv(), { kind: "Closed" });
  socket.drop(); // idempotent
  await ctx.shutdown();
});

scenario("a drop ends a pending receive with Closed", async () => {
  const ctx = new nng.Context();
  const socket = new nng.PullSocket(ctx);
  const receiving = socket.recv();
  // Dropped before or while the receive waits, it ends the same way; the
  // pause is for the second, which is the case worth the test.
  await sleep(200);
  socket.drop();
  await assert.rejects(receiving, { kind: "Closed" });
  await ctx.shutdown();
});

scenario("the protocol names", async () => {
  const ctx = new nng.Context();
  const names = {
    ReqSocket: "req",
    RepSocket: "rep",
    PushSocket: "push",
    PullSocket: "pull",
    PubSocket: "pub",
    SubSocket: "sub",
    Pair0Socket: "pair0",
    Pair1Socket: "pair1",
    SurveyorSocket: "surveyor",
    RespondentSocket: "respondent",
    BusSocket: "bus",
  };
  for (const [className, protocol] of Object.entries(names)) {
    const socket = new nng[className](ctx);
    assert.equal(socket.protocol, protocol, className);
    assert.equal(socket.pipeCount, 0);
    socket.close();
  }
  await ctx.shutdown();
});

scenario("a context object is named and counted", async () => {
  const ctx = new nng.Context();
  const client = new nng.ReqSocket(ctx);
  const first = client.context();
  const second = client.context();
  assert.equal(typeof first.id, "number");
  assert.notEqual(first.id, second.id);
  assert.ok(new nng.RepSocket(ctx).context() instanceof nng.ReplyContext);
  assert.ok(new nng.SurveyorSocket(ctx).context() instanceof nng.SurveyContext);
  assert.ok(new nng.RespondentSocket(ctx).context() instanceof nng.ReplyContext);
  first.drop();
  assert.throws(() => first.id, { kind: "Closed" });
  await ctx.shutdown();
});

scenario("the counters the library keeps are fields and start at zero", async () => {
  const ctx = new nng.Context();
  for (const [className, counter] of [
    ["RepSocket", "dropped"],
    ["RespondentSocket", "dropped"],
    ["SurveyorSocket", "discardedLate"],
    ["Pair1Socket", "droppedOverTtl"],
    ["SubSocket", "discarded"],
  ]) {
    const socket = new nng[className](ctx);
    assert.equal(socket[counter], 0, `${className}.${counter}`);
    socket.close();
  }
  await ctx.shutdown();
});

scenario("the readings of the protocols are the options in force", async () => {
  const ctx = new nng.Context();
  const options = new nng.SocketOptions({ resendTimeMs: 7000, surveyTimeMs: 500, maxTtl: 4 });
  assert.equal(new nng.ReqSocket(ctx, options).resendTimeMs, 7000);
  assert.equal(new nng.SurveyorSocket(ctx, options).surveyTimeMs, 500);
  assert.equal(new nng.Pair1Socket(ctx, options).maxTtl, 4);
  assert.equal(new nng.ReqSocket(ctx).resendTimeMs, nng.DEFAULT_RESEND_TIME_MS);
  await ctx.shutdown();
});

scenario("an aborted receive on a context leaves it usable", async () => {
  const ctx = new nng.Context();
  const server = new nng.RepSocket(ctx);
  const client = new nng.ReqSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  await client.dial(url);

  const receiving = server.context();
  const abort = new AbortController();
  const waiting = receiving.recv({ signal: abort.signal });
  await sleep(50);
  abort.abort();
  await assert.rejects(waiting, { name: "AbortError" });

  const asking = client.context();
  await asking.send(bytes("after the abort"));
  assert.equal(textOf(await receiving.recv()), "after the abort");
  await receiving.send(bytes("answered"));
  assert.equal(textOf(await asking.recv()), "answered");
  await ctx.shutdown();
});
