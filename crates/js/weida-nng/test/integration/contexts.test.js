// `nng_ctx` from JavaScript: several transactions over one socket, at once.
// "Several requests can be processed in parallel over one socket" is what a
// context is for, and the claim these tests make is the one that matters to
// a caller: two calls that each hold their own context overlap, and each
// reply finds the context that asked for it. The Python package's
// tests/integration/test_contexts.py, and test_sync.py's two transactions
// on one socket.
import assert from "node:assert/strict";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, textOf, until } from "./helpers.js";

async function pair(ctx) {
  const server = new nng.RepSocket(ctx);
  const client = new nng.ReqSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  await client.dial(url);
  return { server, client };
}

scenario("two contexts have two requests outstanding at once", async () => {
  const ctx = new nng.Context();
  const { server, client } = await pair(ctx);

  const first = client.context();
  const second = client.context();
  assert.ok(first instanceof nng.ReqContext);
  assert.notEqual(first.id, second.id);

  // Both requests go out before either is answered, which is the whole
  // point: with one context the second send would wait.
  await first.send(bytes("first"));
  await second.send(bytes("second"));

  // The replier answers them in the order they arrive, on two contexts of
  // its own, so the answers may come back in either order.
  const answered = new Map();
  for (let i = 0; i < 2; i++) {
    const transaction = server.context();
    answered.set(textOf(await transaction.recv()), transaction);
  }
  for (const [body, transaction] of answered) {
    await transaction.send(bytes(`re:${body}`));
  }

  assert.equal(textOf(await first.recv()), "re:first");
  assert.equal(textOf(await second.recv()), "re:second");

  await ctx.shutdown();
});

scenario("two transactions run concurrently on one socket, a context each", async () => {
  const ctx = new nng.Context();
  const { server, client } = await pair(ctx);

  const answer = async () => {
    const transaction = server.context();
    const body = textOf(await transaction.recv());
    await transaction.send(bytes(`re:${body}`));
  };
  const ask = async (question) => {
    const transaction = client.context();
    await transaction.send(bytes(question));
    return textOf(await transaction.recv());
  };
  const [, , one, two] = await Promise.all([answer(), answer(), ask("one"), ask("two")]);
  assert.deepEqual([one, two].sort(), ["re:one", "re:two"]);

  await ctx.shutdown();
});

scenario("a context that answers out of turn is refused and its neighbour is not", async () => {
  const ctx = new nng.Context();
  const { server, client } = await pair(ctx);

  const idle = server.context();
  await assert.rejects(idle.send(bytes("nobody asked")), { kind: "ESTATE" });

  // The refusal was this context's, not the socket's: another context on
  // the same socket still works.
  const working = server.context();
  const asking = client.context();
  await asking.send(bytes("ping"));
  assert.equal(textOf(await working.recv()), "ping");
  await working.send(bytes("pong"));
  assert.equal(textOf(await asking.recv()), "pong");

  await ctx.shutdown();
});

scenario("a survey context carries its own deadline", async () => {
  const ctx = new nng.Context();
  const surveyor = new nng.SurveyorSocket(ctx, new nng.SocketOptions({ surveyTimeMs: 2000 }));
  const url = await surveyor.listen("tcp://127.0.0.1:0");
  const respondent = new nng.RespondentSocket(ctx);
  await respondent.dial(url);
  await until(() => surveyor.pipeCount > 0);

  const early = surveyor.context();
  assert.ok(early instanceof nng.SurveyContext);
  await early.send(bytes("early"));
  assert.equal(textOf(await respondent.recv()), "early");
  await respondent.send(bytes("here"));
  assert.equal(textOf(await early.recv()), "here");

  // A second survey is a second deadline, started now rather than when the
  // first one was sent.
  const late = surveyor.context();
  await late.send(bytes("late"));
  assert.equal(textOf(await respondent.recv()), "late");
  await assert.rejects(late.recv(), { kind: "ETIMEDOUT" });

  await ctx.shutdown();
});

scenario("a respondent answers on the context that received", async () => {
  const ctx = new nng.Context();
  const surveyor = new nng.SurveyorSocket(ctx, new nng.SocketOptions({ surveyTimeMs: 2000 }));
  const url = await surveyor.listen("tcp://127.0.0.1:0");
  const respondent = new nng.RespondentSocket(ctx);
  await respondent.dial(url);
  await until(() => surveyor.pipeCount > 0);

  await surveyor.send(bytes("question"));
  const answering = respondent.context();
  assert.ok(answering instanceof nng.ReplyContext);
  assert.equal(textOf(await answering.recv()), "question");
  await answering.send(bytes("answer"));
  assert.equal(textOf(await surveyor.recv()), "answer");

  await ctx.shutdown();
});

scenario("the implicit context is the one the socket's own send and recv use", async () => {
  const ctx = new nng.Context();
  const { server, client } = await pair(ctx);

  // A request sent on the socket is answered on the replier's implicit
  // context and read back on the requester's.
  await client.send(bytes("bare"));
  const replying = server.implicitContext();
  assert.ok(replying instanceof nng.ReplyContext);
  assert.equal(textOf(await replying.recv()), "bare");
  await replying.send(bytes("on the implicit context"));
  assert.equal(textOf(await client.implicitContext().recv()), "on the implicit context");

  await ctx.shutdown();
});
