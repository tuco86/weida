// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, run the values, the
// option table and the refusals through it, and a REQ/REP round trip and
// the pipe-event gate over inproc://, which takes the waiter and the
// descriptors of a try, an op and the pipe-event queue through the runtime.
// With `full`: the same over loopback TCP, both sides this package's (the
// sockets are the library's, so deno needs no --allow-net), a survey over
// it, and a dial to a closed port failing with a named NngError rather than
// hanging.
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-nng: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import process from "node:process";
import * as nng from "weida-nng";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || nng.version() !== expected) {
  throw new Error(`libweida_nng is ${nng.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fails(what, run, kind) {
  try {
    run();
  } catch (error) {
    if (error instanceof nng.NngError && error.kind === kind) {
      return;
    }
    throw new Error(`${what} threw ${error}, not kind ${kind}`);
  }
  throw new Error(`${what} did not throw`);
}

/** A REQ/REP round trip with the replier's pipes gated: the dial is
 * awaited while the gate's loop answers its question. */
async function roundTrip(context, url) {
  const server = new nng.RepSocket(context);
  const client = new nng.ReqSocket(context);
  const events = server.pipeEvents();
  const bound = await server.listen(url);
  const gate = (async () => {
    for await (const event of events) {
      if (event.kind === "addPre") {
        event.accept();
      }
    }
  })();
  await client.dial(bound);
  await client.send(encoder.encode("ping"));
  const request = decoder.decode(await server.recv());
  await server.send(encoder.encode(`re:${request}`));
  const reply = decoder.decode(await client.recv());
  if (reply !== "re:ping" || server.pipes()[0]?.peer !== "req") {
    throw new Error(`unexpected round trip over ${bound}: ${reply}`);
  }
  events.close();
  await gate;
  client.drop();
  server.drop();
}

// ---- in process ----

if (!nng.libraryPath()) {
  throw new Error("no library path");
}
if (nng.OPTIONS.length !== 50 || !nng.option("NNG_OPT_RECVMAXSZ").honoured) {
  throw new Error("the option table is not the library's");
}
fails("a max_ttl of 0", () => new nng.SocketOptions({ maxTtl: 0 }), "EINVAL");
fails("the ambient reactor", () => nng.Context.current(), "ESTATE");
const options = new nng.SocketOptions({ recvMaxSize: 4096, sendTimeoutMs: 1500 });
if (options.recvMaxSize !== 4096 || options.sendTimeoutMs !== 1500 || options.maxPipes !== nng.DEFAULT_MAX_PIPES) {
  throw new Error("the options do not read back");
}
const context = new nng.Context({ workerThreads: 1 });
fails("a send depth on REQ", () => new nng.ReqSocket(context, new nng.SocketOptions({ sendDepth: 4 })), "ENOTSUP");
await roundTrip(context, "inproc://smoke");
const idle = new nng.PullSocket(context);
const aborted = await idle.recv({ signal: AbortSignal.abort() }).then(
  () => false,
  (error) => error?.name === "AbortError",
);
idle.drop();
if (!aborted) {
  throw new Error("an aborted receive started");
}

// ---- full: sockets ----

async function survey() {
  const surveyor = new nng.SurveyorSocket(context, new nng.SocketOptions({ surveyTimeMs: 10_000 }));
  const respondent = new nng.RespondentSocket(context);
  await respondent.dial(await surveyor.listen("tcp://127.0.0.1:0"));
  while (surveyor.pipeCount === 0) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  await surveyor.send(encoder.encode("who is there"));
  await respondent.recv();
  await respondent.send(encoder.encode("here"));
  if (decoder.decode(await surveyor.recv()) !== "here") {
    throw new Error("the survey was not answered");
  }
  surveyor.drop();
  respondent.drop();
}

/** Nothing listens on port 1 of loopback. */
async function closedPort() {
  const pusher = new nng.PushSocket(context);
  const refused = await pusher.dial("tcp://127.0.0.1:1").then(
    () => null,
    (error) => error,
  );
  pusher.drop();
  if (!(refused instanceof nng.NngError) || !["ECONNREFUSED", "ETIMEDOUT"].includes(refused.kind)) {
    throw new Error(`a dial to a closed port ended with ${refused}`);
  }
}

let done = "in process";
if (mode === "full") {
  await roundTrip(context, "tcp://127.0.0.1:0");
  await survey();
  await closedPort();
  done = "a round trip, a survey and a closed port over loopback";
}
const outstanding = await context.shutdown();
console.log(
  `nng smoke: ok (${runtimeName}: ${done}; ${outstanding} sockets outlived the shutdown) libweida_nng ${nng.version()} at ${nng.libraryPath()}`,
);
