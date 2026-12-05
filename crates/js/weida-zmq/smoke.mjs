// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, and run the option
// table, the values, the refusals, the sends that answer without a peer, a
// context and a split (the one call the addon runs as async work on the
// runtime's thread pool) through it. With `full`: a REQ/REP round trip over
// loopback tcp://, a receive that times out, and the monitor's events, which
// take the waiter and the descriptors of a socket, an op and a monitor
// through the runtime. The sockets are the library's, so deno runs all of
// it with the contract's `--allow-read --allow-env --allow-ffi`.
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-zmq: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import process from "node:process";
import * as zmq from "weida-zmq";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || zmq.version() !== expected) {
  throw new Error(`libweida_zmq is ${zmq.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fails(what, run, kind) {
  try {
    run();
  } catch (error) {
    if (error instanceof zmq.ZmqError && error.kind === kind) {
      return;
    }
    throw new Error(`${what} threw ${error}, not kind ${kind}`);
  }
  throw new Error(`${what} did not throw`);
}

// ---- in process ----

if (!zmq.libraryPath()) {
  throw new Error("no library path");
}
if (zmq.OPTIONS.length !== 98 || !zmq.option("ZMQ_SNDHWM").honoured) {
  throw new Error("the option table is not the library's");
}
fails("a refused option", () => new zmq.SocketOptions().set("ZMQ_TOS", 1), "EINVAL");
fails("an empty message", () => new zmq.Multipart(), "EINVAL");
const { publicKey, secretKey } = zmq.curveKeypair();
if (!secretKey.publicKey().equals(publicKey) || !new zmq.CurveKey(publicKey.z85).equals(publicKey)) {
  throw new Error("the CURVE keys do not round-trip");
}
const context = new zmq.Context({ workerThreads: 1 });
const options = new zmq.SocketOptions();
options.set("ZMQ_SNDHWM", 10);
const push = new zmq.PushSocket(context, options);
fails("a send with no peer under ZMQ_DONTWAIT", () => push.sendNowait(encoder.encode("x")), "EAGAIN");
const pub = new zmq.PubSocket(context);
const published = pub.sendNowait([encoder.encode("topic"), encoder.encode("x")]);
if (published.delivered !== 0) {
  throw new Error("a publish with no subscriber reached one");
}
pub.drop();
const [send, recv] = await new zmq.DealerSocket(context).split();
if (!(send instanceof zmq.DealerSend) || !(recv instanceof zmq.DealerRecv)) {
  throw new Error("the split did not make the halves");
}
send.drop();
recv.drop();
push.drop();

// ---- full: sockets ----

async function roundTrip() {
  const server = new zmq.RepSocket(context);
  const client = new zmq.ReqSocket(context);
  const events = await server.monitor();
  const endpoint = await server.bind("tcp://127.0.0.1:0");
  await client.connect(endpoint);
  await client.send(encoder.encode("smoke"));
  const request = await server.recv();
  await server.send([encoder.encode(`${decoder.decode(request.at(0))} back`)]);
  const reply = await client.recv();
  if (decoder.decode(reply.at(0)) !== "smoke back") {
    throw new Error(`unexpected reply ${reply}`);
  }
  const timedOut = await client.recv({ timeoutMs: 50 }).then(
    () => null,
    (error) => error,
  );
  if (!(timedOut instanceof zmq.ZmqError) || timedOut.kind !== "EFSM") {
    throw new Error(`a REQ that already has its reply received ${timedOut}, not EFSM`);
  }
  const sink = new zmq.PullSocket(context);
  await sink.bind("inproc://smoke-timeout");
  const expired = await sink.recv({ timeoutMs: 50 }).then(
    () => null,
    (error) => error,
  );
  if (!(expired instanceof zmq.ZmqError) || expired.kind !== "EAGAIN" || !expired.expired) {
    throw new Error(`a receive's timeout ended with ${expired}`);
  }
  const seen = new Set();
  for await (const event of events) {
    seen.add(event.name);
    if (seen.has("LISTENING") && seen.has("HANDSHAKE_SUCCEEDED")) {
      break;
    }
  }
  for (const socket of [server, client, sink, events]) {
    socket.drop();
  }
}

let done = "in process";
if (mode === "full") {
  await roundTrip();
  done = "in process, a tcp:// round trip, a timeout and the monitor";
}
const outstanding = await context.shutdown();
context.drop();
console.log(
  `zmq smoke: ok (${runtimeName}: ${done}; ${outstanding} sockets outstanding at shutdown) libweida_zmq ${zmq.version()} at ${zmq.libraryPath()}`,
);
