// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, and run the subject
// helpers, the refusals of a connect that dials nothing, the values and the
// error kinds through it. With `full`: a connect to a closed port fails with
// a named NatsError rather than hanging, which takes the waiter and an
// operation's descriptor through the runtime; and a round trip against a
// scripted server (INFO, CONNECT, PING, SUB, PUB, one MSG) where the runtime
// lets the script listen: under node and bun, and under deno only with
// --allow-net, which the contract's `deno run --allow-read --allow-env
// --allow-ffi` does not grant (the package needs none: its sockets are the
// library's).
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-nats: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import net from "node:net";
import process from "node:process";
import * as nats from "weida-nats";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || nats.version() !== expected) {
  throw new Error(`libweida_nats is ${nats.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fails(what, run, kind) {
  try {
    run();
  } catch (error) {
    if (error instanceof nats.NatsError && error.kind === kind) {
      return;
    }
    throw new Error(`${what} threw ${error}, not kind ${kind}`);
  }
  throw new Error(`${what} did not throw`);
}

async function rejects(what, promise, check) {
  const outcome = await promise.then(
    () => null,
    (error) => error,
  );
  if (outcome === null || !check(outcome)) {
    throw new Error(`${what} ended with ${outcome}`);
  }
}

// ---- in process ----

if (!nats.libraryPath()) {
  throw new Error("no library path");
}
if (!nats.matches("orders.>", "orders.eu.created") || nats.matches("orders.*", "orders.eu.created")) {
  throw new Error("the matcher disagrees with the server's rule");
}
fails("an empty token", () => nats.checkPublishSubject("a..b"), "InvalidSubject");
fails("a misplaced >", () => nats.checkSubscribeSubject("orders.>.created"), "InvalidSubject");
if (nats.NO_RESPONDERS !== 503 || nats.DEFAULT_PORT !== 4222 || nats.RefusalKind.of(0) !== "permissionViolation") {
  throw new Error("the constants are not the header's");
}
const tls = new nats.TlsConfig({ verify: false, serverName: "localhost" });
if (!Object.isFrozen(tls) || tls.verify !== false) {
  throw new Error("the TLS terms are not what was built");
}
await rejects("an unknown option", nats.connect("127.0.0.1", 1, { pingIntervallMs: 5 }), (e) => e.kind === "Configuration");
await rejects("an unbounded queue", nats.connect("127.0.0.1", 1, { subscriptionQueue: 2 ** 62 }), (e) => e.kind === "Configuration");
await rejects("the ambient reactor", nats.Connection.connectCurrent("127.0.0.1", 1), (e) => e.kind === "Runtime");
await rejects(
  "an aborted connect",
  nats.connect("127.0.0.1", 1, { signal: AbortSignal.abort() }),
  (e) => e?.name === "AbortError",
);

// ---- full: sockets ----

async function closedPort() {
  await rejects(
    "a connect to a closed port",
    nats.connect("127.0.0.1", 1, { handshakeTimeoutMs: 10_000 }),
    (e) => e instanceof nats.NatsError && ["Io", "HandshakeTimeout"].includes(e.kind),
  );
}

/** A server of one connection: INFO, PONG for every PING, and for a PUB one
 * MSG to the subscription of the same subject. */
function scriptedServer() {
  const seen = [];
  const server = net.createServer((socket) => {
    const subscriptions = new Map();
    let buffer = "";
    socket.write(`INFO ${JSON.stringify({ server_id: "SMOKE", proto: 1, max_payload: 1024, headers: true })}\r\n`);
    socket.on("data", (chunk) => {
      buffer += decoder.decode(chunk);
      for (let at = buffer.indexOf("\r\n"); at >= 0; at = buffer.indexOf("\r\n")) {
        const [verb, ...args] = buffer.slice(0, at).split(" ");
        if (verb === "PUB") {
          const size = Number(args.at(-1));
          if (buffer.length < at + 2 + size + 2) {
            return;
          }
          const payload = buffer.slice(at + 2, at + 2 + size);
          buffer = buffer.slice(at + 2 + size + 2);
          seen.push(verb);
          socket.write(`MSG ${args[0]} ${subscriptions.get(args[0])} ${payload.length}\r\n${payload}\r\n`);
          continue;
        }
        buffer = buffer.slice(at + 2);
        seen.push(verb);
        if (verb === "PING") {
          socket.write("PONG\r\n");
        } else if (verb === "SUB") {
          subscriptions.set(args[0], args.at(-1));
        }
      }
    });
    socket.on("error", () => {});
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({ server, seen })));
}

async function roundTrip() {
  const { server, seen } = await scriptedServer();
  const conn = await nats.connect("127.0.0.1", server.address().port, { handshakeTimeoutMs: 10_000 });
  const orders = await conn.subscribe("smoke.t");
  await conn.publish("smoke.t", encoder.encode("from the peer"));
  const message = await orders.next();
  if (message.subjectStr !== "smoke.t" || decoder.decode(message.payload) !== "from the peer") {
    throw new Error(`unexpected round trip: ${message?.subjectStr}`);
  }
  await conn.close();
  if ((await orders.next()) !== null) {
    throw new Error("the subscription did not end with the connection");
  }
  server.close();
  if (seen.join(" ") !== "CONNECT PING SUB PUB") {
    throw new Error(`the server saw ${seen.join(" ")}`);
  }
}

let done = "in process";
if (mode === "full") {
  await closedPort();
  const listen = globalThis.Deno ? Deno.permissions.querySync({ name: "net" }).state === "granted" : true;
  if (listen) {
    await roundTrip();
    done = "a closed port and a round trip";
  } else {
    done = "a closed port; the round trip needs --allow-net, which this run does not grant";
  }
}
console.log(`nats smoke: ok (${runtimeName}: ${done}) libweida_nats ${nats.version()} at ${nats.libraryPath()}`);
