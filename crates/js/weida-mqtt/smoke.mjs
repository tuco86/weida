// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, and run the values,
// the matcher, the refusals, a session and a context through it. With
// `full`: a connect to a closed port fails with a named MqttError rather
// than hanging, which takes the waiter and an operation's descriptor through
// the runtime; and a round trip against a scripted broker (CONNECT,
// SUBSCRIBE, one PUBLISH, DISCONNECT) where the runtime lets the script
// listen: under node and bun, and under deno only with --allow-net, which
// the contract's `deno run --allow-read --allow-env --allow-ffi` does not
// grant (the package needs none: its sockets are the library's).
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-mqtt: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import net from "node:net";
import process from "node:process";
import * as mqtt from "weida-mqtt";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || mqtt.version() !== expected) {
  throw new Error(`libweida_mqtt is ${mqtt.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fails(what, run, kind) {
  try {
    run();
  } catch (error) {
    if (error instanceof mqtt.MqttError && error.kind === kind) {
      return;
    }
    throw new Error(`${what} threw ${error}, not kind ${kind}`);
  }
  throw new Error(`${what} did not throw`);
}

// ---- in process ----

if (!mqtt.libraryPath()) {
  throw new Error("no library path");
}
if (!mqtt.matches("sport/#", "sport") || mqtt.matches("+", "/finance")) {
  throw new Error("the matcher disagrees with 4.7.1");
}
fails("an illegal filter", () => mqtt.checkTopicFilter("a/#/b"), "InvalidTopic");
fails("a Receive Maximum of 0", () => new mqtt.ConnectOptions({ receiveMaximum: 0 }), "Configuration");
const options = new mqtt.ConnectOptions({ clientId: "smoke", receiveMaximum: 7 });
const session = new mqtt.Session("smoke", options);
if (session.receiveMaximum !== 7 || !session.isEmpty || session.clientId !== "smoke") {
  throw new Error("the session does not hold its limits");
}
session.drop();
fails("a dropped session", () => session.inFlight, "Closed");
const message = new mqtt.Message("smoke/a", encoder.encode("x"), { qos: 2, userProperties: [["k", "v"]] });
if (!new mqtt.Subscription("$share/g/smoke/+", { qos: 1 }).shared || message.qos !== 2) {
  throw new Error("the values are not what was built");
}
const context = new mqtt.Context({ workerThreads: 1 });
const aborted = await context.connect("127.0.0.1:1883", options, { signal: AbortSignal.abort() }).then(
  () => false,
  (error) => error?.name === "AbortError",
);
if (!aborted) {
  throw new Error("an aborted connect started");
}

// ---- full: sockets ----

async function closedPort() {
  const refused = await context
    .connect("127.0.0.1:1", new mqtt.ConnectOptions({ clientId: "smoke-closed", connectTimeoutMs: 10_000 }))
    .then(
      () => null,
      (error) => error,
    );
  if (!(refused instanceof mqtt.MqttError) || !["Io", "Timeout"].includes(refused.kind)) {
    throw new Error(`a connect to a closed port ended with ${refused}`);
  }
}

/** A broker of one connection: CONNACK, SUBACK, one PUBLISH of `payload` on
 * `topic`, then it reads until the client goes. */
function scriptedBroker(topic, payload) {
  const string = (s) => {
    const b = encoder.encode(s);
    return [b.length >> 8, b.length & 0xff, ...b];
  };
  const packet = (first, body) => Uint8Array.from([first, body.length, ...body]);
  const seen = [];
  const server = net.createServer((socket) => {
    let buffer = new Uint8Array(0);
    socket.on("data", (chunk) => {
      buffer = Uint8Array.from([...buffer, ...chunk]);
      // Every packet the client sends here is shorter than 128 bytes.
      while (buffer.length >= 2 && buffer.length >= 2 + buffer[1]) {
        const kind = buffer[0] >> 4;
        const body = buffer.subarray(2, 2 + buffer[1]);
        buffer = buffer.subarray(2 + buffer[1]);
        seen.push(kind);
        if (kind === 1) {
          socket.write(packet(0x20, [0, 0, 0]));
        } else if (kind === 8) {
          socket.write(packet(0x90, [body[0], body[1], 0, 0]));
          socket.write(packet(0x30, [...string(topic), 0, ...payload]));
        }
      }
    });
    socket.on("error", () => {});
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({ server, seen, address: `127.0.0.1:${server.address().port}` }));
  });
}

async function roundTrip() {
  const { server, seen, address } = await scriptedBroker("smoke/t", encoder.encode("from the peer"));
  const { client, events } = await context.connect(
    address,
    new mqtt.ConnectOptions({ clientId: "smoke-1", connectTimeoutMs: 10_000 }),
  );
  const granted = await client.subscribe([new mqtt.Subscription("smoke/+")]);
  const delivery = await events.recv();
  if (granted[0] !== 0 || delivery.topic !== "smoke/t" || decoder.decode(delivery.payload) !== "from the peer") {
    throw new Error(`unexpected round trip: ${granted} ${delivery?.topic}`);
  }
  await client.disconnect();
  if ((await events.recv()) !== null) {
    throw new Error("the stream did not end with the disconnect");
  }
  server.close();
  if (seen[0] !== 1 || seen[1] !== 8) {
    throw new Error(`the broker saw ${seen}`);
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
context.drop();
console.log(`mqtt smoke: ok (${runtimeName}: ${done}) libweida_mqtt ${mqtt.version()} at ${mqtt.libraryPath()}`);
