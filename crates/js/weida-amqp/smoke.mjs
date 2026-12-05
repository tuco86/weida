// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, and run the values,
// the codec, the refusals and an aborted connect through it. With `full`: a
// connect to a closed port fails with a named AmqpError rather than
// hanging, which takes the waiter and an operation's descriptor through the
// runtime; and a send awaited to its outcome against a scripted peer (open,
// begin, attach, flow, transfer, disposition, close) where the runtime lets
// the script listen: under node and bun, and under deno only with
// --allow-net, which the contract's `deno run --allow-read --allow-env
// --allow-ffi` does not grant (the package needs none: its sockets are the
// library's).
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-amqp: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import net from "node:net";
import process from "node:process";
import * as amqp from "weida-amqp";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || amqp.version() !== expected) {
  throw new Error(`libweida_amqp is ${amqp.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();

async function fails(what, run, kind) {
  try {
    await run();
  } catch (error) {
    if (error instanceof amqp.AmqpError && error.kind === kind) {
      return;
    }
    throw new Error(`${what} threw ${error}, not kind ${kind}`);
  }
  throw new Error(`${what} did not throw`);
}

// ---- in process ----

if (!amqp.libraryPath()) {
  throw new Error("no library path");
}
const message = new amqp.Message(encoder.encode("x"), {
  durable: true,
  subject: "smoke",
  applicationProperties: { n: 1 },
  messageAnnotations: { "x-opt": new amqp.AmqpSymbol("s") },
});
const read = amqp.decodeMessage(message.encode());
if (read.header.durable !== true || read.properties.subject !== "smoke" || read.applicationProperties.n !== 1) {
  throw new Error("the message does not decode to what was built");
}
const source = new amqp.Source("q", { durable: "configuration", outcomes: ["amqp:accepted:list"] });
if (amqp.Source.decode(source.encode()).durable !== "configuration") {
  throw new Error("the source does not decode to what was built");
}
if (amqp.decode(amqp.encode([1, "two", null]))[1] !== "two") {
  throw new Error("the codec does not round trip");
}
await fails("a frame size below the minimum", () => amqp.connect("127.0.0.1", 1, { maxFrameSize: 511 }), "Configuration");
await fails(
  "two sasl mechanisms",
  () => amqp.connect("127.0.0.1", 1, { saslAnonymous: true, saslUser: "u", saslPassword: "p" }),
  "Configuration",
);
const aborted = await amqp.connect("127.0.0.1", 1, { signal: AbortSignal.abort() }).then(
  () => false,
  (error) => error?.name === "AbortError",
);
if (!aborted) {
  throw new Error("an aborted connect started");
}

// ---- full: sockets ----

async function closedPort() {
  const refused = await amqp.connect("127.0.0.1", 1, { handshakeTimeoutMs: 10_000 }).then(
    () => null,
    (error) => error,
  );
  if (!(refused instanceof amqp.AmqpError) || !["Io", "HandshakeTimeout"].includes(refused.kind)) {
    throw new Error(`a connect to a closed port ended with ${refused}`);
  }
}

// The scripted peer: a performative is `0x00 0x53 <code>` and a list32.
const u32 = (n) => [(n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff];
const uint = (n) => [0x70, ...u32(n)];
const string = (s) => {
  const b = encoder.encode(s);
  return [0xa1, b.length, ...b];
};
const list = (...items) => {
  const body = items.flat();
  return [0xd0, ...u32(body.length + 4), ...u32(items.length), ...body];
};
const performative = (code, ...items) => [0x00, 0x53, code, ...list(...items)];
const frame = (channel, body) =>
  Uint8Array.from([...u32(8 + body.length), 2, 0, channel >> 8, channel & 0xff, ...body]);
const HEADER = [0x41, 0x4d, 0x51, 0x50, 0, 1, 0, 0];

/** The name an attach's body starts with: list8 or list32, then a str8. */
function attachName(body) {
  const at = body[3] === 0xc0 ? 6 : 12;
  return new TextDecoder().decode(body.subarray(at + 2, at + 2 + body[at + 1]));
}

/** A peer of one connection that answers open, begin and an attach as the
 * receiver, grants one credit, accepts the one transfer and answers the
 * close; `seen` are the performative codes it read. */
function scriptedPeer() {
  const seen = [];
  const server = net.createServer((socket) => {
    let buffer = new Uint8Array(0);
    let greeted = false;
    socket.on("data", (chunk) => {
      buffer = Uint8Array.from([...buffer, ...chunk]);
      if (!greeted && buffer.length >= 8) {
        buffer = buffer.subarray(8);
        greeted = true;
        socket.write(Uint8Array.from(HEADER));
      }
      while (greeted && buffer.length >= 8) {
        const size = ((buffer[0] << 24) | (buffer[1] << 16) | (buffer[2] << 8) | buffer[3]) >>> 0;
        if (buffer.length < size) {
          break;
        }
        const body = buffer.subarray(8, size);
        buffer = buffer.subarray(size);
        if (body.length === 0) {
          continue;
        }
        const code = body[2];
        seen.push(code);
        if (code === 0x10) {
          socket.write(frame(0, performative(0x10, string("smoke-peer"), [0x40], uint(65536), [0x60, 0, 15])));
        } else if (code === 0x11) {
          socket.write(frame(0, performative(0x11, [0x60, 0, 0], uint(0), uint(400), uint(400), uint(255))));
        } else if (code === 0x12) {
          const terminus = (d) => [0x00, 0x53, d, ...list(string("q"))];
          socket.write(
            frame(
              0,
              performative(0x12, string(attachName(body)), uint(0), [0x41], [0x50, 2], [0x50, 0], terminus(0x28), terminus(0x29)),
            ),
          );
          const flow = [uint(0), uint(400), uint(0), uint(400), uint(0), uint(0), uint(1), uint(0), [0x42], [0x42]];
          socket.write(frame(0, performative(0x13, ...flow)));
        } else if (code === 0x14) {
          socket.write(frame(0, performative(0x15, [0x41], uint(0), [0x40], [0x41], [0x00, 0x53, 0x24, 0x45])));
        } else if (code === 0x18) {
          socket.write(frame(0, performative(0x18, [0x40])));
        }
      }
    });
    socket.on("error", () => {});
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({ server, seen, port: server.address().port }));
  });
}

async function roundTrip() {
  const { server, seen, port } = await scriptedPeer();
  const connection = await amqp.connect("127.0.0.1", port, { handshakeTimeoutMs: 10_000 });
  const session = await connection.begin();
  const sender = await session.attach("smoke", "sender", "q");
  const outcome = await sender.send(encoder.encode("from the smoke"));
  if (outcome?.name !== "accepted") {
    throw new Error(`the send ended with ${outcome}`);
  }
  await connection.close();
  server.close();
  // open, begin, attach, transfer, close: the flow is the peer's.
  for (const code of [0x10, 0x11, 0x12, 0x14, 0x18]) {
    if (!seen.includes(code)) {
      throw new Error(`the peer did not see 0x${code.toString(16)}: ${seen}`);
    }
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
console.log(`amqp smoke: ok (${runtimeName}: ${done}) libweida_amqp ${amqp.version()} at ${amqp.libraryPath()}`);
