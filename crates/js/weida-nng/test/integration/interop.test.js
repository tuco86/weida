// Interop: this package against the NNG C library, in both roles. The peer
// is pynng, which bundles and builds the NNG C library itself, run as a
// subprocess (pynng-peer.py) through `uv run --offline --no-project --with
// pynng`: the reference implementation on the wire, the same peer the Python
// package's tests/integration/test_interop.py measures against. Its version
// is asserted rather than assumed.
//
// `--offline` keeps the suite off the network: pynng comes from uv's cache,
// which `uv run --no-project --with pynng python -c "import pynng"` fills.
// Where uv or a cached pynng is absent (the CI, decision of the plan README
// section 5, answer 4), every test here skips with that command.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:net";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import * as nng from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";
import { bytes, textOf } from "./helpers.js";

const script = fileURLToPath(new URL("pynng-peer.py", import.meta.url));
const UV = ["run", "--offline", "--no-project", "--with", "pynng", "python", script];

function probe() {
  const result = spawnSync("uv", [...UV, "version"], { encoding: "utf8" });
  if (result.error || result.status !== 0) {
    return null;
  }
  return result.stdout.trim();
}

const versions = probe();
const skip =
  versions === null &&
  'pynng is absent from uv\'s cache (or uv is): fill it with uv run --no-project --with pynng python -c "import pynng"';

/** The C library's side of one scenario: its lines, and its end. */
function peer(name, url) {
  const child = spawn("uv", [...UV, name, url], { stdio: ["pipe", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });
  const exited = new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`the peer ${name} exited with ${code}: ${stderr}`))));
  });
  // Rejects when the peer fails, never resolves: a wait of this package
  // raced against it ends with the peer's failure instead of waiting on.
  const failed = exited.then(() => new Promise(() => {}));
  failed.catch(() => {});
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  return {
    async line() {
      const { value, done } = await lines.next();
      if (done) {
        await exited;
        throw new Error(`the peer ${name} said nothing more: ${stderr}`);
      }
      return value;
    },
    /** `promise`, or the peer's failure if that comes first. */
    during(promise) {
      return Promise.race([promise, failed]);
    },
    /** Ends the peer's input (it closes its socket) and waits for it. */
    finish() {
      child.stdin.end();
      return exited;
    },
  };
}

/** A loopback address nobody is listening on, released before it is used:
 * the C library's listeners take a concrete port. */
function freeUrl() {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address();
      server.close(() => resolve(`tcp://127.0.0.1:${port}`));
    });
  });
}

scenario("the c library is the one this test claims", { skip }, async () => {
  const [pynng, c] = versions.split(" ");
  assert.match(c, /^1\./, `an NNG 1.x C library, not ${c}`);
  assert.ok(pynng);
});

scenario("a request from the c library is answered by this package", { skip }, async () => {
  // This package bound, NNG dialling.
  const ctx = new nng.Context();
  const server = new nng.RepSocket(ctx);
  const url = await server.listen("tcp://127.0.0.1:0");
  const c = peer("req-dial", url);
  assert.equal(textOf(await c.during(server.recv())), "from C");
  await server.send(bytes("from JavaScript"));
  assert.equal(await c.line(), "from JavaScript");
  await c.finish();
  await ctx.shutdown();
});

scenario("a request from this package is answered by the c library", { skip }, async () => {
  // NNG bound, this package dialling.
  const ctx = new nng.Context();
  const url = await freeUrl();
  const c = peer("rep-listen", url);
  assert.equal(await c.line(), "ready");
  const client = new nng.ReqSocket(ctx);
  await client.dial(url);
  await client.send(bytes("ping"));
  assert.equal(textOf(await c.during(client.recv())), "re:ping");
  await c.finish();
  await ctx.shutdown();
});

scenario("a publication from the c library is filtered by this subscriber", { skip }, async () => {
  const ctx = new nng.Context();
  const url = await freeUrl();
  const c = peer("pub-listen", url);
  assert.equal(await c.line(), "ready");
  const subscriber = new nng.SubSocket(ctx, new nng.SocketOptions({ subscribe: bytes("weather.") }));
  await subscriber.dial(url);
  // The peer publishes once it has the pipe: "sports.result", then
  // "weather.rain".
  assert.equal(textOf(await c.during(subscriber.recv())), "weather.rain");
  assert.equal(subscriber.discarded, 1);
  await c.finish();
  await ctx.shutdown();
});

scenario("work pushed by this package is pulled by the c library", { skip }, async () => {
  const ctx = new nng.Context();
  const url = await freeUrl();
  const c = peer("pull-listen", url);
  assert.equal(await c.line(), "ready");
  const pusher = new nng.PushSocket(ctx);
  await pusher.dial(url);
  await pusher.send(bytes("task"));
  assert.equal(await c.line(), "task");
  await c.finish();
  await ctx.shutdown();
});

scenario("a survey from the c library is answered by this respondent", { skip }, async () => {
  const ctx = new nng.Context();
  const url = await freeUrl();
  const c = peer("surveyor-listen", url);
  assert.equal(await c.line(), "ready");
  const respondent = new nng.RespondentSocket(ctx);
  await respondent.dial(url);
  assert.equal(textOf(await c.during(respondent.recv())), "who is there");
  await respondent.send(bytes("here"));
  assert.equal(await c.line(), "here");
  await c.finish();
  await ctx.shutdown();
});
