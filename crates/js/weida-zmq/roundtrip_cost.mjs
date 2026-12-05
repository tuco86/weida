// What a REQ/REP round trip costs from JavaScript, against the Rust one.
//
// The same shape as crates/zmq/weida-zmq/examples/roundtrip_cost.rs and the
// Python package's roundtrip_cost.py: one request out, one reply back, over
// `inproc://` and over loopback `tcp://`, at an empty payload and at 1 KiB,
// the median of 2000 round trips, so the medians are comparable and the
// difference is the language boundary rather than the measurement. The
// numbers are in docs/libraries/zmq-js.md section 8.1.
//
//     node crates/js/weida-zmq/roundtrip_cost.mjs     (after build.sh)
//     bun crates/js/weida-zmq/roundtrip_cost.mjs
//     deno run --allow-read --allow-env --allow-ffi crates/js/weida-zmq/roundtrip_cost.mjs
import * as zmq from "./lib/index.js";

const ROUNDS = 2000;
const SIZES = [0, 1024];

function median(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
}

async function roundTrips(transport, size) {
  const context = new zmq.Context({ workerThreads: 2 });
  const server = new zmq.RepSocket(context);
  const client = new zmq.ReqSocket(context);
  await client.connect(await server.bind(transport === "inproc" ? "inproc://cost" : "tcp://127.0.0.1:0"));
  const payload = new Uint8Array(size);
  const samples = [];
  for (let n = 0; n < ROUNDS; n++) {
    const started = performance.now();
    await client.send(payload);
    const request = await server.recv();
    await server.send(request);
    await client.recv();
    samples.push((performance.now() - started) * 1e6);
  }
  server.drop();
  client.drop();
  await context.shutdown();
  context.drop();
  return median(samples);
}

const runtime = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
console.log(`${"case".padEnd(28)} ${"median (ns)".padStart(14)}`);
for (const transport of ["inproc", "tcp"]) {
  for (const size of SIZES) {
    const ns = await roundTrips(transport, size);
    console.log(`${`weida-zmq ${runtime} ${transport}/${size}`.padEnd(28)} ${ns.toFixed(0).padStart(14)}`);
  }
}
