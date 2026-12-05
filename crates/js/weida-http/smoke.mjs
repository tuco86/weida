// What the package must do under each runtime (the package contract of
// crates/js/shared/README.md). Without an argument, with no socket: load
// the addon and its library at the workspace version, and run the values,
// the refusals and a client's request the library refuses before it
// connects through it. With `full`: a request to a closed port fails with a
// named HttpError rather than hanging, which takes the waiter and an
// operation's descriptor through the runtime; and a round trip of the
// package's own client and server on loopback: a request body echoed, a
// response streamed with a trailer. Both sides are the library's sockets,
// so deno runs it with the contract's permissions.
//
// Usage: node smoke.mjs [full]
//        bun smoke.mjs [full]
//        deno run --allow-read --allow-env --allow-ffi smoke.mjs [full]
//
// It imports the package by its name, weida-http: in this directory that is
// the package itself, in package.mjs's fresh project the installed tarball.
import process from "node:process";
import * as http from "weida-http";

const runtimeName = globalThis.Deno ? "deno" : globalThis.Bun ? "bun" : "node";
const mode = (globalThis.Deno ? Deno.args : process.argv.slice(2))[0];
if (mode !== undefined && mode !== "full") {
  throw new Error("usage: smoke.mjs [full]");
}
const expected = process.env.WEIDA_WORKSPACE_VERSION;
if (!expected || http.version() !== expected) {
  throw new Error(`libweida_http is ${http.version()}, the workspace ${expected}`);
}
const encoder = new TextEncoder();
const decoder = new TextDecoder();

function fails(what, run, kind) {
  try {
    run();
  } catch (error) {
    if (error instanceof http.HttpError && error.kind === kind) {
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

if (!http.libraryPath()) {
  throw new Error("no library path");
}
const fields = new http.Fields([
  ["Set-Cookie", "a=1"],
  ["set-cookie", "b=2"],
]);
if (fields.getAll("SET-COOKIE").join() !== "a=1,b=2") {
  throw new Error("the fields lost a repeated name");
}
if (!http.Status.isSuccess(http.Status.OK) || !http.Status.isRedirection(301) || http.Method.GET !== "GET") {
  throw new Error("the statuses or methods are not HTTP's");
}
const url = new http.Url("https://[::1]:8443/a?b=1");
if (url.scheme !== "https" || url.host !== "::1" || url.port !== 8443 || url.pathAndQuery !== "/a?b=1") {
  throw new Error(`the URL reads back as ${JSON.stringify(url)}`);
}
fails("an ftp URL", () => new http.Url("ftp://example.test/"), "InvalidUrl");
fails("a window of 0", () => new http.ClientOptions({ streamWindow: 0 }), "Configuration");
fails("a header the wire cannot carry", () => fields.add("bad name", "x"), "EncodeError");
const context = new http.Context({ workerThreads: 1 });
const client = new http.Client(null, { context });
await rejects("a CONNECT", client.request("CONNECT", "http://127.0.0.1:1/"), (error) => error.condition === "CONNECT");
await rejects(
  "an aborted request",
  client.request("GET", "http://127.0.0.1:1/", { signal: AbortSignal.abort() }),
  (error) => error?.name === "AbortError",
);

// ---- full: sockets ----

async function closedPort() {
  const quick = new http.Client(new http.ClientOptions({ connectTimeoutMs: 10_000 }), { context });
  await rejects("a request to a closed port", quick.request("GET", "http://127.0.0.1:1/"), (error) =>
    ["Io", "Timeout"].includes(error.kind),
  );
  quick.drop();
}

async function roundTrip() {
  const server = new http.Server(null, { context });
  const address = await server.bindTcp("127.0.0.1:0");
  const serving = (async () => {
    for await (const exchange of server) {
      if (exchange.path === "/echo") {
        const body = await exchange.read(1024);
        await exchange.respond(200, { headers: { "x-seen": exchange.authority }, body });
      } else {
        const writer = await exchange.respondStream(200);
        await writer.write(encoder.encode("hello "));
        await writer.write(encoder.encode(exchange.path));
        await writer.finish({ trailers: { "x-end": "done" } });
      }
      exchange.drop();
    }
  })();
  const base = `http://127.0.0.1:${address.port}`;
  const echoed = await client.request("POST", `${base}/echo`, { body: encoder.encode("ping") });
  const echo = decoder.decode(await echoed.read(1024));
  if (echoed.status !== 200 || echo !== "ping" || echoed.headers.get("x-seen") !== `127.0.0.1:${address.port}`) {
    throw new Error(`unexpected echo: ${echoed.status} ${echo}`);
  }
  const streamed = await client.request("GET", `${base}/world`);
  const parts = [];
  for await (const chunk of streamed) {
    parts.push(decoder.decode(chunk));
  }
  if (parts.join("") !== "hello /world" || streamed.trailers.get("x-end") !== "done" || streamed.version !== "HTTP/1.1") {
    throw new Error(`unexpected stream: ${parts.join("")}`);
  }
  await server.close();
  await serving;
  server.drop();
}

let done = "in process";
if (mode === "full") {
  await closedPort();
  await roundTrip();
  done = "a closed port and a round trip";
}
client.drop();
context.drop();
console.log(`http smoke: ok (${runtimeName}: ${done}) libweida_http ${http.version()} at ${http.libraryPath()}`);
