# weida-nng

nanomsg/NNG's Scalability Protocols for Node, Bun and Deno: one Node-API addon over
`libweida_nng`, the C ABI of the Rust [weida](https://weida.doodleshnookie.net/) SP library, with
an ES module and TypeScript types on top. Eleven socket types (REQ/REP, PUSH/PULL, PUB/SUB, PAIR
v0 and v1, SURVEYOR/RESPONDENT, BUS) over `tcp://`, `tls+tcp://`, `ipc://` and `inproc://`, contexts
for parallel transactions, raw sockets and `device` for forwarders, and a pipe-event stream that
admits or rejects a connection before it becomes a pipe. It speaks the wire protocol of the NNG C
library and is tested against it.

## Install

```sh
npm install weida-nng
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`.
With `weida-native-full` installed at the same version, it and `weida` share one native library
(`weida/nng` is this package).

## Example

```js
import * as nng from "weida-nng";

const context = new nng.Context();
const server = new nng.RepSocket(context);
const client = new nng.ReqSocket(context);
const url = await server.listen("tcp://127.0.0.1:0"); // the port it got
await client.dial(url);

await client.send(new TextEncoder().encode("Hello"));
console.log(new TextDecoder().decode(await server.recv())); // Hello
await server.send(new TextEncoder().encode("World"));
console.log(new TextDecoder().decode(await client.recv())); // World

await context.shutdown();
```

Admitting connections: iterate a socket's pipe events while the dial or listen that needs them
is awaited.

```js
const events = server.pipeEvents();
(async () => {
  for await (const event of events) {
    if (event.kind === "addPre") {
      event.pipe.uid === allowed ? event.accept() : event.reject("not on the list");
    }
  }
})();
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`, so `AbortSignal.timeout(ms)` is a deadline of the caller's own beside the socket's
`recvTimeoutMs` and `sendTimeoutMs`; an aborted receive loses nothing. Durations are
milliseconds, bodies are Uint8Arrays. Failures are one class, `NngError`, to branch on by
`error.kind`, NNG's errno (`"ESTATE"`, `"ETIMEDOUT"`, `"EPEERAUTH"`, ...), or `error.code`
(`"WEIDA_NNG_ESTATE"`).

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nng-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-nng`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
