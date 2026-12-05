# weida-zmq

ZeroMQ (ZMTP 3.1) for Node, Bun and Deno, with no libzmq: one Node-API addon over `libweida_zmq`,
the C ABI of the Rust [weida](https://weida.doodleshnookie.net/) ZeroMQ library, with an ES module
and TypeScript types on top. It has the eleven stable socket types over `tcp://`, `ipc://` and
`inproc://`, PLAIN and CURVE with a ZAP handler written as an ordinary socket, monitors, proxies,
and every one of libzmq's options by its own name, honoured or refused where it is set. It speaks
to libzmq in both roles of every pattern.

## Install

```sh
npm install weida-zmq
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`.
With `weida-native-full` installed at the same version, it and `weida` share one native library
(`weida/zmq` is this package).

## Example

```js
import * as zmq from "weida-zmq";

const encoder = new TextEncoder();
const context = new zmq.Context();
const server = new zmq.RepSocket(context);
const client = new zmq.ReqSocket(context);
const endpoint = await server.bind("tcp://127.0.0.1:0"); // the port the kernel chose
await client.connect(endpoint);

await client.send(encoder.encode("Hello"));
const request = await server.recv(); // a Multipart: request.frames, request.at(0)
await server.send(encoder.encode("World"));
const reply = await client.recv({ timeoutMs: 1000 });

const options = new zmq.SocketOptions();
options.set("ZMQ_RCVTIMEO", 250); // libzmq's names and units, refused here if refused at all
const sink = new zmq.PullSocket(context, options);

await context.shutdown();
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`; a receive and a blocking send also take `timeoutMs`. One class per socket type, so
a PUB has no `recv`. Durations are milliseconds. Failures are one class, `ZmqError`, to branch on
by `error.kind`, libzmq's errno name (`"EAGAIN"`, `"EFSM"`, `"EHOSTUNREACH"`, ...).

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/zmq-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-zmq`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
