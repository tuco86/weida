# weida-nats

A Core NATS client for Node, Bun and Deno: one Node-API addon over `libweida_nats`, the C ABI of
the Rust [weida](https://weida.doodleshnookie.net/) NATS client, with an ES module and TypeScript
types on top. It connects over TCP or TLS, publishes with headers and reply subjects, subscribes
with wildcards and queue groups, makes requests with a mandatory window that tell "nobody is
listening" from "nobody answered in time", answers the server's nonce with your own signer for
NKey and JWT credentials, and reports what the server refused after the call returned.

## Install

```sh
npm install weida-nats
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`.
With `weida-native-full` installed at the same version, it and `weida` share one native library
(`weida/nats` is this package).

## Example

```js
import * as nats from "weida-nats";

const conn = await nats.connect("127.0.0.1", 4222);

const orders = await conn.subscribe("orders.>");
await conn.publish("orders.created", new TextEncoder().encode("{}"));
const message = await orders.next();
console.log(message.subjectStr); // "orders.created"

// The window is mandatory: a request API that can hang is a bug.
try {
  const reply = await conn.request("service.echo", new TextEncoder().encode("ping"), 2000);
  console.log(new TextDecoder().decode(reply.payload));
} catch (error) {
  if (error.kind === "NoResponders") {
    // 503: nobody was subscribed, now
  } else if (error.kind === "RequestTimeout") {
    // the window closed: somebody may well have been
  } else {
    throw error;
  }
}

for await (const message of orders) {
  console.log(message.sid, message.payload.length);
  break;
}

await conn.close();
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`, so `AbortSignal.timeout(ms)` is a deadline; an aborted receive loses nothing.
Durations are milliseconds. Failures are one class, `NatsError`, to branch on by `error.kind`
(`"NoResponders"`, `"RequestTimeout"`, `"InvalidSubject"`, ...) or `error.code`
(`"WEIDA_NATS_ENO_RESPONDERS"`). Publishing succeeds when the message was queued, and nothing
more: `conn.refusals()` is where an application learns that the server did not accept one.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/nats-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-nats`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
