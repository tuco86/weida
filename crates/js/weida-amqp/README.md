# weida-amqp

An AMQP 1.0 client for Node, Bun and Deno: one Node-API addon over `libweida_amqp`, the C ABI of
the Rust [weida](https://weida.doodleshnookie.net/) AMQP client, with an ES module and TypeScript
types on top. It connects over TCP or TLS (direct `amqps` or layered), authenticates with SASL
PLAIN, ANONYMOUS or EXTERNAL, sends with an outcome that says what the receiver committed to,
receives with credit granted explicitly, settles one delivery or a range, reads every section of
a message, and reports the 28 AMQP error conditions by name.

## Install

```sh
npm install weida-amqp
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`.
With `weida-native-full` installed at the same version, it and `weida` share one native library
(`weida/amqp` is this package).

## Example

```js
import * as amqp from "weida-amqp";

const connection = await amqp.connect("127.0.0.1", 5672, { containerId: "app" });
const session = await connection.begin();

const sender = await session.attach("orders", "sender", "/queues/orders");
const outcome = await sender.send(new TextEncoder().encode("an order"));
// outcome.name === "accepted": what the receiver committed to

const receiver = await session.attach("invoices", "receiver", "/queues/invoices");
await receiver.grantCredit(10); // nothing arrives before this
for await (const delivery of receiver) {
  console.log(delivery.body(), delivery.applicationProperties());
  await receiver.accept(delivery.deliveryId);
  break;
}

await connection.close();
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`, so `AbortSignal.timeout(ms)` is the timeout. Durations are milliseconds. Failures
are one class, `AmqpError`, to branch on by `error.kind` (`"NotFound"`, `"LinkStolen"`,
`"HandshakeTimeout"`, ...) or `error.code` (`"WEIDA_AMQP_ECONNECTION_CLOSED"`), with the AMQP
condition in `error.condition`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/amqp-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-amqp`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
