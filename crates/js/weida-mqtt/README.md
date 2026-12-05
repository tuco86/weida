# weida-mqtt

An MQTT 5.0 client for Node, Bun and Deno: one Node-API addon over `libweida_mqtt`, the C ABI of
the Rust [weida](https://weida.doodleshnookie.net/) MQTT client, with an ES module and TypeScript
types on top. It connects over TCP or TLS, publishes at QoS 0, 1 and 2 with a completion that
says what the hop certified, subscribes with all four subscription options and Subscription
Identifiers, keeps a session across reconnects, answers enhanced authentication (AUTH) rounds,
and reports every MQTT reason code by name.

## Install

```sh
npm install weida-mqtt
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`.
With `weida-native-full` installed at the same version, it and `weida` share one native library
(`weida/mqtt` is this package).

## Example

```js
import * as mqtt from "weida-mqtt";

const context = new mqtt.Context();
const options = new mqtt.ConnectOptions({ clientId: "sensor-1" });
const { client, events } = await context.connect("127.0.0.1:1883", options);

const granted = await client.subscribe([new mqtt.Subscription("room/+", { qos: 2 })]);
// granted: one code per filter, [2]

const done = await client.publish(
  new mqtt.Message("room/12", new TextEncoder().encode("21.5"), { qos: 2 }),
);
// done.kind === "complete": the PUBCOMP arrived

for await (const delivery of events) {
  console.log(delivery.topic, new TextDecoder().decode(delivery.payload), delivery.qos);
  break;
}

await client.disconnect();
context.drop();
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`, so `AbortSignal.timeout(ms)` is the timeout. Durations are milliseconds. Failures
are one class, `MqttError`, to branch on by `error.kind` (`"NotAuthorized"`, `"Timeout"`, ...)
or `error.code` (`"WEIDA_MQTT_ECONNECTION_REFUSED"`), with the reason code byte in
`error.reasonCode`.

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/mqtt-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-mqtt`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
