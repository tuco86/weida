# weida-http

HTTP/1.1, HTTP/2 and HTTP/3 for Node, Bun and Deno, a client and a server: one Node-API addon over
`libweida_http`, the C ABI of the Rust [weida](https://weida.doodleshnookie.net/) HTTP library,
with an ES module and TypeScript types on top. The client pools connections, negotiates HTTP/2
over TLS by ALPN and speaks HTTP/3 over QUIC; the server binds TCP, TLS and QUIC listeners and
hands out one exchange per request. Bodies stream both ways, with trailers, under bounds you set.

## Install

```sh
npm install weida-http
```

The package ships prebuilt binaries, so installing it needs no Rust toolchain and no compiler.

| Platform | Prebuild |
| --- | --- |
| Linux x64, Linux arm64 (glibc) | `linux-x64`, `linux-arm64` |
| macOS on Apple silicon | `darwin-arm64` |
| Windows x64 | `win32-x64` |

It runs on Node 20 and later, on Bun, and on Deno with `--allow-read --allow-env --allow-ffi`
(the sockets are the native library's, so Deno needs no `--allow-net`). With `weida-native-full`
installed at the same version, it and `weida` share one native library (`weida/http` is this
package).

## Example

```js
import * as http from "weida-http";

const server = new http.Server();
const address = await server.bindTcp("127.0.0.1:0");

const serving = (async () => {
  for await (const exchange of server) {
    await exchange.respond(200, {
      headers: { "content-type": "text/plain" },
      body: new TextEncoder().encode("hello"),
    });
    exchange.drop();
  }
})();

const client = new http.Client();
const response = await client.request("GET", `http://127.0.0.1:${address.port}/`);
console.log(response.status, new TextDecoder().decode(await response.read(1 << 20)));

await server.close();
await serving;
```

The JavaScript thread never blocks: every wait is a promise, and every waiting method takes
`{ signal }`, so `AbortSignal.timeout(ms)` is the timeout. A body is `for await (const chunk of
response)` or `await response.read(max)` under a cap you choose (`null` asks for none by name).
Durations are milliseconds. Failures are one class, `HttpError`, to branch on by `error.kind`
(`"Io"`, `"Timeout"`, `"TooLarge"`, ...) or `error.code` (`"WEIDA_HTTP_ETOO_LARGE"`).

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/http-js/) with every class and
  method
- [Repository](https://github.com/tuco86/weida), package in `crates/js/weida-http`

Status: alpha (`0.1.0-alpha.N`); breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
