# weida-http for Python

An HTTP/1.1, HTTP/2 and HTTP/3 **client and server** for Python, synchronous and asyncio, over
`libweida_http`: the C ABI of the Rust `weida-http` library, loaded through cffi. The server is
pull-style (`async for exchange in server`), bodies are streams with caps you choose, and every
failure is a class under `weida_http.HttpError`.

- **One library, three protocols.** HTTP/1.1 over TCP, HTTP/2 over TLS by ALPN, HTTP/3 over QUIC;
  the same `Client` and `Server` classes speak all of them, and `response.version` says which one
  an exchange used.
- **Bodies are streams.** `async for chunk in response` or `await response.read(max)`: reading a
  whole body takes a cap, because a peer that sends more should be refused, not buffered.
- **A pull-style server.** No router, no handlers registered: `async for exchange in server` takes
  what arrives, and `exchange.respond(status, headers, body)` answers it once.
- **No redirects, no cookies, no proxies.** A 3xx is a response. See [Not here](#not-here).

## Install

```sh
pip install weida-http
```

`weida-http` is published as wheels only. Each wheel contains `libweida_http`, so installing needs
no Rust toolchain and no compiler, and every wheel is `py3-none`: one wheel serves CPython 3.9 and
later, free-threaded CPython and PyPy. With
[`weida[http]`](https://weida.doodleshnookie.net/libraries/weida-py/) (which adds
`weida-native-full`) both packages share one native library and `weida.http` is this module. From a
checkout, `crates/http/weida-http-py/package.sh` builds a wheel (needs Rust).

## asyncio

```python
import asyncio

import weida_http


async def main() -> None:
    server = weida_http.Server()
    address = await server.bind_tcp("127.0.0.1:0")

    async def serve() -> None:
        async for exchange in server:  # ends when the server is closed
            await exchange.respond(200, {"content-type": "text/plain"}, b"hello " + exchange.path.encode())

    task = asyncio.ensure_future(serve())

    client = weida_http.Client()
    response = await client.request("GET", f"http://127.0.0.1:{address.port}/world")
    assert response.status == 200 and response.version is weida_http.Version.HTTP11
    assert await response.read(1 << 20) == b"hello /world"

    await server.close()
    await task


asyncio.run(main())
```

Cancelling a coroutine cancels its operation. A request that is cancelled is abandoned; a receive
of the next chunk or exchange loses nothing.

## Without an event loop

`weida_http.sync` is the same library for a program with no asyncio loop. Where the asyncio surface
has cancellation, a blocking call has a deadline (`timeout=`, seconds):

```python
from weida_http import sync

client = sync.Client()
response = client.request("POST", "http://127.0.0.1:8080/echo", body=b"data", timeout=5.0)
for chunk in response:  # an ordinary iterator
    print(chunk)
```

The value classes and the exceptions are the same objects on both surfaces; the GIL is released
while blocked.

## Streaming

```python
request = await client.open("PUT", url, {"content-type": "application/octet-stream"})
await request.write(b"part one")
await request.write(b"part two")
response = await request.finish(trailers={"x-checksum": "abc"})

# and on the server, a response without a length streams in chunks:
writer = await exchange.respond_stream(200)
await writer.write(b"one")
await writer.finish(trailers={"x-end": "done"})
```

## TLS, HTTP/2 and HTTP/3

```python
tls = weida_http.ClientTls("ca.pem")  # PEM bytes, a path, or a list; the name checked is the URL's host
client = weida_http.Client(weida_http.ClientOptions(tls=tls, protocol=weida_http.Protocol.AUTO))
response = await client.request("GET", "https://example.test/")
assert response.version is weida_http.Version.HTTP2  # negotiated by ALPN

server_tls = weida_http.ServerTls((chain_pem, key_pem))
await server.bind_tls("0.0.0.0:8443", server_tls)  # HTTP/1.1 and HTTP/2
await server.bind_quic("0.0.0.0:8443", server_tls)  # HTTP/3 on UDP
```

`Protocol.HTTP3` makes a client speak HTTP/3; a client certificate is `ClientTls(...,
identity=(chain_pem, key_pem))` and a server asks for one with `ServerTls(...,
client_ca=..., client_auth=ClientAuth.REQUIRED)`.

## Errors

```python
try:
    await client.request("GET", "http://127.0.0.1:1/")
except weida_http.Io as failed:
    print(failed.os_errno)  # the OS error
except weida_http.Timeout as failed:
    print(failed.condition)  # "the TCP connect", "the response head", ...
```

## Not here

- **No redirects, cookies, content decoding or proxies**: the application's. A 3xx is returned.
- **No request timeout** beyond `connect_timeout`: the deadline is yours (`asyncio.timeout`, or
  `timeout=` on the blocking surface).
- **No router, no static files, no WebSocket or `Upgrade`, no server push.**

## Learn more

- [Website](https://weida.doodleshnookie.net/) and this package's
  [feature sheet](https://weida.doodleshnookie.net/libraries/http-py/): every item against the
  Rust API and against `httpx` and `aiohttp`
- [Repository](https://github.com/tuco86/weida), package in `crates/http/weida-http-py`

Status: alpha (`0.1.0aN`). Breaking changes are permitted within `0.x`.

## License

MIT OR Apache-2.0, at your option.
