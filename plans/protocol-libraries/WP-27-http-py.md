# WP-27: weida-http for Python (new)

Read [WP-21](WP-21-python-protocol-common.md) and the reference package of WP-22 first. Depends
on WP-16. In scope: the owner put HTTP into the Python wave (README §5 answer 5).

## What exists

No Python binding (B-371 in `docs/BACKLOG.md:55-57`). The Rust library is described in WP-16.

## Shape

A new package `crates/http/weida-http-py` (pure Python over `libweida_http`; not a Cargo
member), distribution `weida-http`, import `weida_http`:

- `Client(options)` with `await client.request(method, url, headers=..., body=...)` returning a
  `Response` whose body is an async iterator of chunks and has `await response.read(max)`;
  `client.open(...)` for a streamed request body.
- `Server(options)` with `bind_tcp`, `bind_tls`, `bind_quic`, `async for exchange in server`,
  `exchange.respond(status, headers, body)`.
- `Fields`, `Method`, `Status`, `Version`, `Url` as value classes; TLS values from WP-01.
- `weida_http.sync` with the same shapes as blocking calls.
- Errors: the library's 14 variants as an exception family under `HttpError`.

Write `docs/libraries/http-py.md` as a parity document against the Rust API, and name the
Python precedents the shape follows (the standard library, `httpx`, `aiohttp`) where a choice
follows one.

## Tests

Client against the package's own server on loopback (h1, h2 over TLS, h3) as integration tier;
value classes and errors as unit tier.
