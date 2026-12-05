# WP-16: libweida_http

Read [WP-10](WP-10-protocol-c-common.md) and the reference crate of WP-11 first. HTTP is part
of the Python wave (README §5 answer 5, WP-27), and `libweida_full` includes every protocol.

## The library

`crates/http/weida-http`: HTTP/1.1, HTTP/2 over TLS by ALPN, HTTP/3 over quinn behind `h3`.
Features `default = ["tls"]`, `h3`. Published on crates.io. Parity document
`docs/libraries/http.md` (all six clauses met).

Surface (about 21 types, 45 `pub fn`, all async):

- `Client::new(exec, options)` (`client.rs:171`), `request`, `open`; `OpenRequest`: `write`,
  `finish`, `finish_with_trailers`; `Response {head, version, body}`.
- `Server::new(exec, options)` (`server.rs:401`), `bind_tcp`, `bind_tls`, `bind_quic` (h3),
  `accept`, `close`; `Exchange`;
  `Responder`: `respond`, `respond_bytes`.
- `BodyReader` (`body.rs:97`): `empty`, `chunk` (`&mut`), `collect(max)`, `content_length`,
  `trailers`; `BodyWriter` (:251): `write` (`&mut`), `finish`, `finish_with_trailers`.
- Values: `Fields` (10 fns, `types.rs:213`), `Method` (:28), `Status` (:106), `Version`
  (:350), `Url` (:407), `RequestHead` (:372), `ResponseHead` (:387), `Protocol {Auto, Http1,
  Http2, Http3}`, codec `Limits` and `Scheme`.
- `ClientOptions` (9 fields, `tls` included), `ServerOptions` (9).
- Errors: 14 variants.

## Decisions this package makes

- **Build `libweida_http` with `h3`** so the C ABI has one shape on every platform; HTTP/3 in
  `libweida_full` then shares `quinn` with weida (one copy in the binary).
- **Bodies are streams**: a `BodyReader` is a handle with a `chunk` try (bytes owned by a
  `weida_http_chunk` the caller drops) and a `collect` op with a bound; a `BodyWriter` is a
  handle with `write` and `finish` ops. No callback-based streaming.
- **Server TLS** through the core server builder (WP-01 step 8).

## Tests

Unit tier: values, options and errors at the Rust level, exports at timeout 0. Client against the
library's own server on loopback for h1, h2 and h3 through the exports in `mod io`; the hyper
interop stays the Rust suite's.
