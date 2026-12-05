# libweida_http: an HTTP/1.1, HTTP/2 and HTTP/3 client and server

`libweida_http` (`crates/http/weida-http-c`, header `include/weida_http.h`) is the C ABI of
[`weida-http`](../libraries/http.md), built with `tls` and `h3` so the ABI has one shape on every
platform. Standalone: no weida in it; the same functions are in `libweida_full`. Rules R1 to R13 of
[README.md](README.md) hold with `weida_http_` / `WEIDA_HTTP_`. What of the Rust crate is mapped,
refused or absent: [libraries/http-c.md](../libraries/http-c.md). Build conventions:
[implementing.md](implementing.md).

Shape of a program: a **context**, a **client** (`weida_http_client_new`) and/or a **server**
(`weida_http_server_new`, then `_bind_tcp`, `_bind_tls`, `_bind_quic` ops). A request is an op
yielding a **response**; a response's body is taken once as a **body reader** (try handle for
chunks, op for collect under a cap). A server takes **exchanges** (try handle), takes an
exchange's body and **responder** once, and answers with `respond_bytes` or `respond` (yielding a
**body writer**).

## Handles

| Handle | Rust | Kind |
| --- | --- | --- |
| `weida_http_context` | the executor | reactor |
| `weida_http_tls_client`, `_tls_server` | rustls configs via the core builders | builder |
| `weida_http_limits`, `_client_options`, `_server_options` | `Limits`, `ClientOptions`, `ServerOptions` | builder |
| `weida_http_fields` | `Fields` | builder |
| `weida_http_field_list` | `Fields` of a received message | read only |
| `weida_http_url` | `Url` | read only |
| `weida_http_client`, `_server` | `Client`, `Server` | thread-safe object |
| `weida_http_response`, `_exchange` | `Response`, `Exchange` | read only, body/responder taken once |
| `weida_http_body_reader` | `BodyReader` | try handle (`Tried<Lent<..>>`) |
| `weida_http_body_writer`, `_open_request` | `BodyWriter`, `OpenRequest` | ordered ops under an async mutex |
| `weida_http_responder` | `Responder` | taken once |
| `weida_http_chunk`, `_text` | `Bytes`, `String` | read only |
| ops: `client_request`, `client_open`, `open_request_write`, `open_request_finish`, `body_reader_collect`, `body_writer_write`, `body_writer_finish`, `responder_respond`, `responder_respond_bytes`, `server_bind_tcp`, `server_bind_tls`, `server_bind_quic`, `server_close` | the `async fn`s | ops (R3b), each `_fd`, `_wait`, `_drop` |

## Errors

Codes 1 to 14 in declaration order: `WEIDA_HTTP_EIO` 1 (OS code), `ERUNTIME` 2, `EDECODE` 3,
`EENCODE` 4, `ETLS` 5, `ETIMEOUT` 6 (condition: the step), `EPROTOCOL` 7, `ERESET` 8 (reason: the
reset code, saturated), `EGOING_AWAY` 9, `ECONNECTION_CLOSED` 10, `ETOO_LARGE` 11 (max: the cap),
`EUNSUPPORTED` 12 (condition: the feature), `ECONFIGURATION` 13, `EINVALID_URL` 14. ABI codes
100 to 104 as R9. The record is read with `weida_http_last_error_message`, `_os_code`, `_reason`,
`_condition`, `_max`. `Error::Closed` is `ECONNECTION_CLOSED`, never `ECLOSED` (a dropped handle);
`Timeout` is `ETIMEOUT`, never `EAGAIN`.

## Constants

`WEIDA_HTTP_PROTOCOL_{AUTO,HTTP1,HTTP2,HTTP3}` 0-3, `_VERSION_{HTTP11,HTTP2,HTTP3}` 0-2,
`_SCHEME_{HTTP,HTTPS}` 0-1, `_TLS_VERIFY_{PEER,NONE}`, `_CLIENT_AUTH_{NONE,OPTIONAL,REQUIRED}`,
`_STATUS_*` (six of `Status`), `_DEFAULT_MAX_{HEAD_BYTES,FIELDS,CHUNK_LINE,FRAME_SIZE}` (asserted
equal to `Limits::DEFAULT`). `weida_http_status_is_{informational,success,redirection}`.

## Decisions this mapping took

- **Built with `h3`** (WP-16).
- **Methods and URLs are strings**, judged by the op (`EENCODE`, `EINVALID_URL`), as is a status
  (`respond` consumes the responder either way).
- **Bodies are streams**: chunk try returns a `weida_http_chunk` owning the bytes; collect is an op
  that first takes the result of a take a gave-up chunk try left in flight (its chunk, end or
  failure), prepends it and reads the rest under the same cap, so switching from tries to collect
  loses no byte.
- **`BodyReader::chunk`/`Server::accept` are `Lent` tries**; writer and open request are an async
  mutex so ordered ops run in order; a finished writer answers `ECONNECTION_CLOSED`.
- **Received fields are a read-only `weida_http_field_list`**, built from the `weida_http_fields`
  builder by `_snapshot`, so pointers are valid until drop.
- **TLS**: no `set_server_name` (the name is the URL host); client terms build at
  `client_options_set_tls`, server terms are copied at the bind call and built by the op; core
  refusals are `ETLS`.
- **Bind addresses are `ip:port` text**; anything else is `EINVAL`; the wait yields the port and,
  optionally, the address text.
- **No ambient-runtime constructor**; the context is the core `Reactor`.
