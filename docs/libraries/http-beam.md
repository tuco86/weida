# HTTP for Erlang and Elixir (`crates/beam/weida_http`, against the C ABI `libweida_http` and the Python package `weida_http`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_http`, built with rebar3: a NIF written in C against
`weida_http.h` (`c_src/weida_http_nif.c`) and the module `weida_http` on top, which Elixir calls
as `:weida_http`: the HTTP/1.1, HTTP/2 and HTTP/3 client and server of `crates/http/weida-http`
over its C ABI `libweida_http` ([http-c.md](http-c.md), [../c/http.md](../c/http.md)). It has two
references, and every row is read against both:

- the **C ABI**: every function of `weida_http.h` is mapped here or has a row in §11 saying why
  not. As in [weida-beam.md](weida-beam.md), the API is one function per C function, named like
  it without the `weida_http_` prefix, with a trailing timeout on every waiting function;
- the **Python package** `weida_http` ([http-py.md](http-py.md)), which is the API reference:
  its classes, methods and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options, a response and an exchange, lists of pairs for fields, binaries for bodies, processes
  and messages for streams), and every deliberate difference is a row of §8.

Where a shape could follow an Erlang/OTP or Elixir precedent (`httpc`, `gen_tcp` and `inet`,
`ssl`, `file`, Mint, Plug, cowboy), §7 says which precedent each choice follows or declines and
why. The protocol-level parity (versions, framing, transports, interop against hyper and h3) is
[http.md](http.md) and is not repeated. The JVM and JavaScript packages
([http-jvm.md](http-jvm.md), [http-js.md](http-js.md)) took the same decisions in their idioms,
and this document says where. Verdicts are **present** (with the test), **refused** (with the
reason) or **absent** (with the reason); there is no "partial".

The machinery every BEAM application shares (waiting, handles, the loader rule, the application
contract, the kind tables, the client TLS terms `weida_core_tls` and `crates/beam/shared/c_src/tls.c`)
is `weida_core` and [crates/beam/shared](../../crates/beam/shared/README.md);
[weida-beam.md](weida-beam.md) §2 to §5 describe it and hold here unless a row below says
otherwise. The reference application of the BEAM wave is [mqtt-beam.md](mqtt-beam.md), whose
layout this document follows.

The tests are EUnit modules in `test/`: 85 unit tests (`weida_http_errors_tests`,
`weida_http_values_tests`, `weida_http_options_tests`, `weida_http_requests_tests`,
`weida_http_context_tests`, `weida_http_load_tests`: values, errors, options, the refusals before
a connection, contexts and handles; no socket is opened and no file is read) and 70 integration
tests (`*_io_tests`: `weida_http_client_io_tests`, `weida_http_cancel_io_tests`,
`weida_http_peer_io_tests`, `weida_http_tls_io_tests`: the application's own client against its
own server on loopback over HTTP/1.1, HTTP/2 over TLS and HTTP/3 over QUIC, scripted peers over
`gen_tcp`, TLS with certificates from the `openssl` command line). The test application
(`test/weida_http_app.erl`) and the scripted peer (`test/weida_http_peer.erl`) are the Python
suite's `apps.py` and `peer.py`. No test has a time limit and none asserts a wall-clock bound:
every test runs through `weida_testing:tests/1`, every wait is `infinity` or one of
`weida_testing`'s reporting waits, and where a wait must not have finished the peer withholds its
answer until the test released it. `smoke.exs` runs from Elixir,
`combination/weida_http_combination.erl` in the combination of every application (§10).

### 1.1 How the package is built

`c_src/weida_http_nif.c` (one NIF per `weida_http.h` function the package uses, or per value it
builds) and `c_src/glue.h` (what the shared C side needs of `libweida_http`, and the shared client
TLS builder `tls.h` with `TLS_CLIENT_WITHOUT_SERVER_NAME`) are compiled with
`crates/beam/shared/c_src` against the loader stub `weida_http_dyn.h`: the NIF links no weida
library and opens `libweida_full` of `weida_native_full` when that application is present at this
version, else the `libweida_http` in its `priv/<platform>/`. `c_src/kinds.txt` lists the 20 handle
kinds whose `_drop` and `_fd` the shared tools generate the table of. Every call passes
`timeout_ms = 0`. What a call hands out and the package only reads (a chunk, a received field
list, a parsed URL, a bound address, the head of a response and of an exchange) is copied into
Erlang terms in the same NIF call and dropped; a response's body and an exchange's body and
responder are taken in that call as handles of their own. A value the package builds (fields,
limits, the TLS terms, the options) is built by one NIF call from all of its parts, used by the
call that needs it, and dropped. Each value read out through an out-pointer is read in a
statement after the call that wrote it (gcc on x86-64 evaluates an argument list in an order of
its own, [mqtt-js.md](mqtt-js.md) §8).

| File | What it holds |
| --- | --- |
| `src/weida_http.erl` | the API: one function per C function, the fields, the checks of what a caller gives, the error kinds |
| `src/weida_http_nif.erl`, `c_src/weida_http_nif.c` | the NIF |
| `include/weida_http.hrl` | the nine methods, the six statuses and the four default limits as macros |
| `c_src/glue.h`, `c_src/kinds.txt`, `c_src/build.sh` | what the shared build needs |

## 2. The client

| C ABI | Erlang (`weida_http`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_client_new` | `client_new/0`, `client_new(Options)`, `client_new(Context, Options)`: Options a map (§5); `Context` `undefined` (or absent) makes a context of its own, which lives as long as the client (R13) | `Client(options=None, *, context=None)` | present; `weida_http_requests_tests` "a client takes options or none", `weida_http_context_tests` "a client and a server can share one context", `weida_http_options_tests` "the library refuses client options that cannot work, naming the option" |
| `weida_http_client_request` and its op, `weida_http_response` (`_status`, `_version`, `_fields`, `_take_body`) | `client_request(Client, Method, Url, Timeout)`, `client_request(Client, Method, Url, Headers, Body, Timeout) -> {ok, Response}`: `Method` a token (`<<"GET">>`), `Url` text or `url_parse/1`'s map, `Headers` fields, pairs or a map, `Body` iodata or `undefined`. `Response` is a map: `status` (an integer), `version` (`'HTTP/1.1'`, `'HTTP/2'`, `'HTTP/3'`), `headers` (fields), copied out when the response arrived, and `body`, the body handle taken then | `await client.request(method, url, headers=None, body=None)` → `Response` | present; `weida_http_client_io_tests` "a plain request reads back its head, fields and body", "a megabyte posted is echoed and a request field comes back", `weida_http_requests_tests` (every refusal before a connection) |
| `weida_http_client_open` and its op, `weida_http_open_request` | `client_open(Client, Method, Url[, Headers], Timeout) -> {ok, OpenRequest}`; `open_request_write(O, Data, Timeout)`, `open_request_finish(O, Timeout)`, `open_request_finish_with_trailers(O, Trailers, Timeout) -> {ok, Response}`. A write returns once the part reached the connection (the backpressure) | `await client.open(...)`, `write`, `finish(trailers=None)` | present; "a streamed upload carries its trailers to the server", "a streamed upload without trailers", `weida_http_requests_tests` "a refused open is refused as a request is", `weida_http_tls_io_tests` (an upload with trailers over each protocol) |
| `weida_http_body_reader_chunk` (try), `weida_http_body_reader_fd` | `body_reader_chunk(Body, Timeout) -> {ok, Chunk} \| eof \| {error, _}`: `Body` the handle or the response (or exchange) that holds it | `async for chunk in response`, sync `Body.recv(timeout=)` (`None` at the end) | present; "a body is a stream of chunks ending with trailers, and stays ended", `weida_http_cancel_io_tests` "a killed receive of a chunk loses nothing", `weida_http_client_io_tests` "a receive that times out leaves the body alone" |
| — | `body_reader_deliver(Body, Pid) -> {ok, Pump}`: the chunks as messages `{weida_http_chunk, Body, {ok, Chunk}}`, then `{weida_http_chunk, Body, eof}` or the failure; `body_reader_deliver_stop(Pump)` | `async for` | present (`weida_core:deliver/5`), an addition: the BEAM's stream; "a body arrives as messages, and a stop loses no chunk", `weida_http_tls_io_tests` "exchanges and chunks arrive as messages over HTTP/2" |
| `weida_http_body_reader_collect` and its op | `body_reader_collect(Body, Max, Timeout) -> {ok, Binary}`: kind `'TooLarge'` with `max` the cap the caller named, from a declared length before anything is read; `Max` `infinity` asks for no cap by name. The chunks a stopped delivery gave back count against the cap and come first | `await response.read(max)`, `read(None)` | present; "a body past the cap is refused with the cap recorded", "a declared length past the cap is refused before anything is read", "no cap is asked for by name", "a read after some chunks collects the rest and loses no byte", "a cap counts the chunks already taken", "a chunk a stopped delivery took is collected first" |
| `weida_http_body_reader_content_length`, `_trailers` | `body_reader_content_length(Body)` (`undefined` where none was declared), `body_reader_trailers(Body)` (`undefined` until the body ended, and for a chunked body that ended with none) | `content_length`, `trailers` | present; "a body is a stream of chunks ending with trailers, and stays ended", `weida_http_peer_io_tests` "a chunked body with trailers", "a chunked body arrives as the chunks the peer framed" |

## 3. The server

The Rust server is **pull-style**: `Server::accept` yields an exchange, and there is no router, no
handler registry and no middleware ([http.md](http.md) §7). That is the shape here too, by call
and as messages (§7).

| C ABI | Erlang | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_server_new` | `server_new/0`, `server_new(Options)`, `server_new(Context, Options)` | `Server(options=None, *, context=None)` | present; `weida_http_context_tests` "a client and a server can share one context", "a server nobody bound closes at once" |
| `weida_http_server_bind_tcp`, `_bind_tls`, `_bind_quic` and their ops, `weida_http_text` | `server_bind_tcp(Server, Address, Timeout)`, `server_bind_tls(Server, Address, Tls, Timeout)`, `server_bind_quic(Server, Address, Tls, Timeout) -> {ok, {Ip, Port}}`: `Address` `<<"ip:port">>`, `<<"[v6]:port">>` or `{Ip, Port}` with `Ip` an `inet:ip_address()` or its text; port 0 picks one; the result is `inet:sockname/1`'s shape; `Tls` the server's terms (§5) | `bind_tcp(address)`, `bind_tls`, `bind_quic` → `Address(host, port)` | present; `weida_http_client_io_tests` "an exchange is answered once", `weida_http_tls_io_tests` (TLS and QUIC), `weida_http_requests_tests` "an address that is not ip and port" (kind `'InvalidArgument'`), "an address is text or a pair", "tls terms are server terms", `weida_http_values_tests` "a bound address is host and port" |
| `weida_http_server_accept` (try), `weida_http_server_fd`, `weida_http_exchange` (`_method`, `_scheme`, `_authority`, `_path`, `_version`, `_peer`, `_fields`, `_take_body`, `_take_responder`) | `server_accept(Server, Timeout) -> {ok, Exchange}`; `Exchange` a map: `method` (a binary), `scheme` (`http`, `https`), `authority`, `path` (path and query), `version`, `peer` (`ip:port` text), `headers` (no pseudo-fields, no `host`), copied out when it arrived, and `body` and `responder`, the handles taken then. `'ConnectionClosed'` once `server_close/2` began | `await server.accept()`, `async for exchange in server` | present; "an exchange is answered once", `weida_http_peer_io_tests` "the request head is what the client wrote", `weida_http_client_io_tests` "closing the server ends the iteration and refuses accept", "an accept that times out loses nothing", `weida_http_cancel_io_tests` "a killed accept loses nothing", "a server closed under a waiting accept ends the iteration" |
| — | `server_deliver(Server, Pid) -> {ok, Pump}`: the exchanges as messages `{weida_http_exchange, Server, {ok, Exchange}}`, then the end as `server_accept/2` returns it; `server_deliver_stop(Pump)` | `async for exchange in server` | present (`weida_core:deliver/5`), an addition; "exchanges arrive as messages", `weida_http_cancel_io_tests` "a server closed under a delivery ends it", the test application in its `deliver` mode |
| `weida_http_server_close` and its op | `server_close(Server, Timeout)`: stops accepting, lets the exchanges in flight finish within `close_timeout_ms`, then drops the rest; `drop/1` releases the handle | `await server.close()`; `drop()` | present; every test that stops the application (`weida_http_app:stop/1`) |
| `weida_http_responder_respond_bytes` and its op | `responder_respond_bytes(Responder, Status, Headers, Body, Timeout) -> ok`: `Responder` the handle or the exchange; `content-length` set from `Body`; the responder is spent either way, a second answer is kind `'Closed'` | `await exchange.respond(status, headers=None, body=None)` | present; every route of the test application, "an exchange is answered once" |
| `weida_http_responder_respond` and its op, `weida_http_body_writer` | `responder_respond(Responder, Status, Headers, Timeout) -> {ok, Writer}`; `body_writer_write(W, Data, Timeout)`, `body_writer_finish(W, Timeout)`, `body_writer_finish_with_trailers(W, Trailers, Timeout)` | `respond_stream`, `BodyWriter.write`, `finish(trailers=None)` | present; "a body is a stream of chunks ending with trailers, and stays ended", `weida_http_cancel_io_tests` "a hundred receives waiting leave room for the next accept" |
| an exchange dropped unanswered answers 500 | `drop(Exchange)` (its body and responder), or the garbage collector | `exchange.drop()` | present; "an exchange nobody answers is answered 500" |
| a status the library refuses | `responder_respond_bytes(E, 1000, ...)` fails with kind `'ProtocolError'` and spends the exchange (the client sees 500); a status outside 0 to 65535 is `badarg` before anything is taken | the same | present; "a status the library refuses fails the respond and spends the exchange" |

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No NIF call blocks a scheduler and none is dirty: every C call passes `timeout_ms = 0`, and the calling process waits in `receive` for the handle's descriptor through the VM's poller (`weida_core`, [weida-beam.md](weida-beam.md) §4) | present by construction; every io test past its first `again` |
| Every waiting function takes a trailing `Timeout` (milliseconds or `infinity`); a passed timeout drops the operation and returns kind `'Timeout'` (code `again`): a request is abandoned and the client serves on; a read or a write of a body leaves that body unusable | present; `weida_http_context_tests` "every function that waits takes a trailing timeout" (all nineteen), `weida_http_client_io_tests` "a request that times out is abandoned and the client serves on" |
| A timeout of 0 tries once and does not wait | present; `weida_http_requests_tests` "an accept with no time to wait times out and loses nothing" |
| A receive (`body_reader_chunk/2`, `server_accept/2`) that times out, or whose process is killed while it waits, loses nothing: the take stays in flight in the library, and a chunk or an exchange a stopped delivery took goes back to its handle for the next receive (`weida_core:give_back/3`), which `body_reader_collect/3` counts against its cap | present; "a receive that times out leaves the body alone", "an accept that times out loses nothing", `weida_http_cancel_io_tests` "a killed receive of a chunk loses nothing", "a killed accept loses nothing", `weida_http_client_io_tests` "a chunk a stopped delivery took is collected first", "exchanges arrive as messages" (a stopped delivery loses no exchange) |
| A request whose process is killed is abandoned and the client serves on; a caller who stops waiting for another process's request cancels nothing | present; `weida_http_cancel_io_tests` "a killed request leaves the client usable", "a caller who stops waiting for another process's request leaves it running" |
| Many waits at once: two hundred requests in flight; a hundred bodies each waiting for a chunk while a second server accepts | present; "two hundred requests in flight all finish", "a hundred receives waiting leave room for the next accept" |
| One client serves several processes at once | present; `weida_http_client_io_tests` "one client serves from several processes", "fifty requests in flight at once are each answered" |
| Dropping a handle ends its pending waits with kind `'Closed'`, in any process | present; "a handle dropped while a process waits on it ends the wait with Closed" |

## 5. Values and options

| C ABI | Erlang | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_fields` (`_new`, `_append`, `_append_sensitive`, `_insert`, `_remove`) | fields are a list of `{Name, Value}` pairs in order, names lowercased binaries, values binaries; `fields_new(MapOrPairs)`, `fields_append(F, Name, Value)`, `fields_append_sensitive/3`, `fields_insert/3` (replaces every field of the name, after the rest), each `{ok, F}` or kind `'EncodeError'`, judged by the library where it is written on a scratch list; `fields_remove(F, Name) -> {Removed, F}`; `fields_get(F, Name[, Default])`, `fields_get_all(F, Name)` ignore case. A value is iodata (octets: a string of characters up to 255, as ISO-8859-1 is). A sensitive value (never indexed by HTTP/2 or HTTP/3 compression) is kept as `{sensitive, Fun}`, so a printed term or a crash report does not show it, and `fields_get/2` reads it. A call takes fields, pairs or a map, which the NIF builds into a C list for that call | `Fields` with `add(..., sensitive=)`, `set`, `remove`, `get`, `get_all`, `raw`, `__contains__`, `__len__`, `__iter__`, `__eq__`, `__repr__` | present; `weida_http_values_tests` (eleven fields tests), `weida_http_client_io_tests` "a sensitive field reaches the server as any other", `weida_http_peer_io_tests` "repeated fields arrive in order", "a request is sent as the wire expects it" |
| `weida_http_field_list` (`_len`, `_name_at`, `_value_at`) | the `headers` of a response or an exchange and every trailer list: fields copied out of the list, which is dropped | `Fields` | present; `weida_http_client_io_tests`, `weida_http_peer_io_tests` |
| `weida_http_url_parse` and its getters | `url_parse(Text) -> {ok, Url}`: a map `scheme` (`http`, `https`), `host` (IPv6 without brackets), `port` (the URL's or the scheme's default), `path_and_query`, `authority`; kind `'InvalidUrl'` naming the rule; `url_text(Url)` the text a request sends | `Url(text)`, `Url.parse`, `str(url)` | present; `weida_http_values_tests` (six URL tests), `weida_http_errors_tests` "a URL the library refuses names the rule" |
| `weida_http_status_is_informational`, `_success`, `_redirection`, `WEIDA_HTTP_STATUS_*` | `status_is_informational(Code)`, `status_is_success/1`, `status_is_redirection/1` (`'ProtocolError'` outside 100 to 999, as `Status::new`), `status_check(Code)`; the six statuses as macros of `include/weida_http.hrl` | `Status(int)` with properties | present; "the six statuses are the library's", "a status is classified by its hundreds", "a status outside three digits is refused" |
| — (methods are strings to the ABI) | a method is a binary; `method_check(Token)` (`'EncodeError'` for a non-token, as the library refuses one); the nine methods as macros of `include/weida_http.hrl` | `Method(str)` | present; "the nine methods are binaries", "any token is a method", "a non-token is refused as the library refuses it" |
| `WEIDA_HTTP_VERSION_*`, `_PROTOCOL_*`, `_SCHEME_*`, `_CLIENT_AUTH_*` | versions as the atoms `'HTTP/1.1'`, `'HTTP/2'`, `'HTTP/3'` (Python's spelling), protocols `auto`, `http1`, `http2`, `http3`, client authentication `none`, `optional`, `required`, schemes `http`, `https` | `Version` (a `str` enum), `Protocol`, `ClientAuth`, schemes as `str` | present; "the protocols and client authentications are the library's", every response's `version` in the io tests |
| `weida_http_limits` (4 setters), `WEIDA_HTTP_DEFAULT_MAX_*` | a map under `limits`: `max_head_bytes`, `max_fields`, `max_chunk_line`, `max_frame_size`; the defaults as macros | `Limits(...)`, `DEFAULT_MAX_*` | present; `weida_http_options_tests` "a bound is a count", "the limits are validated with the options", `weida_http_values_tests` "the default limits are the Rust library's", `weida_http_peer_io_tests` "a head past the limit is refused", "a request head past the limit never reaches the application" |
| `weida_http_tls_client` (`_new`, `_add_anchors_pem`, `_add_anchors_path`, `_set_identity_pem`, `_set_verify`) | a map under the client option `tls` (`weida_core_tls`, built by the shared `tls_client_build`): `ca` (PEM, `{cacertfile, Path}` read when the options are built, `{cacerts, [Der]}`, or a list of them, in order), `identity` (`{ChainPem, KeyPem}` or ssl's `#{cert => Der \| [Der], key => {Type, Der}}`), `verify`; no server name (`badarg`): the name checked is the URL's host | `ClientTls(ca, *, identity=(chain, key), verify=True)` | present; `weida_http_options_tests` "verifying with no anchor is refused where the options are built", "no verification needs no anchor", "client terms check their kinds", "anchors that are not PEM are refused when the options are built", "terms have no server name", `weida_http_tls_io_tests` (all fifteen) |
| `weida_http_tls_server` (`_new`, `_set_identity_pem`, `_add_client_anchors_pem`, `_set_client_auth`) | the `Tls` map of a TLS or QUIC bind: `identity` (as the client's), `client_ca` (as `ca`; a `{cacertfile, Path}` is read where the terms are given, since the ABI takes PEM, and one that cannot be read is kind `'Tls'` naming it), `client_auth` | `ServerTls((chain, key), *, client_ca=, client_auth=)` | present; `weida_http_options_tests` "server terms check their kinds", `weida_http_tls_io_tests` "a client certificate is required when the server requires one", "anchors and identities are PEM or the ssl application's forms", "a client anchor file of the server is read where the terms are given", "a server needs an identity it can use" |
| `weida_http_client_options` (9 setters, `_validate`) | a map: `tls`, `protocol`, `connect_timeout_ms`, `idle_timeout_ms`, `max_idle_per_origin`, `max_resolved_addresses`, `stream_window`, `connection_window`, `limits`; `undefined` values left out; checked by `client_new/1,2` and `client_options_validate/1`: kind `'Configuration'` naming the option, `'Tls'` for terms the library cannot use; a key it does not know or a value out of its C type is `badarg` | `ClientOptions(...)` | present; `weida_http_options_tests` "every client setting is one the library takes", "the library refuses client options that cannot work, naming the option", "a value of the wrong kind or range is badarg where it is given" |
| `weida_http_server_options` (9 setters, `_validate`) | a map: `max_connections`, `accept_queue`, `max_concurrent_streams`, `header_timeout_ms`, `idle_timeout_ms`, `close_timeout_ms`, `stream_window`, `connection_window`, `limits`; `server_options_validate/1` | `ServerOptions(...)` | present; "every server setting is one the library takes", "the library refuses server options that cannot work, naming the option", "a server takes only its own options" |
| `weida_http_context_owned` | `context_new/0` (one worker thread per logical processor), `context_owned(N)` (`N >= 1`, else `badarg`), `context_current/0` (always `'Runtime'`); a copy of the term is the same context (Python's `Context.sharing`) | `Context`, `Context.owned`, `Context.current()`, `Context.sharing` | present; `weida_http_context_tests` "a context owns a reactor, and its term is the reactor's", "the worker threads are at least one", "the ambient reactor is absent" |
| `weida_http_version`, `weida_http_strerror` | `version/0`, `library_path/0`, `strerror(Code)` (an R9 atom or an integer of either sign) | `version()`, `library_path()` | present; `weida_http_load_tests`, `weida_http_errors_tests` "every status code is an atom carrying its R9 description", `smoke.exs` |
| the constants (R7) | `constants/0` (every `WEIDA_HTTP_*` of the header by name), `constant(Name)` (with or without the prefix; `badarg` for another), and `include/weida_http.hrl` | `DEFAULT_MAX_*`, the class constants | present; `weida_http_values_tests` "the constants are the header's" |
| the `_fd` functions, `weida_http_poll` | not exposed: the NIF hands the descriptor to the VM's own poller (§4) | `fileno()` | refused: a process waits in `receive`, not on a descriptor |
| the ops (`*_op`) | not exposed: a function starts its op, waits, and drops it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |

A handle is an opaque term. `drop/1` releases one of any kind at once; a dropped handle answers
every call with `#{kind := 'Closed', code := closed}` without calling C, and its pending waits, in
any process, end with it. `drop/1` of a response drops its body, of an exchange its body and
responder. A handle that is never dropped is released when the garbage collector frees its last
term. Present; `weida_http_context_tests` "a dropped handle refuses with Closed, and dropping
twice is fine", "a dropped client refuses a request with Closed", `weida_http_client_io_tests`
"connections are reused between requests and released with the response".

## 6. Errors

A failure is `{error, Map}`, the map carrying:

- `kind`: what failed, **the name of the Python package's exception class for it** as an atom;
  `'HttpError'` for a code this package does not know;
- `code`: the R9 code as a snake_case atom (`io` to `invalid_url`, then the ABI's `again`,
  `intr`, `inval`, `closed`, `panic`), an integer for a code this package does not know;
- `message`: the library's text (Python's `cause`);
- each only on the kind that carries it, as Python's `_errors.build`: `condition`, the step of a
  `'Timeout'` or the feature of an `'Unsupported'`; `os_code`, the OS error of an `'Io'` (Python's
  `os_errno`); `reason_code`, the stream reset code of a `'Reset'`; `max`, the cap of a
  `'TooLarge'`, which `body_reader_collect/3` sets to the cap the caller named.

| Library code | `kind` |
| --- | --- |
| `WEIDA_HTTP_EIO` (`io`) | `'Io'` |
| `ERUNTIME` (`runtime`) | `'Runtime'` |
| `EDECODE` (`decode`) | `'DecodeError'` |
| `EENCODE` (`encode`) | `'EncodeError'` |
| `ETLS` (`tls`) | `'Tls'` |
| `ETIMEOUT` (`timeout`) | `'Timeout'` |
| `EPROTOCOL` (`protocol`) | `'ProtocolError'` |
| `ERESET` (`reset`) | `'Reset'` |
| `EGOING_AWAY` (`going_away`) | `'GoingAway'` |
| `ECONNECTION_CLOSED` (`connection_closed`) | `'ConnectionClosed'` |
| `ETOO_LARGE` (`too_large`) | `'TooLarge'` |
| `EUNSUPPORTED` (`unsupported`) | `'Unsupported'` |
| `ECONFIGURATION` (`configuration`) | `'Configuration'` |
| `EINVALID_URL` (`invalid_url`) | `'InvalidUrl'` |
| the ABI's codes | `EAGAIN` `'Timeout'` (the caller's own wait giving up), `EINTR` `'Interrupted'`, `EINVAL` `'InvalidArgument'`, `ECLOSED` `'Closed'`, `EPANIC` `'Panic'` |

So Python's 18 classes below `HttpError`, every name. The NIF reads the thread-local record in
the same call that failed. Present; `weida_http_errors_tests` (all thirteen),
`weida_http_requests_tests` "connect is a method and is refused naming the feature",
`weida_http_client_io_tests` "a connect to a port nobody listens on fails with the transport".

A caller's mistake (a term of the wrong shape, an unknown key, a value the C type cannot hold, a
string with a NUL, a timeout that is neither a non-negative integer nor `infinity`) raises
`badarg` before C sees it: Python's `TypeError` and the `ValueError` of the package's own checks.
A refusal of the library (a field the wire cannot carry, a URL it cannot request, options it
cannot use) is the failure map, with the library's code and text. Present;
`weida_http_errors_tests` "a caller's mistake is badarg, an ABI refusal InvalidArgument",
`weida_http_values_tests` "a wrong kind is badarg", `weida_http_requests_tests` "a value of the
wrong kind is badarg", "a method and a url are text".

## 7. Which Erlang/OTP precedent each shape follows

| Shape | Follows | Declines | Why |
| --- | --- | --- | --- |
| the request call | `{ok, _} \| {error, _}` as `httpc:request/4` returns, one call per request with method, URL, headers and body | `httpc`'s `{Url, Headers, ContentType, Body}` request tuple, its `{{Version, Status, Reason}, Headers, Body}` answer and its body read whole | the Python package is the API reference: the head arrives first and the body streams; an answer that holds the body read unbounded is what a cap exists to prevent |
| a response and an exchange | a map of the head, as Finch's and Req's response structs and Plug's `%Plug.Conn{}` hold `status`, `headers`, `method`, `path` | a handle with a getter per field (the C ABI's shape) | the head is a value copied out once; a map is matched on directly (`#{status := 200}`), and the body (and responder) inside it are the handles |
| headers | a list of `{Name, Value}` binaries, names lowercased, as Mint's `headers` and Plug's `req_headers` and `put_resp_header` | cowboy's map of a name to its comma-joined value; `httpc`'s strings | a map cannot keep a repeated name or the order a peer sent; binaries are what Mint and Plug hand out |
| a method | a binary (`<<"GET">>`), as Mint's `request/5` and Plug's `conn.method` | `httpc`'s lowercase atoms (`get`) | any token is a method; an atom per method a peer invents would grow the atom table |
| a version | the atoms `'HTTP/1.1'`, `'HTTP/2'`, `'HTTP/3'`, as `cowboy_req:version/1` and `Plug.Conn.get_http_protocol/1` return them | `httpc`'s `"HTTP/1.1"` string, Mint's `:http1`/`:http2` | the spelling is Python's, and an atom is what Erlang matches on |
| a scheme | the atoms `http`, `https`, as `%Plug.Conn{scheme: :http}` | cowboy's `<<"http">>` | two values, matched on |
| a body read by call | `body_reader_chunk(Body, Timeout) -> {ok, Bin} \| eof`, as `file:read/2` ends with `eof` and `gen_tcp:recv/3` takes a timeout | Python's `None` at the end | `eof` is the BEAM's end of a stream |
| a body as messages | `{weida_http_chunk, Body, {ok, Chunk}}` to a process, as `httpc`'s `{stream, self}` sends `{http, {RequestId, stream, Part}}` and an active `gen_tcp` socket `{tcp, Socket, Data}` | Mint's process-less `stream/2` over the caller's mailbox | a process's mailbox is the BEAM's stream; stopping is explicit (`body_reader_deliver_stop/1`) and loses nothing |
| a collect | `body_reader_collect(Body, Max, Timeout)` with a required cap, `infinity` named | `httpc`'s and Finch's unbounded body | every read of a peer's body is bounded unless the caller says otherwise by name |
| a body written | one call per part that returns once it reached the connection, and a finish that may carry trailers, as Mint's `stream_request_body(Conn, Ref, Chunk)` ending with `:eof` or `{:eof, Trailers}` | `httpc`'s `{chunkify, Fun, Acc}` body fun | the backpressure is the caller's wait, and the caller keeps control between parts |
| the server | pull: `server_accept(Server, Timeout)`, as `gen_tcp:accept/2`; and as messages (`server_deliver/2`) | cowboy's and Plug's handler callbacks per request | the Rust server is pull-style ([http.md](http.md) §7); a handler is one process per exchange away, which the test application shows |
| a bind address and its result | `{Ip, Port}` with `Ip` an `inet:ip_address()`, as `gen_tcp:listen/2`'s `{ip, Ip}` and `inet:sockname/1` | a host name | the library takes IP text and resolves no name |
| timeouts | a trailing timeout in milliseconds or `infinity`, as `gen_tcp:recv/3` and `gen_server:call/3` | Python's seconds, Mint's options | the BEAM's convention |
| TLS terms | the `ssl` application's option forms: PEM, `{cacertfile, Path}`, `{cacerts, [Der]}`, `#{cert, key}` (`weida_core_tls`) | an `ssl` option list passed through | the library verifies with rustls, not `ssl`; only the material crosses |
| a credential field | `{sensitive, Fun}`, kept in a fun as `ssl`'s `password` option takes a fun so a crash report does not show it | Python's `__repr__` | Erlang has no printing hook; a fun is the BEAM's way to keep a secret out of a printed term |
| release | `drop/1`, as `gen_tcp:close/1` releases a socket, with the garbage collector as the fallback | — | a handle holds a connection's resources; releasing them is the caller's to say |
| errors | `{error, Map}` with `kind` and `code`, weida's convention for every BEAM application | `httpc`'s `{error, Reason}` with assorted terms | the map carries the code, the text and the record's fields, and `kind` is Python's class name |

## 8. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| two modules: `weida_http` (asyncio) and `weida_http.sync` (blocking, `timeout=` on every call that waits) | one module; every waiting function blocks its calling process with a trailing timeout, and concurrency is processes | a waiting process is the BEAM's future; the sync tests are the io tests run from processes of their own, and `test_surfaces.py`'s checks that `sync` is a submodule, that its methods are no coroutines and that no event loop runs have no counterpart |
| `async for` over a body or a server | `body_reader_deliver/2` and `server_deliver/2` (messages), or a loop over `body_reader_chunk/2` and `server_accept/2` | messages are a process's stream (§7) |
| `Response`, `Exchange` objects with a body taken on first use | maps whose `body` (and `responder`) are taken when they arrive; functions on a body or a responder take the map too | §7; an exchange's body and responder taken at once change nothing a caller sees: `drop/1` of the map releases what dropping the exchange releases |
| `Fields`, a class | a list of pairs and the `fields_*` functions | §7; `__getitem__` and `KeyError` are `fields_get/2` and `undefined`; `__hash__ = None` and `raw()` have no counterpart (values are binaries already) |
| a field value is a `str` (ISO-8859-1) or `bytes`, read back as `str` | iodata in, binaries out | Erlang has binaries and no separate text type; a string of characters up to 255 is its octets, as ISO-8859-1 is, and a character past 255 is no iodata (`badarg`, Python's `ValueError`) |
| a sensitive value prints `<redacted>` | `{sensitive, Fun}` | §7 |
| `body=` refuses a `str` because the encoding is the caller's | `Body` is iodata | Erlang's binaries are octets; a string of characters up to 255 is iodata, and the encoding of text is the caller's before it becomes one |
| `read(None)` for no cap, `read()` a `TypeError` | `body_reader_collect(Body, infinity, Timeout)`; `Max` is required, `undefined` or a negative cap `badarg` | the BEAM's name for no bound is `infinity` |
| `Method` a `str` subclass, `Status` an `int` subclass, `Version` a `str` enum, `Protocol` and `ClientAuth` `IntEnum`s, schemes `str` | binaries and `method_check/1`; integers and `status_check/1`, `status_is_*/1`; atoms | §7 |
| `Url`, an immutable class | `url_parse/1`'s map and `url_text/1` | a map is a value; equality is `=:=` |
| `Address(host, port)`, a `NamedTuple`; a bind takes `(host, port)` | `{Ip, Port}` as `inet:sockname/1`, a bind takes it or text | §7 |
| `ClientTls`, `ServerTls`, `Limits`, `ClientOptions`, `ServerOptions` value classes, refused at construction | maps, refused where they are used (`client_new`, a bind) or by `client_options_validate/1` and `server_options_validate/1` | the Erlang idiom for many optional fields; `test_options_are_immutable` has no counterpart |
| durations in seconds (floats) | milliseconds (`_ms`) | integers named by unit, as weida's other BEAM applications |
| 18 exception classes, four of them also `ValueError` | one failure map with `kind` (§6) | `{error, _}` is the Erlang idiom; `test_a_refusal_of_a_value_is_a_value_error_too` and `test_a_failure_of_the_exchange_is_not` have no counterpart |
| a `TypeError` for an argument of the wrong type | `badarg` | the Erlang idiom for a caller's mistake |
| `HttpError.errno` is the class name, `cause` the text | `kind` is the class name, `code` the R9 atom, `message` the text | as the other BEAM applications |
| an exception and a value survive `pickle` | a failure and a value are terms | any term survives `term_to_binary/1`; `test_an_exception_survives_pickling` and `test_values_survive_pickling` are not ported |
| `timeout=None` waits for ever; a negative timeout is a `ValueError` | `infinity`; a negative timeout, a float or another atom is `badarg` | the BEAM's convention |
| `with Client() as client:` / `async with` | `drop/1` | no scope-bound release in Erlang; `test_a_handle_is_a_context_manager` is "a dropped client refuses a request with Closed" |
| `fileno()` (`test_a_handle_with_no_descriptor_says_so`, `test_a_server_has_a_readiness_descriptor`) | — | refused (§5) |
| the Proactor fallback (`test_cancel.py`'s second loop kind), the GIL released while a sync call blocks | — | no counterpart: no call waits inside C, and the VM's poller watches every descriptor |
| `test_the_blocking_surface_speaks_https_too` | `weida_http_tls_io_tests` "exchanges and chunks arrive as messages over HTTP/2" | one surface; the second way to take a stream is messages |
| `test_the_package_version_is_pep_440` | the version is the workspace version (`smoke.exs`, `weida_http_load_tests`) | Hex versions are no PEP 440 versions |

What the package adds over Python, each from the C ABI or the BEAM: `body_reader_deliver/2` and
`server_deliver/2`, `fields_insert/3` named as the ABI names it, `status_check/1`,
`method_check/1`, `url_text/1`, `client_options_validate/1`, `server_options_validate/1`,
`strerror/1`, `constants/0`, ssl's certificate and key forms, and the `code` of a failure.

## 9. Test evidence

Every case of the Python suite has an Erlang test, except the rows of §8 that have no
counterpart. 155 tests: 85 unit, 70 io. Measured on darwin-arm64 (Erlang/OTP 29, Elixir 1.20.5,
rebar3 3.28, locally: 155 run, 155 passed, none skipped) and in the `beam-linux-amd64` and
`beam-linux-arm64` jobs (the unit tier on every push; both tiers on the nightly and a release
tag).

**Unit** (no socket of the test's own, no file; a client or a server is created and the library
refuses before it connects): `weida_http_errors_tests` (13: the family, the mapping, the fields,
the record), `weida_http_values_tests` (29: fields, methods, statuses, the enums, the default
limits, the constants, URLs, a bound address), `weida_http_options_tests` (15: client and server
options, limits, TLS terms), `weida_http_requests_tests` (17: what the library refuses before a
connection, what the arguments refuse, a server nobody bound), `weida_http_context_tests` (9: the
trailing timeouts, the context, the handles), `weida_http_load_tests` (2).

**The application's own client against its own server** (`weida_http_client_io_tests`, 28,
HTTP/1.1 on loopback): a plain request reading back head, fields and body; a megabyte posted and
echoed with a request field returned; a body as chunks ending with trailers and staying ended; a
body as messages, and a delivery stopped at once losing nothing; a chunk given back collected
first and counted against the cap; a streamed upload with and without trailers; the cap on a
streamed and on a declared length, no cap by name; a read after a chunk losing no byte and the cap
of the rest; 404 and HEAD; an exchange nobody answers (500) and a status the library refuses; an
exchange answered once; a sensitive field reaching the server; fifty requests in flight; one
client in eight processes; exchanges as messages and a stopped delivery losing none; the server's
close ending the iteration; a closed port as kind `'Io'` with its OS error; the client after
failures; connections reused and released; an accept and a receive that time out losing nothing;
a request that times out abandoned; a handle dropped under a waiting process.

**All three protocols with the same calls** (`weida_http_tls_io_tests`, 15, certificates made with
the `openssl` command line by `weida_testing:tls_material/0`): HTTP/1.1 over TLS, HTTP/2 by ALPN,
HTTP/2 as the only protocol and HTTP/3 over QUIC, each with a GET, a 256 KiB echo, a streamed
response with trailers and a streamed upload with trailers; fifty concurrent requests on one
HTTP/2 connection (after one warming request, B-394, §12); exchanges and chunks as messages over
HTTP/2; a certificate of another authority; no verification; the name checked being the URL's
host (a second server certificate for `elsewhere.test` only, refused at the URL host the first one
serves, as Python's test does); a client certificate the server requires; anchors and identities
in the `ssl` application's forms; an anchor file read when the options are built, and a server's
client anchor file read where the terms are given; identity material the library cannot use at
bind; `https` without TLS terms.

**Against scripted peers** (`weida_http_peer_io_tests`, 18; `weida_http_peer.erl` over
`gen_tcp`): a chunked body with trailers, the chunks the peer framed, an HTTP/1.0 close-delimited
body, interim responses skipped, a `101` refused, a response that is not HTTP, a connection
dropping mid-body and before the head, a head past the limit, repeated fields in order, the
request line as the wire expects it; and, with a raw client socket, the server reading a plain
request, HTTP/1.0, pipelined requests, a malformed request, a transfer coding other than
`chunked`, an oversized head, and the request head the application sees.

**Waiting** (`weida_http_cancel_io_tests`, 9): a round trip over the waits; two hundred requests
in flight; a hundred receives waiting while a second server accepts; a killed receive of a chunk
and a killed accept losing nothing; a killed request and a caller who stops waiting leaving the
client usable; a server closed under a waiting accept and under a delivery.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| One OTP application `weida_http` over `weida_core`, by the application contract of `crates/beam/shared/README.md`: `c_src/build.sh` builds `priv/<platform>/weida_http_nif.so` against `$WEIDA_LIB_DIR` and copies `libweida_http` beside it; without `WEIDA_LIB_DIR` it takes the prebuilt `priv/` | present; `crates/beam/shared/check.sh` and the `beam-linux-*` jobs, which name no application |
| The NIF links no weida library and refuses a C library of another version | present; the build checks the NIF's `NEEDED` entries or load commands, `weida_http_load_tests` "the library is of this application's version" |
| The loader rule: `libweida_full` of `weida_native_full` at exactly this version, else its own `libweida_http`; `library_path/0` says which | present; `weida_http_load_tests` "this node follows the loader rule", the combination |
| weida_http, weida and weida_native_full in one node open `libweida_full` once and share its instance | present; `combination/weida_http_combination.erl` under `crates/beam/shared/combine.sh`: both report weida_native_full's `library_path()`, weida's in-process round trip runs while an HTTP request waits on its descriptor (the application's own server accepts it only after), a second consumer of the same path reads the error record a failing `url_parse/1` left on the same scheduler thread, and the node maps exactly one weida library |
| The package runs alone with no Rust toolchain | present; `crates/beam/shared/package.sh` compiles the staged package in a fresh directory and runs `smoke.exs` there: the version, the values and the refusals, a context, a client and a server, and with `full` a request to a closed port that fails as `'Io'` and a round trip of the package's own client and server (an echoed body and a streamed response with a trailer read as messages) |
| The version is the workspace version, computed at compile time | present; `smoke.exs` checks `WEIDA_WORKSPACE_VERSION` |
| Elixir calls `:weida_http` directly; no Elixir module | present; `smoke.exs` |
| Hex: `weida_http` at the workspace version with the natives of linux-amd64 and linux-arm64, `weida_core` required and `weida_native_full` optional at exactly it, MIT and Apache-2.0 | present as the `publish-hex` dry run (`crates/beam/shared/README.md`, "Publishing") |
| macOS | present on arm64 by hand: both tiers, the smoke, the package and the combination on darwin-arm64; no job builds them there |
| Windows | absent: no Windows BEAM job, and the NIF selects POSIX descriptors |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_http_fields_len`, `_snapshot` | absent: fields are an Erlang list (`length/1`), built into a C list with `_new`, `_append` and `_append_sensitive` for the one call that sends them; `_insert` and `_remove` are `fields_insert/3` and `fields_remove/2` on that list, with the library judging every field where it is written |
| `weida_http_field_list_get`, `_count`, `_get_nth` | absent: a received list is copied out whole, and `fields_get/2,3` and `fields_get_all/2` answer the same questions |
| `weida_http_chunk_len` | absent: `weida_http_chunk_data` gives the length with the pointer |
| `weida_http_text_data`, `_text_drop` | present inside the bind waits, copied out and dropped |
| `weida_http_url_drop` and the URL getters | present inside `url_parse/1`, copied out and dropped |
| `weida_http_response_*`, `weida_http_exchange_*` | present inside the request, finish and accept calls, which copy the head out, take the body (and responder) and drop the response or exchange |
| `weida_http_responder_drop`, `weida_http_body_reader_drop`, the other `_drop` functions | present as `drop/1` and the garbage collector |
| `weida_http_client_options_validate`, `weida_http_server_options_validate` | present as `client_options_validate/1` and `server_options_validate/1`, and inside `client_new` and `server_new` |

## 12. Findings in the library

- **B-394** ([BACKLOG](../BACKLOG.md)): requests that dial one origin at the same moment each make
  an HTTP/2 connection, and all but the first fail with kind `'Reset'` (code `0x5`,
  `STREAM_CLOSED`). Handled as the Python, JavaScript and JVM packages do
  ([http-py.md](http-py.md) §10, [http-js.md](http-js.md) §12, [http-jvm.md](http-jvm.md) §12):
  `weida_http_tls_io_tests` "fifty requests share one HTTP/2 connection" warms the connection with
  one request first, and the fifty then share it. HTTP/1.1 is unaffected
  (`weida_http_client_io_tests` "fifty requests in flight at once are each answered" and
  `weida_http_cancel_io_tests` "two hundred requests in flight all finish" are cold).
- **B-395**: `accept` on a server that was never bound does not end after `server_close/2` (it
  waits on, where a bound server's ends with kind `'ConnectionClosed'`); the close itself
  completes (`weida_http_context_tests` "a server nobody bound closes at once"). Not reachable with
  a server that has a listener; the tests of a server nobody bound accept with timeout 0 only
  (`weida_http_requests_tests` "an accept with no time to wait times out and loses nothing").

## 13. Sources

`crates/beam/weida_http/`: `c_src/` (`weida_http_nif.c`, `glue.h`, `kinds.txt`, `build.sh`),
`src/` (`weida_http.erl`, `weida_http_nif.erl`, `weida_http.app.src`), `include/weida_http.hrl`,
`rebar.config`, `develop.sh`, `smoke.exs`, `test/`, `combination/`; `crates/beam/weida_core/`
(`weida_core.erl`, `weida_core_tls.erl`), `crates/beam/shared/` (its README.md is the application
contract; `c_src/tls.h`, `tls.c`); `crates/http/weida-http-c/include/weida_http.h` and
`weida_http_dyn.h`; [http-c.md](http-c.md), [../c/http.md](../c/http.md), [http-py.md](http-py.md),
[http-jvm.md](http-jvm.md), [http-js.md](http-js.md), [mqtt-beam.md](mqtt-beam.md),
[weida-beam.md](weida-beam.md), [http.md](http.md). The precedents of §7 are the documented
public APIs of OTP 29 (`httpc`, `gen_tcp`, `inet`, `ssl`, `file`, `gen_server`), cowboy 2,
Mint 1, Finch, Req and Plug 1; none is run here.
