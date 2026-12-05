# HTTP for JavaScript (`crates/js/weida-http`, against the C ABI `libweida_http` and the Python package `weida_http`) — feature parity

## 1. What a row means

The package `weida-http` (npm) is one Node-API addon written in C against `weida_http.h`, serving
Node, Bun and Deno, with an ES module and TypeScript types on top: the HTTP/1.1, HTTP/2 and HTTP/3
client and server of `crates/http/weida-http` for JavaScript, over its C ABI `libweida_http`
([http-c.md](http-c.md), [../c/http.md](../c/http.md)). It has two references, and every row is read
against both:

- the **C ABI**: every function of `weida_http.h` is mapped here or has a row in §11 saying why not;
- the **Python package** `weida_http` ([http-py.md](http-py.md)), which is the API reference: its
  classes, methods and options are here in JavaScript idiom (classes, `async` methods, async
  iterators, `AbortSignal`, `Symbol.dispose`, camelCase), and every deliberate difference is a row of
  §8.

Where a shape could follow the platform's own (WHATWG `fetch`'s `Headers`, `Response` and
`RequestInit`, `ReadableStream`, `URL`, Node's `net`), §6 says which precedent each choice follows
and why. The protocol-level parity (versions, framing, transports, interop against hyper and h3) is
[http.md](http.md) and is not repeated. Verdicts are **present** (with the test), **refused** (with
the reason) or **absent** (with the reason); there is no "partial".

The tests are `crates/js/weida-http/test/unit/` (89 tests: values, errors, options, the refusals
before a connection, contexts and handles; no socket of the test's own) and `test/integration/` (63
tests: the package's own client against its own server over HTTP/1.1, HTTP/2 over TLS and HTTP/3
over QUIC, scripted peers on loopback, TLS with certificates from the `openssl` command line), run
with `node --test`; neither tier has a per-test time limit (`AGENTS.md`), and the integration waits
report "still waiting for ..." on stderr at every ten seconds instead
(`crates/js/shared/testing/waits.js`). `smoke.mjs` runs
under node, bun and deno, and `package.sh` runs it from a fresh project that installed the packed
tarball. Measured on Node 24, Bun 1.4.5 and Deno 2.9.8 on darwin-arm64, locally, and in the four js
jobs (§10).

### 1.1 How the package is built

The addon is `src/addon.c` (one JS function per `weida_http.h` function the package uses, named
camelCase without the prefix) and `src/addon.h` (what the shared machinery needs of
`libweida_http`), compiled with `crates/js/shared/src` (the waiter, the loader, the handle wrapper,
the error object and the value conversions, [crates/js/shared/README.md](../../crates/js/shared/README.md))
against the loader stub `weida_http_dyn.h`: it does not link the library, `lib/native.js` has it open
`libweida_full` of `weida-native-full` when that is installed at this version, else the
`libweida_http` beside the addon. Every call passes `timeout_ms = 0`; a wait that would block returns
`AGAIN`, and the JS layer watches the handle's descriptor through the addon's waiter thread (§4).
What a call hands out and the package only reads (a chunk, a received field list, a parsed URL, a
bound address) is copied out into plain JS values in the same native call and dropped; a wait's
out-parameter is read in a statement after the wait, never in the argument list of the call that
writes it.

| File | What it holds |
| --- | --- |
| `lib/index.js` | every class and function below |
| `lib/errors.js` | `HttpError`, registered with the addon |
| `lib/native.js` | the one load: the addon and `libraryPath` |
| `lib/index.d.ts` | the types |
| `lib/shared/` | the copies of `crates/js/shared/lib` (`Handle`, `call`, `op`, the argument conversions of `convert.js`, the loader), written by the build |

## 2. The client

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_client_new` | `new Client(options?, { context? })`: a `ClientOptions` or null; without a `context` the client runs on a reactor of its own | `Client(options=None, *, context=None)` | present; `requests.test.js` "a client takes options or null", `context.test.js` "a client and a server can share one context", every test of `client.test.js` |
| `weida_http_client_request` and its op | `client.request(method, url, { headers?, body?, signal? }) -> Response`: `method` a token string, `url` a string, a `Url` or a WHATWG `URL`, `headers` Fields, an object or `[name, value]` pairs, `body` bytes (a string is a TypeError) | `await client.request(method, url, headers=None, body=None)` | present; `client.test.js` "a plain request reads back its head fields and body", "a megabyte posted is echoed and a request field comes back", `requests.test.js` (every refusal before a connection) |
| `weida_http_client_open` and its op, `weida_http_open_request` | `client.open(method, url, { headers?, signal? }) -> OpenRequest`; `request.write(data, { signal })`, `request.finish({ trailers?, signal? }) -> Response` | `await client.open(...)`, `write`, `finish(trailers=None)` | present; `client.test.js` "a streamed upload carries its trailers to the server", "a streamed upload without trailers", `requests.test.js` "a refused open is refused as a request is" |
| `weida_http_open_request_write`, `_finish`, `_finish_with_trailers` and their ops | `write` resolves once the part reached the connection (the backpressure); `finish` without trailers calls `_finish`, with them `_finish_with_trailers` | the same | present; same tests, `tls.test.js` (an upload with trailers over each protocol) |
| `weida_http_response`: `_status`, `_version`, `_fields`, `_take_body` | `Response`: `status` (a number), `version` (`"HTTP/1.1"`, `"HTTP/2"`, `"HTTP/3"`), `headers` (Fields), copied out when the response arrives; `body` (a Body, taken on first use), `contentLength`, `trailers`, `read(max)`, `for await` | `Response.status`, `.version`, `.headers`, `.body`, `content_length`, `trailers`, `read`, `async for` | present; `client.test.js` "a plain request reads back its head fields and body", "a status and a method are what the peer wrote" |
| `weida_http_body_reader_chunk` (try) | `body.recv({ signal }) -> Uint8Array \| null` (null once the body ended), `for await (const chunk of body)` | `async for chunk in body`; sync `Body.recv(timeout=)` | present; `client.test.js` "a body is a stream of chunks", `cancel.test.js` "an aborted receive of a chunk loses nothing", "a receive that times out leaves the body alone" |
| `weida_http_body_reader_collect` and its op | `body.read(max, { signal })`: the cap is required, `null` is "no cap" by name, a missing one a TypeError; kind `"TooLarge"` carries the cap in `max` | `await response.read(max)` | present; `client.test.js` "a body past the cap is refused with the cap recorded", "a declared length past the cap is refused before anything is read", "no cap is asked for by name", "a read after some chunks collects the rest and loses no byte", "a cap counts the chunks already taken" |
| `weida_http_body_reader_content_length`, `_trailers` | `body.contentLength` (a number, a BigInt past `Number.MAX_SAFE_INTEGER`, or null), `body.trailers` (null until the body ended, empty Fields where it ended with none) | `content_length`, `trailers` | present; `client.test.js` "a body is a stream of chunks", `peer.test.js` "a chunked body with trailers", "a chunked body arrives as the chunks the peer framed" |
| — | `body.stream()`: the body as a WHATWG `ReadableStream`; cancelling the stream drops the body | — | present, an addition (§6); `client.test.js` "a body is a web stream too" |

## 3. The server

The Rust server is **pull-style**: `Server::accept` yields an exchange, and there is no router, no
handler registry and no middleware ([http.md](http.md) §7). That is the shape here too (§6).

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_server_new` | `new Server(options?, { context? })`: a `ServerOptions` or null | `Server(options=None, *, context=None)` | present; `options.test.js` "a server takes only its own options", `context.test.js` "a server nobody bound closes at once" |
| `weida_http_server_bind_tcp`, `_bind_tls`, `_bind_quic` and their ops, `weida_http_text` | `server.bindTcp(address)`, `bindTls(address, tls)`, `bindQuic(address, tls)` (each with `{ signal }`) `-> Address`: `address` is `"ip:port"` text, an `Address` or `{ host, port }`, port 0 picks one; `tls` a `ServerTls` | `bind_tcp(address)`, `bind_tls`, `bind_quic` `-> Address(host, port)` | present; `client.test.js` "an exchange is answered once" (`{ host, port }`), `tls.test.js` (TLS and QUIC), `requests.test.js` "an address that is not ip and port" (kind `"InvalidArgument"`), "an address is text or an address", "tls terms are server terms" |
| `weida_http_server_accept` (try), `weida_http_server_fd` | `server.accept({ signal }) -> Exchange`; `for await (const exchange of server)`, which ends once `close` began; `accept` after it throws kind `"ConnectionClosed"` | `await server.accept()`, `async for exchange in server` | present; `client.test.js` "closing the server ends the iteration and refuses accept", `cancel.test.js` "an aborted accept loses nothing", "an accept that times out loses nothing", "a server closed under a waiting accept ends the iteration", `requests.test.js` "an aborted accept loses nothing" |
| `weida_http_server_close` and its op | `server.close({ signal })`: stops accepting, lets the exchanges in flight finish within `closeTimeoutMs`, then drops the rest | `await server.close()` | present; every test that runs the application (`apps.js` `stop`) |
| `weida_http_exchange`: `_method`, `_scheme`, `_authority`, `_path`, `_version`, `_peer`, `_fields` | `Exchange`: `method` (a string), `scheme` (`"http"`, `"https"`), `authority`, `path` (path and query), `version`, `peer` (`ip:port` text), `headers` (Fields, no pseudo-fields, no `host`), copied out when the exchange arrives | the same attributes | present; `client.test.js` "an exchange is answered once", `peer.test.js` "the request head is what the client wrote" |
| `weida_http_exchange_take_body` | `exchange.body`, `for await (const chunk of exchange)`, `exchange.read(max)`, `exchange.trailers`: the same Body as a response's | the same | present; `client.test.js` "a streamed upload carries its trailers to the server" (the application reads by chunks and answers the trailer) |
| `weida_http_exchange_take_responder`, `weida_http_responder_respond_bytes` and its op | `exchange.respond(status, { headers?, body?, signal? })`: `content-length` set from `body`; the responder is taken and dropped inside the call (the op holds what it answers with), a second answer is kind `"Closed"` | `await exchange.respond(status, headers=None, body=None)` | present; every route of `apps.js`, `client.test.js` "an exchange is answered once" |
| `weida_http_responder_respond` and its op, `weida_http_body_writer` | `exchange.respondStream(status, { headers?, signal? }) -> BodyWriter`; `writer.write(data, { signal })`, `writer.finish({ trailers?, signal? })` | `respond_stream`, `BodyWriter.write`, `finish(trailers=None)` | present; `client.test.js` "a body is a stream of chunks", `cancel.test.js` "a hundred receives waiting leave room for the next accept" |
| an exchange dropped unanswered answers 500 | `exchange.drop()` or the garbage collector | `exchange.drop()` | present; `client.test.js` "an exchange nobody answers is answered 500" |
| a status the library refuses | `respond(1000)` rejects with kind `"ProtocolError"` and spends the exchange (the client sees 500); a status past 65535 is a RangeError before anything is taken | the same | present; `client.test.js` "a status the library refuses fails the respond and spends the exchange" |

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| The JS thread never blocks: every native call passes `timeout_ms = 0`, a wait that would block returns `AGAIN`, and the handle's descriptor is watched through the addon's waiter thread (`crates/js/shared/src/waiter.c`, the same as `weida`'s; one thread per package and runtime environment, its cost in [weida-js.md](weida-js.md) §4) | present by construction; every integration test |
| Every waiting method takes `{ signal }`; aborting rejects with `signal.reason` and drops the operation: a request is abandoned (the client serves on), a read or write of a body leaves that body unusable, as in Python's cancelled task. `AbortSignal.timeout(ms)` is the timeout, standing where the blocking surface of Python has `timeout=` | present; `cancel.test.js` "an aborted request leaves the client usable", "a timeout of the caller is a cancel and the client serves on", `requests.test.js` "an aborted signal is checked before anything starts" |
| An aborted receive loses nothing: `weida_http_body_reader_chunk` and `weida_http_server_accept` are tried with timeout 0, and a try that gives up leaves the take in flight in the library, so the next receive gets the chunk or exchange, and a `read(max)` after it collects it first. Python needs a kept-item buffer for a take that finished as its waiter was cancelled; a JavaScript try returns its item to the same synchronous call, so there is no such instant | present; `cancel.test.js` "an aborted receive of a chunk loses nothing", "an aborted accept loses nothing", "a receive that times out leaves the body alone" |
| Many waits at once on one waiter thread: two hundred requests in flight, a hundred bodies each waiting for a chunk while a second server accepts | present; `cancel.test.js` "two hundred requests in flight all finish", "a hundred receives waiting leave room for the next accept" |
| Dropping a handle ends its pending waits with kind `"Closed"` before its descriptor closes | present; `cancel.test.js` "a handle dropped while a wait is pending ends the wait with closed" |
| Leaving a `for await` loop early leaves the Body or Server usable (as Python's `async for ... break`) | present by construction: the iterators only call `recv` and `accept` |
| An idle process exits: a watch keeps the process alive only while it is pending | present; `smoke.mjs` exits on its own under all three runtimes |

## 5. Values and options

| C ABI | JavaScript | Python | Verdict |
| --- | --- | --- | --- |
| `weida_http_fields` (`_new`, `_append`, `_append_sensitive`) | `Fields`: `new Fields(items?)` from an object, `[name, value]` pairs, a `Map`, a `Headers` or other Fields; `add(name, value, { sensitive? })`, `set`, `remove -> boolean`, `get(name, fallback = null)`, `getAll`, `has`, `size`, `raw() -> [name, Uint8Array][]`, `copy()`, `equals(other)`, iteration as `[name, value]`, `toString()` (a sensitive value `<redacted>`, also under `util.inspect` and Deno's inspect). Names lowercased, repeats and order kept; a value is a string (ISO-8859-1; a character past U+00FF is a RangeError) or bytes (copied); the library judges each field where it is written (kind `"EncodeError"`) on a scratch list, and a request builds the C list for the one call | `Fields` with `add`, `set`, `remove`, `get`, `get_all`, `raw`, `copy`, `__contains__`, `__len__`, `__iter__`, `__getitem__`, `__eq__`, `__repr__` | present; `values.test.js` (twelve Fields tests), `peer.test.js` "repeated fields arrive in order", "a request is sent as the wire expects it" |
| `weida_http_field_list` (`_len`, `_name_at`, `_value_at`) | the `headers` of a Response or an Exchange and every `trailers`: Fields copied out of the list, which is dropped | `Fields` | present; `client.test.js`, `peer.test.js` |
| `weida_http_url_parse` and its getters | `new Url(text)` / `Url.parse(text)`, frozen: `scheme`, `host`, `port`, `pathAndQuery`, `authority`, `toString()`, `toJSON()`, `equals(other)`; kind `"InvalidUrl"` naming the rule | `Url(text)`, `Url.parse` | present; `values.test.js` (six Url tests) |
| `weida_http_status_is_informational`, `_success`, `_redirection`, `WEIDA_HTTP_STATUS_*` | `Status`: the six constants (numbers), `Status.check(code)` (kind `"ProtocolError"` outside 100 to 999, TypeError for a non-integer), `isInformational`, `isSuccess`, `isRedirection` | `Status(int)` with properties | present; `values.test.js` "the six statuses are the library's", "a status is classified by its hundreds", "a status outside three digits is refused" |
| — (methods are strings to the ABI) | `Method`: the nine constants (strings) and `Method.check(token)` (kind `"EncodeError"`, as the library refuses one) | `Method(str)` | present; `values.test.js` "the nine methods are strings", "any token is a method", "a non-token is refused as the library refuses it" |
| `WEIDA_HTTP_VERSION_*`, `_PROTOCOL_*`, `_SCHEME_*`, `_CLIENT_AUTH_*` | `Version` (`"HTTP/1.1"`, `"HTTP/2"`, `"HTTP/3"`), `Protocol` (`"auto"`, `"http1"`, `"http2"`, `"http3"`), schemes as `"http"`/`"https"`, `ClientAuth` (`"none"`, `"optional"`, `"required"`) | `Version` (a `str` enum), `Protocol` and `ClientAuth` (`IntEnum`s), schemes as `str` | present; `values.test.js` "a version is spelled as the python package spells it", "the protocols and client authentications are named" |
| — (a bind's wait yields the port and the address text) | `Address` (`new Address(host, port)`, `Address.parse(text)`, frozen `{ host, port }`, `toString()` the `ip:port` text a bind takes) | `Address(host, port)`, a `NamedTuple` | present; `values.test.js` "a bound address is host and port", `client.test.js` "an exchange is answered once" |
| `weida_http_limits` (4 setters), `WEIDA_HTTP_DEFAULT_MAX_*` | `new Limits({ maxHeadBytes, maxFields, maxChunkLine, maxFrameSize })`, frozen, null for the library's default (a number or a BigInt); `DEFAULT_MAX_HEAD_BYTES`, `_FIELDS`, `_CHUNK_LINE`, `_FRAME_SIZE` | `Limits(...)`, `DEFAULT_MAX_*` | present; `options.test.js` "the default is null for every bound", "a bound is a count", "the limits are validated with the options", `peer.test.js` "a head past the limit is refused", "a request head past the limit never reaches the application" |
| `weida_http_tls_client` (`_new`, `_add_anchors_pem`, `_add_anchors_path`, `_set_identity_pem`, `_set_verify`) | `new ClientTls({ ca?, identity?, verify? })`, frozen: `ca` PEM bytes, an `X509Certificate`, a path (string or `file:` URL, read when the options are built), or an array of those; `identity` `{ cert, key }` (`cert` PEM bytes, an `X509Certificate` or an array of them, `key` PEM bytes or a private `KeyObject`); no `serverName` (an unknown option, a TypeError: the name checked is the URL's host) | `ClientTls(ca, *, identity=(chain, key), verify=True)` | present; `options.test.js` "client terms check their kinds", "anchors that are not pem are refused when the options are built", "an anchor file is read when the options are built", "terms have no server name", `tls.test.js` (all thirteen) |
| `weida_http_tls_server` (`_new`, `_set_identity_pem`, `_add_client_anchors_pem`, `_set_client_auth`) | `new ServerTls({ cert, key }, { clientCa?, clientAuth? })`, frozen: `clientCa` as `ca` above (a path read here, since the ABI takes PEM), `clientAuth` a `ClientAuth` | `ServerTls((chain, key), *, client_ca=, client_auth=)` | present; `options.test.js` "server terms check their kinds", `tls.test.js` "a client certificate is required when the server requires one", "an identity is pem bytes or node's own certificate and key objects", "a server needs an identity it can use" |
| `weida_http_client_options` (9 setters, `_validate`) | `new ClientOptions({ tls, protocol, connectTimeoutMs, idleTimeoutMs, maxIdlePerOrigin, maxResolvedAddresses, streamWindow, connectionWindow, limits })`, frozen; every option read back as a field; built and validated at construction, so kind `"Configuration"` (or `"Tls"`) is thrown at the line that built them, naming the option | `ClientOptions(...)` | present; `options.test.js` (eight client tests) |
| `weida_http_server_options` (9 setters, `_validate`) | `new ServerOptions({ maxConnections, acceptQueue, maxConcurrentStreams, headerTimeoutMs, idleTimeoutMs, closeTimeoutMs, streamWindow, connectionWindow, limits })`, the same way | `ServerOptions(...)` | present; `options.test.js` "every server setting is kept as written", "the library refuses server options that cannot work, naming the option" |
| `weida_http_context_owned` | `new Context({ workerThreads? })` (one per core by default), `Context.owned(n)`, `Context.sharing(other)` (the same handle: dropping either drops it), `Context.current()` (always throws kind `"Runtime"`) | `Context` | present; `context.test.js` "a context owns a reactor and shares it", "the worker threads are at least one", "the ambient reactor is absent" |
| `weida_http_version`, `weida_http_strerror` | `version()`, `libraryPath()`, `strerror(code)` | `version()`, `library_path()` | present; `load.test.js`, `errors.test.js` "every status code is an HttpError carrying its R9 name and description", `smoke.mjs` |
| the constants (R7) | `CONSTANTS` (every `WEIDA_HTTP_*` of the header by name, frozen) | the constants of `lib` | present; `context.test.js` "the constants are the header's" |
| the `_fd` functions, `weida_http_poll` | not exposed: the addon's waiter thread polls the descriptors (§4) | `fileno()` on each handle | refused: no JavaScript runtime can watch a raw descriptor itself |
| the ops (`*_op`) | not exposed: a method starts its op, waits, and drops it in `finally` | `Op`, internal | refused: an op is the C caller's way to wait |

Every handle class (`Context`, `Client`, `Server`, `Response`, `Exchange`, `Body`, `OpenRequest`,
`BodyWriter`) releases its handle when the garbage collector finalizes it, and `.drop()` and
`[Symbol.dispose]()` (`using`) release it at once; a dropped object throws kind `"Closed"`
(`WEIDA_HTTP_ECLOSED`) without calling C. Present; `context.test.js` "a dropped handle refuses with
closed and dropping twice is fine", "a handle is disposable", `client.test.js` "dropping a client
releases its handle". As in Python, dropping a Response or an Exchange releases that handle only: a
Body already taken from it is its own handle.

## 6. Which precedent each shape follows

| Shape | Follows | Not | Why |
| --- | --- | --- | --- |
| `Fields` | the Rust and Python `Fields`: ordered, a repeated name kept as many fields, `get` the first value, `getAll`; with the vocabulary of `Headers` and `Map` where the meaning is the same (`has`, `size`, iteration as `[name, value]`), and a `Headers` or a `Map` accepted as input | WHATWG `Headers` | `Headers` joins repeated values with `", "`, iterates sorted by name and has no sensitive flag, so it cannot carry what a peer sent in the order it sent it, nor mark a credential the header compression must not index |
| `response.status` | a number, as fetch's `Response.status` | Python's `Status`, an `int` subclass | JavaScript cannot subclass `number`; a wrapper object would make `response.status === 200` false. The classifications are `Status.isSuccess(code)` and its two siblings |
| `response.headers`, `body`, `signal` | the names of fetch's `Response` and `RequestInit` (and Python's) | — | the same meaning |
| `Response` and `Body` | Python's: status, version, headers, a body taken once, `read(max)` with a required cap, `for await` over chunks, `trailers`, `contentLength` | fetch's `Response` with `text()`, `json()`, `arrayBuffer()`, `ok`, `bodyUsed` | every one of fetch's readers is unbounded, which is the thing a cap exists to prevent; each is one line over `read(max)` and none is in the Rust API (Python's §9.8) |
| `body.stream()` | the WHATWG `ReadableStream` (named as `Blob.stream()`), for `pipeTo` and `new Response(body.stream())` | `response.body` being the stream, as in fetch | `body` stays Python's Body, which also owns the cap, the trailers and the declared length; the stream is a view of it |
| `client.request(method, url, { headers, body, signal })` | Python's argument order (method, url), with the rest as one options object named as fetch's `RequestInit` | `fetch(url, { method })` | the Python package is the API reference; `headers` may be a plain object, so the options object is the one place it can go unambiguously |
| the URL argument | a string, a `Url`, or a WHATWG `URL` (as fetch takes one) | — | a `URL` is what a JavaScript program already holds |
| `Url` | the Rust and Python `Url`: the library's own parse and verdict | WHATWG `URL` | `URL` accepts userinfo, a fragment and any scheme, all of which this client refuses; `Url` is the library's reading, the one the request uses |
| aborting and timeouts | `AbortSignal`, `AbortSignal.timeout(ms)` (fetch) | Python's task cancellation and `timeout=` | the platform's one cancellation token |
| durations | milliseconds (`setTimeout`, `AbortSignal.timeout`, `weida`) | Python's seconds | the platform's unit |
| the server | Python's pull: `for await (const exchange of server)` | Node's `http.createServer(handler)`, `Deno.serve(handler)`, `Bun.serve` | all three push a request into a handler; the Rust server is pull-style ([http.md](http.md) §7), and a handler is one `for await` loop away |
| bind addresses | `"ip:port"` text, or `{ host, port }` as `net.Server.listen({ host, port })` takes and `server.address()` returns | Python's `(host, port)` tuple | the JavaScript spelling of the same pair |
| release | `Symbol.dispose` (`using`) and `drop()` | Python's `async with` | TC39 explicit resource management |

## 7. Errors

One class, `HttpError`, extending the base every weida package's error shares
(`crates/js/shared/lib/errors.js`, `code` and `errno`), with:

- `code`: the R9 constant name, `"WEIDA_HTTP_ETOO_LARGE"` (null for a code this package does not
  know);
- `errno`: the positive status code;
- `kind`: what failed, **the name of the Python package's exception class for it**; `"HttpError"`
  for an unknown code;
- `condition`: the step of a `"Timeout"` or the feature of an `"Unsupported"` (Python's
  `condition`);
- `osCode`: the raw OS error of an `"Io"` failure (Python's `os_errno`);
- `reasonCode`: the stream reset code of a `"Reset"` (Python's `reason_code`);
- `max`: the cap of a `"TooLarge"` (Python's `max`); `read(max)` sets it to the cap the caller
  named;
- `message`: the library's text (Python's `cause`).

The addon fills them from the thread-local record of the call that failed, read before any
JavaScript runs; each field is set only on the kind that carries it, as Python's `_errors.build`.

| Library code | `kind` |
| --- | --- |
| `WEIDA_HTTP_EIO` | `"Io"` |
| `ERUNTIME` | `"Runtime"` |
| `EDECODE` | `"DecodeError"` |
| `EENCODE` | `"EncodeError"` |
| `ETLS` | `"Tls"` |
| `ETIMEOUT` | `"Timeout"` |
| `EPROTOCOL` | `"ProtocolError"` |
| `ERESET` | `"Reset"` |
| `EGOING_AWAY` | `"GoingAway"` |
| `ECONNECTION_CLOSED` | `"ConnectionClosed"` |
| `ETOO_LARGE` | `"TooLarge"` |
| `EUNSUPPORTED` | `"Unsupported"` |
| `ECONFIGURATION` | `"Configuration"` |
| `EINVALID_URL` | `"InvalidUrl"` |
| the ABI's codes | `EAGAIN` `"Timeout"` (the caller's own wait giving up), `EINTR` `"Interrupted"`, `EINVAL` `"InvalidArgument"`, `ECLOSED` `"Closed"`, `EPANIC` `"Panic"` |

So Python's 18 classes below `HttpError`, every name. Present; `errors.test.js` "the family is the 14
variants and the abi codes", "every code of the header has a kind" (the check Python makes at
import), "every kind carries its name and nothing it does not have", "a code is its kind", "a code
the header does not have is the base and says so", "an io failure keeps the os error and only an io
failure", "a reset keeps the code and a too large the cap", "the condition is kept", "an abi code
reads no record"; `requests.test.js` "connect is a method and is refused naming the feature";
`client.test.js` "a connect to a port nobody listens on fails with the transport".

## 8. Deliberate differences from the Python package

| Python | JavaScript | Why |
| --- | --- | --- |
| two surfaces: `weida_http` (asyncio) and `weida_http.sync` (blocking, `timeout=` on every call that waits) | one: every waiting method returns a Promise and takes `{ signal }` | a JavaScript thread must not block, and the runtimes have no blocking idiom. The sync surface's tests (`test_sync.py`) map onto the asynchronous one: its round trips are `client.test.js`'s, its deadlines are a `signal` (`cancel.test.js` "a receive that times out leaves the body alone", "an accept that times out loses nothing", "a timeout of the caller is a cancel and the client serves on", "a handle dropped while a wait is pending ends the wait with closed"), its threads are promises ("fifty requests in flight at once are each answered"); what has no counterpart (`test_surfaces.py`'s checks that `sync` is a submodule, that its methods are not coroutines and take a keyword-only `timeout`, that no event loop runs, `test_the_blocking_surface_speaks_https_too`) is not ported |
| `request(method, url, headers=None, body=None)`, `finish(trailers=None)`, `respond(status, headers=None, body=None)` | `request(method, url, { headers, body, signal })`, `finish({ trailers, signal })`, `respond(status, { headers, body, signal })` | keyword arguments are one options object in JavaScript; because `headers` and `trailers` may themselves be plain objects, they are named options, never positional, and a Fields or a Map handed where the options go is a TypeError rather than silently no options |
| durations in seconds (floats) | milliseconds (`...Ms`), rounded | the platform's unit (§6); a negative, infinite or NaN one is a RangeError |
| `Status`, an `int` subclass with properties; `Method`, a `str` subclass | numbers and strings, with `Status` and `Method` holding the constants, `check` and (for `Status`) the classifications | §6 |
| `Version` a `str` enum; `Protocol` and `ClientAuth` `IntEnum`s (an `int` is a TypeError) | string values (`"HTTP/2"`, `"http2"`, `"required"`), the frozen objects naming them; a value outside the set is a RangeError, another type a TypeError | the JavaScript idiom for an enumeration, as weida-mqtt's completion kinds |
| `Address`, a `NamedTuple`; a bind takes `(host, port)` | `Address`, a frozen `{ host, port }` with `parse` and `toString`; a bind takes it or `{ host, port }` | §6 |
| 18 exception classes, four of them also `ValueError` | one `HttpError` with `kind` (§7); the checks the package makes itself throw TypeError (the wrong kind of value) or RangeError (one the C type or the protocol cannot hold), Python's TypeError and ValueError | as `weida` and weida-mqtt; a JavaScript caller branches on a field, as on Node's `SystemError.code`. `test_a_refusal_of_a_value_is_a_value_error_too` and `test_a_failure_of_the_exchange_is_not` have no counterpart |
| `HttpError.errno` is the class name, `cause` the text | `kind` is the class name, `errno` the number (the shared base's), `message` the text | the shared base's fields |
| `Fields.get_all`, `__contains__`, `__len__`, `__getitem__` (KeyError), `__eq__`, `__hash__ = None`, `__repr__` | `getAll`, `has`, `size`, none (`get` returns null), `equals`, none, `toString` and the runtimes' inspect hooks, both redacting | JavaScript has no operator overloading; `test_fields_compare_by_content_and_do_not_hash` keeps its comparison |
| `ClientTls(ca, identity=(chain, key))`, `ServerTls((chain, key), client_ca=)` | `new ClientTls({ ca, identity: { cert, key } })`, `new ServerTls({ cert, key }, { clientCa })`, also taking `X509Certificate` and `KeyObject` | weida-mqtt's `Tls` shapes, one convention for every weida package |
| `__repr__` of every class; an exception and a `Status` survive `pickle` | — | no JavaScript counterpart: Node's `util.inspect` shows a value's fields, and `structuredClone` keeps an error's message but not its class or fields; `test_an_exception_survives_pickling` and `test_values_survive_pickling` are not ported |
| `Status(200.0)` is a TypeError | `Status.check(200.0)` is 200 | a JavaScript number has no separate float type |
| `Body` keeps a chunk taken as its waiter was cancelled | no buffer | not needed (§4) |
| the Proactor fallback (`test_cancel.py`'s second loop kind) | — | it serves an asyncio loop that cannot watch a descriptor (Windows); here the addon's waiter thread watches every descriptor with the library's own `weida_http_poll` on every platform, so there is one path, run by `js-windows-amd64` |
| `fileno()` on a handle (`test_a_handle_with_no_descriptor_says_so`, `test_a_server_has_a_readiness_descriptor`) | — | refused (§5) |
| `test_the_name_checked_is_the_host_of_the_url` reaches the server at `127.0.0.2` | a second server certificate for `elsewhere.test` only, refused at the same URL host the first one serves | loopback answers on all of 127/8 on Linux only; on macOS a connect to `127.0.0.2` waits for its timeout, so the test would measure the network, not the name check |

What the package adds over Python, each from the platform or the C ABI: `Body.stream()`, a WHATWG
`URL` as a request's URL, a `Headers` or a `Map` as fields, `Fields.has`, `Fields.equals`,
`Address.parse`, `Status.check`, `Method.check`, `X509Certificate` and `KeyObject` identities and
anchors, `strerror`, `CONSTANTS`.

## 9. Test evidence

Every case of the Python suite has a JavaScript test, in the tier Python has it in, except the rows of
§8 that have no counterpart. 152 tests: 89 unit, 63 integration.

**Unit** (`test/unit/`, no socket of the test's own; a client or a server is created and the library
refuses before it connects): `errors.test.js` (13: the family, the mapping, the fields, the record),
`values.test.js` (29: Fields, Method, Status, Version, the enumerations, the default limits, Url,
Address), `options.test.js` (18: client and server options, limits, TLS terms), `requests.test.js`
(17: what the library refuses before a connection, what the arguments refuse, a server nobody
bound), `context.test.js` (10: the asynchronous methods, no public constructors, the context, the
handles, the constants), `load.test.js` (2).

**The package's own client against its own server** (`client.test.js`, 21, HTTP/1.1 on loopback): a
plain request reading back head, fields and body; a megabyte posted and echoed with a request field
returned; a body as chunks ending with trailers and staying ended; a body as a web stream; a streamed
upload with and without trailers; the cap on a streamed and on a declared length, `read(null)` and a
missing cap; a read after a chunk losing no byte and the cap of the rest; 404 and HEAD; an exchange
nobody answers (500) and a status the library refuses; an exchange answered once; fifty requests in
flight; the server's close ending the iteration; a closed port as kind `"Io"` with its OS error; the
client after failures; connections reused and released; a dropped client.

**All three protocols with the same calls** (`tls.test.js`, 13, certificates made with the `openssl`
command line by `crates/js/shared/testing/tls-material.js`; on Windows, where the runner has none on
`PATH`, the one Git for Windows ships, so the TLS tests run on all four platforms with none
skipped): HTTP/1.1 over TLS, HTTP/2 by ALPN, HTTP/2 as the only protocol and HTTP/3 over QUIC, each
with a GET, a 256 KiB echo, a streamed response with trailers and a streamed upload with trailers;
fifty concurrent requests on one HTTP/2 connection (after one warming request, B-394, §12); a
certificate of another authority; no verification; the name checked being the URL's host; a client
certificate the server requires; anchors as a path, a `file:` URL, an `X509Certificate` and an
array; identities as `X509Certificate` and `KeyObject`; identity material the library cannot use at
bind; `https` without TLS terms.

**Against scripted peers** (`peer.test.js`, 18; a `node:net` listener and a few lines): a chunked
body with trailers, the chunks the peer framed, an HTTP/1.0 close-delimited body, interim responses
skipped, a `101` refused, a response that is not HTTP, a connection dropping mid-body and before the
head, a head past the limit, the request line as the wire expects it; and, with a raw client socket,
the server reading a plain request, HTTP/1.0, pipelined requests, a malformed request, a transfer
coding other than `chunked`, an oversized head, and the request head the application sees.

**Waiting** (`cancel.test.js`, 11): a round trip over the waiter; two hundred requests in flight; a
hundred receives waiting while a second server accepts; aborted receives of a chunk and of an
exchange losing nothing; an aborted request and a caller's timeout leaving the client usable; a
receive and an accept that time out losing nothing; a server closed under a waiting accept; a handle
dropped under a pending wait. Where a wait must not have finished, the peer withholds its answer
until the test released it, so the outcome is certain.

## 10. Packaging

| Row | Verdict |
| --- | --- |
| One package `weida-http` for every platform: `lib/`, and per platform `prebuilds/<platform>-<arch>/weida_http.node` with `libweida_http` beside it; it keeps the package contract of [crates/js/shared/README.md](../../crates/js/shared/README.md), so the js jobs build, test, smoke, pack and publish it with no job naming it | present; `crates/js/shared/check.mjs` |
| `weida-native-full` is an optional peer dependency at this version: installed, the addon opens its `libweida_full`, the library `weida` opens too, and `weida/http` is this package | present; `combination.mjs`: weida, weida-http and `weida/http` report weida-native-full's `libraryPath()`, weida's in-process round trip runs while an HTTP request waits on this package's own server, and the process maps exactly one weida library (under node on every platform through `process.report`, under bun on Linux through `/proc/self/maps`) |
| The tarball installs offline into a fresh project and runs with no Rust toolchain on `PATH` | present; `package.sh` (`package.ps1`): `smoke.mjs` there under node, bun and deno, without an argument (the values, the refusals, a request the library refuses before it connects, an aborted request; no socket) and with `full` (a request to a closed port fails with a named HttpError, and a round trip of the package's own client and server: an echoed body and a streamed response with a trailer) |
| The smoke's round trip under deno | present: both ends are the library's sockets, so the contract's `deno run --allow-read --allow-env --allow-ffi` runs it without `--allow-net` |
| The packed version is the workspace version; the committed `package.json` says `0.0.0-dev` | present; `package.mjs` checks the installed version, `smoke.mjs` the library's |
| Node 20 and up (`engines`), Bun and Deno load the same addon | present; the four js jobs |

## 11. What is not mapped

| C ABI | Verdict |
| --- | --- |
| `weida_http_fields_insert`, `_remove`, `_len`, `_snapshot` | absent: `Fields` keeps its entries in JavaScript (as Python's does) and builds a C list with `_new`, `_append` and `_append_sensitive` for the one call that sends it; `set`, `remove` and `size` work on those entries |
| `weida_http_field_list_get`, `_count`, `_get_nth` | absent: a received list is copied out whole into Fields, whose `get` and `getAll` answer the same questions |
| `weida_http_chunk_len` | absent: `weida_http_chunk_data` gives the length with the pointer |
| `weida_http_text_data`, `_text_drop` | present inside the bind waits, copied out and dropped |
| `weida_http_url_drop` and the URL getters | present inside `urlParse`, copied out and dropped |
| the `_drop` functions | present as each handle's release (`drop()`, `Symbol.dispose`, the garbage collector) |

## 12. Findings in the library

- **B-394** ([BACKLOG](../BACKLOG.md)): requests that dial one origin at the same moment each make an
  HTTP/2 connection, and all but the first fail with kind `"Reset"` (code `0x5`, `STREAM_CLOSED`).
  Handled as the Python package does ([http-py.md](http-py.md) §10): `tls.test.js` "fifty requests
  share one http 2 connection" warms the connection with one request first, and the fifty then share
  it. HTTP/1.1 is unaffected (`client.test.js` "fifty requests in flight at once are each answered"
  is cold).
- **B-395**: `accept` on a server that was never bound does not end after `close` (it waits on, where
  a bound server's rejects with kind `"ConnectionClosed"`); `close` itself completes (`context.test.js`
  "a server nobody bound closes at once"). Not reachable with a server that has a listener.

## 13. Sources

`crates/js/weida-http/` (`src/addon.c`, `src/addon.h`, `lib/`, `test/`, `smoke.mjs`,
`combination.mjs`, `build.sh`, `build.ps1`, `package.sh`, `package.ps1`, `package.json`, `README.md`);
`crates/js/shared/` (its README: the package contract, the loader rule, an addon's C side);
`crates/http/weida-http-c/include/weida_http.h` and `weida_http_dyn.h`; [http-c.md](http-c.md),
[../c/http.md](../c/http.md), [http-py.md](http-py.md), [mqtt-js.md](mqtt-js.md) (the reference
package), [weida-js.md](weida-js.md), [http.md](http.md).
