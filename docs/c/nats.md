# libweida_nats: a Core NATS client

`libweida_nats` (`crates/nats/weida-nats-c`, header `crates/nats/weida-nats-c/include/weida_nats.h`)
is the C ABI of [`weida-nats`](../libraries/nats.md), the Core NATS client. It is standalone: no
weida in it, and the same functions are in `libweida_full` next to weida's own. The rules R1 to R13
of [README.md](README.md) hold with `weida_nats_` in place of `weida_` and `WEIDA_NATS_` in place of
`WEIDA_`; this page is the library's own tables and the decisions its mapping took. What of the Rust
crate is mapped, refused or absent is [libraries/nats-c.md](../libraries/nats-c.md). How the crate is
built, and what the other protocol libraries copy from it, is [implementing.md](implementing.md).

The shape of a program: make a **context** (a reactor), build **connection options**, start a
**connect op**, wait for it, and get a **connection**. Every operation of the connection is an op;
a subscription and the refusals are try handles; every handle is usable from any thread (R5).

```c
weida_nats_context *ctx;              weida_nats_context_owned(1, &ctx);
weida_nats_connection_connect_op *op; weida_nats_connection_connect(ctx, "127.0.0.1", 4222, NULL, NULL, &op);
weida_nats_connection *conn;          weida_nats_connection_connect_op_wait(op, -1, &conn);
```

## Handles

| Handle | Rust | Kind | Made by |
| --- | --- | --- | --- |
| `weida_nats_context` | the `Exec` every connect takes | the reactor | `weida_nats_context_owned` |
| `weida_nats_tls_client` | the `rustls::ClientConfig` of `connect_tls` | builder | `weida_nats_tls_client_new` |
| `weida_nats_connection_options` | `ConnectionOptions`, `Credentials` | builder | `weida_nats_connection_options_new` |
| `weida_nats_headers` | `OwnedHeaders` to publish | builder | `weida_nats_headers_new` |
| `weida_nats_nonce_queue`, `weida_nats_nonce_request` | `Signer` | request queue | `weida_nats_nonce_queue_new`, `_recv` |
| `weida_nats_connection` | `Connection` | thread-safe object | `weida_nats_connection_connect_op_wait` |
| `weida_nats_subscription` | `Subscription` | try handle (R3a) | `weida_nats_connection_subscribe_op_wait` |
| `weida_nats_refusals` | `Refusals` | try handle (R3a) | `weida_nats_connection_refusals` |
| `weida_nats_refusal` | `Refusal` | read only | `weida_nats_refusals_next`, `weida_nats_subscription_refusal` |
| `weida_nats_message` | `Message` | read only | `weida_nats_subscription_next`, `weida_nats_connection_request_op_wait`, `weida_nats_replies_at` |
| `weida_nats_header_block` | `OwnedHeaders` of a message | read only | `weida_nats_message_headers` |
| `weida_nats_replies` | `Vec<Message>` of `request_many` | read only | `weida_nats_connection_request_many_op_wait` |
| `weida_nats_info` | `RemoteInfo` | read-only snapshot | `weida_nats_connection_info` |
| `weida_nats_state` | `State` | read-only snapshot | `weida_nats_connection_state`, `weida_nats_connection_closed_op_wait` |
| `weida_nats_connection_connect_op`, `_publish_op`, `_subscribe_op`, `_request_op`, `_request_many_op`, `_flush_op`, `_close_op`, `_lame_duck_notice_op`, `_closed_op` | the `async fn`s of `Connection` | ops (R3b) | the matching start function |

A builder is a value under a mutex with one setter per Rust field; the call that takes it copies it,
so it may be changed or dropped afterwards and used again. A read-only handle's getters follow R7:
a string getter returns NUL-terminated text with its exact length in `len_out` (NULL allowed) and
NULL when the value is absent, valid until the handle is dropped. Releasing is always `_drop`, which
does nothing for NULL.

## The context

| Function | Returns |
| --- | --- |
| `int weida_nats_context_owned(uint64_t worker_threads, weida_nats_context **out)` | 0; `-WEIDA_NATS_ERUNTIME` for 0 workers or when the OS refuses the threads |
| `void weida_nats_context_drop(weida_nats_context *ctx)` | |

The Rust library has no context type: `Connection::connect` takes an `Exec`, which `Exec::current`
borrows from the caller's Tokio runtime and `Exec::owned` makes. A C caller has no runtime to
borrow, so the context is the core's `Reactor` itself and `Exec::owned` is its only constructor
(R12: its threads block every asynchronous signal). The reactor shuts down in the background once the
context handle **and every connection, subscription, refusals, op and queue made from it** are
dropped (R13): dropping the context first is fine. The reactor is a multi-thread runtime whatever the
worker count, which the nonce queue needs.

## Errors

The codes are the 25 variants of `Error` in declaration order, from 1; the five ABI codes are
`WEIDA_NATS_EAGAIN` 100, `_EINTR` 101, `_EINVAL` 102, `_ECLOSED` 103 and `_EPANIC` 104 (R9). A
failing call returns the negative code and records its failure on the calling thread.

| Variant | Constant | Value | Records |
| --- | --- | --- | --- |
| `Io` | `WEIDA_NATS_EIO` | 1 | OS code: the raw OS error, where there is one |
| `Runtime` | `WEIDA_NATS_ERUNTIME` | 2 | |
| `Decode` | `WEIDA_NATS_EDECODE` | 3 | |
| `Encode` | `WEIDA_NATS_EENCODE` | 4 | |
| `Protocol` | `WEIDA_NATS_EPROTOCOL` | 5 | |
| `Server` | `WEIDA_NATS_ESERVER` | 6 | condition: the server's `-ERR` sentence, unchanged |
| `AuthenticationRequired` | `WEIDA_NATS_EAUTHENTICATION_REQUIRED` | 7 | |
| `NonceMissing` | `WEIDA_NATS_ENONCE_MISSING` | 8 | |
| `Signature` | `WEIDA_NATS_ESIGNATURE` | 9 | |
| `TlsRequired` | `WEIDA_NATS_ETLS_REQUIRED` | 10 | |
| `TlsUnsupported` | `WEIDA_NATS_ETLS_UNSUPPORTED` | 11 | never reported: this library is built with TLS |
| `Tls` | `WEIDA_NATS_ETLS` | 12 | |
| `PayloadTooLarge` | `WEIDA_NATS_EPAYLOAD_TOO_LARGE` | 13 | max: the server's `max_payload` |
| `ControlLineTooLong` | `WEIDA_NATS_ECONTROL_LINE_TOO_LONG` | 14 | max: the bound |
| `HeadersUnsupported` | `WEIDA_NATS_EHEADERS_UNSUPPORTED` | 15 | |
| `NoResponders` | `WEIDA_NATS_ENO_RESPONDERS` | 16 | |
| `RequestTimeout` | `WEIDA_NATS_EREQUEST_TIMEOUT` | 17 | |
| `StaleConnection` | `WEIDA_NATS_ESTALE_CONNECTION` | 18 | |
| `HandshakeTimeout` | `WEIDA_NATS_EHANDSHAKE_TIMEOUT` | 19 | condition: the step that was waiting |
| `WriteTimeout` | `WEIDA_NATS_EWRITE_TIMEOUT` | 20 | |
| `ConnectionGone` | `WEIDA_NATS_ECONNECTION_GONE` | 21 | |
| `TooManySubscriptions` | `WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS` | 22 | max: the table's size |
| `TooManyPendingRequests` | `WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS` | 23 | max: the bound |
| `InvalidSubject` | `WEIDA_NATS_EINVALID_SUBJECT` | 24 | condition: the broken rule |
| `Configuration` | `WEIDA_NATS_ECONFIGURATION` | 25 | |

The thread-local record is read with `const char *weida_nats_last_error_message(void)` (the
`Display` text), `const char *weida_nats_last_error_condition(void)` (NULL when none),
`int64_t weida_nats_last_error_max(void)` (-1 when none) and `int weida_nats_last_error_os_code(void)`;
`const char *weida_nats_strerror(int code)` takes either sign. NATS has no reason codes (the
server's own sentence is the condition), a loss cause or a fingerprint, so `libweida`'s getters for
those are not exported.

**Names that read like an ABI code mean something else, and the library does not blur them.**
`Error::ConnectionGone` (the connection ended under the call) is `WEIDA_NATS_ECONNECTION_GONE`, never
`WEIDA_NATS_ECLOSED`, which is a handle that was dropped. `Error::RequestTimeout` (no reply inside the
request's window), `Error::HandshakeTimeout` and `Error::WriteTimeout` are their own codes, never
`WEIDA_NATS_EAGAIN`, which is the caller's own wait giving up (R4): a request's *window* is an
argument of the request, the *timeout* of its `_wait` is R4's, and the two are different numbers.
`Error::NoResponders` is not `WEIDA_NATS_EREQUEST_TIMEOUT`: nobody listening, now, and somebody who
may have been listening and did not answer are different facts. `Error::Configuration` is a value
the Rust library refuses at configuration time; `WEIDA_NATS_EINVAL` is a NULL, an invalid UTF-8
string or an argument outside what the C type holds, which the ABI refuses before the library sees
it. `Error::InvalidSubject` is its own code, not `EINVAL`: a subject that breaks the grammar is
NATS's refusal with a rule to name. TLS material the core's builders refuse (a certificate that is
not PEM, a name that is not a DNS name) is `WEIDA_NATS_ECONFIGURATION`, not `WEIDA_NATS_ETLS`, which
is the handshake failing.

## Constants

Enumerations are `int`s taking a `WEIDA_NATS_<TYPE>_<VARIANT>` constant (R7).

| Type | Constants |
| --- | --- |
| `State` | `WEIDA_NATS_STATE_CONNECTED` 0, `_CLOSED` 1, `_FAILED` 2 |
| `RefusalKind` | `WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION` 0, `_INVALID_SUBJECT` 1, `_SUBSCRIPTION_LIMIT` 2, `_UNKNOWN` -1 (`RefusalKind` is non-exhaustive) |
| `Credentials` | `WEIDA_NATS_CREDENTIALS_NONE` 0, `_TOKEN` 1, `_USER_PASSWORD` 2, `_JWT` 3, `_NKEY` 4 |
| TLS verification | `WEIDA_NATS_TLS_VERIFY_PEER` 0, `_NONE` 1 |

**Numbers** of the Rust crate, as `#define`s, asserted equal to it at compile time:
`WEIDA_NATS_PORT` (4222), `WEIDA_NATS_NO_RESPONDERS_STATUS` (503), `WEIDA_NATS_SUBJECT_SEPARATOR`,
`_MATCH_ONE`, `_MATCH_MANY`, `WEIDA_NATS_MAX_REFUSAL_QUEUE`, and one `WEIDA_NATS_DEFAULT_*` per
default of `ConnectionOptions`: `_PING_INTERVAL_MS`, `_MAX_PINGS_OUT`, `_MAX_SUBSCRIPTIONS`,
`_MAX_PENDING_REQUESTS`, `_SUBSCRIPTION_QUEUE`, `_MAX_QUEUED_BYTES`, `_OUTGOING_QUEUE`,
`_REFUSAL_QUEUE`, `_HANDSHAKE_TIMEOUT_MS`, `_WRITE_TIMEOUT_MS`, `_MAX_RESOLVED_ADDRESSES`,
`_MAX_CONNECT_URLS`, `_MAX_HEADER_ENTRIES`, `_MAX_INBOUND_PAYLOAD`, `_MAX_INFO_LINE`,
`_MAX_INBOUND_CONTROL_LINE`, `_MAX_CONTROL_LINE`. The text constants `INBOX_PREFIX` and `LANG` are
absent: cbindgen cannot emit a string, and the prefix is `weida_nats_connection_options_set_inbox_prefix`'s
default.

## TLS

`weida_nats_tls_client` is the core's client TLS builder
([implementing.md](implementing.md#tls-values)): trust anchors, an optional client identity, the
name the certificate must carry, verification on or off.

| Function | Returns |
| --- | --- |
| `int weida_nats_tls_client_new(weida_nats_tls_client **out)` | 0 |
| `int weida_nats_tls_client_add_anchors_pem(const weida_nats_tls_client *b, const uint8_t *pem, size_t len)` | how many certificates were added; `-WEIDA_NATS_ECONFIGURATION` for text that is not PEM certificates |
| `int weida_nats_tls_client_add_anchors_path(const weida_nats_tls_client *b, const char *path)` | as above, reading the file now |
| `int weida_nats_tls_client_set_identity_pem(const weida_nats_tls_client *b, const uint8_t *chain, size_t chain_len, const uint8_t *key, size_t key_len)` | 0; the key is held in memory wiped on drop (for a server whose `INFO` says `tls_verify`) |
| `int weida_nats_tls_client_set_server_name(const weida_nats_tls_client *b, const char *name)` | 0; `-WEIDA_NATS_ECONFIGURATION` for text that is neither a DNS name nor an IP literal |
| `int weida_nats_tls_client_set_verify(const weida_nats_tls_client *b, int verify)` | 0; `-WEIDA_NATS_EINVAL` for a value not `WEIDA_NATS_TLS_VERIFY_*` |
| `void weida_nats_tls_client_drop(weida_nats_tls_client *b)` | |

The terms are an argument of `weida_nats_connection_connect_tls`, which copies them and **builds them
inside the op**: verifying with no trust anchor is refused there (`-WEIDA_NATS_ECONFIGURATION`)
because it could only fail every handshake. NATS has no second port: `INFO.tls_required` upgrades
the connection in place, and handing over terms is asking for TLS whatever the `INFO` says. The name
the certificate must carry is the terms' own when set, else the options' `tls_server_name`, else the
host. There are no server-side values: the library is a client.

## Options

Every setter returns 0, or `-WEIDA_NATS_EINVAL` for a NULL handle, a NULL required string or a
string that is not UTF-8 (the value is left unchanged). Durations in are milliseconds (`_ms`); a
flag is an `int` (0 false); an optional string is NULL for none. Setters take the field's own width:
`uint32_t` for a `u32`, `uint64_t` for a `u64` or a `usize` (a count, R7).

**`weida_nats_connection_options`** (`ConnectionOptions`): `_new`, `_set_name` (NULL for none),
`_set_verbose`, `_set_pedantic`, `_set_headers`, `_set_no_responders`, `_set_echo` (negative sends
nothing, 0 asks the server not to echo, positive asks for echo), `_set_require_tls`,
`_set_tls_server_name` (NULL for none), `_set_ping_interval_ms`, `_set_max_pings_out`,
`_set_inbox_prefix`, `_set_max_subscriptions`, `_set_max_pending_requests`,
`_set_subscription_queue`, `_set_max_queued_bytes`, `_set_outgoing_queue`, `_set_refusal_queue`,
`_set_max_connect_urls`, `_set_max_header_entries`, `_set_max_control_line`,
`_set_max_inbound_control_line`, `_set_max_info_line`, `_set_max_inbound_payload`,
`_set_handshake_timeout_ms`, `_set_write_timeout_ms`, `_set_max_resolved_addresses`, the credential
forms below, `_validate` (`ConnectionOptions::validate`: `-WEIDA_NATS_ECONFIGURATION` naming the
rule), `_drop`. Where a function takes `const weida_nats_connection_options *`, NULL is
`ConnectionOptions::new()`. A connect validates a copy itself, so calling `_validate` is for a caller
that wants the verdict earlier. **`subscription_queue` and `outgoing_queue` above `usize::MAX >> 3`**
(the largest capacity of a bounded channel) are `-WEIDA_NATS_ECONFIGURATION` naming the option, from
`_validate` and from the connect op, where they would otherwise reach a channel that panics.

**The credential form** is one enum in Rust (`Credentials`), so one setter replaces the one before:
`_set_credentials_none`, `_set_credentials_token(token)`,
`_set_credentials_user_password(user, password)`, `_set_credentials_jwt(jwt, signed_nonce)` and
`_set_credentials_nkey()`, and `_credentials_kind(o)` reads a `WEIDA_NATS_CREDENTIALS_*` constant
(`Credentials::name`, `is_some`). The two forms that **sign** the server's nonce, an NKey and a JWT
with `signed_nonce` non-zero, need the nonce queue below at connect; a connect that has the form and
no queue, or a queue and a form that signs nothing, is `-WEIDA_NATS_ECONFIGURATION`.

## Connecting

| Function | Rust | Notes |
| --- | --- | --- |
| `int weida_nats_connection_connect(ctx, host, uint16_t port, options, nonce, weida_nats_connection_connect_op **out)` | `Connection::connect` | plain TCP; `options` and `nonce` may be NULL |
| `int weida_nats_connection_connect_tls(ctx, host, port, options, tls, nonce, out)` | `Connection::connect_tls` | `tls` must not be NULL; TLS completes before any ordinary traffic |

`host` is a name or an address, `port` a number (`WEIDA_NATS_PORT` is 4222). The start functions
never block and copy their inputs; the connect (resolving, dialling, the TLS handshake, the `INFO`,
the `CONNECT` and the `PONG` that confirms it, bounded together by `handshake_timeout`) runs on the
reactor as the op.

| Function | Returns |
| --- | --- |
| `int weida_nats_connection_connect_op_fd(op, int64_t *out)` | 0; readable once the connect finished |
| `int weida_nats_connection_connect_op_wait(op, int64_t timeout_ms, weida_nats_connection **out)` | 0 and the connection; or the connect's failure: `-WEIDA_NATS_EIO`, `-WEIDA_NATS_EHANDSHAKE_TIMEOUT`, `-WEIDA_NATS_ESERVER` (condition: the sentence), `-WEIDA_NATS_EAUTHENTICATION_REQUIRED`, `-WEIDA_NATS_ETLS_REQUIRED`, `-WEIDA_NATS_ETLS`, `-WEIDA_NATS_ESIGNATURE`, `-WEIDA_NATS_ECONFIGURATION`, ...; `-WEIDA_NATS_EAGAIN`, `-WEIDA_NATS_EINTR`; a second wait is `-WEIDA_NATS_ECLOSED` |
| `void weida_nats_connection_connect_op_drop(op)` | aborts an unfinished connect |

## The connection

Getters of a connected `weida_nats_connection`:

| Function | Rust | Returns |
| --- | --- | --- |
| `int weida_nats_connection_info(c, weida_nats_info **out)` | `info` | a snapshot of the latest `INFO` |
| `int weida_nats_connection_refusals(c, weida_nats_refusals **out)` | `refusals` | a reader of the refusals sent from now on |
| `int weida_nats_connection_max_payload(c, uint64_t *out)` | `max_payload` | the bound every publish is checked against |
| `int weida_nats_connection_headers_supported(c)` | `headers_supported` | 1 or 0 |
| `int weida_nats_connection_is_lame_duck(c)` | `is_lame_duck` | 1 or 0 |
| `int weida_nats_connection_state(c, weida_nats_state **out)` | `state` | a snapshot |
| `void weida_nats_connection_drop(c)` | | |

`weida_nats_info_*` getters read `RemoteInfo` (`_server_id`, `_server_name`, `_version`, `_host`,
`_nonce` as R7 strings, NULL when absent; `_proto`, `_max_payload`; `_port(i, uint64_t *out)` 1 or 0;
`_headers`, `_auth_required`, `_tls_required`, `_tls_available`, `_tls_verify`, `_lame_duck` as 1 or
0; `_connect_url_count`, `_connect_url_at(i, index, len_out)`). `weida_nats_state_kind` reads a
`WEIDA_NATS_STATE_*` constant (`State::is_usable` is `== CONNECTED`) and `weida_nats_state_message`
the text a `FAILED` state carries.

**Operations** are ops: each start function never blocks, copies its inputs, never returns `EAGAIN`
or `EINTR` and spawns the work on the reactor; the op has `_fd`, `_wait(op, timeout_ms, ...)` and
`_drop`, takes its result once (R3b).

| Start function | Rust | The wait yields |
| --- | --- | --- |
| `weida_nats_connection_publish(c, subject, data, len, out)`, `_publish_with(c, subject, reply_to, headers, data, len, out)` | `publish`, `publish_with` | nothing |
| `weida_nats_connection_subscribe(c, subject, out)`, `_subscribe_with_queue_group(c, subject, queue_group, out)` | `subscribe`, `subscribe_with_queue_group` | `weida_nats_subscription **out` |
| `weida_nats_connection_request(c, subject, data, len, uint64_t window_ms, out)` | `request` | `weida_nats_message **out` |
| `weida_nats_connection_request_many(c, subject, data, len, window_ms, uint64_t max_responses, out)` | `request_many` | `weida_nats_replies **out` |
| `weida_nats_connection_flush(c, out)` | `flush` | nothing |
| `weida_nats_connection_close(c, out)` | `close` | nothing |
| `weida_nats_connection_lame_duck_notice(c, out)` | `lame_duck_notice` | `int *out`: 1 when the notice came, 0 when the connection ended first |
| `weida_nats_connection_closed(c, out)` | `closed` | `weida_nats_state **out`: the state it left to |

Subjects, reply subjects and queue groups are NUL-terminated UTF-8 strings; a payload is bytes and
a length (NULL only with length 0). **Publishing succeeds when the operation was queued for the
driver, and nothing more**: Core NATS has no publish acknowledgement, and `flush` (a `PING` and its
`PONG`) is only the proof that the server has *read* what came before it. What the server then
refuses arrives on the refusals. A payload above `max_payload` fails the op with
`-WEIDA_NATS_EPAYLOAD_TOO_LARGE` before anything is written, with the bound in
`weida_nats_last_error_max`; a block of headers on a server without them is
`-WEIDA_NATS_EHEADERS_UNSUPPORTED`.

**A request's window is not optional**: `window_ms` is an argument of `request` and
`request_many` because a request that can hang is a bug. It is a different number from the
`timeout_ms` of the op's `_wait` (R4, the caller's own patience): a request with a 2 000 ms window
waited on with a timeout of 0 gives up the *wait* at once and the request goes on. Three outcomes of
a request, three codes: a reply; `-WEIDA_NATS_ENO_RESPONDERS` (one round trip, where `headers` and
`no_responders` were negotiated); `-WEIDA_NATS_EREQUEST_TIMEOUT` (the window elapsed). A
scatter-gather finishes when the window closes or `max_responses` replies are in, with **what
arrived, which may be nothing**: an empty `weida_nats_replies` is a result, and
`max_responses` of 0 is `-WEIDA_NATS_ECONFIGURATION`, and so is one above `usize::MAX >> 3`, the
largest capacity a bounded channel can hold.

## Messages

`weida_nats_message` is `Message`, read only (R8 style): `_subject(m, len_out)` and `_reply_to(m,
len_out)` (NULL when there is none) are the exact octets, which need not be UTF-8; `_sid(m, uint64_t
*out)`; `_payload(m, len_out)` (never NULL for a live message, even when empty); `_headers(m,
weida_nats_header_block **out)` (1 and the block, 0 and NULL when the message carried none);
`_status(m)` (-1 for none) and `_is_no_responders(m)`; `_drop`. The payload is the buffer the server's
octets were read into, shared and not copied; the text of the subject is made when first asked for.

`weida_nats_header_block` is the block of a received message (`OwnedHeaders`): `_status` (-1 for
none), `_description` (NULL for none), `_len`, `_name_at(h, i, len_out)` and `_value_at(h, i, len_out)`
(in order, duplicates kept; NULL past the end), `_find(h, name, ignore_case, size_t *out)` (1 and the
index of the first entry, 0 when there is none; the case of a name is significant unless
`ignore_case` is non-zero), `_drop`.

`weida_nats_headers` is the block to publish (`OwnedHeaders`), a builder: `_new`, `_set_status`
(negative for none, `-WEIDA_NATS_EINVAL` above 999), `_set_description` (NULL for none),
`_push(h, name, value)` (keeps case and position; a repeated name is a second entry), `_len` and
`_drop`. A publish copies it, so it may be changed and published again; a byte the block cannot
carry is `-WEIDA_NATS_EENCODE` when it is published.

`weida_nats_replies` is the list of `request_many`: `_len`, `_at(r, i, out)` (a message handle
that shares the reply, `-WEIDA_NATS_EINVAL` past the end) and `_drop`; messages taken from it stay
valid.

Subject helpers are plain functions: `weida_nats_subject_matches(pattern, subject)` (1 or 0),
`weida_nats_check_publish_subject`, `_check_subscribe_subject` and `_check_queue_group` (0, or
`-WEIDA_NATS_EINVALID_SUBJECT` with the rule in `weida_nats_last_error_condition`).

## Subscriptions

`weida_nats_subscription` is `Subscription` and a try handle (R3a): `weida_nats_subscription_next(s,
timeout_ms, out)` takes the next message (0 and a message; 0 and NULL once the subscription has ended
and every message was taken; `-WEIDA_NATS_EAGAIN`, `-WEIDA_NATS_EINTR`, `-WEIDA_NATS_ECLOSED` once
the handle was dropped). `Subscription::next` takes `&mut self`; the handle serialises concurrent
callers on its lock (R5) and a try that gives up leaves the take in flight, so nothing it received
is lost. `Subscription::try_next` is `next` at timeout 0. `weida_nats_subscription_fd(s, out)` is the
readiness descriptor (R11); it is raised once when first asked for, so a message that arrived before
the first try is not missed, and that first try may find nothing, which R11 allows.

A subscription **ends** when it is unsubscribed, when its auto-unsubscribe count is reached (as the
server counts it: a copy this client had no room for counts too), when the server refuses it, or when
the connection goes away. `_unsubscribe(s, timeout_ms)` (`UNSUB <sid>`) and
`_unsubscribe_after(s, max_msgs, timeout_ms)` (`UNSUB <sid> <max>`; the count is the **total** on the
subscription, so one that has had that many ends at once) are tries too, on the same lock: the Rust
methods take `&mut self` and await room in the connection's command queue. An unsubscribe does not
wait behind a `next` in flight (a `next` with timeout -1 on another thread, or one that gave up and
left its wait in flight): it ends that wait, which hands the subscription back, and a `next` blocked
in another thread then returns 0 and NULL, the end of the stream. Messages the server had already
written stay readable after an unsubscribe (the ones a wait received on the way go to a stash `next`
reads first). `_drop` unsubscribes as dropping a Rust `Subscription` does.

Accessors: `_sid(s, uint64_t *out)`, `_subject(s, len_out)`, `_queue_group(s, len_out)` (NULL for
none), `_dropped(s, uint64_t *out)` and `_refusal(s, weida_nats_refusal **out)` (1 and the refusal
that ended it, 0 and NULL otherwise). `dropped` and `refusal` are the Rust accessors of the same
receiver the take holds: they read it live while it is idle and, while a take is in flight, read the
value as of the last take that began or finished (see the decisions).

A queue full for the subscription (`subscription_queue` messages, or `max_queued_bytes` of
messages over the connection) **drops** the copy and counts it: Core NATS is at-most-once, and
blocking would stall every other subscription on the connection.

## Refusals

`weida_nats_refusals` is `Refusals` and a try handle like the subscription: `_next(r, timeout_ms,
out)` takes the next `weida_nats_refusal` (also `Refusals::try_next` at timeout 0; 0 and NULL once
the connection has ended), `_fd`, `_lost(r, uint64_t *out)` (`Refusals::lost`, the refusals the
reader fell too far behind to have kept; `refusal_queue` bounds what is kept) and `_drop`.
`weida_nats_refusal` reads `Refusal`: `_kind` (a `WEIDA_NATS_REFUSAL_*` constant), `_subject` (NULL
when the sentence names none), `_reason` (the server's own sentence), `_drop`. A refusal is an
`-ERR` that leaves the connection alone: a publish or subscription outside the user's permissions, a
malformed subject, the subscription limit. The call that caused it returned long ago, which is why
this is where an application learns that a publish was not accepted.

## The nonce queue

`options::Signer` is a **synchronous callback** on the handshake: a closure that receives the
server's nonce unchanged and returns the signature (and for an NKey the public key). It runs on a
reactor thread while the connect op runs. A C ABI takes no callback (decision 10 of
[0045](../decisions/0045-the-c-abi-is-the-boundary.md)); the request becomes the core's request queue
([implementing.md](implementing.md#synchronous-callbacks-the-request-queue)). **The library never
holds key material, and neither does the C layer**: the application signs.

| Function | Returns |
| --- | --- |
| `int weida_nats_nonce_queue_new(uint64_t bound_ms, weida_nats_nonce_queue **out)` | 0; requests expire after `bound_ms` |
| `int weida_nats_nonce_queue_set_bound_ms(q, uint64_t ms)` | 0; for later requests |
| `int weida_nats_nonce_queue_fd(q, int64_t *out)` | 0; readable when a `_recv` will not block |
| `int weida_nats_nonce_queue_recv(q, int64_t timeout_ms, weida_nats_nonce_request **out)` | 0 and a request; `-WEIDA_NATS_EAGAIN`; `-WEIDA_NATS_ECLOSED` once dropped |
| `void weida_nats_nonce_queue_drop(q)` | refuses what waits and everything that comes |
| `const char *weida_nats_nonce_request_nonce(r, size_t *len_out)` | the nonce exactly as `INFO` carried it: the octets the signature is made over |
| `int weida_nats_nonce_request_answer(r, const char *signature, const char *public_key)` | 0; once. `signature` is `CONNECT.sig` (base64url text), `public_key` is `CONNECT.nkey` (NULL where the identity travels in a JWT). `-WEIDA_NATS_ECLOSED` when already answered or refused, or when the bound expired |
| `int weida_nats_nonce_request_refuse(r)` | 0; the connect fails with `-WEIDA_NATS_ESIGNATURE` |
| `void weida_nats_nonce_request_drop(r)` | refuses when not answered |

- **Serve the queue while the connect op runs.** Put `weida_nats_nonce_queue_fd` in the same
  `weida_nats_poll` set as the op's descriptor, or serve the queue on another thread. A caller that
  only waits on the op deadlocks until the bound refuses it. Every language binding says so.
- **The bound** is per queue; a request that waits past it is refused, and the connect then fails
  with `-WEIDA_NATS_ESIGNATURE`. Each request in service holds one reactor thread until it is answered
  or its bound expires (Tokio hands the worker's other tasks to another thread, so the reactor's I/O
  keeps running). The default is the caller's: 30 000 ms is the smoke test's and a reasonable
  interactive value; the handshake is bounded as a whole by `handshake_timeout` (15 s by default),
  which ends the exchange first.
- **A queue serves the connects it is given**, one request each (the nonce is asked once per
  handshake). It may be reused for a reconnect; drop it after the last connect.
- **An NKey answer without a public key** fails the connect with `-WEIDA_NATS_ESIGNATURE`: the server
  verifies against that key.

## Readiness and threads

Every op, the subscription, the refusals and the nonce queue have a descriptor (R11) usable in
`int weida_nats_poll(weida_nats_poll_item *items, size_t n, int64_t timeout_ms)` with
`WEIDA_NATS_POLLIN`; the contract and the item's layout are [poll.md](poll.md)'s, with the prefix.
Any handle may be used from any thread (R5); `_drop` wakes every wait on it with
`-WEIDA_NATS_ECLOSED`. `weida_nats_version(void)` is the workspace version every library of one
build carries, and `weida_nats_strerror(int)` describes a code of either sign.

## Decisions this mapping took

- **One handle per Rust type that a caller holds**, per-method op types
  (`weida_nats_connection_publish_op`, ...) as R1 names them, and read-only snapshots for what Rust
  lends (`RemoteInfo`, `State`). The Rust methods that differ in an argument share their op type:
  `publish` and `publish_with`, `subscribe` and `subscribe_with_queue_group`, `connect` and
  `connect_tls`.
- **`Subscription::next`, `unsubscribe` and `unsubscribe_after` and `Refusals::next` take `&mut self`**
  and are tries under the handle's lock (`Tried<Lent<..>>`), the pattern every `&mut self` receive of
  the other libraries copies. `unsubscribe` is a try rather than an op because it needs the same
  `&mut` receiver the take holds, and it **cancels a wait for the next message that is in flight**
  (a flag the wait polls, so the wait ends and hands the receiver back): without it an unsubscribe
  would sit behind a `next` that waits for a message that may never come. A message the cancelled
  wait had received is kept for `next`.
- **`Subscription::dropped`, `refusal` and `Refusals::lost` read the receiver the take holds.** The
  Rust crate offers no way to read them apart from it, so while a take is in flight the handle
  answers with the value as of the last take that began or finished (for `dropped` that is when a
  drop shows up in practice, beside a delivery; for `refusal`, the take of an ended subscription
  finishes). Exact when no take is in flight. A `poll_next` on `Subscription` in the Rust crate
  would remove the difference.
- **`SignNonce` is a queue with a bound** (above), and **`Credentials` is the options' credential
  form plus the connect's queue**: the form says whether a signer is wanted
  (`Credentials::Jwt { signer: Some(_) }`, `Credentials::Nkey`), the connect makes it from the queue it
  is given. A form that needs one with none given, or one given for a form that signs nothing, is
  `-WEIDA_NATS_ECONFIGURATION` from the op, never from the start function.
- **`connect` and `connect_tls` are two start functions, not a TLS setter on the options**: the
  Rust library takes the `rustls::ClientConfig` beside the options, and "handing over a config is
  asking for TLS" is a property of the call. The terms are built inside the op, so a start function
  never fails for a value the library will judge.
- **`request_many` yields a read-only list, `weida_nats_replies`**, not a callback and not a queue
  handle: the Rust method already returns what arrived inside the window as a `Vec`, so the list is the
  same value, and a caller that wants to stream replies subscribes to its own inbox.
- **Subjects, reply subjects and queue groups are UTF-8 strings on the way in** (R7's string rule),
  and exact octets on the way out. The Rust methods take bytes; a subject that is not UTF-8 cannot be
  published to or subscribed to through the ABI (`-WEIDA_NATS_EINVAL`), and one received on such a
  subject reads back through `_subject` unchanged.
- **Configuration is validated where the owning call runs** (`_validate` is the same check, run
  early): a connect op reports `-WEIDA_NATS_ECONFIGURATION`, not the start function.
- **`Error::Configuration` for core TLS refusals** (the library's `Error::Tls` is the handshake) and
  for the credential-form and queue mismatch above.
- **The context is the core's `Reactor`**, since the Rust crate has no context type of its own; no
  ambient-runtime constructor exists (no caller's Tokio runtime).
- **No reconnect and no JetStream**, as in the Rust library: `closed` reports why a connection ended
  and the retained `connect_urls` are readable, and redialling and re-subscribing are the caller's.
