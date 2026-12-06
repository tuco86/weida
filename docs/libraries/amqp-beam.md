# AMQP 1.0 for Erlang and Elixir (`crates/beam/weida_amqp`, against the C ABI `libweida_amqp` and the Python package `weida_amqp`) — feature parity

## 1. What a row means

The package is one OTP application, `weida_amqp`, built with rebar3: a NIF written in C against
`weida_amqp.h` (`c_src/weida_amqp_nif.c`), the module `weida_amqp` on top, and the value codec
`weida_amqp_value`; Elixir calls them as `:weida_amqp` and `:weida_amqp_value`. It is the AMQP 1.0
client of `crates/amqp/weida-amqp` over its C ABI `libweida_amqp` ([amqp-c.md](amqp-c.md),
[../c/amqp.md](../c/amqp.md)). It has two references, and every row is read against both:

- the **C ABI**: every function of `weida_amqp.h` is mapped here or has a row in §9 saying where
  its behaviour is reached instead. As in [weida-beam.md](weida-beam.md), the API is one function
  per C function, named like it without the `weida_amqp_` prefix, with a trailing timeout on
  every waiting function;
- the **Python package** `weida_amqp` ([amqp-py.md](amqp-py.md)), which is the API reference: its
  classes, methods and options are here in Erlang idiom (`{ok, _} | {error, Map}`, maps for
  options and values, binaries for octets, processes and messages for what Python does with
  `async for`), and every deliberate difference is a row of §7.

The protocol-level parity against AMQP 1.0 itself is [amqp.md](amqp.md) and is not repeated. The
JVM and JavaScript packages ([amqp-jvm.md](amqp-jvm.md), [amqp-js.md](amqp-js.md)) made the same
choices where Erlang has the same reasons. Verdicts are **present** (with the test), **refused**
(with the reason) or **absent** (with the reason); there is no "partial".

The machinery every BEAM application shares (waiting, handles, results given back, the loader
rule, the application contract, the TLS terms) is `weida_core` and
[crates/beam/shared](../../crates/beam/shared/README.md); [weida-beam.md](weida-beam.md) §2 to §5
describe it and hold here unless a row below says otherwise.

The tests are EUnit modules in `test/`: 82 unit tests (`weida_amqp_value_tests`,
`weida_amqp_values_tests`, `weida_amqp_errors_tests`, `weida_amqp_options_tests`,
`weida_amqp_surface_tests`, `weida_amqp_load_tests`: the codec, messages, termini and outcomes
built and read back through the library, errors, options, the surface; no socket) and 63
integration tests (`*_io_tests`: `weida_amqp_interop_io_tests`, 3 against fe2o3-amqp 0.18;
`weida_amqp_link_io_tests`, `weida_amqp_messages_io_tests`, `weida_amqp_termini_io_tests`,
`weida_amqp_waits_io_tests`, `weida_amqp_sasl_io_tests` and `weida_amqp_tls_io_tests` against
the scripted peer `test/weida_amqp_peer.erl` on loopback, over `gen_tcp` and `ssl`, TLS with
certificates from the `openssl` command line). No test has a time limit and none asserts a
wall-clock bound. `smoke.exs` runs from Elixir, `combination/weida_amqp_combination.erl` in the
combination of every application (§8).

**Which peer.** The foreign peer is **fe2o3-amqp 0.18**, the Rust example
`crates/amqp/weida-amqp/examples/fe2o3_peer.rs`, as for the other packages: one connection per run
as a child process (`receiver` or `sender`), which announces its port on its first line and exits
0 once its own assertions passed. The tests find the binary under `$CARGO_TARGET_DIR`, else the
workspace's `target/`, in the debug or the release profile, and where it has not been built skip
with the command that builds it (`cargo build -p weida-amqp --example fe2o3_peer`). No broker is
needed.

### 1.1 How the package is built

`c_src/weida_amqp_nif.c` (one NIF per `weida_amqp.h` function the package uses, or per value it
builds) and `c_src/glue.h` (what the shared C side needs of `libweida_amqp`, the TLS terms of
`crates/beam/shared/c_src/tls.h` included) are compiled with `crates/beam/shared/c_src` against
the loader stub `weida_amqp_dyn.h`: the NIF links no weida library and opens `libweida_full` of
`weida_native_full` when that application is present at this version, else the `libweida_amqp`
in its `priv/<platform>/`. `c_src/kinds.txt` lists the 24 handle kinds (the context, the
connection, the session, the link and the twenty ops) whose `_drop` and `_fd` the shared tools
generate the table of. Every call passes `timeout_ms = 0`. What a call hands out and the package
only reads (a delivery, an outcome, a state, an event, credit, windows, what the peer's `open` and
`attach` said) is copied into Erlang terms in the same NIF call and dropped; enumerations leave
the NIF as the header's integers and AMQP values as their encoded octets, and `weida_amqp` names
the one (atoms derived from the header's constants) and decodes the other (`weida_amqp_value`). A
value the package builds (connection, session and link options, a source, a target, a message,
an outcome, the TLS terms) is built by one NIF call from all of its fields, used by the call that
needs it, and dropped. Each value read out through an out-pointer is read in a statement after
the call that wrote it (gcc on x86-64 evaluates an argument list in an order of its own,
[mqtt-js.md](mqtt-js.md) §8).

## 2. Functions

| C ABI | Erlang (`weida_amqp`) | Python | Verdict |
| --- | --- | --- | --- |
| `weida_amqp_version`, `weida_amqp_strerror`, the `WEIDA_AMQP_*` constants | `version/0`, `strerror/1` (an R9 atom or an integer of either sign), `constants/0`, `constant/1` (with or without the prefix), `conditions/0`, `include/weida_amqp.hrl` (Python's eight constants) | `__version__`, `PORT`, `SECURE_PORT`, `DEFAULT_*`, `CONDITIONS` | present; `weida_amqp_load_tests` "the library is of this application's version", `weida_amqp_errors_tests` "every status constant of the header has a kind and a description", `weida_amqp_options_tests` "the defaults are the library's" |
| `weida_amqp_last_error_*` | read inside the NIF call that failed, into the failure map (§3) | the exception's attributes | present; `weida_amqp_errors_tests` "a refused option names the value", "a closed handle reads no record and is not confused with an earlier failure" |
| `weida_amqp_context_owned`, `_drop` | `context_owned(N)` (`N >= 1`, else `badarg`), `drop/1` for every handle | the context `connect` makes | present; `weida_amqp_surface_tests` "a context owns a reactor, and its term is the reactor's", "the worker threads are at least one", "a dropped context refuses a connect with HandleClosed" |
| `weida_amqp_connection_connect` and its op | `connect(Host, Port, Options, Timeout)` (a context of `worker_threads` threads, 1 by default, made and dropped around the connect, as Python, JavaScript and the JVM do), `connection_connect(Context, Host, Port, Options, Timeout)` with the caller's context; the op is started, awaited and dropped on every path, which aborts an unfinished connect | `connect(host, port, **options)` | present; every io test, `weida_amqp_link_io_tests` "a connect that is given up leaves nothing behind", `weida_amqp_surface_tests` "a connect refuses what it cannot send before it starts" |
| `weida_amqp_connection_options_*` (new, setters, getters, the SASL choices, `_set_tls`, `_validate`) | the connect's options map (§6), built by one call and validated before a socket opens; `connection_options_validate/1` reads every value back (the password never), `connection_get_options/1` a connection's | the keywords of `connect` | present; `weida_amqp_options_tests` "the options read back, the password never", "the defaults are the library's", `weida_amqp_messages_io_tests` "the connection reads back the options it was made with" |
| `weida_amqp_tls_client_*` | the `tls` key: the shared TLS terms of `weida_core_tls` (`ca`, `identity`, `server_name`, `verify`), with `tls_mode` `direct` (TLS from the first octet, the default with `tls`) or `layered` (the TLS protocol header, then TLS) | `TlsClient`, `tls_mode=` | present; `weida_amqp_tls_io_tests` (fifteen, both modes) |
| `weida_amqp_connection_begin` and its op, `weida_amqp_session_options_*` | `connection_begin(Connection, Timeout)`, `connection_begin(Connection, Options, Timeout)` with `incoming_window`, `outgoing_window`, `handle_max`, `offered_capabilities`, `desired_capabilities`; `session_options_new/1` builds the options as the begin does and reads every value back through the getters | `Connection.begin(...)` | present; every io test past the open, `weida_amqp_options_tests` "the session options read back, the defaults the library's" |
| `weida_amqp_connection_close`, `_closed` and their ops | `connection_close(Connection, Timeout)`, `connection_close(Connection, Condition, Description, Timeout)` (either `undefined`), idempotent; `connection_closed(Connection, Timeout)` waits for the state it left `open` to | `Connection.close(...)`, `Connection.closed()` | present; `weida_amqp_link_io_tests` "detaching, ending and closing say why", `weida_amqp_messages_io_tests` "the connection reports what the peer opened with" |
| `weida_amqp_connection_state` and `weida_amqp_state_*` (`kind`, `is_usable`, `condition`, `failure`, `refusal`) | `connection_state/1` and `connection_closed/2`: `#{kind := open \| closing \| closed \| failed, usable, condition, failure, refusal}`; `refusal` is the failure a call on the connection would get (`state_refusal`, classified as §3), `undefined` while it is usable | `Connection.state` | present; `weida_amqp_termini_io_tests` "a connection the peer closed says why a call is refused", `weida_amqp_link_io_tests` "a condition is its own kind" |
| `weida_amqp_connection_remote` and `weida_amqp_remote_open_*` | `connection_remote/1`: `#{container_id, hostname, max_frame_size, channel_max, idle_time_out_ms, offered_capabilities, desired_capabilities, outgoing_frame_size}` | `Connection.remote` | present; `weida_amqp_messages_io_tests` "the connection reports what the peer opened with", `weida_amqp_termini_io_tests` "the capabilities the peer offered are read back" |
| `weida_amqp_session_attach` and its op, `weida_amqp_link_options_sender`, `_receiver`, the link options setters and getters | `session_attach(Session, Name, Role, Address, Timeout)`, `session_attach(.., Options, Timeout)`: Role `sender` or `receiver`, Address the own terminus's address or `undefined`, the options `snd_settle_mode`, `rcv_settle_mode`, `max_message_size`, `dynamic`, `source`, `target`, `initial_delivery_count`, the capabilities; `link_options_validate/4` builds them as the attach does and reads every value back | `Session.attach(name, role, address, ...)` | present; every link test, `weida_amqp_options_tests` "the link defaults are valid for both roles", "a settle mode outside the set is refused with the names", "a whole terminus and the other end's" |
| `weida_amqp_source_*`, `weida_amqp_target_*` (new, setters, getters, `_encode`, `_decode`) | maps (`address`, `durable`, `expiry_policy`, `timeout` in seconds, `dynamic`, `dynamic_node_properties`, `capabilities`; a source's `distribution_mode`, `filter`, `default_outcome`, `outcomes`), built by the call that uses them; `source_encode/1`, `source_decode/1`, `target_encode/1`, `target_decode/1` | `Source`, `Target` | present; `weida_amqp_values_tests` "a source with everything set", "a dynamic target", "what is not set reads as the library's default", "a name outside the set is refused with the names" |
| `weida_amqp_session_flow`, `_end` and their ops | `session_flow(Session, Echo, Timeout)`, `session_end(Session, Timeout)`, `session_end(Session, Condition, Description, Timeout)` | `Session.flow`, `Session.end` | present; `weida_amqp_link_io_tests` "detaching, ending and closing say why", "the session windows are readable" |
| `weida_amqp_session_outgoing_channel`, `_incoming_channel`, `_get_state`, `_windows`, `_may_send`, and `weida_amqp_session_state_*`, `weida_amqp_windows_*` | `session_outgoing_channel/1`, `session_incoming_channel/1` (`undefined` before the peer's `begin`), `session_get_state/1`, `session_windows/1`, `session_may_send/1` | `Session` properties | present; "the session windows are readable", "a session reports how it ended" |
| `weida_amqp_session_next_event`, `weida_amqp_session_event_*` | `session_next_event(Session, Timeout)` (`{ok, #{kind := ended, error}}`, then `eof`), `session_events_deliver(Session, To)` (messages `{weida_amqp_session_event, Session, Result}`) | — | present, an addition from the C ABI; "a session reports how it ended" |
| `weida_amqp_link_grant_credit`, `_drain`, `_stop`, `_replenish_session_window` and their ops | `link_grant_credit(Link, Credit, Timeout)` (sets, does not add), `link_drain/2`, `link_stop/2`, `link_replenish_session_window/2` | `Link.grant_credit`, `drain`, `stop`, `replenish_session_window` | present; "nothing arrives before credit is granted", "a drain and a stop go out as flows" |
| `weida_amqp_link_accept`, `_reject`, `_release`, `_modify`, `_settle` and their ops, `weida_amqp_outcome_*` | `link_accept/3`, `link_reject/3,5`, `link_release/3`, `link_modify/5` (each flag `true`, `false` or `undefined`, the ABI's none), `link_settle(Link, First, Last, Disposition, Timeout)` with an outcome atom or map; `outcome_new/1` builds an outcome and reads it back; `received` is refused with Python's text | `Link.accept`, `reject`, `release`, `modify`, `settle_range` | present; "the settling calls reach the peer as their dispositions", `weida_amqp_values_tests` "the four outcomes answer their two questions", "a modification's flags are tri-state", "received is not an outcome" |
| `weida_amqp_link_settled` and its op | `link_settled(Link, DeliveryId, Timeout) -> {ok, Outcome}`; a delivery this end does not hold is `'Configuration'` | `Link.settled` | present; `weida_amqp_messages_io_tests` "send nowait returns the delivery and settled waits for its outcome", `weida_amqp_waits_io_tests` "a settled wait that times out loses nothing" |
| `weida_amqp_link_send`, `_send_payload` and their ops, `weida_amqp_sent_*` | `link_send(Link, Message, Timeout) -> {ok, Outcome \| undefined}` (`undefined` on a link that settles on send), `link_send_nowait/3 -> {ok, #{delivery_id, delivery_tag, frames, settled}}`, `link_send_payload(Link, Octets, Timeout)` (an encoded message sent as its octets, an addition) | `Link.send`, `send_nowait` | present; "a send returns the outcome the peer committed to", "a rejection arrives as an outcome", "an encoded message is sent as its octets", "a sender in settled mode has no outcome to wait for", `weida_amqp_interop_io_tests` "a send is accepted by a fe2o3 receiver", "a pipelined send is settled by the same peer" |
| `weida_amqp_link_detach` and its op | `link_detach(Link, Timeout)`, `link_detach(Link, Closed, Condition, Description, Timeout)` | `Link.detach` | present; "detaching, ending and closing say why" |
| `weida_amqp_link_name`, `_role`, `_output_handle`, `_input_handle`, `_get_state`, `_negotiated`, `_remote_source`, `_remote_target`, `_credit`, `_may_send`, `_unsettled`, and `weida_amqp_link_state_*`, `weida_amqp_negotiated_*`, `weida_amqp_credit_*`, `weida_amqp_unsettled_*`, `weida_amqp_pending_*` | the functions of those names; `link_negotiated/1` adds the addresses of the termini the peer created as `source_address` and `target_address` | `Link` properties | present; "the answering attach is data and is readable", `weida_amqp_waits_io_tests` "one process reads a link while another waits on it", `weida_amqp_termini_io_tests` "a dynamic source asks the peer for a node and reads back its address" |
| `weida_amqp_link_next_delivery`, `weida_amqp_delivery_*` | `link_next_delivery(Link, Timeout)` (`{ok, Delivery}`, `eof` once the link detached and every delivery was taken), `link_deliver(Link, To)` (messages `{weida_amqp_delivery, Link, Result}`), `deliver_stop/1`; a delivery is `#{delivery_id, delivery_tag, message_format, settled, handle, payload}` | `Link.next_delivery`, `async for` | present; "the deliveries arrive as messages, and a stop leaves the link usable", `weida_amqp_interop_io_tests` "a delivery from a fe2o3 sender is settled from erlang" |
| `weida_amqp_link_next_event`, `weida_amqp_link_event_*` | `link_next_event(Link, Timeout)`: `#{kind := delivery \| outcome \| flow \| detached, ...}`, then `eof`; `link_events_deliver(Link, To)` (messages `{weida_amqp_link_event, Link, Result}`) | — | present, an addition from the C ABI; "the link events report the flow, the outcome and the detach", `weida_amqp_waits_io_tests` "the link events arrive as messages, and a stop loses none" |
| `weida_amqp_message_new_data`, `_new_value`, `_new`, `_add_body_data`, `_add_body_sequence`, the header and properties setters, `_set_property_encoded`, the annotation and footer setters, `_encode` | a message map (§6) or bare iodata (one data section), built by one call: `body` (one data section; with `text => true` an amqp-value string), `value` (one amqp-value), `data` (data sections, each kept), `sequence` (amqp-sequence sections, each a list), exactly one of them; `message_encode/1` | `Message(...)` | present; `weida_amqp_values_tests` "bytes are one data section", "data sections keep their boundaries", "sequence sections are lists, each kept", "every header field", "every property", "an identifier is one of four types", "application properties keep their types", "annotations and the footer are maps with symbol keys", `weida_amqp_messages_io_tests` "every field of a send reaches the wire", "data and sequence sections a send writes reach the wire" |
| `weida_amqp_message_decode`, the message getters, `weida_amqp_message_body_*` | `message_decode/1` and, on a delivery, `delivery_sections/1`, `delivery_body/1`, `delivery_header/1`, `delivery_properties/1`, `delivery_application_properties/1`, `delivery_message_annotations/1`, `delivery_delivery_annotations/1`, `delivery_footer/1`, `delivery_bare_message/1`; the sections carry `body_kind`, `body` (data sections joined, Python's `body()`) and `body_sections` (each section as it arrived) | `Delivery` sections | present; `weida_amqp_messages_io_tests` "the sections a peer wrote are read", "sequence sections a peer wrote are read, each", "a message that does not decode is a decode failure and stays settleable", `weida_amqp_link_io_tests` "a delivery is a value: its sections read the same on every access", `weida_amqp_values_tests` "the bare message is the octets after the delivery annotations" |
| `weida_amqp_bytes_*` | binaries | `bytes` | present by construction |
| `weida_amqp_condition_name`, `_description`, `_has_description`, `_drop` | `#{condition, description}` maps in states, events and outcomes | `(condition, description)` | present; "a condition is its own kind", "a rejection carries its reason" |
| `weida_amqp_unmapped_channel_condition` | `unmapped_channel_condition/0` | — | present, an addition |
| the ops (`*_op`, `*_op_fd`, `*_op_wait`, `*_op_drop`) | not exposed: a function starts its op, waits, and drops it when the wait ends | `Op`, internal | refused: an op is the C caller's way to wait |
| `*_drop`, `weida_amqp_link_events_fd`, `weida_amqp_session_events_fd` | `drop/1` and the garbage collector; the descriptors are watched by `weida_core` | `close()`, the event loop | present by construction (`kinds.txt`) |

## 3. Errors

A failure is `{error, Map}`, the map carrying:

- `kind`: what failed, **the name of the Python package's exception class for it** as an atom:
  the 17 variants of the library's `Error` (`'Io'`, `'Runtime'`, `'Decode'`, `'Encode'`,
  `'BadProtocolHeader'`, `'SecurityLayerRequired'`, `'VersionMismatch'`, `'Sasl'`,
  `'NoSharedSaslMechanism'`, `'Tls'`, `'Closed'`, `'Local'`, `'IdleTimeout'`, `'WriteTimeout'`,
  `'HandshakeTimeout'`, `'ConnectionGone'`, `'Configuration'`), the 28 conditions of Part 2
  sections 2.8.15 to 2.8.18 and Part 4 section 4.5.8 (`'NotFound'`, `'LinkStolen'`, ...,
  `conditions/0` maps each to its `amqp:` symbol), the ABI's five (`'Timeout'`, `'Interrupted'`,
  `'InvalidArgument'`, `'HandleClosed'`, `'Panic'`), and `'AmqpError'` for a code this package
  does not know;
- `code`: the R9 code as a snake_case atom (`io` to `configuration`, then the ABI's `again`,
  `intr`, `inval`, `closed`, `panic`), an integer for a code this package does not know;
- `message`: the library's text (Python's `cause`);
- each only where it applies: `condition`, the `amqp:` symbol the peer or this client closed with
  (or the step a handshake timed out in); `reason_code`, the SASL outcome code of a `'Sasl'`;
  `os_code`, the OS error of an `'Io'` (Python's `os_errno`); `delivery_id`, on a `link_send/3`
  that timed out once its message was on the wire (§4).

The classification is Python's `_errors.class_of`, implemented once in `weida_amqp`: a condition
of the specification's table wins over the variant that carried it (`connection_closed` and
`local`), a vendor condition keeps the variant, and a condition means nothing to a failure that
is not a close. The peer closing the connection (`'Closed'`, code `connection_closed`) is not a
dropped handle (`'HandleClosed'`, code `closed`), and the caller's own wait giving up
(`'Timeout'`, code `again`) is not the library's deadline (`'HandshakeTimeout'`, ...). Present;
`weida_amqp_errors_tests` (all fourteen), `weida_amqp_link_io_tests` "a condition is its own
kind", `weida_amqp_sasl_io_tests` "a peer that offers another mechanism is a named failure".

A caller's mistake (a term of the wrong shape, an unknown key, a value the C type cannot hold, a
string with a NUL) raises `badarg` before C sees it: Python's `TypeError` and `ValueError` of the
package's own checks. A name outside its set (a role, a settle mode, a durability, an expiry
policy, a distribution mode, an outcome, a TLS mode) and a SASL choice the protocol cannot express
are `'Configuration'` with Python's texts, never defaulted. A refusal of the library is the
failure map, with the library's code and text. Present; `weida_amqp_errors_tests` "a caller's
mistake is badarg", `weida_amqp_options_tests` "two SASL mechanisms are refused", "PLAIN needs
both a username and a password", "a role outside the set is refused", `weida_amqp_values_tests`
"a misspelled name is refused, not defaulted".

## 4. Waiting

| Behaviour | Verdict |
| --- | --- |
| No NIF call blocks a scheduler and none is dirty: every C call passes `timeout_ms = 0`, and the calling process waits in `receive` for the handle's descriptor through the VM's poller (`weida_core`, [weida-beam.md](weida-beam.md) §4) | present by construction; every io test past its first `again` |
| Every waiting function takes a trailing `Timeout` (milliseconds or `infinity`); a passed timeout drops the operation and returns `#{kind := 'Timeout', code := again}` | present; `weida_amqp_surface_tests` "every function that waits takes a trailing timeout", "the waiting functions are the ones exported with a timeout last", `weida_amqp_waits_io_tests` "a timeout that cannot be counted is badarg" |
| A timeout of 0 tries once and does not wait | present; "a timeout of zero tries once and does not wait" |
| A receive that times out, or whose process is killed while it waits, loses nothing: the delivery stays in the library, and one taken in the instant the caller left goes back to the link for the next receive, also one already waiting on the descriptor | present; "a receive that times out loses nothing and leaves the link usable", "a receive whose process died leaves the delivery to the next", "a delivery a stopped delivery process took reaches the receive already waiting" |
| Deliveries and the link's and session's events as messages (`link_deliver/2`, `link_events_deliver/2`, `session_events_deliver/2`), Python's `async for`: `deliver_stop/1` leaves the stream usable and loses nothing; a dead receiving process ends the pump. A delivery given back is held in the events' form, so it is the next delivery and the next event alike | present; "the deliveries arrive as messages, and a stop leaves the link usable", "the link events arrive as messages, and a stop loses none", "a delivery given back is the next event too" |
| A `link_settled/3` that times out keeps the outcome: the op is waited once more at the deadline, an outcome of that instant is returned, and an op that had not finished is dropped, which leaves the outcome with the link for the next `link_settled/3` of that delivery (Python's salvage, the JVM's and JavaScript's wait once more). A `link_send/3` that times out once its message is on the wire carries the `delivery_id` for it | present; "a settled wait that times out loses nothing", "a send that times out on the wire carries its delivery id" |
| The reads of a link or a session (credit, state, windows, ...) answer while another process waits on it; one that meets an operation of the same object in progress (`again`) asks again a millisecond later | present; "one process reads a link while another waits on it" |
| The same calls from any process | present; "the send to accepted runs unchanged from a process of its own" |

## 5. SASL and TLS

| Behaviour | Verdict |
| --- | --- |
| SASL PLAIN (`sasl_user` with `sasl_password`), ANONYMOUS (`sasl_anonymous => true`) and EXTERNAL (`sasl_external => true`, or an authorization identity as a binary); one mechanism, since AMQP chooses one and does not negotiate: two are `'Configuration'`, and so is PLAIN with half its pair | present; `weida_amqp_sasl_io_tests` "plain sends the username and the password", "anonymous sends no credentials", `weida_amqp_tls_io_tests` "a client identity is presented and EXTERNAL authenticates with it", "an EXTERNAL authorization identity is the initial response" |
| A peer offering no mechanism the client asked for is `'NoSharedSaslMechanism'` | present; "a peer that offers another mechanism is a named failure" |
| TLS `direct` (Part 5 section 5.2, TLS from the first octet: `amqps`) and `layered` (the TLS protocol header in the clear, then TLS on the same socket); `tls` alone is `direct`, `tls_mode` without `tls` is `'Configuration'` | present; "a server the client trusts is an encrypted connection", "layered TLS is negotiated in band", "a mode without terms is refused" |
| Trust, server names and identities as the shared TLS terms say: a server of another authority or a certificate for another name is `'Tls'` naming why, `verify => false` accepts any certificate, verifying with no authority is refused before a socket opens, `tls_server_name` names the server instead of the host | present; "a server of another authority is not trusted", "a certificate for another name is not accepted", "not verifying accepts any certificate", "verifying with no authority is refused before a socket is opened", "the server name can be set on the connection instead" |

## 6. Options and values

The options are maps; `undefined` values are left out. Durations are whole milliseconds (`_ms`)
but a terminus `timeout`, which the protocol counts in seconds. A key the package does not know,
or a value out of its C type, is `badarg`; a refusal of the library is the failure of the call
(kind `'Configuration'`).

| Python keyword | Erlang key | Verdict |
| --- | --- | --- |
| `container_id` (default `"weida-amqp-py"`) | `container_id` (default `<<"weida-amqp-beam">>`) | present; `weida_amqp_surface_tests` "the default container id is this package's" |
| `hostname`, `max_frame_size`, `channel_max`, `offered_capabilities`, `desired_capabilities`, `max_resolved_addresses`, `worker_threads` | the same | present; "the options read back, the password never", "a frame size below the minimum names it", "the types are held" |
| `idle_time_out`, `handshake_timeout`, `close_budget`, `write_timeout` (seconds) | `idle_time_out_ms` (0 is none, as on the wire), `handshake_timeout_ms`, `close_budget_ms`, `write_timeout_ms` | present; "an idle time-out of zero is none", "a duration the clock cannot express is badarg" |
| `sasl_user`, `sasl_password`, `sasl_anonymous`, `sasl_external` | the same (§5) | present |
| `tls`, `tls_mode`, `tls_server_name` | `tls` (the shared TLS terms), `tls_mode` (`direct`, `layered`), `tls_server_name` | present; "a TLS mode outside the set names the set" |
| `Connection.begin` keywords | `incoming_window`, `outgoing_window`, `handle_max`, `offered_capabilities`, `desired_capabilities` | present; "the session options read back, the defaults the library's" |
| `Session.attach` keywords | `snd_settle_mode` (`unsettled`, `settled`, `mixed`), `rcv_settle_mode` (`first`, `second`), `max_message_size`, `dynamic`, `source`, `target`, and the additions `initial_delivery_count`, `offered_capabilities`, `desired_capabilities` | present; "every settle mode is accepted", "the terminus of this end is not named twice", "a terminus of the wrong shape is badarg" |
| `Message(body, text=, value=, **fields)` | a map: `body`, `text`, `value`, and the additions `data` and `sequence` (§2); the header fields `durable`, `priority`, `ttl_ms`, `first_acquirer`, `delivery_count` (the header is sent only when one is set); the properties `message_id`, `correlation_id` (a binary string, an integer, `{binary, _}` or `{uuid, _}`), `user_id`, `to`, `subject`, `reply_to`, `content_type`, `content_encoding`, `group_id`, `reply_to_group_id`, `group_sequence`, `absolute_expiry_time`, `creation_time` (milliseconds); `application_properties` (a map, or pairs in the order sent), `message_annotations`, `delivery_annotations`, `footer` (maps; binary keys are symbols) | present; `weida_amqp_values_tests`, `weida_amqp_options_tests` "a message field is held to its type" |
| AMQP values (`Symbol`, `Described`, `uuid.UUID`, ...) | the codec `weida_amqp_value`: `null`, booleans, integers (long, ulong above), floats, a binary is a string, `{symbol, Text}`, `{binary, Octets}`, `{uuid, <<_:128>>}`, lists, maps, `{described, Descriptor, Value}`; a symbol key reads as its text unless two keys would read alike | present; `weida_amqp_value_tests` (eleven) |

## 7. Deliberate differences from the Python package

| Python | Erlang | Why |
| --- | --- | --- |
| two modules: asyncio and `weida_amqp.sync` | one module; every waiting function blocks its calling process with a trailing timeout, and concurrency is processes | a waiting process is the BEAM's future |
| 51 exception classes | one failure map with `kind` (§3) | `{error, _}` is the Erlang idiom; `except LinkStolen` is a match on `#{kind := 'LinkStolen'}` |
| `next_delivery()` returns `None` once the link detached, and the sync one `None` on a timeout | `link_next_delivery/2` returns `eof` at the end and `'Timeout'` on a timeout; the same for `link_next_event/2` and `session_next_event/2` | an end of stream is a value in Erlang (`file:read/2`), and a timeout is not an end |
| `Delivery` decodes its sections once and caches them | `delivery_sections/1` and the section functions decode on every call | a delivery is an immutable term; repeated access returns equal values ("a delivery is a value: its sections read the same on every access") |
| `body()` joins data sections | `body` joins them too, and `body_sections` keeps each section; `data` and `sequence` send them | the C ABI writes and reads every body form, and the boundaries are part of the message (Part 3 section 3.2) |
| keyword arguments, value classes | maps, checked at the call that uses them | the Erlang idiom for many optional fields |
| durations in seconds (floats) | milliseconds (`_ms`) | integers, named by unit; no float rounding |
| `ECLOSED` and `ECONNECTION_CLOSED` | `'HandleClosed'` (code `closed`) and `'Closed'` (code `connection_closed`), as Python | the dropped handle and the peer's close stay apart |
| a process killed while a `settled` waits: Python's cancelled task keeps an outcome its op took | an outcome the op took in the instant the process was killed is lost with the process, as any term in its heap; an op that had not finished is dropped and leaves the outcome with the link | a killed process runs no code; the timeout path keeps it (§4) |
| `async for` over deliveries | `link_deliver/2` and `deliver_stop/1`, or a loop over `link_next_delivery/2` | messages are a process's stream |
| an exception survives `pickle` | a failure map is a term | any term survives `term_to_binary/1` |

What the package adds over Python, each from the C ABI: `connection_connect/5` with the caller's
context, `connection_get_options/1`, `connection_options_validate/1`, `session_options_new/1`,
`link_options_validate/4`, `link_send_payload/3`, the link's and the session's events
(`link_next_event/2`, `link_events_deliver/2`, `session_next_event/2`,
`session_events_deliver/2`), the `refusal` of a connection state, `unmapped_channel_condition/0`,
`strerror/1`, `constants/0`, `initial_delivery_count` and the link capabilities, the `data` and
`sequence` bodies with `body_sections`, and the `code` of a failure.

## 8. Packaging

| Row | Verdict |
| --- | --- |
| One OTP application `weida_amqp` over `weida_core`, by the application contract of `crates/beam/shared/README.md`: `c_src/build.sh` builds `priv/<platform>/weida_amqp_nif.so` against `$WEIDA_LIB_DIR` and copies `libweida_amqp` beside it; without `WEIDA_LIB_DIR` it takes the prebuilt `priv/` | present; `crates/beam/shared/check.sh` and the `beam-linux-*` jobs, which name no application |
| The NIF links no weida library and refuses a C library of another version | present; the build checks the NIF's `NEEDED` entries or load commands, `weida_amqp_load_tests` "the library is of this application's version" |
| The loader rule: `libweida_full` of `weida_native_full` at exactly this version, else its own `libweida_amqp`; `library_path/0` says which | present; `weida_amqp_load_tests` "this node follows the loader rule", the combination (`combination/weida_amqp_combination.erl`: weida's in-process round trip runs while an AMQP connect waits on its descriptor, both over one `libweida_full`, whose thread-local record a second consumer reads; the node maps one weida library) |
| The package runs alone with no Rust toolchain | present; `crates/beam/shared/package.sh` compiles the staged package in a fresh directory and runs `smoke.exs` there: the version, the codec, a message encoded and decoded, an outcome, the refusals and a context, and with `full` a connect to a closed port that fails as `'Io'` and a send accepted by a scripted peer |
| The version is the workspace version, computed at compile time | present; `smoke.exs` checks `WEIDA_WORKSPACE_VERSION` |
| Elixir calls `:weida_amqp` and `:weida_amqp_value` directly; no Elixir module | present; `smoke.exs` |
| Hex: `weida_amqp` at the workspace version with the natives of linux-amd64 and linux-arm64, `weida_core` required and `weida_native_full` optional at exactly it, MIT and Apache-2.0 | present as the `publish-hex` dry run (`crates/beam/shared/README.md`, "Publishing") |
| Linux amd64 and arm64 | present; the `beam-linux-amd64` and `beam-linux-arm64` jobs |
| macOS | present on arm64 by hand: both tiers, the smoke, the package and the combination on darwin-arm64; no job builds them there |
| Windows | absent: no Windows BEAM job, and the NIF selects POSIX descriptors |

## 9. What is not mapped

Each row is a C function with no Erlang function of its own, and where its behaviour is reached.

| C ABI | Verdict |
| --- | --- |
| `weida_amqp_message_set_property_null`, `_boolean`, `_long`, `_ulong`, `_double`, `_string`, `_symbol`, `_binary`, `weida_amqp_message_property_kind` and the typed property getters | absent: `application_properties` goes through `weida_amqp_message_set_property_encoded` with the value encoded by `weida_amqp_value` (null, boolean, long, ulong, double, string, symbol, binary, uuid) and comes back decoded by the same codec; `weida_amqp_values_tests` "application properties keep their types", "a property the section cannot hold is refused" |
| `weida_amqp_message_remove_property` and the `weida_amqp_message_clear_*` functions (header, properties section, message-id, correlation-id, creation time, absolute expiry time, group sequence, body) | absent: they change a built message, and a message map is built whole by one call; a field left out is never set. Python has no counterpart either |
| `weida_amqp_message_set_body_data`, `_set_body_value` | absent: they replace a built message's body; `body`, `text` and `value` build it through `weida_amqp_message_new_data` and `_new_value` (§2) |
| `weida_amqp_message_body_value_kind`, `_body_value_string` | absent: the decoded `body` term says both (a binary is a string, `{symbol, _}` a symbol, ...); `weida_amqp_values_tests` "a text body is an amqp-value string", "a value body is any value" |
| `weida_amqp_message_copy`, `weida_amqp_outcome_copy` | absent: messages and outcomes are immutable terms |
| `weida_amqp_delivery_message` | absent: `delivery_sections/1` decodes the delivery's payload with `weida_amqp_message_decode`, the same decoder with the same bare-message place; "the sections a peer wrote are read", "a message that does not decode is a decode failure and stays settleable" |
| `weida_amqp_condition_new` | absent: no C function takes a condition; the closing calls take the condition and description as strings, which `connection_close/4`, `session_end/4`, `link_detach/5`, `link_reject/5` and a rejected disposition's `condition` and `description` take |
| `weida_amqp_connection_options_set_container_id` | absent: `container_id` goes to `weida_amqp_connection_options_new`, which takes it; "the default container id is this package's" |
| `weida_amqp_connection_options_clear_offered_capabilities`, `_clear_desired_capabilities`, the same of `weida_amqp_session_options` and `weida_amqp_link_options`, `weida_amqp_source_clear_outcomes`, `_clear_capabilities`, `weida_amqp_target_clear_capabilities` | absent: a list is given whole in the map and added in order to a new value |
| `weida_amqp_link_options_set_name`, `_set_role` | absent: the name and the role go to `weida_amqp_link_options_sender` or `_receiver` from the Name and Role arguments of `session_attach/5,6`; read back by `link_options_validate/4`, `link_name/1` and `link_role/1`; "the link defaults are valid for both roles", "a role outside the set is refused" |
| `weida_amqp_source_at`, `weida_amqp_target_at` | absent: the Address argument of `session_attach/5,6`, or `#{address => A}`, sets the address on a new terminus |
| `weida_amqp_source_new_dynamic` | absent: `dynamic => true` (or `source => #{dynamic => true}`) builds the same source; the address the peer assigned is `link_negotiated/1`'s `source_address` and `link_remote_source/1`'s `address`; `weida_amqp_termini_io_tests` "a dynamic source asks the peer for a node and reads back its address" |
| `weida_amqp_target_anonymous` | absent: a sender attached with Address `undefined` builds `weida_amqp_target_new`, which the header says is the same value; each message carries its `to`; "an anonymous sender sends each message to its own to" |
| `weida_amqp_remote_open_offers` | absent: `connection_remote/1`'s `offered_capabilities` is the whole list; whether the peer offered one is `lists:member/2`; "the capabilities the peer offered are read back" |
| `weida_amqp_poll` | absent: the VM's poller watches every descriptor (`enif_select`); nothing waits in C |

## 10. Sources

`crates/beam/weida_amqp/`: `c_src/` (`weida_amqp_nif.c`, `glue.h`, `kinds.txt`, `build.sh`),
`src/` (`weida_amqp.erl`, `weida_amqp_value.erl`, `weida_amqp_deliveries.erl`,
`weida_amqp_nif.erl`, `weida_amqp.app.src`), `include/weida_amqp.hrl`, `rebar.config`,
`develop.sh`, `smoke.exs`, `test/`, `combination/`; `crates/beam/weida_core/`,
`crates/beam/shared/` (its README.md is the application contract);
`crates/amqp/weida-amqp-c/include/weida_amqp.h` and `weida_amqp_dyn.h`; [amqp-c.md](amqp-c.md),
[../c/amqp.md](../c/amqp.md), [amqp-py.md](amqp-py.md), [amqp-jvm.md](amqp-jvm.md),
[amqp-js.md](amqp-js.md), [weida-beam.md](weida-beam.md), [amqp.md](amqp.md).
