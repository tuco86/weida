# weida-nng's C ABI (`libweida_nng`, against the Rust API of `crates/nng/weida-nng`) — feature parity

## 1. What a row means

The reference is the **Rust API of `weida-nng`**: every item `crates/nng/weida-nng/src/lib.rs`
exports and every item of the public modules behind it (the crate's behaviour against the SP
RFCs and NNG is [nng.md](nng.md)). The C ABI is `crates/nng/weida-nng-c`, with the rules R1 to R13
of [docs/c/README.md](../c/README.md) and the library's own tables in [docs/c/nng.md](../c/nng.md).
Each row has one of three verdicts:

- **present**: the C function that maps it, by R1's names, and the test that proves it;
- **refused**: deliberately not mapped, with the rule or reason that refuses it;
- **absent**: not mapped, with why and what the caller does instead.

There is no "partial": a type with some methods mapped has one row per method. Features:
`weida-nng` is built without `blocking` (R3 and R4 replace the facade) and without `nng-interop`
(a test feature); TLS is always linked.

The tests named below are the unit tests of `crates/nng/weida-nng-c/src/` (`module::tests::name`,
the unit tier; a socket type's own are `module::<t>_tests::name`), the integration tests of
`crates/nng/weida-nng-c/tests/io/abi.rs` (`abi::name`, the integration tier, between sockets of
one context) and the C program `crates/nng/weida-nng-c/tests/c/smoke.c` (`smoke.c`, run by
`smoke.sh`). **`<t>` stands for each of the eleven socket types** (`req`, `rep`, `push`, `pull`,
`pub`, `sub`, `pair0`, `pair1`, `surveyor`, `respondent`, `bus`) and for `raw`: the endpoint
surface of a socket is written once per type in Rust by a macro and once per type here, and each
type has the three unit tests `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks`,
`<t>_tests::options_the_library_refuses_are_refused_where_the_socket_is_made`,
`<t>_tests::a_nonblocking_dial_makes_a_dialler_and_a_bad_url_is_refused` and
`<t>_tests::a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once`.

## 2. Context

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `Context::owned` | `weida_nng_context_owned(worker_threads, &out)`, `_owned_with(config, &out)` | present; `context::tests::a_context_needs_a_worker_a_socket_and_an_out_parameter`, `context::tests::every_config_setter_lands_on_its_field`, `smoke.c` |
| `Context::new`, `Context::with_handle` | — | refused: a C caller has no Tokio runtime to borrow or hand over; the ABI owns its reactor (R13) |
| `ContextConfig` (3 fields), `Default` | `weida_nng_context_config` with `_set_max_sockets`, `_set_worker_threads`, `_set_close_budget_ms` | present; `context::tests::every_config_setter_lands_on_its_field` |
| `ContextConfig::validate` (private) | raised where the context is made | present; `context::tests::a_context_needs_a_worker_a_socket_and_an_out_parameter` (0 workers), `context::tests::every_config_setter_lands_on_its_field` (0 sockets) |
| `Context::config` | `weida_nng_context_max_sockets`, `_worker_threads`, `_close_budget_us` | present; `context::tests::a_context_needs_a_worker_a_socket_and_an_out_parameter` |
| `Context::max_inproc_name_bytes` | `weida_nng_context_max_inproc_name_bytes`, `WEIDA_NNG_MAX_INPROC_NAME_BYTES` | present; `context::tests::a_context_needs_a_worker_a_socket_and_an_out_parameter`, `values` compile-time assertions |
| `Context::socket_count`, `is_closed` | `weida_nng_context_socket_count`, `_is_closed` | present; `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks` |
| `Context::shutdown`, `Closed::outstanding` | `weida_nng_context_shutdown` (op, consumes the context), its wait writes `outstanding` | present; `context::tests::a_shutdown_consumes_the_context_and_reports_what_is_left`, `abi::a_shutdown_reports_the_sockets_that_outlive_its_budget` |
| `Context::exec`, `Context::inproc`, `Debug for Context` | — | refused: the binding's own seam (the executor, the `Arc<Inproc>` that sockets bind names in); no formatting at the ABI |
| `Context::open_socket`, `SocketSlot`, `SocketId` | — | refused: a socket type's own accounting; a socket is opened by its `_new` and no accessor of the Rust crate reads its id |
| `DEFAULT_MAX_SOCKETS`, `DEFAULT_CLOSE_BUDGET` | `WEIDA_NNG_DEFAULT_MAX_SOCKETS`, `_DEFAULT_CLOSE_BUDGET_MS` | present; `values` compile-time assertions |

## 3. Endpoints

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `Endpoint::parse` | `weida_nng_endpoint_parse` | present; `endpoint::tests::a_tcp_url_reads_back_by_its_parts`, `endpoint::tests::a_url_the_library_refuses_is_refused_with_nngs_code` |
| `Endpoint` (four variants) | `weida_nng_endpoint_transport` (`WEIDA_NNG_TRANSPORT_*`), `_transport_name`, `_host_kind`, `_host`, `_port`, `_ipc_path`, `_inproc_name` | present; `endpoint::tests::a_tcp_url_reads_back_by_its_parts`, `endpoint::tests::the_other_transports_and_hosts_each_read_back` |
| `Endpoint::transport`, `has_wildcard_port`, `enforces_recv_max_size`, `tls_server_name`, `ipc_path` | `weida_nng_endpoint_transport_name`, `_has_wildcard_port`, `_enforces_recv_max_size`, `_tls_server_name`, `_ipc_path` | present; `endpoint::tests::the_other_transports_and_hosts_each_read_back`, `abi::a_listener_reports_the_port_behind_a_wildcard` |
| `Display for Endpoint` | `weida_nng_endpoint_url` | present; `endpoint::tests::a_tcp_url_reads_back_by_its_parts` |
| `TcpHost` | `weida_nng_endpoint_host_kind` (`WEIDA_NNG_HOST_*`) and `_host` | present; `endpoint::tests::the_other_transports_and_hosts_each_read_back` |
| `NNG_MAXADDRLEN`, `MAX_LEGACY_IPC_PATH_BYTES`, `MAX_INPROC_NAME_BYTES` | `WEIDA_NNG_MAXADDRLEN`, `_MAX_LEGACY_IPC_PATH_BYTES`, `_MAX_INPROC_NAME_BYTES` | present; `values` compile-time assertions |
| `Dialer::id`, `url`, `close` | `weida_nng_dialer_id`, `_url`, `_endpoint`, `_close`, `_drop` | present; `<t>_tests::a_nonblocking_dial_makes_a_dialler_and_a_bad_url_is_refused` |
| `Listener::id`, `url`, `close` | `weida_nng_listener_id`, `_url`, `_endpoint`, `_close`, `_drop` | present; `<t>_tests::a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once`, `abi::a_listener_reports_the_port_behind_a_wildcard`, `smoke.c` |
| `DialerId`, `ListenerId` | `weida_nng_dialer_id`, `weida_nng_listener_id` (`u32`) | present; as above |
| `EndpointOptions`, `Default`, `with_recv_max_size` | `weida_nng_endpoint_options` (`_new`, `_with_recv_max_size`, `_set_recv_max_size`, `_recv_max_size`, `_drop`) | present; `options::tests::endpoint_options_carry_the_one_per_endpoint_limit` |

## 4. Sockets

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `<T>Socket::new`, `with_options` (every type) | `weida_nng_<t>_socket_new(ctx, options, &out)`, NULL options the defaults | present; `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks`, `<t>_tests::options_the_library_refuses_are_refused_where_the_socket_is_made` |
| `RawSocket::open`, `with_options` | `weida_nng_raw_socket_open(ctx, protocol, options, &out)` | present; `raw::raw_tests::a_raw_socket_has_no_state_machine_and_every_protocol_opens` |
| `<T>Socket::dial`, `dial_with` | `weida_nng_<t>_socket_dial`, `_dial_with` (op; wait yields a `weida_nng_dialer`) | present; `<t>_tests::a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once`, `abi::a_request_is_answered_over_inproc`, `abi::a_request_is_answered_over_loopback_tcp`, `abi::a_dial_to_a_port_nobody_listens_on_is_refused`, `smoke.c` |
| `<T>Socket::dial_nonblocking` | `weida_nng_<t>_socket_dial_nonblocking` | present; `<t>_tests::a_nonblocking_dial_makes_a_dialler_and_a_bad_url_is_refused`, `abi::a_pipe_gate_admits_what_it_accepts_and_refuses_what_it_rejects` |
| `<T>Socket::listen`, `listen_with` | `weida_nng_<t>_socket_listen`, `_listen_with` (op; wait yields a `weida_nng_listener`) | present; `<t>_tests::a_dial_with_nobody_bound_waits_for_the_bind_and_a_name_binds_once`, `abi::a_listener_reports_the_port_behind_a_wildcard`, `abi::a_request_is_answered_over_ipc`, `smoke.c` |
| `<T>Socket::notify` | `weida_nng_<t>_socket_notify(h, queue)` (the queue of pipe events, section 8) | present; `abi::a_pipe_gate_admits_what_it_accepts_and_refuses_what_it_rejects` |
| `<T>Socket::pipe_count`, `pipe_infos` | `weida_nng_<t>_socket_pipe_count`, `_pipe_infos` | present; `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks`, `abi::a_request_is_answered_over_mutual_tls` |
| `<T>Socket::protocol`, `RawSocket::raw_protocol` | `weida_nng_<t>_socket_protocol` (`WEIDA_NNG_PROTOCOL_*`) | present; `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks` |
| `<T>Socket::options` | `weida_nng_<t>_socket_options` (a copy) | present; `<t>_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks` |
| `<T>Socket::close`, `Drop` | `weida_nng_<t>_socket_close`, `_drop` | present; `push::push_tests::a_send_with_no_puller_waits_or_times_out` (a send ends with the close), `abi::a_request_is_answered_over_inproc` |
| `<T>Socket::clone` (`nng_socket` is a value) | `_drop` releases one reference; a handle is shared by every thread (R5) | present; R5 |
| `ReqSocket::send`, `recv` | `weida_nng_req_socket_send` (op), `_recv` (try), `_recv_fd` | present; `abi::a_request_is_answered_over_inproc`, `reqrep::req_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks` (`-WEIDA_NNG_ESTATE`), `smoke.c` |
| `ReqSocket::context`, `implicit_context` | `weida_nng_req_socket_context`, `_implicit_context` | present; `reqrep::req_tests::a_context_has_its_own_id_and_receives_only_after_a_request` |
| `ReqSocket::resend_time` | `weida_nng_req_socket_resend_time_us` | present; `reqrep::req_tests::a_context_has_its_own_id_and_receives_only_after_a_request` |
| `RESEND_GRANULARITY` | `WEIDA_NNG_RESEND_GRANULARITY_MS` | present; `values` compile-time assertions |
| `RepSocket::recv`, `send` | `weida_nng_rep_socket_recv` (try), `_recv_fd`, `_send` (op) | present; `abi::a_request_is_answered_over_inproc`, `smoke.c` |
| `RepSocket::context`, `implicit_context`, `dropped` | `weida_nng_rep_socket_context`, `_implicit_context`, `_dropped` | present; `reqrep::rep_tests::a_context_has_its_own_id_and_a_reply_needs_a_request`, `abi::contexts_of_one_replier_serve_requests_in_parallel` |
| `PushSocket::send`, `try_send` | `weida_nng_push_socket_send` (op), `_try_send` | present; `abi::a_message_is_pushed_and_pulled`, `pipeline::push_tests::a_send_with_no_puller_waits_or_times_out` |
| `PullSocket::recv`, `try_recv` | `weida_nng_pull_socket_recv` (try; `try_recv` is `_recv` at timeout 0), `_recv_fd` | present; `abi::a_message_is_pushed_and_pulled`, `abi::descriptors_follow_their_handles_in_one_poll_set`, `pipeline::pull_tests::a_socket_is_made_on_a_context_and_reports_what_it_speaks` |
| `PubSocket::send` | `weida_nng_pub_socket_send` (plain function; the `Broadcast` is two out-parameters) | present; `pubsub::pub_tests::a_publication_with_no_subscriber_is_queued_for_nobody`, `abi::a_subscriber_receives_only_what_matches_its_prefix`, `smoke.c` |
| `SubSocket::subscribe`, `unsubscribe`, `subscriptions` | `weida_nng_sub_socket_subscribe`, `_unsubscribe`, `_subscriptions` (a `weida_nng_subscriptions` snapshot) | present; `pubsub::sub_tests::subscriptions_are_held_locally_and_unsubscribing_what_is_not_held_is_refused`, `smoke.c` |
| `SubSocket::discarded` | `weida_nng_sub_socket_discarded` | present; `abi::a_subscriber_receives_only_what_matches_its_prefix`, `smoke.c` |
| `SubSocket::recv`, `try_recv` | `weida_nng_sub_socket_recv` (try), `_recv_fd` | present; `abi::a_subscriber_receives_only_what_matches_its_prefix`, `smoke.c` |
| `Pair0Socket`, `Pair1Socket`: `send`, `try_send`, `recv`, `try_recv` | `weida_nng_pair0_socket_*`, `weida_nng_pair1_socket_*` as for PUSH and PULL | present; `abi::pair_v0_carries_a_message_each_way`, `abi::pair_v1_carries_a_message_each_way`, `pair::pair0_tests::a_send_with_no_peer_is_refused_by_try_send`, `pair::pair1_tests::a_send_with_no_peer_is_refused_by_try_send` |
| `Pair1Socket::dropped_over_ttl`, `max_ttl` | `weida_nng_pair1_socket_dropped_over_ttl`, `_max_ttl` | present; `pair::pair1_tests::the_hop_ceiling_and_the_drop_count_read_back` |
| `POLYAMOROUS_ABSENT` | `weida_nng_polyamorous_absent` (the sentence, static) | present; `protocol::tests::the_absence_of_polyamorous_pair_carries_its_reason` |
| `SurveyorSocket::send`, `recv` | `weida_nng_surveyor_socket_send` (op), `_recv` (try), `_recv_fd` | present; `abi::a_survey_is_answered_and_then_ends_at_its_deadline` |
| `SurveyorSocket::context`, `implicit_context`, `survey_time`, `discarded_late` | `weida_nng_surveyor_socket_context`, `_implicit_context`, `_survey_time_us`, `_discarded_late` | present; `survey::surveyor_tests::a_survey_context_collects_nothing_until_a_survey_is_sent`, `abi::a_survey_is_answered_and_then_ends_at_its_deadline` |
| `RespondentSocket::recv`, `send`, `context`, `implicit_context`, `dropped` | `weida_nng_respondent_socket_*` as for REP | present; `survey::respondent_tests::a_response_needs_a_survey`, `abi::a_survey_is_answered_and_then_ends_at_its_deadline` |
| `BusSocket::send`, `send_excluding`, `rebroadcast` | `weida_nng_bus_socket_send`, `_send_excluding`, `_rebroadcast` (plain functions; the `Broadcast` is two out-parameters) | present; `bus::bus_tests::a_bus_broadcast_with_no_peer_is_queued_for_nobody_and_a_stranger_cannot_be_rebroadcast`, `abi::a_bus_node_hears_its_direct_peer_and_a_rebroadcast_skips_the_sender` |
| `BusSocket::recv`, `try_recv`, `ingress_of` | `weida_nng_bus_socket_recv` (try), `_recv_fd`, `weida_nng_bus_ingress_of` | present; `abi::a_bus_node_hears_its_direct_peer_and_a_rebroadcast_skips_the_sender`, `bus::bus_tests::a_bus_broadcast_with_no_peer_is_queued_for_nobody_and_a_stranger_cannot_be_rebroadcast` |
| `Broadcast` (`queued`, `dropped`) | the two out-parameters of every broadcast function | present; as the rows that return one |
| `socket_endpoints!` macro, `SocketCore`, `SharedCore`, `within` | — | refused: the Rust crate's own plumbing; the endpoint surface it generates is the rows above, and the timeouts it applies are `send_timeout` and `recv_timeout` |

## 5. Contexts

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `ReqCtx::id`, `send`, `recv` | `weida_nng_req_ctx_id`, `_send` (op), `_recv` (try), `_recv_fd`, `_drop` | present; `abi::contexts_of_one_replier_serve_requests_in_parallel`, `reqrep::req_tests::a_context_has_its_own_id_and_receives_only_after_a_request` |
| `RepCtx` (`ReplierCtx`): `id`, `recv`, `send` | `weida_nng_rep_ctx_*` | present; `abi::contexts_of_one_replier_serve_requests_in_parallel`, `reqrep::rep_tests::a_context_has_its_own_id_and_a_reply_needs_a_request` |
| `SurveyorCtx::id`, `send`, `recv` | `weida_nng_surveyor_ctx_*` | present; `survey::surveyor_tests::a_survey_context_collects_nothing_until_a_survey_is_sent` |
| `RespondentCtx` (`ReplierCtx`): `id`, `recv`, `send` | `weida_nng_respondent_ctx_*` | present; `survey::respondent_tests::a_response_needs_a_survey` |
| `CtxId` | the `u64` of `_id` | present; as above |
| `Replier`, `Replier::dropped` (crate-private constructor) | `_dropped` of REP and RESPONDENT | present; as the REP row |
| `RawSocket::context` (returns `Infallible`) | — | refused: a raw socket holds no protocol state, so a context would hold nothing; `weida_nng_protocol_has_contexts` says which protocols have them |

## 6. Raw sockets and the device

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `RawSocket::send` | `weida_nng_raw_socket_send` (op; the wait yields the pipe id) | present; `raw::raw_tests::a_raw_socket_has_no_state_machine_and_every_protocol_opens` |
| `RawSocket::send_to` | `weida_nng_raw_socket_send_to` (op) | present; `raw::raw_tests::a_raw_socket_has_no_state_machine_and_every_protocol_opens` (start only); the device test below follows a reverse route |
| `RawSocket::send_to_all`, `send_to_all_excluding` | `weida_nng_raw_socket_send_to_all`, `_send_to_all_excluding` | present; `raw::raw_tests::a_raw_socket_has_no_state_machine_and_every_protocol_opens` |
| `RawSocket::recv`, `try_recv` | `weida_nng_raw_socket_recv(h, timeout_ms, &pipe, &message)` (try) | present; `abi::a_device_forwards_requests_and_replies_between_two_raw_sockets`, `raw::raw_tests::a_raw_socket_has_no_state_machine_and_every_protocol_opens` |
| `device`, `Forwarded` | `weida_nng_device` (op; the wait yields `forwarded` and `dropped`) | present; `abi::a_device_forwards_requests_and_replies_between_two_raw_sockets`, `raw::raw_tests::a_device_between_protocols_that_do_not_pair_is_refused` |

## 7. Messages

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `Message::new`, `from_body`, `from_parts`, `Default` | `weida_nng_message_new`, `_from_body`, `_from_parts` (copies) | present; `message::tests::the_halves_read_back_and_an_empty_message_still_has_pointers` |
| `Message::header`, `body`, `len`, `is_empty`, `wire_len` | `weida_nng_message_header`, `_body`, `_len`, `_is_empty`, `_wire_len` | present; `message::tests::the_halves_read_back_and_an_empty_message_still_has_pointers` |
| `Message::body_bytes`, `into_body`, `into_parts` | — | refused: a `Bytes` handle and consuming accessors; `_body` and `_header` read the same bytes |
| `Message::append_header_u32`, `insert_header_u32`, `trim_header_u32`, `chop_header_u32` | `weida_nng_message_append_header_u32`, `_insert_header_u32`, `_trim_header_u32`, `_chop_header_u32` | present; `message::tests::header_words_are_big_endian_and_come_off_either_end` |
| `Message::split_header_off_body` | `weida_nng_message_split_header_off_body` | present; `message::tests::a_split_moves_the_front_of_the_body_or_leaves_the_message_alone` |
| `Message::write_to`, `encode` | `weida_nng_message_encoded_len`, `_encode` (into the caller's buffer) | present; `message::tests::the_wire_form_is_the_size_field_the_header_and_the_body` |
| `Clone`, `PartialEq`, `Eq` | `weida_nng_message_clone`, `_equals` | present; `message::tests::equality_compares_header_and_body_and_a_clone_is_equal` |
| `declared_len` | `weida_nng_declared_len` | present; `message::tests::a_declared_length_over_the_limit_is_refused_before_any_allocation` |
| `DEFAULT_RECV_MAX_SIZE`, `RECV_MAX_SIZE_UNLIMITED` | `WEIDA_NNG_DEFAULT_RECV_MAX_SIZE`, `_RECV_MAX_SIZE_UNLIMITED` | present; `values` compile-time assertions |
| `Bytes` (re-export of `bytes::Bytes`) | — | refused: a Rust type of another crate; the bytes cross as pointer and length |

## 8. Pipes and the callback

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `PipeInfo` (`id`, `role`, `endpoint`, `peer`, `local_addr`, `remote_addr`, `credentials`, `tls`) | `weida_nng_pipe_info` and a getter per field | present; `pipe::tests::a_pipe_info_reads_back_every_field_of_the_rust_value`, `pipe::tests::a_plain_pipe_has_no_credentials_and_no_tls`, `abi::a_request_is_answered_over_mutual_tls` |
| `Vec<PipeInfo>` (`pipe_infos`) | `weida_nng_pipe_infos` (`_len`, `_at`) | present; `pipe::tests::a_snapshot_hands_out_each_pipe_and_refuses_an_index_past_the_end` |
| `PipeId`, `PipeId::MAX` | the `u32` of `_id` and of the raw socket's functions | present; `abi::a_device_forwards_requests_and_replies_between_two_raw_sockets` |
| `Role` | `WEIDA_NNG_ROLE_*`, `weida_nng_pipe_info_role` | present; `values::tests::the_enumerations_round_trip_and_follow_their_rust_order` |
| `PipeEvent`, `PipeCallback`, `Admission` | `weida_nng_pipe_queue`, `weida_nng_pipe_event` (`_kind`, `_info`, `_accept`, `_reject`), `WEIDA_NNG_PIPE_EV_*`; the callback becomes a queue (docs/c/nng.md, "The pipe-event queue") | present; `pipe::tests::an_add_pre_event_is_a_question_the_application_answers`, `pipe::tests::the_other_events_are_told_and_cannot_be_answered`, `pipe::tests::a_question_nobody_answers_rejects_the_pipe`, `pipe::tests::a_queue_that_was_dropped_rejects_what_it_gated`, `gate::tests::*`, `abi::a_pipe_gate_admits_what_it_accepts_and_refuses_what_it_rejects` |
| `PipeConfig::of`, `receives`, `default_send_depth`; `SocketOptions::pipe_config` | `weida_nng_pipe_config_of`, `_receives`, `_default_send_depth`, `weida_nng_socket_options_pipe_config` and the six getters | present; `options::tests::the_pipe_config_is_the_protocols_unless_the_options_change_it` |
| `QueueConfig`, `QueueConfig::validate` | the getters of `weida_nng_pipe_config`; `validate` runs inside `weida_nng_socket_options_validate` | present; `options::tests::what_the_rust_library_refuses_is_refused_where_the_owning_call_runs` (a depth past `MAX_QUEUE_DEPTH`) |
| `FullAction`, `FullAction::sending`, `receiving` | `WEIDA_NNG_FULL_*`, `weida_nng_protocol_full_when_sending`, `_full_when_receiving` | present; `protocol::tests::the_protocols_say_which_directions_and_which_bounds_they_have` |
| `MAX_QUEUE_DEPTH`, `DEFAULT_SEND_DEPTH`, `DEFAULT_RECV_DEPTH`, `DEFAULT_BROADCAST_SEND_DEPTH`, `DEFAULT_QUEUE_BYTES` | `WEIDA_NNG_MAX_QUEUE_DEPTH` and the other four | present; `values` compile-time assertions |
| `Pipe`, `Queue`, `Sent`, `Signals`, `Discarded`, `PipeSet`, `Pipe::close` and the queue methods | — | refused: not a user API. These are the queue pair a session drives and the sets a socket type waits on; the application names a pipe by its id and reads it through `weida_nng_pipe_info`. No accessor of a socket exposes a `Pipe` |

## 9. Options

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `SocketOptions` (19 fields), `Default` | `weida_nng_socket_options`, one setter and one getter per field | present; `options::tests::every_setter_lands_on_its_field_and_every_getter_reads_it_back`, `options::tests::a_negative_value_is_none_and_the_default_reads_back_as_nngs` |
| `SocketOptions::validate`, `validate_for` | `weida_nng_socket_options_validate`, `_validate_for`; every `_new` validates | present; `options::tests::what_the_rust_library_refuses_is_refused_where_the_owning_call_runs`, `<t>_tests::options_the_library_refuses_are_refused_where_the_socket_is_made` |
| `SocketOptions::reconnect_delay` | `weida_nng_socket_options_reconnect_delay_us` | present; `options::tests::the_backoff_doubles_to_the_ceiling` |
| `SocketOptions::tls` | `weida_nng_socket_options_set_tls`, `_tls` | present; `options::tests::a_tls_configuration_is_copied_in_and_out` |
| the `DEFAULT_*` numbers (`RECONNECT_MIN`, `RECONNECT_MAX`, `MAX_PIPES`, `HANDSHAKE_TIMEOUT`, `MAX_ADDRESSES`, `MAX_PIPES_PER_PEER`, `MAX_TLS_HANDSHAKES`, `RESEND_TIME`, `MAX_TTL`, `SURVEY_TIME`), `SPEC_MAX_TTL`, `NNG_MAX_TTL` | `WEIDA_NNG_DEFAULT_*`, `_SPEC_MAX_TTL`, `_NNG_MAX_TTL` | present; `values` compile-time assertions |
| `OPTIONS`, `OptionRow` (`name`, `scope`, `disposition`, `note`), `OptionRow::is_honoured`, `refusal` | `weida_nng_option_count`, `_name`, `_scope`, `_is_honoured`, `_honoured_by`, `_refusal`, `_note`, `_check` | present; `protocol::tests::the_option_table_reads_back_row_by_row` |
| `Disposition`, `Refusal`, `Refusal::reason`, `Scope` | `_honoured_by` and `_refusal`, `WEIDA_NNG_REFUSAL_*`, `weida_nng_refusal_reason`, `WEIDA_NNG_SCOPE_*` | present; `protocol::tests::the_option_table_reads_back_row_by_row`, `values::tests::the_enumerations_round_trip_and_follow_their_rust_order` |
| `lookup`, `require_honoured` | `weida_nng_option_lookup`, `weida_nng_option_require_honoured` | present; `protocol::tests::an_option_is_found_by_its_name_and_refused_by_its_row` |

## 10. TLS

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `TlsConfig` (`auth_mode`, `ca_pem`, `cert_pem`, `key_pem`, `server_name`) | `weida_nng_tls_config` with one setter per field, and `_auth_mode`, `_has_ca`, `_has_cert`, `_has_key`, `_has_server_name` | present; `tls::tests::every_setter_lands_on_its_field_and_the_key_stays_write_only`, `abi::a_request_is_answered_over_mutual_tls` |
| `TlsConfig::validate` | `weida_nng_tls_config_validate(c, listening)`; the dial and listen ops validate too | present; `tls::tests::what_the_rust_library_refuses_is_refused_where_it_is_configured` |
| `AuthMode` | `WEIDA_NNG_TLS_AUTH_MODE_*`, `_set_auth_mode` | present; `values::tests::the_enumerations_round_trip_and_follow_their_rust_order`, `abi::a_tls_peer_the_ca_does_not_vouch_for_is_refused_at_the_dial` |
| `TlsConfig::key_pem` (write only; plain `Vec<u8>` in the Rust crate) | `_set_key_pem`; no reader; the handle's copy is wiped on drop | present; `tls::tests::every_setter_lands_on_its_field_and_the_key_stays_write_only` (the Rust library's own copy is not wiped: a finding, docs/c/nng.md) |
| `TlsPeer` (`verified`, `common_name`, `subject_alt_names`) | `weida_nng_pipe_info_tls_verified`, `_tls_common_name`, `_tls_alt_name_count`, `_tls_alt_name` | present; `pipe::tests::a_pipe_info_reads_back_every_field_of_the_rust_value`, `abi::a_request_is_answered_over_mutual_tls` |
| `Acceptor`, `Connector`, `Handshake` | — | refused: the transport's own machinery, built from a `TlsConfig` where a listener binds or a dial connects |
| (a sender identity from a `TlsPeer`) | — | absent in Rust too: SP has no such concept, and no function here may offer one |

## 11. Protocols

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `PROTOCOLS`, `protocol` | `weida_nng_protocol_count`, `_at(i)` | present; `protocol::tests::the_protocol_table_reads_back_row_by_row` |
| `Protocol` (`endpoint`, `name`, `can_send`, `can_recv`, `contexts`, `buffers`) | `weida_nng_protocol_name`, `_can_send`, `_can_recv`, `_has_contexts`, `_has_buffers`; the `endpoint` is the constant itself (`WEIDA_NNG_PROTOCOL_*`) | present; `protocol::tests::the_protocol_table_reads_back_row_by_row`, `values::tests::the_protocol_constants_are_the_wire_ids_of_every_protocol` |
| `Protocol::wire_id`, `peer`, `full_when_sending`, `full_when_receiving` | `weida_nng_protocol_wire_id`, `_peer`, `_full_when_sending`, `_full_when_receiving` | present; `protocol::tests::the_protocol_table_reads_back_row_by_row` |
| `Protocol::require_contexts`, `require_buffers`, `require_direction` | `weida_nng_protocol_require_contexts`, `_require_buffers`, `_require_direction` | present; `protocol::tests::the_protocols_say_which_directions_and_which_bounds_they_have` |
| `EndpointType` (`weida-sp`) | `WEIDA_NNG_PROTOCOL_*` | present; `values::tests::the_protocol_constants_are_the_wire_ids_of_every_protocol` |

## 12. Errors

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `Error` (23 variants) | `WEIDA_NNG_E*` 1 to 23 in declaration order; `weida_nng_last_error_message`, `_last_error_condition` (the NNG name) | present; `error::tests::every_variant_has_its_own_code_below_the_abi_codes`, `error::tests::a_failure_records_its_nng_name_as_the_condition` |
| `Error::EAGAIN`, `EINTR`, `EINVAL`, `ECLOSED` (names that read like ABI codes) | `WEIDA_NNG_EWOULD_BLOCK`, `_EINTERRUPTED`, `_EINVALID_VALUE`, `_EOBJECT_CLOSED` | present; `error::tests::the_variants_named_like_abi_codes_do_not_take_their_numbers` |
| `Error::name`, `cause` | the record's condition and message | present; `error::tests::a_failure_records_its_nng_name_as_the_condition` |
| `Cause`, `Result` | — | refused: Rust aliases |
| `From<weida_core::Error>`, `From<io::Error>`, `From<weida_sp::HeaderError>`, `From<weida_sp::MessageError>` | the library's own conversions, applied before the code is chosen | present; `error::tests::a_runtime_that_ended_is_the_libraries_own_resource_error`; the conversions themselves are the Rust crate's tests |

## 13. What the C ABI does not carry

| `weida-nng` | C ABI | Verdict |
| --- | --- | --- |
| `Engine` and its methods, `Role`, `Connection`, `HandshakeGate`, `Session`, `SessionFuture`, `SpSession`, `SocketCore` | — | refused: not a user API. The engine is the transport half of a socket and a session is what drives one connection; a custom `Session` is a Rust extension point a C caller cannot implement, and the application's seam is the pipe-event queue |
| `Stream`, `PeerKey`, `TCP_KEEPALIVE_IDLE`, `TCP_KEEPALIVE_INTERVAL` | `WEIDA_NNG_TCP_KEEPALIVE_IDLE_S`, `_TCP_KEEPALIVE_INTERVAL_S` (the two numbers) | present; `values` compile-time assertions. `Stream` and `PeerKey` are the transport's own and refused |
| `Inproc`, `InprocBinding`, `InprocDial`, `INPROC_BUFFER_BYTES` | `WEIDA_NNG_INPROC_BUFFER_BYTES` (the number) | present; `values` compile-time assertions. The registry types are the engine's and refused: a name is bound by `_listen` |
| `IpcBinding`, `ipc::credentials`, `ipc::dial` | — | refused: the engine's own; the kernel's answer reaches the application as `weida_nng_pipe_info_credentials` |
| `blocking::{BlockingContext, BlockingSocket types, drive, context_of}` (feature `blocking`) | — | refused: the synchronous facade is what R3 and R4 replace: every op has a timeout and every wait a descriptor, and a binding blocks where it likes |
| `nng-interop` (feature) | — | refused: a test feature of the Rust crate, not an API |
