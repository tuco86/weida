# weida-http's C ABI (`libweida_http`, against the Rust API of `crates/http/weida-http`) — feature parity

Verdicts: **present** (C function, proof), **refused**, **absent**. Tests are unit tests of
`crates/http/weida-http-c/src/` (`module::tests::name`), integration tests of `tests/io/abi.rs`
(`abi::name`) and `tests/c/smoke.c`. Built with `tls` and `h3`.

| `weida-http` | C ABI | Verdict |
| --- | --- | --- |
| `Client::new` | `weida_http_client_new` (validates) | present; `server::tests::a_server_refuses_options_that_cannot_work_and_has_nothing_to_accept_yet` (server twin), `abi::a_plain_request_reads_back_its_head_fields_and_body` |
| `Client::request`, `open` | `weida_http_client_request`, `_open` (ops) | present; `abi::a_megabyte_posted_is_echoed_and_a_request_field_comes_back`, `abi::a_streamed_upload_carries_its_trailers_to_the_server` |
| `OpenRequest::write`, `finish`, `finish_with_trailers` | `weida_http_open_request_write`, `_finish`, `_finish_with_trailers` | present; `abi::a_streamed_upload_carries_its_trailers_to_the_server` |
| `Response {head, version, body}` | `weida_http_response_*` getters, `_take_body` | present; `abi::a_body_past_the_cap_is_refused_with_the_cap_recorded` |
| `Server::new`, `bind_tcp`, `bind_tls`, `bind_quic`, `accept`, `close` | `weida_http_server_*` | present; `abi::https_negotiates_http_2_by_alpn`, `abi::http_3_runs_over_quic_on_the_same_exports`, `abi::closing_the_server_ends_accept_with_a_closed_connection` |
| `Exchange` fields | `weida_http_exchange_*` getters, `_take_body`, `_take_responder` | present; `abi::descriptors_follow_their_handles_in_one_poll_set` |
| `Responder::respond`, `respond_bytes` | `weida_http_responder_respond`, `_respond_bytes` | present; `abi::a_response_without_a_length_streams_in_chunks_and_ends_with_trailers`, `abi::a_status_the_library_refuses_fails_the_respond_and_spends_the_responder`, `abi::an_exchange_nobody_answers_is_answered_500` |
| `BodyReader::empty` | — | absent: a caller never needs an empty reader; a response with no body yields a reader that ends at once |
| `BodyReader::chunk`, `collect`, `content_length`, `trailers` | `weida_http_body_reader_chunk`, `_collect`, `_content_length`, `_trailers` | present; `abi::a_body_past_the_cap_is_refused_with_the_cap_recorded`, `smoke.c` |
| `BodyWriter::write`, `finish`, `finish_with_trailers` | `weida_http_body_writer_*` | present; `abi::a_response_without_a_length_streams_in_chunks_and_ends_with_trailers` |
| `Fields` (10 fns) | `weida_http_fields_*` (builder), `weida_http_field_list_*` (get, get_all, iter, len) | present; `fields::tests::*` |
| `Method::from_bytes` | the method string argument, judged by the op (`-WEIDA_HTTP_EENCODE`) | present; `abi::what_the_library_refuses_fails_the_op_with_its_own_code` |
| `Method` constants (`GET`, ..., `CONNECT`), `as_str`, `Debug`, `Display` | — | absent: a string constant is not a header constant; the caller writes the token, and `exchange_method` returns it |
| `Status::new`, `as_u16`, `is_informational`, `is_success`, `is_redirection` | the `u16` argument, `weida_http_response_status`, `weida_http_status_is_*` | present; `values::tests::a_status_is_classified_by_its_hundreds_and_refused_outside_its_range` |
| `Status` constants (6) | `WEIDA_HTTP_STATUS_*` | present; `values::tests::the_status_constants_are_the_rust_librarys` |
| `ResponseHead::new`, `ResponseHead` fields | `status` and `fields` arguments of `weida_http_responder_respond*`; `weida_http_response_status`, `_fields` | present; `abi::a_response_without_a_length_streams_in_chunks_and_ends_with_trailers` |
| `Url::parse`, `authority`, `Url` fields | `weida_http_url_parse`, `_authority`, `_scheme`, `_host`, `_port`, `_path_and_query` | present; `url::tests::a_url_reads_back_its_parts_with_the_schemes_default_port` |
| `Client` `Clone`, `Debug`; `Server` `Debug` | — | refused: handles are shared by reference counting (R5); no formatting at the ABI |
| `Exchange::peer`, `head.scheme`, `head.authority`, `head.path`, `head.method` | `weida_http_exchange_peer`, `_scheme`, `_authority`, `_path`, `_method` | present; `abi::a_plain_request_reads_back_its_head_fields_and_body` (via the app), `smoke.c` |
| `Version`, `Protocol`, `Scheme` | `WEIDA_HTTP_VERSION_*`, `_PROTOCOL_*`, `_SCHEME_*` | present; `values::tests::*` |
| `Url` | `weida_http_url_*` | present; `url::tests::*` |
| `RequestHead`, `ResponseHead` | exchange getters; `status` + fields arguments | present; refused as separate builders |
| `ClientOptions` (9 fields), `ServerOptions` (9), `validate` | `weida_http_client_options_*`, `_server_options_*` | present; `options::tests::*` |
| `Limits` (4 fields), `Limits::DEFAULT` | `weida_http_limits_*`, `WEIDA_HTTP_DEFAULT_MAX_*` | present; `options::tests::every_limit_setter_lands_on_its_field` |
| `ClientOptions::tls`, rustls configs | `weida_http_tls_client`, `_tls_server` | present (no server name: the URL host); `tls::tests::*` |
| `Error` (14 variants), `Result` | `WEIDA_HTTP_E*` 1-14 | present; `error::tests::*`; `Result` refused |
| machinery | `weida_http_version`, `_strerror`, `_poll`, `_last_error_*` | present; `machinery::tests::*` |
| `Debug`/`Display`/`From` impls | — | refused: no formatting or Rust conversions at the ABI |

Nothing a user needs is out of reach; refused items are Rust-side machinery.
