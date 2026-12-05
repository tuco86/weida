//! Round trips through the C ABI's exports, client against server on
//! loopback, called the way a C program calls them: raw pointers, status
//! codes, out-parameters and descriptors.

use std::ffi::c_int;
use std::ptr::{null, null_mut};

use weida_http::*;

use super::app::{serve, stop};
use super::calls::*;

/// A pattern whose every position is distinct enough that a reordered or
/// truncated echo cannot compare equal.
fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

/// A plain-HTTP server running the application, and a client for it.
struct Plain {
    ctx: *mut weida_http_context,
    server: *mut weida_http_server,
    app: std::thread::JoinHandle<()>,
    client: *mut weida_http_client,
    base: String,
}

impl Plain {
    fn start() -> Plain {
        let ctx = context();
        let server = server(ctx);
        let port = bind(server, Listener::Tcp);
        let app = serve(server);
        Plain {
            client: client(ctx, null()),
            base: format!("http://127.0.0.1:{port}"),
            ctx,
            server,
            app,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn finish(self) {
        // SAFETY: live handles, dropped once.
        unsafe { weida_http_client_drop(self.client) };
        stop(self.server, self.app);
        // SAFETY: a live context, dropped once.
        unsafe { weida_http_context_drop(self.ctx) };
    }
}

#[test]
fn a_plain_request_reads_back_its_head_fields_and_body() {
    let p = Plain::start();
    let r = get(p.client, &p.url("/three"));
    assert_eq!(r.status, 200);
    assert_eq!(r.version, WEIDA_HTTP_VERSION_HTTP11);
    assert_eq!(r.body, b"abc");
    assert_eq!(first(&r.fields, "x-method"), Some(&b"GET"[..]));
    assert_eq!(first(&r.fields, "x-path"), Some(&b"/three"[..]));
    assert_eq!(first(&r.fields, "x-version"), Some(&b"0"[..]));
    assert_eq!(first(&r.fields, "content-length"), Some(&b"3"[..]));
    assert!(
        first(&r.fields, "date").is_some(),
        "an origin server dates its answer"
    );

    let missing = get(p.client, &p.url("/nowhere"));
    assert_eq!(missing.status, 404);
    assert!(missing.body.is_empty());
    p.finish();
}

#[test]
fn a_megabyte_posted_is_echoed_and_a_request_field_comes_back() {
    let p = Plain::start();
    let sent = pattern(1 << 20);
    let r = request(
        p.client,
        "POST",
        &p.url("/echo"),
        &[("x-in", b"seen"), ("accept", b"*/*")],
        &sent,
    );
    assert_eq!(r.status, 200);
    assert_eq!(r.body, sent);
    assert_eq!(first(&r.fields, "x-out"), Some(&b"seen"[..]));
    p.finish();
}

#[test]
fn a_response_without_a_length_streams_in_chunks_and_ends_with_trailers() {
    let p = Plain::start();
    let r = get(p.client, &p.url("/stream"));
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"onetwothree");
    assert_eq!(first(&r.fields, "content-length"), None);
    assert_eq!(first(&r.trailers, "x-end"), Some(&b"done"[..]));
    p.finish();
}

#[test]
fn a_streamed_upload_carries_its_trailers_to_the_server() {
    let p = Plain::start();
    let (method, url) = (c("POST"), c(&p.url("/trailers")));
    let mut open = null_mut();
    let mut request = null_mut();
    // SAFETY: live handles, C strings and writable out-parameters; every op
    // and handle is dropped once.
    unsafe {
        ok(weida_http_client_open(
            p.client,
            method.as_ptr(),
            url.as_ptr(),
            null(),
            &mut open,
        ));
        ok(settle("the open", |t| {
            weida_http_client_open_op_wait(open, t, &mut request)
        }));
        weida_http_client_open_op_drop(open);

        for part in [&b"first "[..], b"second"] {
            let mut write = null_mut();
            ok(weida_http_open_request_write(
                request,
                part.as_ptr(),
                part.len(),
                &mut write,
            ));
            ok(settle("a write", |t| {
                weida_http_open_request_write_op_wait(write, t)
            }));
            weida_http_open_request_write_op_drop(write);
        }
        let trailers = fields(&[("x-in", b"from the client")]);
        let mut finish = null_mut();
        ok(weida_http_open_request_finish_with_trailers(
            request,
            trailers,
            &mut finish,
        ));
        let mut response = null_mut();
        ok(settle("the response head", |t| {
            weida_http_open_request_finish_op_wait(finish, t, &mut response)
        }));
        weida_http_open_request_finish_op_drop(finish);
        weida_http_fields_drop(trailers);

        // A spent request: a write is closed, not a crash.
        let mut late = null_mut();
        ok(weida_http_open_request_write(
            request,
            b"x".as_ptr(),
            1,
            &mut late,
        ));
        assert_eq!(
            settle("the late write", |t| weida_http_open_request_write_op_wait(
                late, t
            )),
            -WEIDA_HTTP_ECONNECTION_CLOSED
        );
        weida_http_open_request_write_op_drop(late);
        weida_http_open_request_drop(request);

        let r = reply(response);
        assert_eq!(r.status, 200);
        assert_eq!(r.body, b"from the client");
        assert_eq!(first(&r.fields, "x-had-trailers"), Some(&b"1"[..]));
    }
    p.finish();
}

/// One server, bound to TLS (and QUIC), and a client per protocol.
fn over_tls(protocol: c_int, version: c_int) {
    let certs = Certs::new();
    let ctx = context();
    let server = server(ctx);
    let port = if protocol == WEIDA_HTTP_PROTOCOL_HTTP3 {
        bind(server, Listener::Quic(&certs))
    } else {
        bind(server, Listener::Tls(&certs))
    };
    let app = serve(server);
    let options = client_options(&certs.chain_pem, protocol);
    let client = client(ctx, options);
    let base = format!("https://127.0.0.1:{port}");

    let r = get(client, &format!("{base}/three"));
    assert_eq!((r.status, r.version), (200, version));
    assert_eq!(r.body, b"abc");
    assert_eq!(
        first(&r.fields, "x-version"),
        Some(version.to_string().as_bytes())
    );

    let sent = pattern(256 << 10);
    let echoed = request(client, "POST", &format!("{base}/echo"), &[], &sent);
    assert_eq!((echoed.status, echoed.version), (200, version));
    assert_eq!(echoed.body, sent);

    let streamed = get(client, &format!("{base}/stream"));
    assert_eq!(streamed.body, b"onetwothree");
    assert_eq!(first(&streamed.trailers, "x-end"), Some(&b"done"[..]));

    // SAFETY: live handles, dropped once.
    unsafe {
        weida_http_client_drop(client);
        weida_http_client_options_drop(options);
    }
    stop(server, app);
    // SAFETY: a live context, dropped once.
    unsafe { weida_http_context_drop(ctx) };
}

#[test]
fn https_speaks_http_1_1_when_asked_to() {
    over_tls(WEIDA_HTTP_PROTOCOL_HTTP1, WEIDA_HTTP_VERSION_HTTP11);
}

#[test]
fn https_negotiates_http_2_by_alpn() {
    over_tls(WEIDA_HTTP_PROTOCOL_AUTO, WEIDA_HTTP_VERSION_HTTP2);
}

#[test]
fn http_3_runs_over_quic_on_the_same_exports() {
    over_tls(WEIDA_HTTP_PROTOCOL_HTTP3, WEIDA_HTTP_VERSION_HTTP3);
}

#[test]
fn a_connect_to_a_port_nobody_listens_on_fails_with_the_transport() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        listener.local_addr().expect("its address").port()
    };
    let ctx = context();
    let client = client(ctx, null());
    let (rc, response) = finish_request(start_request(
        client,
        "GET",
        &format!("http://127.0.0.1:{port}/"),
        &[],
        b"",
    ));
    assert_eq!(rc, -WEIDA_HTTP_EIO);
    assert!(response.is_null());
    // SAFETY: always safe to call.
    assert_ne!(unsafe { weida_http_last_error_os_code() }, 0);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_http_client_drop(client);
        weida_http_context_drop(ctx);
    }
}

#[test]
fn what_the_library_refuses_fails_the_op_with_its_own_code() {
    let p = Plain::start();
    let wait = |method: &str, url: &str| {
        let (rc, response) = finish_request(start_request(p.client, method, url, &[], b""));
        assert!(response.is_null());
        rc
    };
    assert_eq!(wait("GE T", &p.url("/three")), -WEIDA_HTTP_EENCODE);
    assert_eq!(wait("GET", "ftp://127.0.0.1/"), -WEIDA_HTTP_EINVALID_URL);
    assert_eq!(wait("CONNECT", &p.url("/three")), -WEIDA_HTTP_EUNSUPPORTED);
    assert_eq!(condition().as_deref(), Some("CONNECT"));
    assert_eq!(
        wait("GET", "https://127.0.0.1:1/"),
        -WEIDA_HTTP_ECONFIGURATION,
        "https needs TLS terms on the options"
    );

    let host = request(p.client, "GET", &p.url("/three"), &[], b"");
    assert_eq!(host.status, 200, "the same client serves on after refusals");

    let (rc, response) = finish_request(start_request(
        p.client,
        "GET",
        &p.url("/three"),
        &[("connection", b"close")],
        b"",
    ));
    assert_eq!(rc, -WEIDA_HTTP_ECONFIGURATION, "{}", last_message());
    assert!(response.is_null());
    p.finish();
}

#[test]
fn a_body_past_the_cap_is_refused_with_the_cap_recorded() {
    let p = Plain::start();
    let (rc, response) =
        finish_request(start_request(p.client, "GET", &p.url("/stream"), &[], b""));
    ok(rc);
    let mut reader = null_mut();
    let mut op = null_mut();
    let mut chunk = null_mut();
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(weida_http_response_take_body(response, &mut reader));
        assert_eq!(
            weida_http_response_take_body(response, &mut reader),
            -WEIDA_HTTP_ECLOSED,
            "a body is taken once"
        );
        ok(weida_http_body_reader_collect(reader, 4, &mut op));
        let rc = settle("the collect", |t| {
            weida_http_body_reader_collect_op_wait(op, t, &mut chunk)
        });
        assert_eq!(rc, -WEIDA_HTTP_ETOO_LARGE);
        assert_eq!(weida_http_last_error_max(), 4);
        assert!(chunk.is_null());
        weida_http_body_reader_collect_op_drop(op);
        weida_http_body_reader_drop(reader);
        weida_http_response_drop(response);
    }
    p.finish();
}

#[test]
fn collect_after_a_try_that_gave_up_loses_no_byte() {
    let ctx = context();
    let server = server(ctx);
    let port = bind(server, Listener::Tcp);
    let client = client(ctx, null());
    let (method, url) = (c("POST"), c(&format!("http://127.0.0.1:{port}/")));
    let (mut open, mut request, mut exchange, mut reader) =
        (null_mut(), null_mut(), null_mut(), null_mut());
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(weida_http_client_open(
            client,
            method.as_ptr(),
            url.as_ptr(),
            null(),
            &mut open,
        ));
        ok(settle("the open", |t| {
            weida_http_client_open_op_wait(open, t, &mut request)
        }));
        weida_http_client_open_op_drop(open);
        // The head goes out with the first write, so the server's exchange
        // exists only after it.
        let mut first = null_mut();
        ok(weida_http_open_request_write(
            request,
            b"abc".as_ptr(),
            3,
            &mut first,
        ));
        ok(settle("the first write", |t| {
            weida_http_open_request_write_op_wait(first, t)
        }));
        weida_http_open_request_write_op_drop(first);
        ok(settle("the exchange", |t| {
            weida_http_server_accept(server, t, &mut exchange)
        }));
        ok(weida_http_exchange_take_body(exchange, &mut reader));

        // Read what is written so far; the next try has nothing to take, so
        // it gives up and its take stays in flight.
        let mut chunk = null_mut();
        let mut seen = 0;
        while seen < 3 {
            ok(settle("the first part", |t| {
                weida_http_body_reader_chunk(reader, t, &mut chunk)
            }));
            seen += weida_http_chunk_len(chunk);
            weida_http_chunk_drop(chunk);
        }
        assert_eq!(
            weida_http_body_reader_chunk(reader, 0, &mut chunk),
            -WEIDA_HTTP_EAGAIN
        );

        for part in [&b"def"[..], b"ghi"] {
            let mut write = null_mut();
            ok(weida_http_open_request_write(
                request,
                part.as_ptr(),
                part.len(),
                &mut write,
            ));
            ok(settle("a write", |t| {
                weida_http_open_request_write_op_wait(write, t)
            }));
            weida_http_open_request_write_op_drop(write);
        }
        let mut finish = null_mut();
        ok(weida_http_open_request_finish(request, &mut finish));

        let mut op = null_mut();
        ok(weida_http_body_reader_collect(reader, 64, &mut op));
        ok(settle("the body", |t| {
            weida_http_body_reader_collect_op_wait(op, t, &mut chunk)
        }));
        let mut len = 0;
        let data = weida_http_chunk_data(chunk, &mut len);
        assert_eq!(std::slice::from_raw_parts(data, len), b"defghi");
        weida_http_chunk_drop(chunk);
        weida_http_body_reader_collect_op_drop(op);
        weida_http_body_reader_drop(reader);

        // Answer, so the request's finish completes, then clean up.
        let mut responder = null_mut();
        ok(weida_http_exchange_take_responder(exchange, &mut responder));
        weida_http_exchange_drop(exchange);
        crate::io::app::respond_bytes(responder, 200, &[], b"");
        let mut response = null_mut();
        ok(settle("the response", |t| {
            weida_http_open_request_finish_op_wait(finish, t, &mut response)
        }));
        weida_http_open_request_finish_op_drop(finish);
        weida_http_response_drop(response);
        weida_http_open_request_drop(request);
        weida_http_client_drop(client);
        weida_http_server_drop(server);
        weida_http_context_drop(ctx);
    }
}

#[test]
fn an_exchange_nobody_answers_is_answered_500() {
    let p = Plain::start();
    let r = get(p.client, &p.url("/forget"));
    assert_eq!(r.status, 500);
    p.finish();
}

#[test]
fn a_status_the_library_refuses_fails_the_respond_and_spends_the_responder() {
    let ctx = context();
    let server = server(ctx);
    let port = bind(server, Listener::Tcp);
    let client = client(ctx, null());
    let op = start_request(
        client,
        "GET",
        &format!("http://127.0.0.1:{port}/"),
        &[],
        b"",
    );

    let mut exchange = null_mut();
    let mut responder = null_mut();
    let mut respond = null_mut();
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(settle("the exchange", |t| {
            weida_http_server_accept(server, t, &mut exchange)
        }));
        ok(weida_http_exchange_take_responder(exchange, &mut responder));
        assert_eq!(
            weida_http_exchange_take_responder(exchange, &mut responder),
            -WEIDA_HTTP_ECLOSED
        );
        ok(weida_http_responder_respond_bytes(
            responder,
            99,
            null(),
            null(),
            0,
            &mut respond,
        ));
        assert_eq!(
            settle("the refusal", |t| {
                weida_http_responder_respond_bytes_op_wait(respond, t)
            }),
            -WEIDA_HTTP_EPROTOCOL
        );
        weida_http_responder_respond_bytes_op_drop(respond);
        let mut again = null_mut();
        assert_eq!(
            weida_http_responder_respond_bytes(responder, 200, null(), null(), 0, &mut again),
            -WEIDA_HTTP_ECLOSED
        );
        weida_http_responder_drop(responder);
        weida_http_exchange_drop(exchange);
    }
    let (rc, response) = finish_request(op);
    // The refused respond dropped the responder, which answers 500.
    ok(rc);
    assert_eq!(reply(response).status, 500);
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_http_client_drop(client);
        weida_http_server_drop(server);
        weida_http_context_drop(ctx);
    }
}

#[test]
fn descriptors_follow_their_handles_in_one_poll_set() {
    let ctx = context();
    let server = server(ctx);
    let port = bind(server, Listener::Tcp);
    let client = client(ctx, null());
    let op = start_request(
        client,
        "GET",
        &format!("http://127.0.0.1:{port}/"),
        &[],
        b"",
    );

    let (mut server_fd, mut op_fd) = (-1i64, -1i64);
    // SAFETY: live handles and writable descriptors.
    unsafe {
        ok(weida_http_server_fd(server, &mut server_fd));
        ok(weida_http_client_request_op_fd(op, &mut op_fd));
    }
    let mut items = [
        weida_http_poll_item {
            fd: server_fd,
            events: WEIDA_HTTP_POLLIN,
            revents: 0,
        },
        weida_http_poll_item {
            fd: op_fd,
            events: WEIDA_HTTP_POLLIN,
            revents: 0,
        },
    ];
    let mut exchange = null_mut();
    // The server's descriptor is the one that turns readable: nobody answers
    // yet, so the request cannot have finished.
    let mut ready = 0;
    weida_testkit::poll_until("the exchange arrives", WAIT, || {
        // SAFETY: two writable items whose descriptors are live.
        let n = unsafe { weida_http_poll(items.as_mut_ptr(), items.len(), 20) };
        assert!(n >= 0, "poll failed with {n}");
        // SAFETY: a live server and a writable out-parameter.
        ready = unsafe { weida_http_server_accept(server, 0, &mut exchange) };
        ready != -WEIDA_HTTP_EAGAIN
    });
    ok(ready);
    assert_eq!(
        items[1].revents, 0,
        "the request is still waiting for its answer"
    );

    let mut responder = null_mut();
    let mut respond = null_mut();
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(weida_http_exchange_take_responder(exchange, &mut responder));
        weida_http_exchange_drop(exchange);
        ok(weida_http_responder_respond_bytes(
            responder,
            200,
            null(),
            b"ok".as_ptr(),
            2,
            &mut respond,
        ));
        ok(settle("the response", |t| {
            weida_http_responder_respond_bytes_op_wait(respond, t)
        }));
        weida_http_responder_respond_bytes_op_drop(respond);
        weida_http_responder_drop(responder);
    }
    items[1].revents = 0;
    weida_testkit::poll_until("the op turns readable", WAIT, || {
        // SAFETY: two writable items whose descriptors are live.
        unsafe { weida_http_poll(items.as_mut_ptr(), items.len(), 20) };
        items[1].revents != 0
    });
    let (rc, response) = finish_request(op);
    ok(rc);
    let r = reply(response);
    assert_eq!((r.status, r.body.as_slice()), (200, &b"ok"[..]));
    // SAFETY: live handles, dropped once.
    unsafe {
        weida_http_client_drop(client);
        weida_http_server_drop(server);
        weida_http_context_drop(ctx);
    }
}

#[test]
fn closing_the_server_ends_accept_with_a_closed_connection() {
    let ctx = context();
    let server = server(ctx);
    bind(server, Listener::Tcp);
    let mut op = null_mut();
    let mut exchange = null_mut();
    // SAFETY: live handles and writable out-parameters, dropped once.
    unsafe {
        ok(weida_http_server_close(server, &mut op));
        ok(settle("the close", |t| {
            weida_http_server_close_op_wait(op, t)
        }));
        assert_eq!(
            weida_http_server_close_op_wait(op, 0),
            -WEIDA_HTTP_ECLOSED,
            "a result is taken once"
        );
        weida_http_server_close_op_drop(op);
        assert_eq!(
            settle("accept after close", |t| weida_http_server_accept(
                server,
                t,
                &mut exchange
            )),
            -WEIDA_HTTP_ECONNECTION_CLOSED
        );
        weida_http_server_drop(server);
        weida_http_context_drop(ctx);
    }
}
