//! The test application: a server loop written the way a C program writes it,
//! on the exports alone, answering every exchange its server accepts until the
//! server closes.
//!
//! * `/three`: `abc`, naming the method, path and version it saw in fields;
//! * `/echo`: the request body collected under 8 MiB, with the request's
//!   `x-in` field answered as `x-out`;
//! * `/stream`: `one`, `two`, `three` as three writes with no length, then the
//!   trailer `x-end: done`;
//! * `/trailers`: the request body read by chunks, and its `x-in` trailer
//!   answered as the body;
//! * `/forget`: an exchange nobody answers (the 500 of a dropped responder);
//! * anything else: 404.

use std::ptr::null_mut;
use std::thread::JoinHandle;

use weida_http::*;

use super::calls::*;

/// Runs the application on its own thread until the server is closed.
pub fn serve(server: *mut weida_http_server) -> JoinHandle<()> {
    let server = Sent(server);
    std::thread::spawn(move || {
        let server = server.get();
        loop {
            let mut exchange = null_mut();
            // SAFETY: a live server and a writable out-parameter.
            let rc = settle("an exchange", |t| unsafe {
                weida_http_server_accept(server, t, &mut exchange)
            });
            if rc == -WEIDA_HTTP_ECONNECTION_CLOSED {
                return;
            }
            assert_eq!(rc, 0, "accept failed: {}", last_message());
            handle(exchange);
        }
    })
}

fn handle(exchange: *mut weida_http_exchange) {
    let (mut mlen, mut plen) = (0, 0);
    // SAFETY: a live exchange and writable lengths.
    let (method, path, version, fields) = unsafe {
        let method = text(weida_http_exchange_method(exchange, &mut mlen), mlen).expect("method");
        let path = text(weida_http_exchange_path(exchange, &mut plen), plen).expect("path");
        let mut list = null_mut();
        ok(weida_http_exchange_fields(exchange, &mut list));
        let fields = pairs(list);
        weida_http_field_list_drop(list);
        (method, path, weida_http_exchange_version(exchange), fields)
    };
    let mut reader = null_mut();
    let mut responder = null_mut();
    // SAFETY: a live exchange and writable out-parameters.
    unsafe {
        ok(weida_http_exchange_take_body(exchange, &mut reader));
        if path == "/forget" {
            // The responder stays in the exchange: dropping both answers 500.
            weida_http_body_reader_drop(reader);
            weida_http_exchange_drop(exchange);
            return;
        }
        ok(weida_http_exchange_take_responder(exchange, &mut responder));
        weida_http_exchange_drop(exchange);
    }
    match path.as_str() {
        "/three" => {
            let seen = [
                ("x-method", method.as_bytes()),
                ("x-path", path.as_bytes()),
                ("x-version", version.to_string().as_bytes()),
            ]
            .map(|(n, v)| (n, v.to_vec()));
            let list: Vec<(&str, &[u8])> = seen.iter().map(|(n, v)| (*n, v.as_slice())).collect();
            let (_, _) = read_body(reader);
            respond_bytes(responder, 200, &list, b"abc");
        }
        "/echo" => {
            let body = collect(reader, 8 << 20);
            let mut list: Vec<(&str, &[u8])> = Vec::new();
            if let Some(v) = first(&fields, "x-in") {
                list.push(("x-out", v));
            }
            respond_bytes(responder, 200, &list, &body);
        }
        "/stream" => {
            let (_, _) = read_body(reader);
            stream(responder);
        }
        "/trailers" => {
            let (_, trailers) = read_body(reader);
            let value = first(&trailers, "x-in").unwrap_or(b"none").to_vec();
            respond_bytes(responder, 200, &[("x-had-trailers", b"1")], &value);
        }
        _ => {
            let (_, _) = read_body(reader);
            respond_bytes(responder, 404, &[], b"");
        }
    }
}

/// The whole body under `max` through the collect op.
fn collect(reader: *mut weida_http_body_reader, max: u64) -> Vec<u8> {
    let mut op = null_mut();
    let mut chunk = null_mut();
    // SAFETY: a live reader and writable out-parameters; the op, the chunk and
    // the reader are dropped once.
    unsafe {
        ok(weida_http_body_reader_collect(reader, max, &mut op));
        ok(settle("the body", |t| {
            weida_http_body_reader_collect_op_wait(op, t, &mut chunk)
        }));
        let mut len = 0;
        let data = weida_http_chunk_data(chunk, &mut len);
        let body = std::slice::from_raw_parts(data, len).to_vec();
        weida_http_chunk_drop(chunk);
        weida_http_body_reader_collect_op_drop(op);
        weida_http_body_reader_drop(reader);
        body
    }
}

/// Answers with a whole response and waits for it to reach the connection.
pub fn respond_bytes(
    responder: *mut weida_http_responder,
    status: u16,
    list: &[(&str, &[u8])],
    body: &[u8],
) {
    let f = fields(list);
    let mut op = null_mut();
    // SAFETY: live handles and readable bytes, dropped once.
    unsafe {
        ok(weida_http_responder_respond_bytes(
            responder,
            status,
            f,
            body.as_ptr(),
            body.len(),
            &mut op,
        ));
        ok(settle("the response", |t| {
            weida_http_responder_respond_bytes_op_wait(op, t)
        }));
        weida_http_responder_respond_bytes_op_drop(op);
        weida_http_fields_drop(f);
        weida_http_responder_drop(responder);
    }
}

/// Three writes and the trailer `x-end: done`.
fn stream(responder: *mut weida_http_responder) {
    let mut op = null_mut();
    let mut writer = null_mut();
    // SAFETY: live handles and writable out-parameters, each dropped once.
    unsafe {
        ok(weida_http_responder_respond(
            responder,
            200,
            std::ptr::null(),
            &mut op,
        ));
        ok(settle("the head", |t| {
            weida_http_responder_respond_op_wait(op, t, &mut writer)
        }));
        weida_http_responder_respond_op_drop(op);
        weida_http_responder_drop(responder);

        for part in [&b"one"[..], b"two", b"three"] {
            let mut write = null_mut();
            ok(weida_http_body_writer_write(
                writer,
                part.as_ptr(),
                part.len(),
                &mut write,
            ));
            let rc = settle("a write", |t| {
                weida_http_body_writer_write_op_wait(write, t)
            });
            let left = matches!(
                -rc,
                WEIDA_HTTP_EIO | WEIDA_HTTP_ECONNECTION_CLOSED | WEIDA_HTTP_ERESET
            );
            assert!(
                rc == 0 || left,
                "a write failed with {rc}: {}",
                last_message()
            );
            weida_http_body_writer_write_op_drop(write);
        }
        let trailers = fields(&[("x-end", b"done")]);
        let mut finish = null_mut();
        ok(weida_http_body_writer_finish_with_trailers(
            writer,
            trailers,
            &mut finish,
        ));
        // A client that took what it wanted and left (a capped collect) is
        // not the application's failure.
        let rc = settle("the end", |t| {
            weida_http_body_writer_finish_op_wait(finish, t)
        });
        assert!(
            matches!(
                -rc,
                0 | WEIDA_HTTP_EIO | WEIDA_HTTP_ECONNECTION_CLOSED | WEIDA_HTTP_ERESET
            ),
            "the end failed with {rc}: {}",
            last_message()
        );
        weida_http_body_writer_finish_op_drop(finish);
        weida_http_fields_drop(trailers);
        weida_http_body_writer_drop(writer);
    }
}

/// Closes `server`, waits for the application to leave its loop and drops
/// the server.
pub fn stop(server: *mut weida_http_server, app: JoinHandle<()>) {
    let mut op = null_mut();
    // SAFETY: a live server and a writable out-parameter; the op is dropped
    // once, and so is the server after the application left.
    unsafe {
        ok(weida_http_server_close(server, &mut op));
        ok(settle("the close", |t| {
            weida_http_server_close_op_wait(op, t)
        }));
        weida_http_server_close_op_drop(op);
    }
    app.join().expect("the application ended cleanly");
    // SAFETY: a live server, dropped once.
    unsafe { weida_http_server_drop(server) };
}
