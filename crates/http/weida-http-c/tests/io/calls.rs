//! The exports as a C program calls them: raw pointers, status codes,
//! out-parameters and descriptors, wrapped once so the tests read as the
//! scenarios they are.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::{null, null_mut};
use std::time::Duration;

use weida_http::*;

/// The expected time of one wait: past it a wait reports and goes on.
pub const WAIT: Duration = Duration::from_secs(10);

/// A pointer moved to another thread; the ABI makes every handle usable from
/// any thread (R5).
pub struct Sent<T>(pub *mut T);

impl<T> Sent<T> {
    /// The pointer, taken through the whole value so a closure captures the
    /// `Send` wrapper and not its field.
    pub fn get(&self) -> *mut T {
        self.0
    }
}
// SAFETY: see above.
unsafe impl<T> Send for Sent<T> {}

pub fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_http_last_error_message() };
    if text.is_null() {
        return "(no error recorded)".to_owned();
    }
    // SAFETY: a non-NULL message is a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

#[track_caller]
pub fn ok(rc: c_int) {
    assert_eq!(rc, 0, "failed with {rc}: {}", last_message());
}

/// Calls `attempt` with a short timeout until it stops answering
/// `-WEIDA_HTTP_EAGAIN`, reporting past the expected time.
pub fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_HTTP_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_HTTP_EAGAIN
    });
    rc
}

pub fn c(text: &str) -> CString {
    CString::new(text).expect("no NUL")
}

pub fn condition() -> Option<String> {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_http_last_error_condition() };
    // SAFETY: a non-NULL condition is a NUL-terminated string.
    (!text.is_null()).then(|| {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    })
}

pub fn context() -> *mut weida_http_context {
    let mut ctx = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_http_context_owned(2, &mut ctx) });
    ctx
}

/// Fields from `(name, value)` pairs, in order.
pub fn fields(list: &[(&str, &[u8])]) -> *mut weida_http_fields {
    let mut f = null_mut();
    // SAFETY: a writable out-parameter, C strings and readable bytes.
    unsafe {
        ok(weida_http_fields_new(&mut f));
        for (name, value) in list {
            let name = c(name);
            ok(weida_http_fields_append(
                f,
                name.as_ptr(),
                value.as_ptr(),
                value.len(),
            ));
        }
    }
    f
}

/// A read-only list as `(name, value)` pairs.
pub fn pairs(list: *const weida_http_field_list) -> Vec<(String, Vec<u8>)> {
    // SAFETY: a live list, and getters that return `len` readable bytes.
    unsafe {
        (0..weida_http_field_list_len(list))
            .map(|i| {
                let (mut nl, mut vl) = (0, 0);
                let name = weida_http_field_list_name_at(list, i, &mut nl);
                let value = weida_http_field_list_value_at(list, i, &mut vl);
                (
                    String::from_utf8(std::slice::from_raw_parts(name.cast(), nl).to_vec())
                        .expect("UTF-8"),
                    std::slice::from_raw_parts(value, vl).to_vec(),
                )
            })
            .collect()
    }
}

/// The value of the first field named `name`.
pub fn first<'a>(pairs: &'a [(String, Vec<u8>)], name: &str) -> Option<&'a [u8]> {
    pairs
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_slice())
}

/// What a response said, read to its end.
#[derive(Debug)]
pub struct Reply {
    pub status: c_int,
    pub version: c_int,
    pub fields: Vec<(String, Vec<u8>)>,
    pub body: Vec<u8>,
    pub trailers: Vec<(String, Vec<u8>)>,
}

/// Reads a body to its end through the chunk try, with its trailers; drops
/// the reader.
pub fn read_body(reader: *mut weida_http_body_reader) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
    let mut body = Vec::new();
    loop {
        let mut chunk = null_mut();
        // SAFETY: a live reader and a writable out-parameter.
        ok(settle("a chunk", |t| unsafe {
            weida_http_body_reader_chunk(reader, t, &mut chunk)
        }));
        if chunk.is_null() {
            break;
        }
        let mut len = 0;
        // SAFETY: a live chunk, dropped once.
        unsafe {
            let data = weida_http_chunk_data(chunk, &mut len);
            body.extend_from_slice(std::slice::from_raw_parts(data, len));
            weida_http_chunk_drop(chunk);
        }
    }
    let mut list = null_mut();
    // SAFETY: a live reader, a writable out-parameter, dropped once.
    let trailers = unsafe {
        let had = weida_http_body_reader_trailers(reader, &mut list);
        assert!(had >= 0, "{}", last_message());
        let trailers = if had == 1 { pairs(list) } else { Vec::new() };
        if had == 1 {
            weida_http_field_list_drop(list);
        }
        weida_http_body_reader_drop(reader);
        trailers
    };
    (body, trailers)
}

/// A response's status, version, fields and body; drops the response.
pub fn reply(response: *mut weida_http_response) -> Reply {
    let mut list = null_mut();
    let mut reader = null_mut();
    // SAFETY: a live response and writable out-parameters, dropped once.
    let (status, version, fields) = unsafe {
        ok(weida_http_response_fields(response, &mut list));
        ok(weida_http_response_take_body(response, &mut reader));
        let fields = pairs(list);
        weida_http_field_list_drop(list);
        let out = (
            weida_http_response_status(response),
            weida_http_response_version(response),
            fields,
        );
        weida_http_response_drop(response);
        out
    };
    let (body, trailers) = read_body(reader);
    Reply {
        status,
        version,
        fields,
        body,
        trailers,
    }
}

pub fn client(
    ctx: *mut weida_http_context,
    options: *const weida_http_client_options,
) -> *mut weida_http_client {
    let mut client = null_mut();
    // SAFETY: live handles and a writable out-parameter.
    ok(unsafe { weida_http_client_new(ctx, options, &mut client) });
    client
}

/// Client options that trust `chain_pem`, speaking `protocol`.
pub fn client_options(chain_pem: &str, protocol: c_int) -> *mut weida_http_client_options {
    let (mut tls, mut options) = (null_mut(), null_mut());
    // SAFETY: writable out-parameters and readable bytes.
    unsafe {
        ok(weida_http_tls_client_new(&mut tls));
        let added = weida_http_tls_client_add_anchors_pem(tls, chain_pem.as_ptr(), chain_pem.len());
        assert_eq!(added, 1, "{}", last_message());
        ok(weida_http_client_options_new(&mut options));
        ok(weida_http_client_options_set_tls(options, tls));
        ok(weida_http_client_options_set_protocol(options, protocol));
        weida_http_tls_client_drop(tls);
    }
    options
}

/// Starts a request with a body; the op.
pub fn start_request(
    client: *mut weida_http_client,
    method: &str,
    url: &str,
    list: &[(&str, &[u8])],
    body: &[u8],
) -> *mut weida_http_client_request_op {
    let (method, url) = (c(method), c(url));
    let f = fields(list);
    let mut op = null_mut();
    // SAFETY: live handles, C strings, readable bytes and a writable
    // out-parameter.
    unsafe {
        ok(weida_http_client_request(
            client,
            method.as_ptr(),
            url.as_ptr(),
            f,
            body.as_ptr(),
            body.len(),
            &mut op,
        ));
        weida_http_fields_drop(f);
    }
    op
}

/// Waits for a request op: its status, and the response when it succeeded;
/// drops the op.
pub fn finish_request(op: *mut weida_http_client_request_op) -> (c_int, *mut weida_http_response) {
    let mut response = null_mut();
    // SAFETY: a live op, a writable out-parameter, dropped once.
    let rc = settle("the response head", |t| unsafe {
        weida_http_client_request_op_wait(op, t, &mut response)
    });
    // SAFETY: a live op, dropped once.
    unsafe { weida_http_client_request_op_drop(op) };
    (rc, response)
}

/// A request with a body, read to its end.
pub fn request(
    client: *mut weida_http_client,
    method: &str,
    url: &str,
    list: &[(&str, &[u8])],
    body: &[u8],
) -> Reply {
    let (rc, response) = finish_request(start_request(client, method, url, list, body));
    ok(rc);
    reply(response)
}

pub fn get(client: *mut weida_http_client, url: &str) -> Reply {
    request(client, "GET", url, &[], b"")
}

/// A server bound to nothing, on `ctx`.
pub fn server(ctx: *mut weida_http_context) -> *mut weida_http_server {
    let mut server = null_mut();
    // SAFETY: a live context and a writable out-parameter.
    ok(unsafe { weida_http_server_new(ctx, null(), &mut server) });
    server
}

/// Which listener a server binds.
pub enum Listener<'a> {
    Tcp,
    Tls(&'a Certs),
    Quic(&'a Certs),
}

/// Binds `listener` on loopback port 0; the port it got.
pub fn bind(server: *mut weida_http_server, listener: Listener<'_>) -> u16 {
    let addr = c("127.0.0.1:0");
    let mut port = 0;
    let mut text = null_mut();
    // SAFETY: live handles, a C string and writable out-parameters; every op
    // and text is dropped once.
    unsafe {
        match listener {
            Listener::Tcp => {
                let mut op = null_mut();
                ok(weida_http_server_bind_tcp(server, addr.as_ptr(), &mut op));
                ok(settle("the bind", |t| {
                    weida_http_server_bind_tcp_op_wait(op, t, &mut port, &mut text)
                }));
                weida_http_server_bind_tcp_op_drop(op);
            }
            Listener::Tls(certs) => {
                let tls = certs.server_terms();
                let mut op = null_mut();
                ok(weida_http_server_bind_tls(
                    server,
                    addr.as_ptr(),
                    tls,
                    &mut op,
                ));
                ok(settle("the bind", |t| {
                    weida_http_server_bind_tls_op_wait(op, t, &mut port, &mut text)
                }));
                weida_http_server_bind_tls_op_drop(op);
                weida_http_tls_server_drop(tls);
            }
            Listener::Quic(certs) => {
                let tls = certs.server_terms();
                let mut op = null_mut();
                ok(weida_http_server_bind_quic(
                    server,
                    addr.as_ptr(),
                    tls,
                    &mut op,
                ));
                ok(settle("the bind", |t| {
                    weida_http_server_bind_quic_op_wait(op, t, &mut port, &mut text)
                }));
                weida_http_server_bind_quic_op_drop(op);
                weida_http_tls_server_drop(tls);
            }
        }
        let mut len = 0;
        let data = weida_http_text_data(text, &mut len);
        let address = String::from_utf8(std::slice::from_raw_parts(data.cast(), len).to_vec())
            .expect("UTF-8");
        assert_eq!(address, format!("127.0.0.1:{port}"));
        weida_http_text_drop(text);
    }
    port
}

/// A self-signed certificate for `localhost` and `127.0.0.1`, as PEM.
pub struct Certs {
    pub chain_pem: String,
    pub key_pem: String,
}

impl Certs {
    pub fn new() -> Certs {
        let issued = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
        ])
        .expect("a certificate");
        Certs {
            chain_pem: issued.cert.pem(),
            key_pem: issued.signing_key.serialize_pem(),
        }
    }

    /// Server terms presenting this certificate; the caller drops them.
    pub fn server_terms(&self) -> *mut weida_http_tls_server {
        let mut tls = null_mut();
        // SAFETY: a writable out-parameter and readable bytes.
        unsafe {
            ok(weida_http_tls_server_new(&mut tls));
            ok(weida_http_tls_server_set_identity_pem(
                tls,
                self.chain_pem.as_ptr(),
                self.chain_pem.len(),
                self.key_pem.as_ptr(),
                self.key_pem.len(),
            ));
        }
        tls
    }
}

/// A NUL-terminated getter's text; `None` for NULL.
pub fn text(ptr: *const c_char, len: usize) -> Option<String> {
    // SAFETY: a getter's non-NULL result points to `len` bytes.
    (!ptr.is_null()).then(|| {
        String::from_utf8(unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) }.to_vec())
            .expect("UTF-8")
    })
}
