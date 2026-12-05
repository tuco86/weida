//! The sockets of the ABI as Rust values for the integration tests: one
//! wrapper per handle type, calling the exports as a C program does and
//! releasing the handle when dropped. Generated once from the export list, so
//! not every method of every wrapper is called by a test.

#![allow(dead_code)]

use std::ffi::{CStr, CString, c_int};
use std::ptr::{null, null_mut};
use std::time::Duration;

use weida_zmq::*;

/// The expected time of one wait: past it a wait reports and goes on.
pub const WAIT: Duration = Duration::from_secs(10);

pub fn last_message() -> String {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_zmq_last_error_message() };
    if text.is_null() {
        return "(no error recorded)".to_owned();
    }
    // SAFETY: a non-NULL message is a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

/// libzmq's errno name the last failure of this thread recorded.
pub fn last_errno() -> Option<String> {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { weida_zmq_last_error_errno() };
    // SAFETY: a non-NULL result is a NUL-terminated string.
    (!text.is_null()).then(|| {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    })
}

#[track_caller]
pub fn ok(rc: c_int) {
    assert_eq!(rc, 0, "failed with {rc}: {}", last_message());
}

/// Calls `attempt` with a short timeout until it stops answering
/// `-WEIDA_ZMQ_EAGAIN` for the caller's own wait giving up, reporting past the
/// expected time. The library's own `EAGAIN` (a send that hit `ZMQ_SNDTIMEO`)
/// is an answer and ends the wait: its errno name is set.
pub fn settle(what: &str, mut attempt: impl FnMut(i64) -> c_int) -> c_int {
    let mut rc = -WEIDA_ZMQ_EAGAIN;
    weida_testkit::poll_until(what, WAIT, || {
        rc = attempt(20);
        rc != -WEIDA_ZMQ_EAGAIN || last_errno().is_some()
    });
    rc
}

pub fn c(text: &str) -> CString {
    CString::new(text).expect("no NUL")
}

pub fn context() -> *mut weida_zmq_context {
    let mut ctx = null_mut();
    // SAFETY: NULL for the defaults and a writable out-parameter.
    ok(unsafe { weida_zmq_context_owned(null(), &mut ctx) });
    ctx
}

/// A message of the given frames.
pub fn message(frames: &[&[u8]]) -> *mut weida_zmq_message {
    let mut m = null_mut();
    // SAFETY: a writable out-parameter.
    ok(unsafe { weida_zmq_message_new(&mut m) });
    for frame in frames {
        // SAFETY: a live message and readable bytes.
        ok(unsafe { weida_zmq_message_add_frame(m, frame.as_ptr(), frame.len()) });
    }
    m
}

/// The frames of a message, which is dropped.
pub fn take_frames(m: *mut weida_zmq_message) -> Vec<Vec<u8>> {
    // SAFETY: a live message.
    let n = unsafe { weida_zmq_message_len(m) };
    let frames = (0..n)
        .map(|i| {
            let mut len = 0;
            // SAFETY: a live message and a writable length.
            let data = unsafe { weida_zmq_message_frame_data(m, i, &mut len) };
            // SAFETY: a non-NULL result points to `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }.to_vec()
        })
        .collect();
    // SAFETY: a live message, dropped once.
    unsafe { weida_zmq_message_drop(m) };
    frames
}

pub fn take_list(list: *mut weida_zmq_byte_list) -> Vec<Vec<u8>> {
    // SAFETY: a live list.
    let n = unsafe { weida_zmq_byte_list_len(list) };
    let items = (0..n)
        .map(|i| {
            let mut len = 0;
            // SAFETY: a live list and a writable length.
            let data = unsafe { weida_zmq_byte_list_at(list, i, &mut len) };
            // SAFETY: a non-NULL result points to `len` bytes.
            unsafe { std::slice::from_raw_parts(data, len) }.to_vec()
        })
        .collect();
    // SAFETY: a live list, dropped once.
    unsafe { weida_zmq_byte_list_drop(list) };
    items
}

/// The keys of a list of routing keys: the bytes and whether generated.
pub fn take_keys(list: *mut weida_zmq_routing_keys) -> Vec<(Vec<u8>, bool)> {
    // SAFETY: a live list.
    let n = unsafe { weida_zmq_routing_keys_len(list) };
    let keys = (0..n)
        .map(|i| {
            let mut key = null_mut();
            // SAFETY: a live list and a writable out-parameter.
            ok(unsafe { weida_zmq_routing_keys_at(list, i, &mut key) });
            let mut len = 0;
            // SAFETY: a live key and a writable length.
            let data = unsafe { weida_zmq_routing_key_data(key, &mut len) };
            // SAFETY: a non-NULL result points to `len` bytes.
            let bytes = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
            // SAFETY: live handles, dropped once.
            let generated = unsafe { weida_zmq_routing_key_is_generated(key) } == 1;
            unsafe { weida_zmq_routing_key_drop(key) };
            (bytes, generated)
        })
        .collect();
    // SAFETY: a live list, dropped once.
    unsafe { weida_zmq_routing_keys_drop(list) };
    keys
}

/// The text of an endpoint, which is dropped.
pub fn endpoint_text(e: *mut weida_zmq_endpoint) -> String {
    let mut len = 0;
    // SAFETY: a live endpoint and a writable length.
    let text = unsafe { weida_zmq_endpoint_text(e, &mut len) };
    // SAFETY: a non-NULL text has `len` bytes.
    let text =
        String::from_utf8(unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) }.to_vec())
            .expect("UTF-8");
    // SAFETY: a live endpoint, dropped once.
    unsafe { weida_zmq_endpoint_drop(e) };
    text
}

/// A `weida_zmq_req_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Req(pub *mut weida_zmq_req_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Req {}
// SAFETY: as above.
unsafe impl Sync for Req {}

impl Drop for Req {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_req_socket_drop(self.0) };
    }
}

impl Req {
    pub fn new(ctx: *mut weida_zmq_context) -> Req {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Req {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_new(ctx, options, &mut s) });
        Req(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Req, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_req_socket_new(ctx, options, &mut s) } {
            0 => Ok(Req(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_req_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_req_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_req_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_req_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_req_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_req_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_req_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_req_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_req_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_req_socket_close(self.0) });
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_req_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_req_socket_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_req_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_req_socket_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_req_socket_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }

    pub fn awaiting_reply(&self) -> bool {
        let mut flag = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_req_socket_awaiting_reply(self.0, &mut flag) });
        flag == 1
    }
}

/// A `weida_zmq_rep_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Rep(pub *mut weida_zmq_rep_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Rep {}
// SAFETY: as above.
unsafe impl Sync for Rep {}

impl Drop for Rep {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_rep_socket_drop(self.0) };
    }
}

impl Rep {
    pub fn new(ctx: *mut weida_zmq_context) -> Rep {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Rep {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_new(ctx, options, &mut s) });
        Rep(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Rep, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_rep_socket_new(ctx, options, &mut s) } {
            0 => Ok(Rep(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_rep_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_rep_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_rep_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_rep_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_rep_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_rep_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_rep_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_rep_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_rep_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_rep_socket_close(self.0) });
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_rep_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    /// Sends and returns what became of the message.
    pub fn send(&self, frames: &[&[u8]]) -> Result<c_int, c_int> {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_send(self.0, message, &mut op) });
        let mut sent = -1;
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_rep_socket_send_op_wait(op, t, &mut sent)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_rep_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        if rc == 0 { Ok(sent) } else { Err(rc) }
    }

    pub fn owes_reply(&self) -> bool {
        let mut flag = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_rep_socket_owes_reply(self.0, &mut flag) });
        flag == 1
    }
}

/// A `weida_zmq_dealer_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Dealer(pub *mut weida_zmq_dealer_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Dealer {}
// SAFETY: as above.
unsafe impl Sync for Dealer {}

impl Drop for Dealer {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_dealer_socket_drop(self.0) };
    }
}

impl Dealer {
    pub fn new(ctx: *mut weida_zmq_context) -> Dealer {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Dealer {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_new(ctx, options, &mut s) });
        Dealer(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Dealer, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_dealer_socket_new(ctx, options, &mut s) } {
            0 => Ok(Dealer(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_dealer_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_dealer_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_dealer_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_dealer_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_dealer_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_dealer_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_dealer_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe {
            weida_zmq_dealer_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded)
        } {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_dealer_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_dealer_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_dealer_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_dealer_socket_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_dealer_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_dealer_socket_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_socket_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_dealer_socket_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }

    /// Splits the socket, which the call consumes.
    pub fn split(self) -> (DealerSend, DealerRecv) {
        let (mut first, mut second) = (null_mut(), null_mut());
        let raw = self.0;
        std::mem::forget(self);
        // SAFETY: a live handle, consumed, and writable out-parameters.
        ok(unsafe { weida_zmq_dealer_socket_split(raw, &mut first, &mut second) });
        (DealerSend(first), DealerRecv(second))
    }
}

/// A `weida_zmq_router_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Router(pub *mut weida_zmq_router_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Router {}
// SAFETY: as above.
unsafe impl Sync for Router {}

impl Drop for Router {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_router_socket_drop(self.0) };
    }
}

impl Router {
    pub fn new(ctx: *mut weida_zmq_context) -> Router {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Router {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_new(ctx, options, &mut s) });
        Router(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Router, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_router_socket_new(ctx, options, &mut s) } {
            0 => Ok(Router(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_router_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_router_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_router_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_router_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_router_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_router_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_router_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe {
            weida_zmq_router_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded)
        } {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_router_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_router_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_router_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    /// Sends and returns what became of the message.
    pub fn send(&self, frames: &[&[u8]]) -> Result<c_int, c_int> {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_send(self.0, message, &mut op) });
        let mut sent = -1;
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_router_socket_send_op_wait(op, t, &mut sent)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_router_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        if rc == 0 { Ok(sent) } else { Err(rc) }
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> Result<c_int, c_int> {
        let message = message(frames);
        let mut sent = -1;
        // SAFETY: live handles and a writable out-parameter.
        let rc = unsafe { weida_zmq_router_socket_try_send(self.0, message, &mut sent) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        if rc == 0 { Ok(sent) } else { Err(rc) }
    }

    pub fn peers(&self) -> Vec<(Vec<u8>, bool)> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_socket_peers(self.0, &mut list) });
        take_keys(list)
    }

    /// Splits the socket, which the call consumes.
    pub fn split(self) -> (RouterSend, RouterRecv) {
        let (mut first, mut second) = (null_mut(), null_mut());
        let raw = self.0;
        std::mem::forget(self);
        // SAFETY: a live handle, consumed, and writable out-parameters.
        ok(unsafe { weida_zmq_router_socket_split(raw, &mut first, &mut second) });
        (RouterSend(first), RouterRecv(second))
    }
}

/// A `weida_zmq_pub_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Pub(pub *mut weida_zmq_pub_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Pub {}
// SAFETY: as above.
unsafe impl Sync for Pub {}

impl Drop for Pub {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_pub_socket_drop(self.0) };
    }
}

impl Pub {
    pub fn new(ctx: *mut weida_zmq_context) -> Pub {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Pub {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_new(ctx, options, &mut s) });
        Pub(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Pub, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_pub_socket_new(ctx, options, &mut s) } {
            0 => Ok(Pub(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pub_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pub_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_pub_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pub_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pub_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_pub_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pub_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_pub_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn publish(&self, frames: &[&[u8]]) -> weida_zmq_published {
        let message = message(frames);
        let mut published = weida_zmq_published::default();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_publish(self.0, message, &mut published) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        published
    }

    pub fn subscriber_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pub_socket_subscriber_count(self.0, &mut n) });
        n
    }

    pub fn anybody_wants(&self, topic: &[u8]) -> bool {
        let mut wants = -1;
        // SAFETY: a live handle, readable bytes and a writable out-parameter.
        ok(unsafe {
            weida_zmq_pub_socket_anybody_wants(self.0, topic.as_ptr(), topic.len(), &mut wants)
        });
        wants == 1
    }
}

/// A `weida_zmq_sub_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Sub(pub *mut weida_zmq_sub_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Sub {}
// SAFETY: as above.
unsafe impl Sync for Sub {}

impl Drop for Sub {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_sub_socket_drop(self.0) };
    }
}

impl Sub {
    pub fn new(ctx: *mut weida_zmq_context) -> Sub {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Sub {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_new(ctx, options, &mut s) });
        Sub(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Sub, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_sub_socket_new(ctx, options, &mut s) } {
            0 => Ok(Sub(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_sub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_sub_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_sub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_sub_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_sub_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_sub_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_sub_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_sub_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_sub_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_sub_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_sub_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    pub fn subscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_sub_socket_subscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn unsubscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_sub_socket_unsubscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn subscriptions(&self) -> Vec<Vec<u8>> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_sub_socket_subscriptions(self.0, &mut list) });
        take_list(list)
    }
}

/// A `weida_zmq_xpub_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Xpub(pub *mut weida_zmq_xpub_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Xpub {}
// SAFETY: as above.
unsafe impl Sync for Xpub {}

impl Drop for Xpub {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xpub_socket_drop(self.0) };
    }
}

impl Xpub {
    pub fn new(ctx: *mut weida_zmq_context) -> Xpub {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Xpub {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_new(ctx, options, &mut s) });
        Xpub(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Xpub, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_xpub_socket_new(ctx, options, &mut s) } {
            0 => Ok(Xpub(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_xpub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_xpub_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_xpub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_xpub_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_xpub_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xpub_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xpub_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_xpub_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xpub_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_xpub_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xpub_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    pub fn recv_forwarded(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xpub_socket_recv_forwarded(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    pub fn publish(&self, frames: &[&[u8]]) -> weida_zmq_published {
        let message = message(frames);
        let mut published = weida_zmq_published::default();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_publish(self.0, message, &mut published) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        published
    }

    pub fn subscriber_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_socket_subscriber_count(self.0, &mut n) });
        n
    }

    pub fn anybody_wants(&self, topic: &[u8]) -> bool {
        let mut wants = -1;
        // SAFETY: a live handle, readable bytes and a writable out-parameter.
        ok(unsafe {
            weida_zmq_xpub_socket_anybody_wants(self.0, topic.as_ptr(), topic.len(), &mut wants)
        });
        wants == 1
    }

    pub fn subscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xpub_socket_subscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn unsubscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xpub_socket_unsubscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn refuse(&self, reason: &str) -> c_int {
        let reason = c(reason);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xpub_socket_refuse(self.0, reason.as_ptr()) }
    }

    /// Splits the socket, which the call consumes.
    pub fn split(self) -> (XpubPublish, XpubRecv) {
        let (mut first, mut second) = (null_mut(), null_mut());
        let raw = self.0;
        std::mem::forget(self);
        // SAFETY: a live handle, consumed, and writable out-parameters.
        ok(unsafe { weida_zmq_xpub_socket_split(raw, &mut first, &mut second) });
        (XpubPublish(first), XpubRecv(second))
    }
}

/// A `weida_zmq_xsub_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Xsub(pub *mut weida_zmq_xsub_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Xsub {}
// SAFETY: as above.
unsafe impl Sync for Xsub {}

impl Drop for Xsub {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xsub_socket_drop(self.0) };
    }
}

impl Xsub {
    pub fn new(ctx: *mut weida_zmq_context) -> Xsub {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Xsub {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_new(ctx, options, &mut s) });
        Xsub(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Xsub, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_xsub_socket_new(ctx, options, &mut s) } {
            0 => Ok(Xsub(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_xsub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_xsub_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_xsub_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_xsub_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_xsub_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xsub_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xsub_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_xsub_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xsub_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_xsub_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xsub_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    pub fn publish(&self, frames: &[&[u8]]) -> weida_zmq_published {
        let message = message(frames);
        let mut published = weida_zmq_published::default();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_send(self.0, message, &mut published) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        published
    }

    pub fn subscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xsub_socket_subscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn unsubscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xsub_socket_unsubscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn subscriptions(&self) -> Vec<Vec<u8>> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_socket_subscriptions(self.0, &mut list) });
        take_list(list)
    }

    /// Splits the socket, which the call consumes.
    pub fn split(self) -> (XsubSend, XsubRecv) {
        let (mut first, mut second) = (null_mut(), null_mut());
        let raw = self.0;
        std::mem::forget(self);
        // SAFETY: a live handle, consumed, and writable out-parameters.
        ok(unsafe { weida_zmq_xsub_socket_split(raw, &mut first, &mut second) });
        (XsubSend(first), XsubRecv(second))
    }
}

/// A `weida_zmq_push_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Push(pub *mut weida_zmq_push_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Push {}
// SAFETY: as above.
unsafe impl Sync for Push {}

impl Drop for Push {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_push_socket_drop(self.0) };
    }
}

impl Push {
    pub fn new(ctx: *mut weida_zmq_context) -> Push {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Push {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_new(ctx, options, &mut s) });
        Push(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Push, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_push_socket_new(ctx, options, &mut s) } {
            0 => Ok(Push(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_push_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_push_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_push_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_push_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_push_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_push_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_push_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_push_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_push_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_push_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_as_device(self.0, &mut d) });
        d
    }

    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_push_socket_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_push_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_push_socket_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_push_socket_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_push_socket_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }
}

/// A `weida_zmq_pull_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Pull(pub *mut weida_zmq_pull_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Pull {}
// SAFETY: as above.
unsafe impl Sync for Pull {}

impl Drop for Pull {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_pull_socket_drop(self.0) };
    }
}

impl Pull {
    pub fn new(ctx: *mut weida_zmq_context) -> Pull {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Pull {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_new(ctx, options, &mut s) });
        Pull(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Pull, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_pull_socket_new(ctx, options, &mut s) } {
            0 => Ok(Pull(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pull_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pull_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pull_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pull_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_pull_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pull_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pull_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_pull_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pull_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_pull_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pull_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pull_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }
}

/// A `weida_zmq_pair_socket` as a Rust value: released when dropped, usable from any thread (R5).
pub struct Pair(pub *mut weida_zmq_pair_socket);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for Pair {}
// SAFETY: as above.
unsafe impl Sync for Pair {}

impl Drop for Pair {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_pair_socket_drop(self.0) };
    }
}

impl Pair {
    pub fn new(ctx: *mut weida_zmq_context) -> Pair {
        Self::with(ctx, null())
    }

    pub fn with(ctx: *mut weida_zmq_context, options: *const weida_zmq_socket_options) -> Pair {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_new(ctx, options, &mut s) });
        Pair(s)
    }

    pub fn try_new(
        ctx: *mut weida_zmq_context,
        options: *const weida_zmq_socket_options,
    ) -> Result<Pair, c_int> {
        let mut s = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        match unsafe { weida_zmq_pair_socket_new(ctx, options, &mut s) } {
            0 => Ok(Pair(s)),
            rc => Err(rc),
        }
    }

    /// Binds and returns the endpoint actually bound.
    pub fn bind(&self, endpoint: &str) -> String {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pair_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pair_socket_bind_op_drop(op) };
        ok(rc);
        endpoint_text(bound)
    }

    pub fn try_bind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        let mut op = null_mut();
        // SAFETY: live handle, a C string, a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_bind(self.0, endpoint.as_ptr(), &mut op) });
        let mut bound = null_mut();
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the bind", |t| unsafe {
            weida_zmq_pair_socket_bind_op_wait(op, t, &mut bound)
        });
        // SAFETY: a live op, dropped once.
        unsafe { weida_zmq_pair_socket_bind_op_drop(op) };
        if rc == 0 {
            // SAFETY: a live endpoint, dropped once.
            unsafe { weida_zmq_endpoint_drop(bound) };
        }
        rc
    }

    pub fn connect(&self, endpoint: &str) {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        ok(unsafe { weida_zmq_pair_socket_connect(self.0, endpoint.as_ptr()) });
    }

    pub fn try_connect(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pair_socket_connect(self.0, endpoint.as_ptr()) }
    }

    pub fn unbind(&self, endpoint: &str) -> c_int {
        let endpoint = c(endpoint);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_pair_socket_unbind(self.0, endpoint.as_ptr()) }
    }

    pub fn disconnect(&self, endpoint: &str) -> Result<(u64, u64), c_int> {
        let endpoint = c(endpoint);
        let mut discarded = weida_zmq_discarded::default();
        // SAFETY: a live handle, a C string and a writable out-parameter.
        match unsafe { weida_zmq_pair_socket_disconnect(self.0, endpoint.as_ptr(), &mut discarded) }
        {
            0 => Ok((discarded.outgoing, discarded.incoming)),
            rc => Err(rc),
        }
    }

    pub fn last_endpoint(&self) -> Option<String> {
        let mut e = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pair_socket_last_endpoint(self.0, &mut e) } {
            1 => Some(endpoint_text(e)),
            0 => None,
            rc => panic!("last_endpoint failed with {rc}: {}", last_message()),
        }
    }

    pub fn peer_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_peer_count(self.0, &mut n) });
        n
    }

    pub fn connections(&self) -> *mut weida_zmq_peers {
        let mut peers = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_connections(self.0, &mut peers) });
        peers
    }

    pub fn monitor(&self, events: u16) -> *mut weida_zmq_monitor {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_monitor(self.0, events, &mut m) });
        m
    }

    pub fn close(&self) {
        // SAFETY: a live handle.
        ok(unsafe { weida_zmq_pair_socket_close(self.0) });
    }

    pub fn as_device(&self) -> *mut weida_zmq_device {
        let mut d = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_as_device(self.0, &mut d) });
        d
    }

    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pair_socket_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_pair_socket_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_pair_socket_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_pair_socket_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_pair_socket_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }

    pub fn has_peer(&self) -> bool {
        let mut flag = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_socket_has_peer(self.0, &mut flag) });
        flag == 1
    }

    /// Splits the socket, which the call consumes.
    pub fn split(self) -> (PairSend, PairRecv) {
        let (mut first, mut second) = (null_mut(), null_mut());
        let raw = self.0;
        std::mem::forget(self);
        // SAFETY: a live handle, consumed, and writable out-parameters.
        ok(unsafe { weida_zmq_pair_socket_split(raw, &mut first, &mut second) });
        (PairSend(first), PairRecv(second))
    }
}

/// A `weida_zmq_dealer_send` as a Rust value: released when dropped, usable from any thread (R5).
pub struct DealerSend(pub *mut weida_zmq_dealer_send);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for DealerSend {}
// SAFETY: as above.
unsafe impl Sync for DealerSend {}

impl Drop for DealerSend {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_dealer_send_drop(self.0) };
    }
}

impl DealerSend {
    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_send_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_dealer_send_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_dealer_send_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_dealer_send_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_send_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_dealer_send_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }
}

/// A `weida_zmq_dealer_recv` as a Rust value: released when dropped, usable from any thread (R5).
pub struct DealerRecv(pub *mut weida_zmq_dealer_recv);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for DealerRecv {}
// SAFETY: as above.
unsafe impl Sync for DealerRecv {}

impl Drop for DealerRecv {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_dealer_recv_drop(self.0) };
    }
}

impl DealerRecv {
    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_dealer_recv_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_dealer_recv_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }
}

/// A `weida_zmq_router_send` as a Rust value: released when dropped, usable from any thread (R5).
pub struct RouterSend(pub *mut weida_zmq_router_send);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for RouterSend {}
// SAFETY: as above.
unsafe impl Sync for RouterSend {}

impl Drop for RouterSend {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_router_send_drop(self.0) };
    }
}

impl RouterSend {
    /// Sends and returns what became of the message.
    pub fn send(&self, frames: &[&[u8]]) -> Result<c_int, c_int> {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_router_send_send(self.0, message, &mut op) });
        let mut sent = -1;
        // SAFETY: a live op and a writable out-parameter.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_router_send_send_op_wait(op, t, &mut sent)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_router_send_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        if rc == 0 { Ok(sent) } else { Err(rc) }
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> Result<c_int, c_int> {
        let message = message(frames);
        let mut sent = -1;
        // SAFETY: live handles and a writable out-parameter.
        let rc = unsafe { weida_zmq_router_send_try_send(self.0, message, &mut sent) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        if rc == 0 { Ok(sent) } else { Err(rc) }
    }

    pub fn peers(&self) -> Vec<(Vec<u8>, bool)> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_send_peers(self.0, &mut list) });
        take_keys(list)
    }
}

/// A `weida_zmq_router_recv` as a Rust value: released when dropped, usable from any thread (R5).
pub struct RouterRecv(pub *mut weida_zmq_router_recv);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for RouterRecv {}
// SAFETY: as above.
unsafe impl Sync for RouterRecv {}

impl Drop for RouterRecv {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_router_recv_drop(self.0) };
    }
}

impl RouterRecv {
    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_recv_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_router_recv_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    pub fn peers(&self) -> Vec<(Vec<u8>, bool)> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_router_recv_peers(self.0, &mut list) });
        take_keys(list)
    }
}

/// A `weida_zmq_pair_send` as a Rust value: released when dropped, usable from any thread (R5).
pub struct PairSend(pub *mut weida_zmq_pair_send);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for PairSend {}
// SAFETY: as above.
unsafe impl Sync for PairSend {}

impl Drop for PairSend {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_pair_send_drop(self.0) };
    }
}

impl PairSend {
    /// Starts a send and waits for it to be queued.
    pub fn send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_send_send(self.0, message, &mut op) });
        // SAFETY: a live op.
        let rc = settle("the send", |t| unsafe {
            weida_zmq_pair_send_send_op_wait(op, t)
        });
        // SAFETY: live handles, dropped once.
        unsafe {
            weida_zmq_pair_send_send_op_drop(op);
            weida_zmq_message_drop(message);
        }
        rc
    }

    pub fn start_send(&self, frames: &[&[u8]]) -> *mut weida_zmq_pair_send_send_op {
        let message = message(frames);
        let mut op = null_mut();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_send_send(self.0, message, &mut op) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        op
    }

    pub fn try_send(&self, frames: &[&[u8]]) -> c_int {
        let message = message(frames);
        // SAFETY: live handles.
        let rc = unsafe { weida_zmq_pair_send_try_send(self.0, message) };
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        rc
    }
}

/// A `weida_zmq_pair_recv` as a Rust value: released when dropped, usable from any thread (R5).
pub struct PairRecv(pub *mut weida_zmq_pair_recv);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for PairRecv {}
// SAFETY: as above.
unsafe impl Sync for PairRecv {}

impl Drop for PairRecv {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_pair_recv_drop(self.0) };
    }
}

impl PairRecv {
    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_pair_recv_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_pair_recv_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }
}

/// A `weida_zmq_xpub_publish` as a Rust value: released when dropped, usable from any thread (R5).
pub struct XpubPublish(pub *mut weida_zmq_xpub_publish);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for XpubPublish {}
// SAFETY: as above.
unsafe impl Sync for XpubPublish {}

impl Drop for XpubPublish {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xpub_publish_drop(self.0) };
    }
}

impl XpubPublish {
    pub fn publish(&self, frames: &[&[u8]]) -> weida_zmq_published {
        let message = message(frames);
        let mut published = weida_zmq_published::default();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_publish_publish(self.0, message, &mut published) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        published
    }

    pub fn subscriber_count(&self) -> u64 {
        let mut n = 0;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_publish_subscriber_count(self.0, &mut n) });
        n
    }

    pub fn anybody_wants(&self, topic: &[u8]) -> bool {
        let mut wants = -1;
        // SAFETY: a live handle, readable bytes and a writable out-parameter.
        ok(unsafe {
            weida_zmq_xpub_publish_anybody_wants(self.0, topic.as_ptr(), topic.len(), &mut wants)
        });
        wants == 1
    }
}

/// A `weida_zmq_xpub_recv` as a Rust value: released when dropped, usable from any thread (R5).
pub struct XpubRecv(pub *mut weida_zmq_xpub_recv);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for XpubRecv {}
// SAFETY: as above.
unsafe impl Sync for XpubRecv {}

impl Drop for XpubRecv {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xpub_recv_drop(self.0) };
    }
}

impl XpubRecv {
    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xpub_recv_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xpub_recv_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }

    pub fn recv_forwarded(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xpub_recv_recv_forwarded(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    pub fn subscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xpub_recv_subscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn unsubscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xpub_recv_unsubscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn refuse(&self, reason: &str) -> c_int {
        let reason = c(reason);
        // SAFETY: a live handle and a C string.
        unsafe { weida_zmq_xpub_recv_refuse(self.0, reason.as_ptr()) }
    }
}

/// A `weida_zmq_xsub_send` as a Rust value: released when dropped, usable from any thread (R5).
pub struct XsubSend(pub *mut weida_zmq_xsub_send);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for XsubSend {}
// SAFETY: as above.
unsafe impl Sync for XsubSend {}

impl Drop for XsubSend {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xsub_send_drop(self.0) };
    }
}

impl XsubSend {
    pub fn publish(&self, frames: &[&[u8]]) -> weida_zmq_published {
        let message = message(frames);
        let mut published = weida_zmq_published::default();
        // SAFETY: live handles and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_send_send(self.0, message, &mut published) });
        // SAFETY: a live message, dropped once.
        unsafe { weida_zmq_message_drop(message) };
        published
    }

    pub fn subscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xsub_send_subscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn unsubscribe(&self, prefix: &[u8]) -> c_int {
        // SAFETY: a live handle and readable bytes.
        unsafe { weida_zmq_xsub_send_unsubscribe(self.0, prefix.as_ptr(), prefix.len()) }
    }

    pub fn subscriptions(&self) -> Vec<Vec<u8>> {
        let mut list = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_send_subscriptions(self.0, &mut list) });
        take_list(list)
    }
}

/// A `weida_zmq_xsub_recv` as a Rust value: released when dropped, usable from any thread (R5).
pub struct XsubRecv(pub *mut weida_zmq_xsub_recv);
// SAFETY: every handle of the ABI may be used from any thread (R5).
unsafe impl Send for XsubRecv {}
// SAFETY: as above.
unsafe impl Sync for XsubRecv {}

impl Drop for XsubRecv {
    fn drop(&mut self) {
        // SAFETY: a live handle, dropped once.
        unsafe { weida_zmq_xsub_recv_drop(self.0) };
    }
}

impl XsubRecv {
    pub fn fd(&self) -> i64 {
        let mut fd = -1;
        // SAFETY: a live handle and a writable out-parameter.
        ok(unsafe { weida_zmq_xsub_recv_fd(self.0, &mut fd) });
        fd
    }

    /// The frames of the next message, or the status of a receive that failed.
    pub fn recv(&self, timeout_ms: i64) -> Result<Vec<Vec<u8>>, c_int> {
        let mut m = null_mut();
        // SAFETY: a live handle and a writable out-parameter.
        match unsafe { weida_zmq_xsub_recv_recv(self.0, timeout_ms, &mut m) } {
            0 => Ok(take_frames(m)),
            rc => Err(rc),
        }
    }

    /// The next message, waiting for it as long as `WAIT`.
    pub fn next(&self) -> Vec<Vec<u8>> {
        let mut got = None;
        weida_testkit::poll_until("a message", WAIT, || match self.recv(20) {
            Ok(frames) => {
                got = Some(frames);
                true
            }
            Err(rc) if rc == -WEIDA_ZMQ_EAGAIN => false,
            Err(rc) => panic!("recv failed with {rc}: {}", last_message()),
        });
        got.expect("a message")
    }
}
