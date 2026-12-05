//! The connection: the connect op, the accessors, and one op per operation
//! (docs/c/amqp.md, "Connecting" and "Connections"; R3b).

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_amqp_rs::{Connection, ConnectionOptions, Error, RemoteOpen, State};
use weida_c_core::value::{Builder, value_or_default};
use weida_c_core::{
    AsOp, Reactor, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr,
    release, write_out,
};

use crate::condition::{condition_arg, weida_amqp_condition};
use crate::context::weida_amqp_context;
use crate::error::{Amqp, fail};
use crate::op::{Op, op_drop, op_fd};
use crate::options::weida_amqp_session_options;
use crate::options::{ConnectSpec, weida_amqp_connection_options};
use crate::session::weida_amqp_session;
use crate::texts::Texts;
use crate::values::{
    WEIDA_AMQP_CONNECTION_STATE_CLOSED, WEIDA_AMQP_CONNECTION_STATE_CLOSING,
    WEIDA_AMQP_CONNECTION_STATE_FAILED, WEIDA_AMQP_CONNECTION_STATE_OPEN,
};

/// An AMQP 1.0 connection (`Connection`): every call on it is thread-safe
/// (R5), and an operation is an op (R3b) that holds the connection until it
/// finishes. Like the Rust handle it is shared state: a session begun on it
/// and a link attached on that keep the connection open after this handle is
/// released (`weida_amqp_connection_drop`); say goodbye with
/// `weida_amqp_connection_close` first. Releasing the last reference ends
/// it as dropping the last Rust handle does: what was queued is written,
/// `close` follows.
pub struct weida_amqp_connection {
    pub(crate) conn: Connection,
    pub(crate) reactor: Reactor,
}

impl weida_amqp_connection {
    pub(crate) fn new(conn: Connection, reactor: Reactor) -> weida_amqp_connection {
        weida_amqp_connection { conn, reactor }
    }
}

/// What the peer said in its `open` (`RemoteOpen`): read only.
pub struct weida_amqp_remote_open {
    value: RemoteOpen,
    texts: Texts,
}

impl weida_amqp_remote_open {
    fn new(value: RemoteOpen) -> weida_amqp_remote_open {
        weida_amqp_remote_open {
            value,
            texts: Texts::default(),
        }
    }

    /// # Safety
    ///
    /// `len_out` is NULL or writable.
    unsafe fn text(&self, len_out: *mut usize, text: Option<&str>) -> *const c_char {
        // SAFETY: forwarded from this function's contract.
        unsafe { self.texts.opt(text.map(str::as_bytes), len_out) }
    }
}

/// Where a connection is (`State`): read only.
pub struct weida_amqp_state {
    value: State,
    condition: Option<Arc<weida_amqp_condition>>,
    failure: Texts,
}

impl weida_amqp_state {
    pub(crate) fn new(value: State) -> weida_amqp_state {
        let condition = match &value {
            State::Closed(Some(c)) => Some(Arc::new(weida_amqp_condition::new(c.clone()))),
            _ => None,
        };
        weida_amqp_state {
            value,
            condition,
            failure: Texts::default(),
        }
    }
}

/// The pending operation of `weida_amqp_connection_connect`.
pub struct weida_amqp_connection_connect_op {
    op: Arc<Op<Connection>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_connection_connect_op {
    type Output = Connection;
    type Lib = Amqp;
    fn op(&self) -> &Op<Connection> {
        &self.op
    }
}

/// Opens a connection to `host:port` (`Connection::connect`, or
/// `Connection::connect_tls` when the options carry TLS terms), runs the
/// handshake the options ask for (SASL, TLS, `open`) and starts the
/// connection's driver on the context's reactor. `options` is copied now
/// and validated by the op. Never blocks; the connect runs as the op
/// written to `out`.
///
/// The Rust constructors are one export because the TLS choice rides on the
/// options: `weida_amqp_connection_options_set_tls_mode` says how TLS is
/// reached and `_set_tls` what is trusted. A TLS mode with no terms, and
/// terms with `WEIDA_AMQP_TLS_MODE_NONE`, fail the op with
/// `-WEIDA_AMQP_ECONFIGURATION`, as the Rust library refuses them. Release
/// the op with `weida_amqp_connection_connect_op_drop`.
///
/// # Safety
///
/// `ctx` is NULL or a live context; `host` is NULL or a NUL-terminated string; `options` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_connect(
    ctx: *const weida_amqp_context,
    host: *const c_char,
    port: u16,
    options: *const weida_amqp_connection_options,

    out: *mut *mut weida_amqp_connection_connect_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (ctx, host, spec) =
            unsafe { (borrow(ctx)?, cstr(host)?.to_owned(), borrow(options)?.get()) };
        let reactor = ctx.reactor.clone();
        let exec = reactor.exec().clone();
        let op = Op::start(reactor.exec(), async move {
            let ConnectSpec { mut options, tls } = spec;
            match tls {
                None => Connection::connect(&exec, &host, port, options).await,
                Some(tls) => {
                    let built = tls
                        .build()
                        .map_err(|e| Error::Configuration(format!("TLS: {e}")))?;
                    if options.tls != weida_amqp_rs::TlsMode::None
                        && options.tls_server_name.is_none()
                    {
                        options.tls_server_name =
                            built.server_name.as_ref().map(|n| n.to_str().into_owned());
                    }
                    Connection::connect_tls(&exec, &host, port, options, built.config).await
                }
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_connection_connect_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_connect_op_fd(
    op: *const weida_amqp_connection_connect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the connect and writes the connection
/// to `out_connection`. A refused connect, a failed handshake step, a
/// configuration refusal and the rest fail here with the library's codes.
/// Release the result with `weida_amqp_connection_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_connect_op_wait(
    op: *const weida_amqp_connection_connect_op,
    timeout_ms: i64,
    out_connection: *mut *mut weida_amqp_connection,
) -> c_int {
    guard(|| {
        let out_connection = out_ptr(out_connection)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_connection` passed `out_ptr`.
        unsafe {
            write_out(
                out_connection,
                into_handle(weida_amqp_connection::new(v, h.reactor.clone())),
            )
        };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_connect_op_drop(
    op: *mut weida_amqp_connection_connect_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_connection_begin`.
pub struct weida_amqp_connection_begin_op {
    op: Arc<Op<weida_amqp_rs::Session>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_connection_begin_op {
    type Output = weida_amqp_rs::Session;
    type Lib = Amqp;
    fn op(&self) -> &Op<weida_amqp_rs::Session> {
        &self.op
    }
}

/// Begins a session on the lowest free outgoing channel
/// (`Connection::begin`): the op finishes once the answering `begin` has
/// arrived. `options` is copied now; NULL is `SessionOptions::default`.
/// Release the op with `weida_amqp_connection_begin_op_drop`.
///
/// # Safety
///
/// `conn` is NULL or a live connection; `options` is NULL or live session options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_begin(
    conn: *const weida_amqp_connection,
    options: *const weida_amqp_session_options,

    out: *mut *mut weida_amqp_connection_begin_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let conn = unsafe { borrow(conn) }?;
        // SAFETY: forwarded from this function's contract.
        let options = unsafe { value_or_default(options) }?;
        let reactor = conn.reactor.clone();
        let op = Op::start(
            reactor.exec(),
            async move { conn.conn.begin(options).await },
        );
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_connection_begin_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_begin_op_fd(
    op: *const weida_amqp_connection_begin_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the answering `begin` and writes the
/// session to `out_session`. Release it with `weida_amqp_session_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_begin_op_wait(
    op: *const weida_amqp_connection_begin_op,
    timeout_ms: i64,
    out_session: *mut *mut weida_amqp_session,
) -> c_int {
    guard(|| {
        let out_session = out_ptr(out_session)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_session` passed `out_ptr`.
        unsafe {
            write_out(
                out_session,
                into_handle(weida_amqp_session::new(v, h.reactor.clone())),
            )
        };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_begin_op_drop(
    op: *mut weida_amqp_connection_begin_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_connection_close`.
pub struct weida_amqp_connection_close_op {
    op: Arc<Op<()>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_connection_close_op {
    type Output = ();
    type Lib = Amqp;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Sends `close` and waits for the peer's, then drops the transport
/// (`Connection::close`, `Connection::close_with`): with an error when
/// `condition` is not NULL (its name, and `description` when that is not
/// NULL), without one when it is. Idempotent: closing a closed connection
/// succeeds. The wait is bounded by the options' `close_budget`. Release the
/// op with `weida_amqp_connection_close_op_drop`.
///
/// # Safety
///
/// `conn` is NULL or a live connection; `condition` and `description` are NULL or NUL-terminated strings; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_close(
    conn: *const weida_amqp_connection,
    condition: *const c_char,
    description: *const c_char,

    out: *mut *mut weida_amqp_connection_close_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let conn = unsafe { borrow(conn) }?;
        // SAFETY: forwarded from this function's contract.
        let condition = unsafe { condition_arg(condition, description) }?;
        let reactor = conn.reactor.clone();
        let op = Op::start(reactor.exec(), async move {
            conn.conn.close_with(condition).await
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_connection_close_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_close_op_fd(
    op: *const weida_amqp_connection_close_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the operation: 0 when it succeeded, the
/// library's failure otherwise (`-WEIDA_AMQP_EAGAIN` when it has not finished
/// in time, which leaves the op running).
///
/// # Safety
///
/// `op` is NULL or a live op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_close_op_wait(
    op: *const weida_amqp_connection_close_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_close_op_drop(
    op: *mut weida_amqp_connection_close_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending operation of `weida_amqp_connection_closed`.
pub struct weida_amqp_connection_closed_op {
    op: Arc<Op<State>>,
    #[allow(dead_code, reason = "the reactor lives as long as the op does (R13)")]
    reactor: Reactor,
}

impl AsOp for weida_amqp_connection_closed_op {
    type Output = State;
    type Lib = Amqp;
    fn op(&self) -> &Op<State> {
        &self.op
    }
}

/// Waits for the connection to leave `WEIDA_AMQP_CONNECTION_STATE_OPEN`
/// (`Connection::closed`): the op finishes with the state it left to. Release
/// the op with `weida_amqp_connection_closed_op_drop`.
///
/// # Safety
///
/// `conn` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_closed(
    conn: *const weida_amqp_connection,

    out: *mut *mut weida_amqp_connection_closed_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let conn = unsafe { borrow(conn) }?;
        let reactor = conn.reactor.clone();
        let op = Op::start(reactor.exec(), async move { Ok(conn.conn.closed().await) });
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_connection_closed_op { op, reactor }),
            )
        };
        Ok(0)
    })
}

/// The readiness descriptor of the op: readable once it finished (R11).
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_closed_op_fd(
    op: *const weida_amqp_connection_closed_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) and writes the state to `out_state`.
/// Release it with `weida_amqp_state_drop`.
///
/// # Safety
///
/// `op` is NULL or a live op; the outputs are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_closed_op_wait(
    op: *const weida_amqp_connection_closed_op,
    timeout_ms: i64,
    out_state: *mut *mut weida_amqp_state,
) -> c_int {
    guard(|| {
        let out_state = out_ptr(out_state)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let v = h.op.wait(timeout_ms)?;
        // SAFETY: `out_state` passed `out_ptr`.
        unsafe { write_out(out_state, into_handle(weida_amqp_state::new(v))) };
        Ok(0)
    })
}

/// Releases the op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_closed_op_drop(
    op: *mut weida_amqp_connection_closed_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Where the connection is now (`Connection::state`) as a new state. Release
/// the result with `weida_amqp_state_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_state(
    c: *const weida_amqp_connection,
    out: *mut *mut weida_amqp_state,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_state::new(c.conn.state()))) };
        Ok(0)
    })
}

/// What the peer said in its `open` (`Connection::remote`), as a read-only
/// handle. Release it with `weida_amqp_remote_open_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_remote(
    c: *const weida_amqp_connection,
    out: *mut *mut weida_amqp_remote_open,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe {
            write_out(
                out,
                into_handle(weida_amqp_remote_open::new(c.conn.remote().clone())),
            )
        };
        Ok(0)
    })
}

/// What this client said in its `open` (`Connection::options`), as a copy
/// of the options the connection was made with, without TLS terms (they
/// were spent building the connection's configuration). Release it with
/// `weida_amqp_connection_options_drop`.
///
/// # Safety
///
/// `c` is NULL or a live connection; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_get_options(
    c: *const weida_amqp_connection,
    out: *mut *mut weida_amqp_connection_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let c = unsafe { borrow(c) }?;
        let spec = ConnectSpec {
            options: ConnectionOptions::clone(c.conn.options()),
            tls: None,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_amqp_connection_options::new(spec))) };
        Ok(0)
    })
}

/// Releases the caller's reference to a connection. Sessions and links made
/// from it keep it open (R13); the last reference closes it. NULL does
/// nothing.
///
/// # Safety
///
/// `h` is NULL or a live connection, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_connection_drop(h: *mut weida_amqp_connection) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

// ---------------------------------------------------------------- RemoteOpen

/// `RemoteOpen::container_id`: the peer's container name (R7 string
/// getter). Valid until the handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_container_id(
    h: *const weida_amqp_remote_open,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe { h.text(len_out, Some(&h.value.container_id)) },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// `RemoteOpen::hostname`: the host the peer thinks it is (R7 string
/// getter); NULL when it sent none. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_hostname(
    h: *const weida_amqp_remote_open,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe { h.text(len_out, h.value.hostname.as_deref()) },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// `RemoteOpen::max_frame_size`: the largest frame the peer accepts; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_max_frame_size(
    h: *const weida_amqp_remote_open,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.max_frame_size)
    })
}

/// `RemoteOpen::channel_max`: the highest channel number the peer accepts; 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_channel_max(
    h: *const weida_amqp_remote_open,
) -> u16 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.channel_max)
    })
}

/// `RemoteOpen::idle_time_out`: the milliseconds the peer wants between frames from us; -1 when it asked for none; -1 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_idle_time_out_ms(
    h: *const weida_amqp_remote_open,
) -> i64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| h.value.idle_time_out.map_or(-1, i64::from))
    })
}

/// `RemoteOpen::outgoing_frame_size`: the largest frame this client writes (the peer's, never below 512); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_outgoing_frame_size(
    h: *const weida_amqp_remote_open,
) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.outgoing_frame_size())
    })
}

/// How many capabilities the peer offered (`RemoteOpen::offered_capabilities`);
/// 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_offered_capability_count(
    h: *const weida_amqp_remote_open,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.offered_capabilities.len())
    })
}

/// The `index`th capability the peer offered (R7 string getter); NULL past
/// the end. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_offered_capability_at(
    h: *const weida_amqp_remote_open,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(
                    len_out,
                    h.value.offered_capabilities.get(index).map(String::as_str),
                )
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// How many capabilities the peer wants (`RemoteOpen::desired_capabilities`);
/// 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_desired_capability_count(
    h: *const weida_amqp_remote_open,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| h.value.desired_capabilities.len())
    })
}

/// The `index`th capability the peer wants (R7 string getter); NULL past
/// the end. Valid until the handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live handle; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_desired_capability_at(
    h: *const weida_amqp_remote_open,
    index: usize,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(h) } {
            // SAFETY: forwarded from this function's contract.
            Ok(h) => unsafe {
                h.text(
                    len_out,
                    h.value.desired_capabilities.get(index).map(String::as_str),
                )
            },
            // SAFETY: forwarded from this function's contract.
            Err(_) => unsafe { Texts::none(len_out) },
        }
    })
}

/// Whether the peer offered `capability` (`RemoteOpen::offers`): 1 or 0.
///
/// # Safety
///
/// `h` is NULL or a live handle; `capability` is NULL or a NUL-terminated
/// string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_offers(
    h: *const weida_amqp_remote_open,
    capability: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (h, capability) = unsafe { (borrow(h)?, cstr(capability)?) };
        Ok(c_int::from(h.value.offers(capability)))
    })
}

/// Releases a handle. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live handle, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_remote_open_drop(h: *mut weida_amqp_remote_open) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}

// --------------------------------------------------------------------- State

/// The state's kind, a `WEIDA_AMQP_CONNECTION_STATE_*` constant; -1 for
/// NULL.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_kind(h: *const weida_amqp_state) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(h) }.map_or(-1, |h| match h.value {
            State::Open => WEIDA_AMQP_CONNECTION_STATE_OPEN,
            State::Closing => WEIDA_AMQP_CONNECTION_STATE_CLOSING,
            State::Closed(_) => WEIDA_AMQP_CONNECTION_STATE_CLOSED,
            State::Failed(_) => WEIDA_AMQP_CONNECTION_STATE_FAILED,
        })
    })
}

/// `State::is_usable`: whether anything further can be sent (1 or 0); 0 for NULL.
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_is_usable(h: *const weida_amqp_state) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(h) }.map_or(0, |h| c_int::from(h.value.is_usable()))
    })
}

/// The condition a `WEIDA_AMQP_CONNECTION_STATE_CLOSED` state carries, as a
/// new condition: 1 and `*out`, 0 when there is none. It is the condition
/// the peer's `close` carried, or the one this end closed with when it
/// refused the peer (a protocol violation it detected). A condition the
/// caller gave `weida_amqp_connection_close` is not kept: the caller knows
/// it, and a plain `close` answering it leaves the state without one.
/// Release the result with `weida_amqp_condition_drop`.
///
/// # Safety
///
/// `h` is NULL or a live state; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_condition(
    h: *const weida_amqp_state,
    out: *mut *mut weida_amqp_condition,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match &h.condition {
            Some(condition) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, weida_c_core::share(Arc::clone(condition))) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The error text of a `WEIDA_AMQP_CONNECTION_STATE_FAILED` state, as it was
/// reported (R7 string getter); NULL for another state. Valid until the
/// handle is dropped.
///
/// # Safety
///
/// `h` is NULL or a live state; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_failure(
    h: *const weida_amqp_state,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(h) = (unsafe { borrow(h) }) else {
            // SAFETY: forwarded from this function's contract.
            return unsafe { Texts::none(len_out) };
        };
        let text = match &h.value {
            State::Failed(text) => Some(text.as_bytes()),
            _ => None,
        };
        // SAFETY: forwarded from this function's contract.
        unsafe { h.failure.opt(text, len_out) }
    })
}

/// Why nothing further can be sent (`State::refusal`): 0 while the state is
/// usable, otherwise the failure a call on it would get, recorded on this
/// thread and returned as its negative code (the peer's own condition where
/// it gave one, `-WEIDA_AMQP_ECONNECTION_GONE` otherwise).
///
/// # Safety
///
/// `h` is NULL or a live state.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_refusal(h: *const weida_amqp_state) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(h) }?;
        match h.value.refusal() {
            None => Ok(0),
            Some(error) => Err(fail(error)),
        }
    })
}

/// Releases a state. NULL does nothing.
///
/// # Safety
///
/// `h` is NULL or a live state, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_amqp_state_drop(h: *mut weida_amqp_state) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(h) }));
}
