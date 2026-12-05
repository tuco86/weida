//! Transfers, delivery receipts, metadata and collected messages
//! (docs/c/transfer.md, docs/c/msg.md).

use std::ffi::{c_char, c_int};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::Instant;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use weida_rs::{Delivery, Error, IncomingMeta, IncomingTransfer, OutgoingTransfer, PeerIdentity};
use weida_runtime::Exec;

use crate::cursor::{weida_cursors, weida_reporter};
use crate::error::{WEIDA_EINVAL, closed, fail, fail_abi, guard, guard_or, guard_ptr, guard_void};
use crate::handle::{
    CText, borrow, bytes, into_handle, out_ptr, release, share, text_out, write_out,
};
use crate::op::Op;
use crate::runtime::{AsOp, op_drop, op_fd, op_wait};
use crate::try_handle::Tried;

/// The metadata of an inbound transfer or request, read-only. It outlives
/// the transfer it came from (R8).
pub struct weida_incoming_meta {
    meta: IncomingMeta,
    endpoint: Option<CText>,
    content_type: Option<CText>,
    topic: Option<CText>,
    peer_fingerprint: Option<CText>,
    peer_sid: Option<CText>,
    trace: Option<CText>,
    tracestate: Option<CText>,
    /// The ordered cursor levels' wire values, ascending.
    report: Box<[u64]>,
}

impl weida_incoming_meta {
    pub(crate) fn new(meta: IncomingMeta) -> Arc<weida_incoming_meta> {
        let text = |s: &Option<String>| s.as_deref().map(CText::new);
        Arc::new(weida_incoming_meta {
            endpoint: text(&meta.endpoint),
            content_type: text(&meta.content_type),
            topic: text(&meta.topic),
            peer_fingerprint: match &meta.peer {
                Some(PeerIdentity::Key(fp)) => Some(CText::new(fp.to_string())),
                _ => None,
            },
            peer_sid: match &meta.peer {
                Some(PeerIdentity::Windows(p)) => Some(CText::new(p.sid.as_bytes())),
                _ => None,
            },
            trace: meta.trace.map(|t| CText::new(t.to_traceparent())),
            tracestate: text(&meta.tracestate),
            report: meta.report.iter().map(|l| l.to_wire()).collect(),
            meta,
        })
    }
}

/// A collected payload and the metadata of the transfer it consumed (R8).
pub struct weida_msg {
    data: Vec<u8>,
    meta: Arc<weida_incoming_meta>,
}

/// An inbound transfer: a payload read like a socket (R3a).
pub struct weida_incoming_transfer {
    tried: Tried<IncomingTransfer>,
    meta: OnceLock<Arc<weida_incoming_meta>>,
    exec: Exec,
}

impl weida_incoming_transfer {
    pub(crate) fn handle(transfer: IncomingTransfer, exec: Exec) -> *mut weida_incoming_transfer {
        into_handle(weida_incoming_transfer {
            tried: Tried::new(transfer),
            meta: OnceLock::new(),
            exec,
        })
    }
}

/// The pending collect of `weida_incoming_transfer_collect`.
pub struct weida_incoming_transfer_collect_op {
    op: Arc<Op<weida_msg>>,
}

impl AsOp for weida_incoming_transfer_collect_op {
    type Output = weida_msg;
    type Lib = crate::error::Weida;
    fn op(&self) -> &Op<weida_msg> {
        &self.op
    }
}

/// An outbound transfer: a payload written like a socket (R3a).
pub struct weida_outgoing_transfer {
    tried: Tried<OutgoingTransfer>,
    trace: Option<CText>,
    exec: Exec,
}

impl weida_outgoing_transfer {
    pub(crate) fn handle(transfer: OutgoingTransfer, exec: Exec) -> *mut weida_outgoing_transfer {
        let trace = transfer.trace().map(|t| CText::new(t.to_traceparent()));
        into_handle(weida_outgoing_transfer {
            tried: Tried::new(transfer),
            trace,
            exec,
        })
    }
}

/// The receipt of a finished outbound transfer.
pub struct weida_delivery {
    delivery: Mutex<Option<Delivery>>,
    exec: Exec,
}

/// The pending wait of `weida_delivery_delivered`.
pub struct weida_delivery_delivered_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_delivery_delivered_op {
    type Output = ();
    type Lib = crate::error::Weida;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// A new reference to the shared metadata, made on first use.
pub(crate) fn meta_of(
    cache: &OnceLock<Arc<weida_incoming_meta>>,
    make: impl FnOnce() -> Result<IncomingMeta, c_int>,
) -> Result<*mut weida_incoming_meta, c_int> {
    let meta = match cache.get() {
        Some(meta) => meta,
        None => {
            let meta = weida_incoming_meta::new(make()?);
            cache.get_or_init(|| meta)
        }
    };
    Ok(share(Arc::clone(meta)))
}

// --- weida_incoming_meta ---------------------------------------------------

/// Hands one of the metadata's strings out (R7).
unsafe fn meta_text(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
    pick: impl FnOnce(&weida_incoming_meta) -> Option<&CText>,
) -> *const c_char {
    guard_ptr(|| {
        if m.is_null() {
            return std::ptr::null();
        }
        // SAFETY: a non-NULL `m` is a live metadata handle by the caller's
        // contract, borrowed for this call only; the text lives as long as
        // the handle.
        let m = unsafe { &*m };
        // SAFETY: forwarded from the caller's contract.
        unsafe { text_out(pick(m), len_out) }
    })
}

/// The endpoint path the transfer was sent to; NULL on a reply.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_endpoint(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.endpoint.as_ref()) }
}

/// The opaque content type label; NULL when the sender set none.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_content_type(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.content_type.as_ref()) }
}

/// The Pub/Sub topic; NULL when the transfer has none.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_topic(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.topic.as_ref()) }
}

/// The fingerprint (`sha256:` text) the sender proved in the TLS
/// handshake; NULL when it dialled anonymously or over a local transport.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_fingerprint(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.peer_fingerprint.as_ref()) }
}

/// The number of certificates the sender presented: 1 and `*out` when its
/// chain is present (1 to 8 certificates), 0 when absent (R2): an anonymous
/// sender, a local transport, or a chain over the bound weida keeps.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_chain_len(
    m: *const weida_incoming_meta,
    out: *mut usize,
) -> c_int {
    guard_or(0, || {
        if m.is_null() || out.is_null() {
            return 0;
        }
        // SAFETY: a non-NULL `m` is live metadata by the caller's contract.
        let m = unsafe { &*m };
        match &m.meta.peer_chain {
            Some(chain) => {
                // SAFETY: a non-NULL `out` is writable by the caller's contract.
                unsafe { out.write(chain.certs().len()) };
                1
            }
            None => 0,
        }
    })
}

/// The DER of certificate `index` of the sender's chain, leaf first, with
/// its length in `*len_out`; NULL when the chain is absent or `index` is
/// out of range. Valid as long as `m`.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_chain_cert(
    m: *const weida_incoming_meta,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    guard_ptr(|| {
        if m.is_null() {
            return std::ptr::null();
        }
        // SAFETY: a non-NULL `m` is live metadata by the caller's contract;
        // the chain lives in it.
        let m = unsafe { &*m };
        let Some(der) = m
            .meta
            .peer_chain
            .as_ref()
            .and_then(|c| c.certs().nth(index))
        else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the caller's
            // contract.
            unsafe { len_out.write(der.len()) };
        }
        der.as_ptr()
    })
}

/// Reads an optional number of the metadata: 1 and `*out` when present, 0
/// when absent (R2).
unsafe fn meta_number<T>(
    m: *const weida_incoming_meta,
    out: *mut T,
    pick: impl FnOnce(&IncomingMeta) -> Option<T>,
) -> c_int {
    guard_or(0, || {
        if m.is_null() || out.is_null() {
            return 0;
        }
        // SAFETY: a non-NULL `m` is live metadata by the caller's contract.
        let m = unsafe { &*m };
        match pick(&m.meta) {
            Some(v) => {
                // SAFETY: a non-NULL `out` is writable by the caller's contract.
                unsafe { out.write(v) };
                1
            }
            None => 0,
        }
    })
}

/// The advisory payload length the sender stated: 1 and `*out` when
/// present, 0 when absent.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_content_len(
    m: *const weida_incoming_meta,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_number(m, out, |m| m.content_len) }
}

/// The sender's per-producer sequence number: 1 and `*out` when present, 0
/// when absent.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_sequence(
    m: *const weida_incoming_meta,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_number(m, out, |m| m.sequence) }
}

/// What went missing before this transfer, when the connection negotiated
/// `WEIDA_ORDERING_MODE_PER_PRODUCER_DETECT` and a number was skipped (or a
/// reassembly hold released out of order): 1 with the number expected next
/// in `*out_expected` and the one that arrived in `*out_seen`; `seen -
/// expected` transfers are missing. 0 when nothing is missing or ordering
/// is off, and for a NULL argument; the outs are then untouched.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out_expected` and `out_seen` are NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_gap(
    m: *const weida_incoming_meta,
    out_expected: *mut u64,
    out_seen: *mut u64,
) -> c_int {
    guard_or(0, || {
        if m.is_null() || out_expected.is_null() || out_seen.is_null() {
            return 0;
        }
        // SAFETY: a non-NULL `m` is live metadata by this function's
        // contract.
        let Some(gap) = unsafe { &*m }.meta.gap else {
            return 0;
        };
        // SAFETY: both outs are non-NULL and writable by this function's
        // contract.
        unsafe {
            out_expected.write(gap.expected);
            out_seen.write(gap.seen);
        }
        1
    })
}

/// The segment number of a RADIO stream segment (`IncomingMeta::segment`):
/// 1 and `*out` when present, 0 when absent.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_segment(
    m: *const weida_incoming_meta,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_number(m, out, |m| m.segment) }
}

/// The layer of a RADIO stream segment (`IncomingMeta::layer`): 1 and
/// `*out` when present, 0 when absent. It is present exactly when the
/// segment number is, and 0 when the sender stated no layer (DATA key 14).
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_layer(
    m: *const weida_incoming_meta,
    out: *mut u8,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_number(m, out, |m| m.layer) }
}

/// The cursor levels the sender ordered reported (`IncomingMeta::report`),
/// as ascending wire values, and their count in `*len_out`; NULL when it
/// ordered none or `m` is NULL, `*len_out` then untouched.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The array
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_report(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const u64 {
    guard_ptr(|| {
        if m.is_null() {
            return std::ptr::null();
        }
        // SAFETY: a non-NULL `m` is live metadata by this function's
        // contract; the array lives as long as the handle.
        let m = unsafe { &*m };
        if m.report.is_empty() {
            return std::ptr::null();
        }
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by this function's
            // contract.
            unsafe { len_out.write(m.report.len()) };
        }
        m.report.as_ptr()
    })
}

/// How the sender asked the levels reported (`IncomingMeta::report_mode`),
/// a `WEIDA_REPORT_MODE_*` constant; `WEIDA_REPORT_MODE_PROGRESS` when it
/// stated none.
///
/// # Safety
///
/// `m` is NULL or live metadata.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_report_mode(m: *const weida_incoming_meta) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let m = unsafe { borrow(m) }?;
        Ok(crate::cursor::mode_constant(m.meta.report_mode))
    })
}

/// The id the receiver's cursor stream names (`IncomingMeta::report_id`): 1
/// and `*out` when present, which is exactly when levels were ordered, 0
/// when absent.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_report_id(
    m: *const weida_incoming_meta,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_number(m, out, |m| m.report_id) }
}

/// The trace context the sender propagated, as its `traceparent` text; NULL
/// when it sent none or one that did not parse.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_trace(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.trace.as_ref()) }
}

/// The opaque `tracestate` the sender forwarded; NULL when absent.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_tracestate(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.tracestate.as_ref()) }
}

/// The completion level the sender achieved for the message this transfer
/// answers: 1 and its `WEIDA_ACKNOWLEDGEMENT_*` constant in `*out` when it
/// claimed one, 0 when absent (R2).
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_achieved(
    m: *const weida_incoming_meta,
    out: *mut c_int,
) -> c_int {
    guard_or(0, || {
        if m.is_null() || out.is_null() {
            return 0;
        }
        // SAFETY: a non-NULL `m` is live metadata by the caller's contract.
        let m = unsafe { &*m };
        match m.meta.achieved {
            Some(level) => {
                // SAFETY: a non-NULL `out` is writable by the caller's contract.
                unsafe { out.write(level.to_wire() as c_int) };
                1
            }
            None => 0,
        }
    })
}

/// The effective uid the kernel proved for an `AF_UNIX` peer at connect
/// time: 1 and `*out`; 0 for any other peer.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_uid(
    m: *const weida_incoming_meta,
    out: *mut u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        meta_number(m, out, |m| {
            m.peer.as_ref().and_then(PeerIdentity::local).map(|p| p.uid)
        })
    }
}

/// The primary group id the kernel proved for an `AF_UNIX` peer at connect
/// time: 1 and `*out`; 0 for any other peer.
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_gid(
    m: *const weida_incoming_meta,
    out: *mut u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        meta_number(m, out, |m| {
            m.peer.as_ref().and_then(PeerIdentity::local).map(|p| p.gid)
        })
    }
}

/// The local peer's process id where the platform reports one (Linux
/// `SO_PEERCRED`, a named pipe; macOS reports none): 1 and `*out`, else 0.
/// An observation only: it MUST NOT be authorized on (decisions/0010 §4.4).
///
/// # Safety
///
/// `m` is NULL or live metadata; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_pid(
    m: *const weida_incoming_meta,
    out: *mut u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        meta_number(m, out, |m| match &m.peer {
            Some(PeerIdentity::Local(p)) => p.pid,
            Some(PeerIdentity::Windows(p)) => p.pid,
            _ => None,
        })
    }
}

/// The account SID (`S-1-...`) the kernel proved for a named-pipe peer;
/// NULL for any other peer.
///
/// # Safety
///
/// `m` is NULL or live metadata; `len_out` is NULL or writable. The string
/// lives as long as `m`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_peer_sid(
    m: *const weida_incoming_meta,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    unsafe { meta_text(m, len_out, |m| m.peer_sid.as_ref()) }
}

/// Releases a reference to metadata. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live metadata reference, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_meta_drop(m: *mut weida_incoming_meta) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

// --- weida_msg -------------------------------------------------------------

/// The payload's bytes; `weida_msg_len` of them. Valid as long as `msg`.
///
/// # Safety
///
/// `msg` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_msg_data(msg: *const weida_msg) -> *const u8 {
    guard_ptr(|| {
        if msg.is_null() {
            return std::ptr::null();
        }
        // SAFETY: a non-NULL `msg` is a live message by the caller's contract.
        unsafe { &*msg }.data.as_ptr()
    })
}

/// The payload's length in bytes; 0 for NULL.
///
/// # Safety
///
/// `msg` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_msg_len(msg: *const weida_msg) -> usize {
    guard_or(0, || {
        if msg.is_null() {
            return 0;
        }
        // SAFETY: a non-NULL `msg` is a live message by the caller's contract.
        unsafe { &*msg }.data.len()
    })
}

/// Writes a new reference to the metadata of the transfer the message was
/// collected from. Release it with `weida_incoming_meta_drop`.
///
/// # Safety
///
/// `msg` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_msg_meta(
    msg: *const weida_msg,
    out: *mut *mut weida_incoming_meta,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let msg = unsafe { borrow(msg) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&msg.meta))) };
        Ok(0)
    })
}

/// Releases a message and its payload. NULL does nothing.
///
/// # Safety
///
/// `msg` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_msg_drop(msg: *mut weida_msg) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(msg) }));
}

// --- weida_incoming_transfer -----------------------------------------------

/// Writes a new reference to the transfer's metadata. Release it with
/// `weida_incoming_meta_drop`; it outlives the transfer.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_meta(
    t: *const weida_incoming_transfer,
    out: *mut *mut weida_incoming_meta,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let meta = meta_of(&t.meta, || t.tried.with(|t| t.meta().clone()))?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, meta) };
        Ok(0)
    })
}

/// The number of the connection the transfer arrived on
/// (`IncomingTransfer::connection`), as `weida_incoming_request_connection`.
/// `-WEIDA_ECLOSED` once the transfer was collected.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_connection(
    t: *const weida_incoming_transfer,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let id = t.tried.with(|t| t.connection().get())?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, id) };
        Ok(0)
    })
}

/// A reporter for the cursor levels the sender ordered
/// (`IncomingTransfer::reporter`): 1 and a `weida_reporter`, 0 with NULL
/// when it ordered none. Each call hands out a new reporter on the same
/// report, so take one. `-WEIDA_ECLOSED` once the transfer was collected,
/// so take it before `weida_incoming_transfer_collect`; the reporter
/// outlives the transfer.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer; `out` is NULL or writable.
/// Release the reporter with `weida_reporter_finish` or
/// `weida_reporter_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_reporter(
    t: *const weida_incoming_transfer,
    out: *mut *mut weida_reporter,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let (handle, rc) = match t.tried.with(|tr| tr.reporter())? {
            Some(reporter) => (weida_reporter::handle(reporter, t.exec.clone()), 1),
            None => (std::ptr::null_mut(), 0),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(rc)
    })
}

/// The transfer's readiness descriptor (R11): readable when the next
/// `weida_incoming_transfer_read` will not block.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_fd(
    t: *const weida_incoming_transfer,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let fd = t.tried.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Reads up to `cap` bytes of the payload into `buf`, waiting up to
/// `timeout_ms` (R4) for some to arrive, and writes the count to `out_n`.
///
/// A count of 0 is the end of the payload. A peer that canceled the
/// transfer fails the read with `-WEIDA_ECANCELED`; a canceled transfer
/// never reads as an end. `cap == 0` is `-WEIDA_EINVAL`.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer; `buf` is NULL or points to
/// `cap` writable bytes; `out_n` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_read(
    t: *const weida_incoming_transfer,
    buf: *mut u8,
    cap: usize,
    timeout_ms: i64,
    out_n: *mut usize,
) -> c_int {
    guard(|| {
        let out_n = out_ptr(out_n)?;
        if buf.is_null() || cap == 0 {
            return Err(fail_abi(
                WEIDA_EINVAL,
                c"a read needs a non-NULL buffer of at least one byte",
            ));
        }
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        // SAFETY: by this function's contract `buf` points to `cap` writable
        // bytes, possibly uninitialized, which `ReadBuf` only writes.
        let space = unsafe { std::slice::from_raw_parts_mut(buf.cast::<MaybeUninit<u8>>(), cap) };
        let read = t.tried.attempt(timeout_ms, |transfer, cx| {
            let mut out = ReadBuf::uninit(&mut space[..]);
            match Pin::new(transfer).poll_read(cx, &mut out) {
                Poll::Ready(Ok(())) => Poll::Ready(Ok(out.filled().len())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(Error::from(e))),
                Poll::Pending => Poll::Pending,
            }
        })?;
        let n = read.map_err(fail)?;
        // SAFETY: `out_n` passed `out_ptr`.
        unsafe { write_out(out_n, n) };
        Ok(0)
    })
}

/// Reads the whole remaining payload, refusing more than `max_bytes`
/// (`IncomingTransfer::collect`). **Consumes** `t` on every return path.
///
/// Never blocks; the collect runs as the op written to `out`, whose wait
/// yields a `weida_msg`. Over the ceiling the rest is refused and the wait
/// fails with `-WEIDA_ELIMIT_EXCEEDED`.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer, not used again; `out` is NULL
/// or writable. Release the op with `weida_incoming_transfer_collect_op_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_collect(
    t: *mut weida_incoming_transfer,
    max_bytes: u64,
    out: *mut *mut weida_incoming_transfer_collect_op,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract; the handle is
        // consumed here whatever happens next.
        let t = unsafe { release(t) }.ok_or_else(crate::error::null_arg)?;
        let transfer = t.tried.close();
        let out = out_ptr(out)?;
        let transfer = transfer.ok_or_else(closed)?;
        let max = usize::try_from(max_bytes).unwrap_or(usize::MAX);
        let cached = t.meta.get().cloned();
        let op = Op::start(&t.exec, async move {
            let meta = match cached {
                Some(meta) => meta,
                None => weida_incoming_meta::new(transfer.meta().clone()),
            };
            let data = transfer.collect(max).await?;
            Ok(weida_msg { data, meta })
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_incoming_transfer_collect_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a collect op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live collect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_collect_op_fd(
    op: *const weida_incoming_transfer_collect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the collected message and writes it to
/// `out`. Release it with `weida_msg_drop`.
///
/// # Safety
///
/// `op` is NULL or a live collect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_collect_op_wait(
    op: *const weida_incoming_transfer_collect_op,
    timeout_ms: i64,
    out: *mut *mut weida_msg,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let msg = unsafe { op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(msg)) };
        Ok(0)
    })
}

/// Releases a collect op, aborting it when unfinished. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live collect op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_collect_op_drop(
    op: *mut weida_incoming_transfer_collect_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases an incoming transfer. An unread payload is refused with
/// `REJECTED`. NULL does nothing.
///
/// # Safety
///
/// `t` is NULL or a live incoming transfer, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_incoming_transfer_drop(t: *mut weida_incoming_transfer) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(t) = unsafe { release(t) } {
            drop(t.tried.close());
        }
    });
}

// --- weida_outgoing_transfer -----------------------------------------------

/// The transfer's readiness descriptor (R11): readable when the next
/// `weida_outgoing_transfer_write` will not block.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_fd(
    t: *const weida_outgoing_transfer,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let fd = t.tried.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Writes up to `len` bytes of `buf` into the payload, waiting up to
/// `timeout_ms` (R4) for flow control to take some, and writes the count
/// taken to `out_n`. `len == 0` writes 0 and touches nothing.
///
/// A peer that refused the payload fails the write with its outcome, e.g.
/// `-WEIDA_EREJECTED`.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer; `buf` is NULL only with
/// `len == 0`, else points to `len` readable bytes; `out_n` is NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_write(
    t: *const weida_outgoing_transfer,
    buf: *const u8,
    len: usize,
    timeout_ms: i64,
    out_n: *mut usize,
) -> c_int {
    guard(|| {
        let out_n = out_ptr(out_n)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(buf, len) }?;
        if data.is_empty() {
            // SAFETY: `out_n` passed `out_ptr`.
            unsafe { write_out(out_n, 0) };
            return Ok(0);
        }
        let written = t.tried.attempt(timeout_ms, |transfer, cx| {
            Pin::new(transfer).poll_write(cx, data).map_err(Error::from)
        })?;
        let n = written.map_err(fail)?;
        // SAFETY: `out_n` passed `out_ptr`.
        unsafe { write_out(out_n, n) };
        Ok(0)
    })
}

/// The trace context propagated with this transfer, as its `traceparent`
/// text (`OutgoingTransfer::trace`); NULL when none was. A reply inherits
/// its request's.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer; `len_out` is NULL or writable.
/// The string lives as long as `t`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_trace(
    t: *const weida_outgoing_transfer,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        if t.is_null() {
            return std::ptr::null();
        }
        // SAFETY: a non-NULL `t` is a live handle by the caller's contract,
        // borrowed for this call only; the text lives as long as the handle.
        let t = unsafe { &*t };
        // SAFETY: forwarded from this function's contract.
        unsafe { text_out(t.trace.as_ref(), len_out) }
    })
}

/// Orders this transfer against the other streams of its connection
/// (`OutgoingTransfer::set_priority`): higher is sent first, the default is
/// 0. A no-op on local transports. `-WEIDA_ECLOSED` once the handle was
/// consumed.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_set_priority(
    t: *const weida_outgoing_transfer,
    priority: i32,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        t.tried.with(|tr| tr.set_priority(priority))?;
        Ok(0)
    })
}

/// Resets this transfer with `CANCELED` if its bytes are not all
/// acknowledged within `ms` milliseconds of this call
/// (`OutgoingTransfer::expire_at`).
///
/// A write still running at the deadline, and a write or finish after it,
/// fail with `-WEIDA_EEXPIRED`; the reader sees `-WEIDA_ECANCELED`, never
/// an end. On QUIC the deadline also holds after finish: the receipt then
/// resolves to `-WEIDA_EEXPIRED` if the tail was still unacknowledged. On a
/// local transport it acts until finish. `-WEIDA_EEXPIRED` is not a definite
/// failure: the peer may have read every byte before the reset landed. A
/// deadline past what the clock can represent never expires.
/// `-WEIDA_ECLOSED` once the handle was consumed.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_expire_after_ms(
    t: *const weida_outgoing_transfer,
    ms: u64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        match Instant::now().checked_add(crate::config::ms(ms)) {
            Some(deadline) => t.tried.with(|tr| tr.expire_at(deadline))?,
            None => t.tried.with(|_| ())?,
        }
        Ok(0)
    })
}

/// The queue of cursor sets the receiver reports for this transfer
/// (`OutgoingTransfer::cursors`): 1 and a `weida_cursors` the first time,
/// 0 with NULL after that and when the metadata ordered no levels.
/// `-WEIDA_ECLOSED` once finished, so take it before
/// `weida_outgoing_transfer_finish`; the queue outlives the transfer, which
/// is the point: `Accepted` arrives after the payload's end.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer; `out` is NULL or writable.
/// Release the queue with `weida_cursors_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_cursors(
    t: *const weida_outgoing_transfer,
    out: *mut *mut weida_cursors,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let t = unsafe { borrow(t) }?;
        let (handle, rc) = match t.tried.with(|t| t.cursors())? {
            Some(cursors) => (weida_cursors::handle(cursors), 1),
            None => (std::ptr::null_mut(), 0),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(rc)
    })
}

/// Ends the payload (`OutgoingTransfer::finish`) and writes its delivery
/// receipt to `out`. **Consumes** `t` on every return path. Fails only with
/// `-WEIDA_EEXPIRED`.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer, not used again; `out` is NULL
/// or writable. Release the receipt with `weida_delivery_drop` or
/// `weida_delivery_delivered`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_finish(
    t: *mut weida_outgoing_transfer,
    out: *mut *mut weida_delivery,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract; the handle is
        // consumed here whatever happens next.
        let t = unsafe { release(t) }.ok_or_else(crate::error::null_arg)?;
        let transfer = t.tried.close();
        let out = out_ptr(out)?;
        let delivery = transfer.ok_or_else(closed)?.finish().map_err(fail)?;
        let handle = into_handle(weida_delivery {
            delivery: Mutex::new(Some(delivery)),
            exec: t.exec.clone(),
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(0)
    })
}

/// Releases an outgoing transfer. An unfinished payload is reset with
/// `CANCELED`. NULL does nothing.
///
/// # Safety
///
/// `t` is NULL or a live outgoing transfer, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_outgoing_transfer_drop(t: *mut weida_outgoing_transfer) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(t) = unsafe { release(t) } {
            drop(t.tried.close());
        }
    });
}

// --- weida_delivery --------------------------------------------------------

/// Waits for the peer's transport to acknowledge the whole payload
/// (`Delivery::delivered`). **Consumes** `d` on every return path.
///
/// Never blocks; the wait runs as the op written to `out`. Its wait
/// returns 0 when every byte and the end were acknowledged, or the
/// refusal (`-WEIDA_EREJECTED`, ...) or loss that stopped it.
///
/// # Safety
///
/// `d` is NULL or a live receipt, not used again; `out` is NULL or
/// writable. Release the op with `weida_delivery_delivered_op_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_delivery_delivered(
    d: *mut weida_delivery,
    out: *mut *mut weida_delivery_delivered_op,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract; the handle is
        // consumed here whatever happens next.
        let d = unsafe { release(d) }.ok_or_else(crate::error::null_arg)?;
        let delivery = d.delivery.lock().unwrap_or_else(|e| e.into_inner()).take();
        let out = out_ptr(out)?;
        let delivery = delivery.ok_or_else(closed)?;
        let op = Op::start(&d.exec, delivery.delivered());
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_delivery_delivered_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a delivered op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live delivered op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_delivery_delivered_op_fd(
    op: *const weida_delivery_delivered_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the delivery's outcome: 0 when it was
/// delivered.
///
/// # Safety
///
/// `op` is NULL or a live delivered op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_delivery_delivered_op_wait(
    op: *const weida_delivery_delivered_op,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { op_wait(op, timeout_ms) }.map(|()| 0))
}

/// Releases a delivered op, aborting the wait when unfinished. NULL does
/// nothing.
///
/// # Safety
///
/// `op` is NULL or a live delivered op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_delivery_delivered_op_drop(op: *mut weida_delivery_delivered_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases a receipt without waiting on it. NULL does nothing.
///
/// # Safety
///
/// `d` is NULL or a live receipt, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_delivery_drop(d: *mut weida_delivery) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(d) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use weida_rs::{Fingerprint, Gap, LocalPrincipal, ReportMode, WindowsPrincipal};

    /// A string a getter handed out, copied.
    fn text(p: *const c_char, len: usize) -> Option<String> {
        if p.is_null() {
            return None;
        }
        // SAFETY: a non-NULL getter result points to `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(p.cast::<u8>(), len) };
        Some(String::from_utf8(bytes.to_vec()).expect("UTF-8"))
    }

    /// Metadata with nothing but the given peer.
    fn meta(peer: Option<PeerIdentity>) -> Arc<weida_incoming_meta> {
        meta_with(peer, None)
    }

    /// Metadata with nothing but the given peer and gap.
    fn meta_with(peer: Option<PeerIdentity>, gap: Option<Gap>) -> Arc<weida_incoming_meta> {
        weida_incoming_meta::new(IncomingMeta {
            endpoint: None,
            content_len: None,
            content_type: None,
            trace: None,
            tracestate: None,
            topic: None,
            peer,
            peer_chain: None,
            sequence: None,
            gap,
            achieved: None,
            report: Vec::new(),
            report_mode: ReportMode::default(),
            report_id: None,
            segment: None,
            layer: None,
        })
    }

    /// What the five principal getters read back: uid, gid, pid, SID and
    /// fingerprint, each `None` where the getter reports absence.
    type Read = (
        Option<u32>,
        Option<u32>,
        Option<u32>,
        Option<String>,
        Option<String>,
    );

    fn read(m: &Arc<weida_incoming_meta>) -> Read {
        let m = Arc::as_ptr(m);
        let number = |f: unsafe extern "C" fn(*const weida_incoming_meta, *mut u32) -> c_int| {
            let mut out = u32::MAX;
            // SAFETY: `m` is live for this call, `out` writable.
            match unsafe { f(m, &mut out) } {
                1 => Some(out),
                0 => {
                    assert_eq!(out, u32::MAX, "an absent value leaves *out untouched");
                    None
                }
                other => panic!("getter returned {other}"),
            }
        };
        let mut len = 0usize;
        // SAFETY: `m` is live for these calls, `len` writable.
        let (sid, fingerprint) = unsafe {
            (
                text(weida_incoming_meta_peer_sid(m, &mut len), len),
                text(weida_incoming_meta_peer_fingerprint(m, &mut len), len),
            )
        };
        (
            number(weida_incoming_meta_peer_uid),
            number(weida_incoming_meta_peer_gid),
            number(weida_incoming_meta_peer_pid),
            sid,
            fingerprint,
        )
    }

    #[test]
    fn every_peer_identity_reads_back_through_its_getters() {
        assert_eq!(read(&meta(None)), (None, None, None, None, None));

        let fp = Fingerprint::from_bytes([7; 32]);
        assert_eq!(
            read(&meta(Some(PeerIdentity::Key(fp)))),
            (None, None, None, None, Some(fp.to_string()))
        );

        let local = |pid| {
            meta(Some(PeerIdentity::Local(LocalPrincipal {
                uid: 1000,
                gid: 100,
                pid,
            })))
        };
        assert_eq!(
            read(&local(Some(42))),
            (Some(1000), Some(100), Some(42), None, None)
        );
        assert_eq!(
            read(&local(None)),
            (Some(1000), Some(100), None, None, None)
        );

        let windows = meta(Some(PeerIdentity::Windows(WindowsPrincipal {
            sid: Arc::from("S-1-5-21-1-2-3-1001"),
            pid: Some(7),
        })));
        assert_eq!(
            read(&windows),
            (
                None,
                None,
                Some(7),
                Some("S-1-5-21-1-2-3-1001".to_owned()),
                None
            )
        );
        let mut len = 0usize;
        // SAFETY: `windows` is live, `len` writable.
        unsafe { weida_incoming_meta_peer_sid(Arc::as_ptr(&windows), &mut len) };
        assert_eq!(len, 19);
    }

    #[test]
    fn a_gap_reads_back_through_its_getter() {
        let read = |m: *const weida_incoming_meta, seen: bool| {
            let (mut expected, mut seen_out) = (u64::MAX, u64::MAX);
            let seen_ptr: *mut u64 = if seen {
                &mut seen_out
            } else {
                std::ptr::null_mut()
            };
            // SAFETY: `m` is NULL or live for this call; the outs are NULL or
            // writable.
            let rc = unsafe { weida_incoming_meta_gap(m, &mut expected, seen_ptr) };
            (rc, expected, seen_out)
        };
        let gapped = meta_with(
            None,
            Some(Gap {
                expected: 2,
                seen: 5,
            }),
        );
        assert_eq!(read(Arc::as_ptr(&gapped), true), (1, 2, 5));
        assert_eq!(
            read(Arc::as_ptr(&meta(None)), true),
            (0, u64::MAX, u64::MAX),
            "no gap leaves both outs untouched"
        );
        assert_eq!(read(Arc::as_ptr(&gapped), false).0, 0, "a NULL out_seen");
        assert_eq!(read(std::ptr::null(), true), (0, u64::MAX, u64::MAX));
    }
}
