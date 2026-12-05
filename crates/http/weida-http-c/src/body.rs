//! `BodyReader` and `BodyWriter`: bodies as streams (docs/c/http.md,
//! "Bodies"; R3a, R3b, R5, R11).

use std::ffi::c_int;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::Mutex;
use weida_c_core::{
    AsOp, Lent, Reactor, Tried, borrow, bytes as bytes_arg, guard, guard_void, into_handle,
    out_ptr, release, write_out,
};
use weida_http_rs::{BodyReader, BodyWriter};

use crate::error::{Http, fail};
use crate::fields::{weida_http_field_list, weida_http_fields};
use crate::op::{Op, op_drop, op_fd};

use crate::output::weida_http_chunk;
use weida_c_core::value::count;

/// Starts the take of one chunk: the state moves into the future and comes
/// back with the result (`Lent::poll_take`).
fn start_take(
    state: SharedReader,
) -> std::pin::Pin<Box<dyn Future<Output = (SharedReader, Taken)> + Send>> {
    Box::pin(async move {
        let chunk = state.lock().await.chunk().await;
        (state, chunk)
    })
}

type SharedReader = Arc<Mutex<BodyReader>>;

/// What a take of one chunk yields: the next chunk, or `None` at the end.
type Taken = weida_http_rs::Result<Option<Bytes>>;

/// A body that arrives (`BodyReader`): a try handle (R3a) for the next chunk
/// and an op for the whole body under a cap. `BodyReader::chunk` takes
/// `&mut self`; the handle serialises concurrent callers on its lock (R5), and
/// a try that gives up leaves the take in flight, so a chunk it already
/// received is not lost. The bytes of a chunk are handed over as they were
/// read off the connection, with no copy.
pub struct weida_http_body_reader {
    tried: Tried<Lent<SharedReader, Taken>, Http>,
    state: SharedReader,
    content_length: Option<u64>,
    _reactor: Reactor,
}

impl weida_http_body_reader {
    pub(crate) fn new(reader: BodyReader, reactor: Reactor) -> weida_http_body_reader {
        let content_length = reader.content_length();
        let state = Arc::new(Mutex::new(reader));
        weida_http_body_reader {
            tried: Tried::new(Lent::new(Arc::clone(&state))),
            state,
            content_length,
            _reactor: reactor,
        }
    }
}

/// The readiness descriptor (R11): readable from a wake until a try returns
/// `-WEIDA_HTTP_EAGAIN`. It is raised once when first asked for, so a chunk
/// that arrived before the first try is not missed: that first try may find
/// nothing (`-WEIDA_HTTP_EAGAIN`), which R11 allows.
///
/// # Safety
///
/// `r` is NULL or a live reader; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_fd(
    r: *const weida_http_body_reader,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let fd = r.tried.fd()?;
        // A take that has not started registers no waker, so a first try is
        // what starts it.
        r.tried.wake();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next chunk (`BodyReader::chunk`, try R3a) within `timeout_ms`
/// (R4) and writes it to `out`: 0 and the chunk, or 0 and NULL at the end of
/// the body. `-WEIDA_HTTP_EAGAIN` when none came (the take stays in flight
/// and the next try resumes it), `-WEIDA_HTTP_ECLOSED` once the handle was
/// dropped, and the transport's or the protocol's failure otherwise, after
/// which the body is unusable. Release a chunk with
/// `weida_http_chunk_drop`.
///
/// # Safety
///
/// `r` is NULL or a live reader; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_chunk(
    r: *const weida_http_body_reader,
    timeout_ms: i64,
    out: *mut *mut weida_http_chunk,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let taken = r
            .tried
            .attempt(timeout_ms, |lent, cx| lent.poll_take(cx, start_take))?;
        let handle = match taken.map_err(fail)? {
            Some(chunk) => into_handle(weida_http_chunk::new(chunk)),
            None => std::ptr::null_mut(),
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(0)
    })
}

/// The length the sender declared (`BodyReader::content_length`): 1 and
/// `*out`, or 0 when it declared none. A body with nothing in it declares 0.
///
/// # Safety
///
/// `r` is NULL or a live reader; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_content_length(
    r: *const weida_http_body_reader,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        Ok(match r.content_length {
            Some(n) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, n) };
                1
            }
            None => 0,
        })
    })
}

/// The trailer fields (`BodyReader::trailers`): 1 and a read-only list once
/// the body ended with some, 0 and NULL otherwise, and while a take is in
/// flight (the body has not ended for the caller yet). Release the list
/// with `weida_http_field_list_drop`.
///
/// # Safety
///
/// `r` is NULL or a live reader; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_trailers(
    r: *const weida_http_body_reader,
    out: *mut *mut weida_http_field_list,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let trailers = r
            .state
            .try_lock()
            .ok()
            .and_then(|body| body.trailers().cloned());
        Ok(match trailers {
            Some(fields) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, into_handle(weida_http_field_list::new(fields))) };
                1
            }
            None => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, std::ptr::null_mut()) };
                0
            }
        })
    })
}

/// The pending collect of `weida_http_body_reader_collect`.
pub struct weida_http_body_reader_collect_op {
    op: Arc<Op<Bytes>>,
}

impl AsOp for weida_http_body_reader_collect_op {
    type Output = Bytes;
    type Lib = Http;
    fn op(&self) -> &Op<Bytes> {
        &self.op
    }
}

/// Starts reading the whole body (`BodyReader::collect`): it is refused as
/// soon as it is known to exceed `max` bytes, from a declared length before
/// anything is read, otherwise once what arrived would pass it
/// (`-WEIDA_HTTP_ETOO_LARGE`, the cap in `weida_http_last_error_max`). Never
/// blocks; the read runs as the op written to `out`. Release the op with
/// `weida_http_body_reader_collect_op_drop`.
///
/// The op first takes what a `weida_http_body_reader_chunk` that gave up left
/// in flight (its chunk, its end or its failure) and prepends it, then reads
/// the rest under the same cap, so switching from tries to collect loses no
/// byte.
///
/// # Safety
///
/// `r` is NULL or a live reader; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_collect(
    r: *const weida_http_body_reader,
    max: u64,
    out: *mut *mut weida_http_body_reader_collect_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let r = unsafe { borrow(r) }?;
        let reader = Arc::clone(&r);
        let state = Arc::clone(&r.state);
        let declared = r.content_length;
        let max = count(max);
        let op = Op::start(r._reactor.exec(), async move {
            if declared.is_some_and(|n| n > max as u64) {
                return Err(weida_http_rs::Error::TooLarge { max });
            }
            // The take in flight, or the next chunk when there is none.
            let first = std::future::poll_fn(|cx| {
                match reader.tried.with(|lent| lent.poll_take(cx, start_take)) {
                    Ok(polled) => polled,
                    Err(_) => std::task::Poll::Ready(Err(weida_http_rs::Error::Closed)),
                }
            })
            .await?;
            let Some(first) = first else {
                return Ok(Bytes::new());
            };
            let mut out = bytes::BytesMut::from(&first[..]);
            if out.len() > max {
                return Err(weida_http_rs::Error::TooLarge { max });
            }
            let mut body = state.lock().await;
            while let Some(chunk) = body.chunk().await? {
                if out.len() + chunk.len() > max {
                    return Err(weida_http_rs::Error::TooLarge { max });
                }
                out.extend_from_slice(&chunk);
            }
            Ok(out.freeze())
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_body_reader_collect_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a collect op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live collect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_collect_op_fd(
    op: *const weida_http_body_reader_collect_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the body and writes it, whole, as a
/// chunk to `out`. Release it with `weida_http_chunk_drop`.
///
/// # Safety
///
/// `op` is NULL or a live collect op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_collect_op_wait(
    op: *const weida_http_body_reader_collect_op,
    timeout_ms: i64,
    out: *mut *mut weida_http_chunk,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        let body = h.op.wait(timeout_ms)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_chunk::new(body))) };
        Ok(0)
    })
}

/// Releases a collect op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live collect op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_collect_op_drop(
    op: *mut weida_http_body_reader_collect_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the reader: a wait on it returns `-WEIDA_HTTP_ECLOSED`, and the
/// body is dropped, which tells the connection the caller is not reading it.
/// NULL does nothing.
///
/// # Safety
///
/// `r` is NULL or a live reader, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_reader_drop(r: *mut weida_http_body_reader) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(r) = unsafe { release(r) } {
            drop(r.tried.close());
        }
    });
}

type SharedWriter = Arc<Mutex<Option<BodyWriter>>>;

/// A body that is sent (`BodyWriter`): a server's response body, made by a
/// respond op. Its operations are ops started in order and run in order, so
/// `write` after `write` after `finish` is what the caller wrote. Writing more
/// than a declared `content-length`, finishing short of it, or dropping the
/// writer unfinished aborts the message: on HTTP/1.1 the connection is
/// closed, on HTTP/2 the stream is reset with `CANCEL`, so the peer sees an
/// incomplete message rather than a complete wrong one.
pub struct weida_http_body_writer {
    state: SharedWriter,
    reactor: Reactor,
}

impl weida_http_body_writer {
    pub(crate) fn new(writer: BodyWriter, reactor: Reactor) -> weida_http_body_writer {
        weida_http_body_writer {
            state: Arc::new(Mutex::new(Some(writer))),
            reactor,
        }
    }
}

/// The pending write of `weida_http_body_writer_write`.
pub struct weida_http_body_writer_write_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_http_body_writer_write_op {
    type Output = ();
    type Lib = Http;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts sending `data` as the next part of the body (`BodyWriter::write`;
/// copied now): the op ends once the part reached the connection, waiting
/// while it has no room (or, on HTTP/2, no flow-control credit), which is the
/// backpressure. Fails with `-WEIDA_HTTP_EPROTOCOL` for a body on a message
/// that has none (a response to HEAD, 204, 304) or past the declared
/// `content-length`, which aborts the message, and with
/// `-WEIDA_HTTP_ECONNECTION_CLOSED` once the connection is gone or the body
/// was finished. An empty `data` is a successful op that sends nothing.
/// Release the op with `weida_http_body_writer_write_op_drop`.
///
/// # Safety
///
/// `w` is NULL or a live writer; `data` is NULL or `len` readable bytes;
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_write(
    w: *const weida_http_body_writer,
    data: *const u8,
    len: usize,
    out: *mut *mut weida_http_body_writer_write_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let (w, data) = unsafe { (borrow(w)?, bytes_arg(data, len)?) };
        let data = Bytes::copy_from_slice(data);
        let state = Arc::clone(&w.state);
        let op = Op::start(w.reactor.exec(), async move {
            let mut writer = state.lock().await;
            match writer.as_mut() {
                Some(writer) => writer.write(data).await,
                None => Err(weida_http_rs::Error::Closed),
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_body_writer_write_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a write op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live write op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_write_op_fd(
    op: *const weida_http_body_writer_write_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the write. 0 once the part reached the
/// connection; a second wait is `-WEIDA_HTTP_ECLOSED`.
///
/// # Safety
///
/// `op` is NULL or a live write op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_write_op_wait(
    op: *const weida_http_body_writer_write_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases a write op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live write op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_write_op_drop(
    op: *mut weida_http_body_writer_write_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// The pending end of a body: `weida_http_body_writer_finish` and
/// `weida_http_body_writer_finish_with_trailers`.
pub struct weida_http_body_writer_finish_op {
    op: Arc<Op<()>>,
}

impl AsOp for weida_http_body_writer_finish_op {
    type Output = ();
    type Lib = Http;
    fn op(&self) -> &Op<()> {
        &self.op
    }
}

/// Starts ending the body (`BodyWriter::finish`): the op ends once it reached
/// the connection. The writer is spent: a later write or finish fails with
/// `-WEIDA_HTTP_ECONNECTION_CLOSED`. `-WEIDA_HTTP_EPROTOCOL` short of a
/// declared `content-length`, which aborts the message. Release the op with
/// `weida_http_body_writer_finish_op_drop`.
///
/// # Safety
///
/// `w` is NULL or a live writer; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_finish(
    w: *const weida_http_body_writer,
    out: *mut *mut weida_http_body_writer_finish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_finish(w, std::ptr::null(), out) }
}

/// As `weida_http_body_writer_finish`, ending the body with trailer fields
/// (`BodyWriter::finish_with_trailers`; copied now). On HTTP/1.1 only a body
/// without a declared length (chunked) can carry trailers
/// (`-WEIDA_HTTP_EUNSUPPORTED`, condition `trailers need chunked framing`).
///
/// # Safety
///
/// `w` is NULL or a live writer; `trailers` is NULL or a live list; `out` is
/// NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_finish_with_trailers(
    w: *const weida_http_body_writer,
    trailers: *const weida_http_fields,
    out: *mut *mut weida_http_body_writer_finish_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { start_finish(w, trailers, out) }
}

/// # Safety
///
/// As the two exports: `trailers` NULL is `finish`.
unsafe fn start_finish(
    w: *const weida_http_body_writer,
    trailers: *const weida_http_fields,
    out: *mut *mut weida_http_body_writer_finish_op,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let w = unsafe { borrow(w) }?;
        let trailers = if trailers.is_null() {
            None
        } else {
            // SAFETY: forwarded from this function's contract.
            Some(unsafe { weida_http_fields::or_none(trailers) }?)
        };
        let state = Arc::clone(&w.state);
        let op = Op::start(w.reactor.exec(), async move {
            let writer = state
                .lock()
                .await
                .take()
                .ok_or(weida_http_rs::Error::Closed)?;
            match trailers {
                Some(trailers) => writer.finish_with_trailers(trailers).await,
                None => writer.finish().await,
            }
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_http_body_writer_finish_op { op })) };
        Ok(0)
    })
}

/// The readiness descriptor of a finish op: readable once it finished.
///
/// # Safety
///
/// `op` is NULL or a live finish op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_finish_op_fd(
    op: *const weida_http_body_writer_finish_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the end of the body. 0 once it reached
/// the connection; a second wait is `-WEIDA_HTTP_ECLOSED`.
///
/// # Safety
///
/// `op` is NULL or a live finish op.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_finish_op_wait(
    op: *const weida_http_body_writer_finish_op,
    timeout_ms: i64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let h = unsafe { borrow(op) }?;
        h.op.wait(timeout_ms)?;
        Ok(0)
    })
}

/// Releases a finish op, aborting an unfinished one. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live finish op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_finish_op_drop(
    op: *mut weida_http_body_writer_finish_op,
) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

/// Releases the writer. A body that was not finished is aborted, as dropping
/// a Rust `BodyWriter` does; ops already started keep what they hold and run
/// to their end. NULL does nothing.
///
/// # Safety
///
/// `w` is NULL or a live writer, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_http_body_writer_drop(w: *mut weida_http_body_writer) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(w) }));
}
