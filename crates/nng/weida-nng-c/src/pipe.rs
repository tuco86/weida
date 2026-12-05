//! Pipes as the application sees them: what is known about each
//! (`PipeInfo`), and the queue of pipe events that replaces the
//! `PipeCallback` of `weida-nng` (docs/c/nng.md, "Pipes" and "The
//! pipe-event queue").

use std::ffi::{c_char, c_int};
use std::sync::Arc;
use std::time::Duration;

use weida_c_core::{
    CText, borrow, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release, share,
    text_out, write_out,
};
use weida_nng_rs::{Admission, PipeCallback, PipeEvent, PipeInfo, Role};

use crate::endpoint::weida_nng_endpoint;
use crate::error::Nng;
use crate::gate::{Notice, NoticeBridge, NoticeQueue, notice_queue};
use crate::values::{pipe_event_to, protocol_to, role_to};

/// What a socket knows about one pipe (`PipeInfo`), read only. Taken when
/// the handle was made: a pipe that has since closed still reads as it was.
pub struct weida_nng_pipe_info {
    id: u32,
    role: Role,
    peer: Option<c_int>,
    endpoint: Arc<weida_nng_endpoint>,
    local_addr: Option<CText>,
    remote_addr: Option<CText>,
    credentials: Option<(u32, u32, Option<u32>)>,
    tls: Option<TlsFacts>,
}

struct TlsFacts {
    verified: bool,
    common_name: Option<CText>,
    alt_names: Vec<CText>,
}

impl weida_nng_pipe_info {
    pub(crate) fn new(info: &PipeInfo) -> weida_nng_pipe_info {
        weida_nng_pipe_info {
            id: info.id.get(),
            role: info.role,
            peer: info.peer.map(protocol_to),
            endpoint: Arc::new(weida_nng_endpoint::new(info.endpoint.clone())),
            local_addr: info.local_addr.as_deref().map(CText::new),
            remote_addr: info.remote_addr.as_deref().map(CText::new),
            credentials: info
                .credentials
                .map(|principal| (principal.uid, principal.gid, principal.pid)),
            tls: info.tls.as_ref().map(|peer| TlsFacts {
                verified: peer.verified,
                common_name: peer.common_name.as_deref().map(CText::new),
                alt_names: peer
                    .subject_alt_names
                    .iter()
                    .map(|name| CText::new(name.as_str()))
                    .collect(),
            }),
        }
    }
}

/// The pipe's id within its socket (`PipeInfo::id`, `PipeId::get`); 0 for
/// NULL.
///
/// # Safety
///
/// `p` is NULL or a live pipe info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_id(p: *const weida_nng_pipe_info) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(p) }.map_or(0, |p| p.id))
}

/// Which side dialled (`PipeInfo::role`): `WEIDA_NNG_ROLE_DIAL` or
/// `WEIDA_NNG_ROLE_LISTEN`; -1 for NULL.
///
/// # Safety
///
/// `p` is NULL or a live pipe info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_role(p: *const weida_nng_pipe_info) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || unsafe { borrow(p) }.map_or(-1, |p| role_to(p.role)))
}

/// What the peer said it was, once its header was read (`PipeInfo::peer`): 1
/// and a `WEIDA_NNG_PROTOCOL_*` constant in `*out`, 0 when it has not.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_peer(
    p: *const weida_nng_pipe_info,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(p) }?.peer {
            Some(peer) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, peer) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The endpoint that made the pipe (`PipeInfo::endpoint`), a new handle;
/// release it with `weida_nng_endpoint_drop`.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_endpoint(
    p: *const weida_nng_pipe_info,
    out: *mut *mut weida_nng_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let p = unsafe { borrow(p) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&p.endpoint))) };
        Ok(0)
    })
}

/// This end's address, where the transport has one (`PipeInfo::local_addr`,
/// `NNG_OPT_LOCADDR`); NULL when it has none.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_local_addr(
    p: *const weida_nng_pipe_info,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(p, len_out, |p| p.local_addr.as_ref()) })
}

/// The peer's address, where the transport has one (`PipeInfo::remote_addr`,
/// `NNG_OPT_REMADDR`); NULL when it has none.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_remote_addr(
    p: *const weida_nng_pipe_info,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(p, len_out, |p| p.remote_addr.as_ref()) })
}

/// What the kernel said about the peer of an `ipc://` pipe
/// (`PipeInfo::credentials`): 1 with the peer's user and group id, 0 for any
/// other transport. Taken at connect time; this is what an allow-list
/// authorizes on.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `out_uid` and `out_gid` are NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_credentials(
    p: *const weida_nng_pipe_info,
    out_uid: *mut u32,
    out_gid: *mut u32,
) -> c_int {
    guard(|| {
        let (out_uid, out_gid) = (out_ptr(out_uid)?, out_ptr(out_gid)?);
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(p) }?.credentials {
            Some((uid, gid, _)) => {
                // SAFETY: both passed `out_ptr`.
                unsafe {
                    write_out(out_uid, uid);
                    write_out(out_gid, gid);
                }
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The peer process id of an `ipc://` pipe where the platform reports one
/// (`LocalPrincipal::pid`): 1 and the id, 0 otherwise. **An observation**:
/// it is reusable and racy, and must not be what an application authorizes
/// on.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_credentials_pid(
    p: *const weida_nng_pipe_info,
    out: *mut u32,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(p) }?
            .credentials
            .and_then(|(_, _, pid)| pid)
        {
            Some(pid) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, pid) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// What TLS established about the peer of a `tls+tcp://` pipe
/// (`PipeInfo::tls`, `TlsPeer::verified`, `NNG_OPT_TLS_VERIFIED`): 1 and
/// `*out` 1 or 0 for whether the peer presented a certificate that validated,
/// 0 for any other transport. An allow-list that ignores this admits
/// anybody. No function turns it into a sender identity: SP has none.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `out_verified` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_tls_verified(
    p: *const weida_nng_pipe_info,
    out_verified: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out_verified)?;
        // SAFETY: forwarded from this function's contract.
        match &unsafe { borrow(p) }?.tls {
            Some(tls) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, c_int::from(tls.verified)) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The common name of the peer's certificate (`TlsPeer::common_name`,
/// `NNG_OPT_TLS_PEER_CN`), **for display, not for matching**; NULL when the
/// pipe is not TLS or the certificate has none.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_tls_common_name(
    p: *const weida_nng_pipe_info,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe {
        text(p, len_out, |p| {
            p.tls.as_ref().and_then(|tls| tls.common_name.as_ref())
        })
    })
}

/// How many DNS names the peer certificate's subject alternative name
/// extension holds (`TlsPeer::subject_alt_names`, `NNG_OPT_TLS_PEER_ALT_NAMES`);
/// 0 for a pipe that is not TLS.
///
/// # Safety
///
/// `p` is NULL or a live pipe info.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_tls_alt_name_count(
    p: *const weida_nng_pipe_info,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(p) }.map_or(0, |p| p.tls.as_ref().map_or(0, |tls| tls.alt_names.len()))
    })
}

/// The `i`th subject alternative name; NULL past the end.
///
/// # Safety
///
/// `p` is NULL or a live pipe info; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_tls_alt_name(
    p: *const weida_nng_pipe_info,
    i: usize,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe {
        text(p, len_out, |p| {
            p.tls.as_ref().and_then(|tls| tls.alt_names.get(i))
        })
    })
}

/// Releases a pipe info. NULL does nothing.
///
/// # Safety
///
/// `p` is NULL or a live pipe info, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_info_drop(p: *mut weida_nng_pipe_info) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(p) }));
}

/// # Safety
///
/// `p` is NULL or a live pipe info; `len_out` is NULL or writable.
unsafe fn text(
    p: *const weida_nng_pipe_info,
    len_out: *mut usize,
    pick: impl FnOnce(&weida_nng_pipe_info) -> Option<&CText>,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    let Ok(p) = (unsafe { borrow(p) }) else {
        return std::ptr::null();
    };
    // SAFETY: forwarded from this function's contract; the text lives as
    // long as the handle.
    unsafe { text_out(pick(&p), len_out) }
}

/// The pipes of a socket at one moment (`pipe_infos`): a read-only
/// snapshot, in id order.
pub struct weida_nng_pipe_infos {
    infos: Vec<Arc<weida_nng_pipe_info>>,
}

impl weida_nng_pipe_infos {
    pub(crate) fn new(infos: &[PipeInfo]) -> weida_nng_pipe_infos {
        weida_nng_pipe_infos {
            infos: infos
                .iter()
                .map(|info| Arc::new(weida_nng_pipe_info::new(info)))
                .collect(),
        }
    }
}

/// How many pipes the snapshot holds; 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live snapshot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_infos_len(l: *const weida_nng_pipe_infos) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(l) }.map_or(0, |l| l.infos.len()))
}

/// The `i`th pipe as a new pipe info handle (release it with
/// `weida_nng_pipe_info_drop`); `-WEIDA_NNG_EINVAL` past the end.
///
/// # Safety
///
/// `l` is NULL or a live snapshot; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_infos_at(
    l: *const weida_nng_pipe_infos,
    i: usize,
    out: *mut *mut weida_nng_pipe_info,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let l = unsafe { borrow(l) }?;
        let info = l.infos.get(i).ok_or_else(|| {
            weida_c_core::fail_abi(weida_c_core::EINVAL, c"the index is past the last pipe")
        })?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(info))) };
        Ok(0)
    })
}

/// Releases a snapshot. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live snapshot, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_infos_drop(l: *mut weida_nng_pipe_infos) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

/// How many pipe events a queue holds unread before it drops the notices
/// and refuses the gates (`WEIDA_NNG_PIPE_QUEUE_CAPACITY`).
pub const WEIDA_NNG_PIPE_QUEUE_CAPACITY: usize = 1024;

/// A pipe lifecycle event and the pipe it is about.
pub(crate) struct PipeNotice {
    event: PipeEvent,
    info: Arc<weida_nng_pipe_info>,
}

/// The queue the pipe events of one or more sockets arrive in, which
/// replaces `PipeCallback` (`nng_pipe_notify`): `AddPre` is a question the
/// application answers, `AddPost` and `RemPost` are told. Install it with a
/// socket's `_notify`; read it as any try handle.
pub struct weida_nng_pipe_queue {
    queue: NoticeQueue<PipeNotice, Admission, Nng>,
    bridge: NoticeBridge<PipeNotice, Admission>,
}

impl weida_nng_pipe_queue {
    /// The callback a socket's `notify` takes: one more bridge to this
    /// queue. `AddPre` waits for the application's answer within the queue's
    /// bound and rejects the pipe when it does not come; the other events
    /// never wait.
    pub(crate) fn callback(&self) -> PipeCallback {
        let bridge = self.bridge.clone();
        Arc::new(move |event, info: &PipeInfo| {
            let notice = PipeNotice {
                event,
                info: Arc::new(weida_nng_pipe_info::new(info)),
            };
            match event {
                PipeEvent::AddPre => bridge.ask(notice).unwrap_or_else(|| {
                    Admission::Reject(
                        "the application refused the pipe, or did not answer within the \
                         pipe-event queue's bound"
                            .into(),
                    )
                }),
                PipeEvent::AddPost | PipeEvent::RemPost => {
                    bridge.post(notice);
                    Admission::Accept
                }
            }
        })
    }
}

/// One pipe event (`PipeEvent` and the `PipeInfo` it carries), taken from a
/// queue. An `WEIDA_NNG_PIPE_EV_ADD_PRE` event is a question: answer it with
/// `weida_nng_pipe_event_accept` or `weida_nng_pipe_event_reject`; dropping
/// it unanswered rejects the pipe.
pub struct weida_nng_pipe_event {
    notice: Notice<PipeNotice, Admission>,
}

/// Creates a queue whose `AddPre` questions expire after `bound_ms`
/// milliseconds (0 rejects every pipe at once; `_set_bound_ms` changes it for
/// later questions) and which holds at most `WEIDA_NNG_PIPE_QUEUE_CAPACITY`
/// events unread. Release the result with `weida_nng_pipe_queue_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_new(
    bound_ms: u64,
    out: *mut *mut weida_nng_pipe_queue,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let (queue, bridge) = notice_queue(
            Duration::from_millis(bound_ms),
            WEIDA_NNG_PIPE_QUEUE_CAPACITY,
        );
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_pipe_queue { queue, bridge })) };
        Ok(0)
    })
}

/// Sets the bound of every `AddPre` question asked from now on, in
/// milliseconds.
///
/// # Safety
///
/// `q` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_set_bound_ms(
    q: *const weida_nng_pipe_queue,
    ms: u64,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(q) }?.queue.set_bound_ms(ms);
        Ok(0)
    })
}

/// The queue's readiness descriptor (R11): readable when the next
/// `weida_nng_pipe_queue_recv` will not block.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_fd(
    q: *const weida_nng_pipe_queue,
    out: *mut i64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let fd = unsafe { borrow(q) }?.queue.fd()?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next event (try, R3a) within `timeout_ms` (R4) and writes it to
/// `out`; `-WEIDA_NNG_EAGAIN` when none came, `-WEIDA_NNG_ECLOSED` once the
/// queue was dropped. Release the event with `weida_nng_pipe_event_drop`.
///
/// # Safety
///
/// `q` is NULL or a live queue; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_recv(
    q: *const weida_nng_pipe_queue,
    timeout_ms: i64,
    out: *mut *mut weida_nng_pipe_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let q = unsafe { borrow(q) }?;
        // The queue's own bridge is alive for as long as this handle is, so
        // `None` (every bridge gone) cannot happen here.
        let notice = q.queue.recv(timeout_ms)?.ok_or_else(weida_c_core::closed)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_pipe_event { notice })) };
        Ok(0)
    })
}

/// How many `AddPost` and `RemPost` events were not queued because the queue
/// already held `WEIDA_NNG_PIPE_QUEUE_CAPACITY` unread ones; 0 for NULL.
///
/// # Safety
///
/// `q` is NULL or a live queue.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_dropped(q: *const weida_nng_pipe_queue) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(q) }.map_or(0, |q| q.queue.dropped()))
}

/// Ends the queue and releases the caller's reference: an event still in it
/// is refused, a `recv` waiting on it returns `-WEIDA_NNG_ECLOSED`, and a
/// socket that still has it installed **rejects every new pipe** (a gate
/// that is gone fails closed). Remove the gate first with the socket's
/// `_notify` and a NULL queue. NULL does nothing.
///
/// # Safety
///
/// `q` is NULL or a live queue, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_queue_drop(q: *mut weida_nng_pipe_queue) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(q) = unsafe { release(q) } {
            q.queue.close();
        }
    });
}

/// The event's kind, a `WEIDA_NNG_PIPE_EV_*` constant; -1 for NULL.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_event_kind(e: *const weida_nng_pipe_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| pipe_event_to(e.notice.query().event))
    })
}

/// The pipe the event is about, as a new pipe info handle (release it with
/// `weida_nng_pipe_info_drop`).
///
/// # Safety
///
/// `e` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_event_info(
    e: *const weida_nng_pipe_event,
    out: *mut *mut weida_nng_pipe_info,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, share(Arc::clone(&e.notice.query().info))) };
        Ok(0)
    })
}

/// Lets the pipe in (`Admission::Accept`): answers an `AddPre` event once.
/// `-WEIDA_NNG_EINVAL` for another kind of event; `-WEIDA_NNG_ECLOSED` when
/// it was answered already or no longer waits because the bound expired.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_event_accept(e: *const weida_nng_pipe_event) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        answer(&e, Admission::Accept)
    })
}

/// Refuses the pipe (`Admission::Reject`): answers an `AddPre` event once.
/// The connection is closed and the peer is told nothing, SP has no way to
/// say more; `cause` (NULL for none) is for this side's log and becomes the
/// text of the `WEIDA_NNG_EPEERAUTH` failure a dial reports. Errors as
/// `weida_nng_pipe_event_accept`.
///
/// # Safety
///
/// `e` is NULL or a live event; `cause` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_event_reject(
    e: *const weida_nng_pipe_event,
    cause: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let cause = unsafe { weida_c_core::value::optional_str(cause) }?
            .unwrap_or_else(|| "the application rejected the pipe".to_owned());
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        answer(&e, Admission::Reject(cause.into()))
    })
}

fn answer(e: &weida_nng_pipe_event, admission: Admission) -> Result<c_int, c_int> {
    if e.notice.query().event != PipeEvent::AddPre {
        return Err(weida_c_core::fail_abi(
            weida_c_core::EINVAL,
            c"only an AddPre event is a question",
        ));
    }
    e.notice.answer(admission)?;
    Ok(0)
}

/// Releases an event; an `AddPre` event not answered rejects the pipe. NULL
/// does nothing.
///
/// # Safety
///
/// `e` is NULL or a live event, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_event_drop(e: *mut weida_nng_pipe_event) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::{WEIDA_NNG_EAGAIN, WEIDA_NNG_ECLOSED, WEIDA_NNG_EINVAL};
    use crate::values::{
        WEIDA_NNG_PIPE_EV_ADD_POST, WEIDA_NNG_PIPE_EV_ADD_PRE, WEIDA_NNG_PIPE_EV_REM_POST,
        WEIDA_NNG_PROTOCOL_REP, WEIDA_NNG_ROLE_LISTEN,
    };
    use std::ptr::null_mut;
    use weida_nng_rs::{Endpoint, PipeId, TcpHost};

    const WAIT: Duration = Duration::from_secs(5);

    fn info() -> PipeInfo {
        PipeInfo {
            id: PipeId::new(7),
            role: Role::Listen,
            endpoint: Endpoint::Tcp {
                host: TcpHost::Any,
                port: 5555,
            },
            peer: Some(weida_sp::EndpointType::Rep),
            local_addr: Some("127.0.0.1:5555".into()),
            remote_addr: None,
            credentials: Some(weida_core::LocalPrincipal {
                uid: 1000,
                gid: 100,
                pid: None,
            }),
            tls: Some(weida_nng_rs::TlsPeer {
                verified: true,
                common_name: Some("client".into()),
                subject_alt_names: vec!["a.test".into(), "b.test".into()],
            }),
        }
    }

    fn handle(info: &PipeInfo) -> *mut weida_nng_pipe_info {
        into_handle(weida_nng_pipe_info::new(info))
    }

    fn string(ptr: *const c_char, len: usize) -> Option<String> {
        if ptr.is_null() {
            return None;
        }
        // SAFETY: a getter's non-NULL result is a string of `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        Some(String::from_utf8(bytes.to_vec()).expect("UTF-8"))
    }

    #[test]
    fn a_pipe_info_reads_back_every_field_of_the_rust_value() {
        let p = handle(&info());
        let (mut peer, mut uid, mut gid, mut pid, mut verified) = (0, 0, 0, 0, 7);
        let mut len = 0;
        // SAFETY: a live pipe info and writable out-parameters.
        unsafe {
            assert_eq!(weida_nng_pipe_info_id(p), 7);
            assert_eq!(weida_nng_pipe_info_role(p), WEIDA_NNG_ROLE_LISTEN);
            assert_eq!(weida_nng_pipe_info_peer(p, &mut peer), 1);
            assert_eq!(peer, WEIDA_NNG_PROTOCOL_REP);
            assert_eq!(
                string(weida_nng_pipe_info_local_addr(p, &mut len), len).as_deref(),
                Some("127.0.0.1:5555")
            );
            assert!(weida_nng_pipe_info_remote_addr(p, &mut len).is_null());
            assert_eq!(weida_nng_pipe_info_credentials(p, &mut uid, &mut gid), 1);
            assert_eq!((uid, gid), (1000, 100));
            assert_eq!(weida_nng_pipe_info_credentials_pid(p, &mut pid), 0);
            assert_eq!(weida_nng_pipe_info_tls_verified(p, &mut verified), 1);
            assert_eq!(verified, 1);
            assert_eq!(
                string(weida_nng_pipe_info_tls_common_name(p, &mut len), len).as_deref(),
                Some("client")
            );
            assert_eq!(weida_nng_pipe_info_tls_alt_name_count(p), 2);
            assert_eq!(
                string(weida_nng_pipe_info_tls_alt_name(p, 1, &mut len), len).as_deref(),
                Some("b.test")
            );
            assert!(weida_nng_pipe_info_tls_alt_name(p, 2, &mut len).is_null());
            let mut e = null_mut();
            assert_eq!(weida_nng_pipe_info_endpoint(p, &mut e), 0);
            assert_eq!(crate::endpoint::weida_nng_endpoint_transport(e), 0);
            crate::endpoint::weida_nng_endpoint_drop(e);
            weida_nng_pipe_info_drop(p);
        }
    }

    #[test]
    fn a_plain_pipe_has_no_credentials_and_no_tls() {
        let plain = PipeInfo {
            credentials: None,
            tls: None,
            peer: None,
            ..info()
        };
        let p = handle(&plain);
        let (mut peer, mut uid, mut gid, mut verified) = (0, 0, 0, 0);
        // SAFETY: a live pipe info and writable out-parameters.
        unsafe {
            assert_eq!(weida_nng_pipe_info_peer(p, &mut peer), 0);
            assert_eq!(weida_nng_pipe_info_credentials(p, &mut uid, &mut gid), 0);
            assert_eq!(weida_nng_pipe_info_tls_verified(p, &mut verified), 0);
            assert_eq!(weida_nng_pipe_info_tls_alt_name_count(p), 0);
            assert_eq!(
                weida_nng_pipe_info_peer(std::ptr::null(), &mut peer),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_pipe_info_drop(p);
        }
    }

    #[test]
    fn a_snapshot_hands_out_each_pipe_and_refuses_an_index_past_the_end() {
        let list = into_handle(weida_nng_pipe_infos::new(&[info(), info()]));
        let mut p = null_mut();
        // SAFETY: a live snapshot and writable out-parameters.
        unsafe {
            assert_eq!(weida_nng_pipe_infos_len(list), 2);
            assert_eq!(weida_nng_pipe_infos_at(list, 1, &mut p), 0);
            assert_eq!(weida_nng_pipe_info_id(p), 7);
            weida_nng_pipe_info_drop(p);
            assert_eq!(weida_nng_pipe_infos_at(list, 2, &mut p), -WEIDA_NNG_EINVAL);
            weida_nng_pipe_infos_drop(list);
        }
    }

    fn queue(bound_ms: u64) -> *mut weida_nng_pipe_queue {
        let mut q = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nng_pipe_queue_new(bound_ms, &mut q) }, 0);
        q
    }

    /// The next event, once the asking task has queued it.
    async fn next(q: *const weida_nng_pipe_queue) -> *mut weida_nng_pipe_event {
        let mut event = null_mut();
        weida_testkit::until("an event is queued", WAIT, || {
            // SAFETY: a live queue and a writable out-parameter.
            unsafe { weida_nng_pipe_queue_recv(q, 0, &mut event) == 0 }
        })
        .await;
        event
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_add_pre_event_is_a_question_the_application_answers() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let callback = unsafe { borrow(q) }.expect("live").callback();
        let (accepting, rejecting) = (Arc::clone(&callback), callback);
        let first = tokio::spawn(async move { accepting(PipeEvent::AddPre, &info()) });
        let event = next(q).await;
        // SAFETY: a live event.
        unsafe {
            assert_eq!(weida_nng_pipe_event_kind(event), WEIDA_NNG_PIPE_EV_ADD_PRE);
            let mut p = null_mut();
            assert_eq!(weida_nng_pipe_event_info(event, &mut p), 0);
            assert_eq!(weida_nng_pipe_info_id(p), 7);
            weida_nng_pipe_info_drop(p);
            assert_eq!(weida_nng_pipe_event_accept(event), 0);
            assert_eq!(weida_nng_pipe_event_accept(event), -WEIDA_NNG_ECLOSED);
            weida_nng_pipe_event_drop(event);
        }
        assert_eq!(first.await.expect("the task ends"), Admission::Accept);

        let second = tokio::spawn(async move { rejecting(PipeEvent::AddPre, &info()) });
        let event = next(q).await;
        // SAFETY: a live event.
        unsafe {
            assert_eq!(
                weida_nng_pipe_event_reject(event, c"not on the list".as_ptr()),
                0
            );
            weida_nng_pipe_event_drop(event);
        }
        assert_eq!(
            second.await.expect("the task ends"),
            Admission::Reject("not on the list".into())
        );
        // SAFETY: a live queue, dropped once.
        unsafe { weida_nng_pipe_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_other_events_are_told_and_cannot_be_answered() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let callback = unsafe { borrow(q) }.expect("live").callback();
        assert_eq!(callback(PipeEvent::AddPost, &info()), Admission::Accept);
        assert_eq!(callback(PipeEvent::RemPost, &info()), Admission::Accept);
        let (added, removed) = (next(q).await, next(q).await);
        // SAFETY: live events.
        unsafe {
            assert_eq!(weida_nng_pipe_event_kind(added), WEIDA_NNG_PIPE_EV_ADD_POST);
            assert_eq!(
                weida_nng_pipe_event_kind(removed),
                WEIDA_NNG_PIPE_EV_REM_POST
            );
            assert_eq!(weida_nng_pipe_event_accept(added), -WEIDA_NNG_EINVAL);
            assert_eq!(
                weida_nng_pipe_event_reject(removed, std::ptr::null()),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_pipe_event_drop(added);
            weida_nng_pipe_event_drop(removed);
            let mut event = null_mut();
            assert_eq!(
                weida_nng_pipe_queue_recv(q, 0, &mut event),
                -WEIDA_NNG_EAGAIN
            );
            weida_nng_pipe_queue_drop(q);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_question_nobody_answers_rejects_the_pipe() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let callback = unsafe { borrow(q) }.expect("live").callback();
        let asked = tokio::spawn(async move { callback(PipeEvent::AddPre, &info()) });
        // SAFETY: a live event, dropped unanswered.
        unsafe { weida_nng_pipe_event_drop(next(q).await) };
        assert!(matches!(
            asked.await.expect("the task ends"),
            Admission::Reject(_)
        ));
        // SAFETY: a live queue, dropped once.
        unsafe { weida_nng_pipe_queue_drop(q) };
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queue_that_was_dropped_rejects_what_it_gated() {
        let q = queue(600_000);
        // SAFETY: a live queue.
        let callback = unsafe { borrow(q) }.expect("live").callback();
        // SAFETY: a live queue, dropped once.
        unsafe { weida_nng_pipe_queue_drop(q) };
        let asked = tokio::spawn(async move { callback(PipeEvent::AddPre, &info()) });
        assert!(matches!(
            asked.await.expect("the task ends"),
            Admission::Reject(_)
        ));
    }
}
