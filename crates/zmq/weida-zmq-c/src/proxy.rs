//! `zmq_proxy` and `zmq_proxy_steerable` at the ABI: devices that move
//! messages between sockets (docs/c/zmq.md, "Devices").
//!
//! `proxy` is generic over the `Device` trait, which the socket types
//! implement; a C caller chooses the socket types at run time, so a socket
//! handle becomes a `weida_zmq_device` (`weida_zmq_<type>_socket_device`) and
//! the generic function is instantiated once, over a boxed device.

use std::ffi::c_int;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::{OwnedMappedMutexGuard, OwnedMutexGuard};
use weida_c_core::guard_void;
use weida_c_core::{
    AsOp, Reactor, borrow, guard, into_handle, null_arg, out_ptr, release, write_out,
};
use weida_zmq_rs::{
    Closer, Device, Multipart, ProxyStatistics, Result, Steer, proxy, proxy_steerable,
};

use crate::error::{Zmq, fail};
use crate::held::{Held, Slot, Turn, retired};
use crate::message::weida_zmq_message;
use crate::op::{Op, op_drop, op_fd};

/// A boxed future, so that an `async fn` in a trait can be dyn-compatible.
type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// One end of a device, with its futures boxed.
trait ErasedDevice: Send {
    fn receives(&self) -> bool;
    fn recv(&mut self) -> Boxed<'_, Multipart>;
    fn send(&mut self, message: Multipart) -> Boxed<'_, ()>;
    fn closer(&self) -> Closer;
}

/// A socket held for the time of a device, as an erased device end.
struct Leased<S: Device + Send + 'static>(OwnedMappedMutexGuard<Option<S>, S>);

impl<S: Device + Send + 'static> ErasedDevice for Leased<S> {
    fn receives(&self) -> bool {
        Device::receives(&*self.0)
    }

    fn recv(&mut self) -> Boxed<'_, Multipart> {
        Box::pin(Device::recv(&mut *self.0))
    }

    fn send(&mut self, message: Multipart) -> Boxed<'_, ()> {
        Box::pin(Device::send(&mut *self.0, message))
    }

    fn closer(&self) -> Closer {
        Device::closer(&*self.0)
    }
}

/// What `proxy` is instantiated with: the library's own trait over the box.
struct Erased(Box<dyn ErasedDevice>);

impl Device for Erased {
    fn receives(&self) -> bool {
        self.0.receives()
    }

    async fn recv(&mut self) -> Result<Multipart> {
        self.0.recv().await
    }

    async fn send(&mut self, message: Multipart) -> Result<()> {
        self.0.send(message).await
    }

    /// The socket's own closer, which its handle's `_close` closes through:
    /// that close ends the device whichever way the device uses the socket.
    fn closer(&self) -> Closer {
        self.0.closer()
    }
}

/// Takes the socket of a device end: the socket, or `ENOTSOCK` for one that
/// was split into its halves since the end was made. Made where the device
/// is started, with the socket's turn taken then ([`Turn`]), and awaited by
/// the device's task.
type Leasing = Pin<Box<dyn Future<Output = Result<Erased>> + Send>>;

/// A socket as a device end (`Device`): made from a socket handle, which it
/// keeps alive. A device takes the socket for the time of a `proxy` op, so
/// calls on the socket answer `-WEIDA_ZMQ_EAGAIN` until the op is dropped or
/// ends; the socket is not consumed and works again after it. The exception
/// is the socket's `_close`, which ends the device. REQ and REP are not
/// device ends (28/REQREP's alternation is the application's to drive), nor
/// are the halves of a split socket.
pub struct weida_zmq_device {
    reactor: Reactor,
    /// The address of the socket's slot, which names it: one socket cannot be
    /// two ends of one device.
    slot: usize,
    free: Box<dyn Fn() -> std::result::Result<(), c_int> + Send + Sync>,
    lease: Box<dyn Fn() -> Leasing + Send + Sync>,
}

impl weida_zmq_device {
    /// A device end over the socket `handle` holds at `held`.
    pub(crate) fn of<H, S, T>(handle: &Arc<H>, held: fn(&H) -> &Held<S, T>) -> weida_zmq_device
    where
        H: Send + Sync + 'static,
        S: Device + Send + 'static,
        T: Send + 'static,
    {
        let slot: Slot<S> = Arc::clone(held(handle).slot());
        let free = {
            let handle = Arc::clone(handle);
            move || held(&handle).free()
        };
        weida_zmq_device {
            reactor: held(handle).reactor().clone(),
            slot: Arc::as_ptr(&slot) as usize,
            free: Box::new(free),
            lease: Box::new(move || {
                let turn = Turn::take(&slot);
                Box::pin(async move {
                    let socket = OwnedMutexGuard::try_map(turn.socket().await, Option::as_mut)
                        .map_err(|_| retired())?;
                    Ok(Erased(Box::new(Leased(socket))))
                })
            }),
        }
    }
}

/// Releases a device end; the socket it was made from is unaffected. NULL does
/// nothing.
///
/// # Safety
///
/// `d` is NULL or a live device, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_device_drop(d: *mut weida_zmq_device) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(d) }));
}

/// `Counter` twice, in and out: one direction's traffic.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct weida_zmq_proxy_statistics {
    /// `frontend_in.messages`: what the frontend received.
    pub frontend_in_messages: u64,
    /// `frontend_in.bytes`: octets in those messages, frame bodies only.
    pub frontend_in_bytes: u64,
    /// `frontend_out.messages`: what the frontend accepted for sending.
    pub frontend_out_messages: u64,
    /// `frontend_out.bytes`.
    pub frontend_out_bytes: u64,
    /// `backend_in.messages`: what the backend received.
    pub backend_in_messages: u64,
    /// `backend_in.bytes`.
    pub backend_in_bytes: u64,
    /// `backend_out.messages`: what the backend accepted for sending.
    pub backend_out_messages: u64,
    /// `backend_out.bytes`.
    pub backend_out_bytes: u64,
    /// `refused`: messages a socket refused with `EINVAL`, `EHOSTUNREACH` or
    /// `EAGAIN`, which are counted and do not end the device. Not one of
    /// libzmq's eight counters, so the wire form does not carry it.
    pub refused: u64,
}

impl From<ProxyStatistics> for weida_zmq_proxy_statistics {
    fn from(s: ProxyStatistics) -> weida_zmq_proxy_statistics {
        weida_zmq_proxy_statistics {
            frontend_in_messages: s.frontend_in.messages,
            frontend_in_bytes: s.frontend_in.bytes,
            frontend_out_messages: s.frontend_out.messages,
            frontend_out_bytes: s.frontend_out.bytes,
            backend_in_messages: s.backend_in.messages,
            backend_in_bytes: s.backend_in.bytes,
            backend_out_messages: s.backend_out.messages,
            backend_out_bytes: s.backend_out.bytes,
            refused: s.refused,
        }
    }
}

impl From<weida_zmq_proxy_statistics> for ProxyStatistics {
    fn from(s: weida_zmq_proxy_statistics) -> ProxyStatistics {
        use weida_zmq_rs::Counter;
        ProxyStatistics {
            frontend_in: Counter {
                messages: s.frontend_in_messages,
                bytes: s.frontend_in_bytes,
            },
            frontend_out: Counter {
                messages: s.frontend_out_messages,
                bytes: s.frontend_out_bytes,
            },
            backend_in: Counter {
                messages: s.backend_in_messages,
                bytes: s.backend_in_bytes,
            },
            backend_out: Counter {
                messages: s.backend_out_messages,
                bytes: s.backend_out_bytes,
            },
            refused: s.refused,
        }
    }
}

/// `ProxyStatistics::encode`: the eight frames `zmq_proxy_steerable`'s
/// `STATISTICS` replies with, each an eight-octet little-endian number.
///
/// # Safety
///
/// `s` is NULL or readable; `out` is NULL or writable. Release the result
/// with `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_statistics_encode(
    s: *const weida_zmq_proxy_statistics,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        if s.is_null() {
            return Err(null_arg());
        }
        // SAFETY: non-NULL and readable by the contract.
        let statistics = ProxyStatistics::from(unsafe { s.read() });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_message::of(statistics.encode()))) };
        Ok(0)
    })
}

/// `ProxyStatistics::decode`: reads the eight frames of a `STATISTICS` reply
/// from the control socket into `out`; `refused` is 0, since the wire form
/// has no such counter.
///
/// # Safety
///
/// `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_statistics_decode(
    message: *const weida_zmq_message,
    out: *mut weida_zmq_proxy_statistics,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(message) }?.multipart()?;
        let statistics = ProxyStatistics::decode(&message).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_zmq_proxy_statistics::from(statistics)) };
        Ok(0)
    })
}

/// `Steer::Pause`: a control message `PAUSE`.
pub const WEIDA_ZMQ_STEER_PAUSE: c_int = 0;
/// `Steer::Resume`: `RESUME`.
pub const WEIDA_ZMQ_STEER_RESUME: c_int = 1;
/// `Steer::Terminate`: `TERMINATE`.
pub const WEIDA_ZMQ_STEER_TERMINATE: c_int = 2;
/// `Steer::Statistics`: `STATISTICS`.
pub const WEIDA_ZMQ_STEER_STATISTICS: c_int = 3;

/// The control message of a `WEIDA_ZMQ_STEER_*` constant (`CONTROL_PAUSE`,
/// `CONTROL_RESUME`, `CONTROL_TERMINATE`, `CONTROL_STATISTICS`): `"PAUSE"`,
/// `"RESUME"`, `"TERMINATE"` or `"STATISTICS"`, the one frame to send to the
/// control socket of a steerable device. NULL for a value that is none of the
/// constants. Static.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_steer_command(steer: c_int) -> *const std::ffi::c_char {
    weida_c_core::guard_ptr(|| match steer {
        WEIDA_ZMQ_STEER_PAUSE => c"PAUSE".as_ptr(),
        WEIDA_ZMQ_STEER_RESUME => c"RESUME".as_ptr(),
        WEIDA_ZMQ_STEER_TERMINATE => c"TERMINATE".as_ptr(),
        WEIDA_ZMQ_STEER_STATISTICS => c"STATISTICS".as_ptr(),
        _ => std::ptr::null(),
    })
}

/// `Steer::parse`: reads a control message into a `WEIDA_ZMQ_STEER_*`
/// constant. A command libzmq does not define is
/// `-WEIDA_ZMQ_EINVALID_VALUE`, naming the four that exist.
///
/// # Safety
///
/// `message` is NULL or a live message; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_steer_parse(
    message: *const weida_zmq_message,
    out: *mut c_int,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let message = unsafe { borrow(message) }?.multipart()?;
        let steer = match Steer::parse(&message).map_err(fail)? {
            Steer::Pause => WEIDA_ZMQ_STEER_PAUSE,
            Steer::Resume => WEIDA_ZMQ_STEER_RESUME,
            Steer::Terminate => WEIDA_ZMQ_STEER_TERMINATE,
            Steer::Statistics => WEIDA_ZMQ_STEER_STATISTICS,
        };
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, steer) };
        Ok(0)
    })
}

/// The pending `proxy` or `proxy_steerable`.
pub struct weida_zmq_proxy_op {
    op: Arc<Op<ProxyStatistics>>,
    _reactor: Reactor,
}

impl AsOp for weida_zmq_proxy_op {
    type Output = ProxyStatistics;
    type Lib = Zmq;
    fn op(&self) -> &Op<ProxyStatistics> {
        &self.op
    }
}

/// Starts a device over the ends given, taking each socket for the op's
/// time, from this call on. `control` is the steering socket of
/// `proxy_steerable`.
///
/// # Safety
///
/// The devices are live or NULL where optional.
unsafe fn start(
    frontend: *const weida_zmq_device,
    backend: *const weida_zmq_device,
    capture: *const weida_zmq_device,
    control: Option<*const weida_zmq_device>,
    out: *mut *mut weida_zmq_proxy_op,
) -> std::result::Result<c_int, c_int> {
    let out = out_ptr(out)?;
    // SAFETY: forwarded from this function's contract.
    let (frontend, backend) = unsafe { (borrow(frontend)?, borrow(backend)?) };
    // SAFETY: as above.
    let capture = (!capture.is_null())
        .then(|| unsafe { borrow(capture) })
        .transpose()?;
    // SAFETY: as above.
    let control = match control {
        Some(control) => Some(unsafe { borrow(control) }?),
        None => None,
    };
    let mut ends = vec![frontend.slot, backend.slot];
    ends.extend(capture.iter().map(|d| d.slot));
    ends.extend(control.iter().map(|d| d.slot));
    ends.sort_unstable();
    if ends.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(weida_c_core::fail_abi(
            weida_c_core::EINVAL,
            c"one socket cannot be two ends of a device",
        ));
    }
    (frontend.free)()?;
    (backend.free)()?;
    if let Some(capture) = &capture {
        (capture.free)()?;
    }
    if let Some(control) = &control {
        (control.free)()?;
    }
    let leases = (
        (frontend.lease)(),
        (backend.lease)(),
        capture.as_ref().map(|capture| (capture.lease)()),
        control.as_ref().map(|control| (control.lease)()),
    );
    let reactor = frontend.reactor.clone();
    let ends = (frontend, backend, capture, control);
    let op = Op::start(reactor.exec(), async move {
        // The ends, and the socket handles they keep, live as long as the
        // device.
        let _ends = ends;
        let (frontend, backend, capture, control) = leases;
        let mut frontend = frontend.await?;
        let mut backend = backend.await?;
        let mut capture = match capture {
            Some(capture) => Some(capture.await?),
            None => None,
        };
        match control {
            Some(control) => {
                let mut control = control.await?;
                proxy_steerable(&mut frontend, &mut backend, capture.as_mut(), &mut control).await
            }
            None => proxy(&mut frontend, &mut backend, capture.as_mut()).await,
        }
    });
    // SAFETY: `out` passed `out_ptr`.
    unsafe {
        write_out(
            out,
            into_handle(weida_zmq_proxy_op {
                op,
                _reactor: reactor,
            }),
        );
    }
    Ok(0)
}

/// `proxy` (`zmq_proxy`): moves messages both ways between `frontend` and
/// `backend` until a socket ends, copying every message to `capture` (NULL
/// for none), which is the zguide's Espresso recipe. Never blocks; the device
/// runs as the op written to `out`. Each socket is held for the op's time
/// (calls on it answer `-WEIDA_ZMQ_EAGAIN`, except its `_close`, which ends
/// the device with `-WEIDA_ZMQ_ENOTSOCK` whichever way the device uses the
/// socket); dropping the op ends the device and gives them back.
///
/// A side that does not receive (a PUSH or a PUB) is never read, so a
/// streamer, PULL in and PUSH out, forwards; both sides not receiving is
/// `-WEIDA_ZMQ_ENOTSUP` from the op.
///
/// # Safety
///
/// `frontend` and `backend` are live devices, `capture` is NULL or a live
/// device, `out` is NULL or writable. Release the op with
/// `weida_zmq_proxy_op_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy(
    frontend: *const weida_zmq_device,
    backend: *const weida_zmq_device,
    capture: *const weida_zmq_device,
    out: *mut *mut weida_zmq_proxy_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { start(frontend, backend, capture, None, out) })
}

/// `proxy_steerable` (`zmq_proxy_steerable`): the same device with libzmq's
/// control socket. `PAUSE` stops reading both data sockets, `RESUME` reads
/// again, `STATISTICS` replies on `control` with the eight counters
/// (`weida_zmq_proxy_statistics_decode` reads them) and `TERMINATE` ends the
/// device, which the op reports as its result. The `_close` of any of the
/// four sockets ends it as it ends a `proxy`, a paused one too.
///
/// # Safety
///
/// `frontend`, `backend` and `control` are live devices, `capture` is NULL or
/// a live device, `out` is NULL or writable. Release the op with
/// `weida_zmq_proxy_op_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_steerable(
    frontend: *const weida_zmq_device,
    backend: *const weida_zmq_device,
    capture: *const weida_zmq_device,
    control: *const weida_zmq_device,
    out: *mut *mut weida_zmq_proxy_op,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard(|| unsafe { start(frontend, backend, capture, Some(control), out) })
}

/// The readiness descriptor of a device op.
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_op_fd(
    op: *const weida_zmq_proxy_op,
    out: *mut i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_fd(op, out) }
}

/// Waits up to `timeout_ms` (R4) for the device to end and writes the
/// counters it reached. A device ends with `-WEIDA_ZMQ_ETERM` or
/// `-WEIDA_ZMQ_ENOTSOCK` when its sockets go away (the ordinary endings; the
/// `_close` of any of its sockets is `-WEIDA_ZMQ_ENOTSOCK` at once), with the
/// error of a socket that failed, and, for a steerable one, with 0 on
/// `TERMINATE`.
///
/// # Safety
///
/// `op` is NULL or a live op; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_op_wait(
    op: *const weida_zmq_proxy_op,
    timeout_ms: i64,
    out: *mut weida_zmq_proxy_statistics,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let statistics = unsafe { weida_c_core::op_wait(op, timeout_ms) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_zmq_proxy_statistics::from(statistics)) };
        Ok(0)
    })
}

/// Releases a device op; one unfinished is aborted, which ends the device and
/// gives its sockets back. NULL does nothing.
///
/// # Safety
///
/// `op` is NULL or a live op, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_proxy_op_drop(op: *mut weida_zmq_proxy_op) {
    // SAFETY: forwarded from this function's contract.
    unsafe { op_drop(op) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ptr::{null, null_mut};

    #[test]
    fn the_statistics_round_trip_through_the_rust_value_and_the_wire() {
        let ours = weida_zmq_proxy_statistics {
            frontend_in_messages: 1,
            frontend_in_bytes: 2,
            frontend_out_messages: 3,
            frontend_out_bytes: 4,
            backend_in_messages: 5,
            backend_in_bytes: 6,
            backend_out_messages: 7,
            backend_out_bytes: 8,
            refused: 0,
        };
        let theirs = ProxyStatistics::from(ours);
        assert_eq!(theirs.frontend_out.bytes, 4);
        assert_eq!(theirs.backend_in.messages, 5);
        assert_eq!(weida_zmq_proxy_statistics::from(theirs), ours);
        // SAFETY: a readable value, writable out-parameters, live handles.
        unsafe {
            let mut message = null_mut();
            assert_eq!(weida_zmq_proxy_statistics_encode(&ours, &mut message), 0);
            assert_eq!(
                crate::message::weida_zmq_message_len(message),
                8,
                "libzmq's eight frames"
            );
            let mut decoded = weida_zmq_proxy_statistics::default();
            assert_eq!(weida_zmq_proxy_statistics_decode(message, &mut decoded), 0);
            assert_eq!(decoded, ours);
            crate::message::weida_zmq_message_drop(message);
            assert_eq!(
                weida_zmq_proxy_statistics_encode(null(), &mut message),
                -WEIDA_ZMQ_EINVAL
            );
        }
    }

    #[test]
    fn a_control_message_is_one_of_the_four_commands() {
        for (word, expected) in [
            (&b"PAUSE"[..], WEIDA_ZMQ_STEER_PAUSE),
            (b"RESUME", WEIDA_ZMQ_STEER_RESUME),
            (b"TERMINATE", WEIDA_ZMQ_STEER_TERMINATE),
            (b"STATISTICS", WEIDA_ZMQ_STEER_STATISTICS),
        ] {
            // SAFETY: live handles and writable out-parameters.
            unsafe {
                let mut message = null_mut();
                assert_eq!(
                    crate::message::weida_zmq_message_single(
                        word.as_ptr(),
                        word.len(),
                        &mut message
                    ),
                    0
                );
                let mut steer = -1;
                assert_eq!(weida_zmq_steer_parse(message, &mut steer), 0);
                assert_eq!(steer, expected);
                crate::message::weida_zmq_message_drop(message);
            }
        }
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut message = null_mut();
            assert_eq!(
                crate::message::weida_zmq_message_single(b"DANCE".as_ptr(), 5, &mut message),
                0
            );
            let mut steer = -1;
            assert_eq!(
                weida_zmq_steer_parse(message, &mut steer),
                -crate::error::WEIDA_ZMQ_EINVALID_VALUE
            );
            assert_eq!(steer, -1);
            crate::message::weida_zmq_message_drop(message);
        }
    }

    #[test]
    fn the_commands_are_libzmqs_control_words() {
        let word = |steer| {
            // SAFETY: a static NUL-terminated string.
            unsafe { std::ffi::CStr::from_ptr(weida_zmq_steer_command(steer)) }
                .to_bytes()
                .to_vec()
        };
        assert_eq!(word(WEIDA_ZMQ_STEER_PAUSE), weida_zmq_rs::CONTROL_PAUSE);
        assert_eq!(word(WEIDA_ZMQ_STEER_RESUME), weida_zmq_rs::CONTROL_RESUME);
        assert_eq!(
            word(WEIDA_ZMQ_STEER_TERMINATE),
            weida_zmq_rs::CONTROL_TERMINATE
        );
        assert_eq!(
            word(WEIDA_ZMQ_STEER_STATISTICS),
            weida_zmq_rs::CONTROL_STATISTICS
        );
        assert!(weida_zmq_steer_command(4).is_null());
    }

    #[test]
    fn a_device_needs_its_ends() {
        // SAFETY: NULL on purpose.
        unsafe {
            let mut op = null_mut();
            assert_eq!(
                weida_zmq_proxy(null(), null(), null(), &mut op),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_proxy_steerable(null(), null(), null(), null(), &mut op),
                -WEIDA_ZMQ_EINVAL
            );
            assert!(op.is_null());
            weida_zmq_device_drop(null_mut());
        }
    }
}
