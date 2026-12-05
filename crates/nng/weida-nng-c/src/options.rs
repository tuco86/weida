//! `SocketOptions`, `EndpointOptions` and the queue bounds they imply
//! (docs/c/nng.md, "Options"; R1, R7).

use std::ffi::c_int;
use std::sync::Mutex;
use std::time::Duration;

use weida_c_core::value::{Builder, count, create, ms, optional, try_update, update};
use weida_c_core::{borrow, guard, guard_or, guard_void, into_handle, out_ptr, release, write_out};
use weida_nng_rs::{EndpointOptions, PipeConfig, SocketOptions};

use crate::error::fail;
use crate::tls::{hand_out, optional_config, weida_nng_tls_config};
use crate::values::{full_action_to, protocol_from};

/// `SocketOptions` as a builder, one setter per field. Validated where the
/// owning call runs (`_new` of a socket), or earlier with `_validate` and
/// `_validate_for`. NULL stands for `SocketOptions::default()` wherever a
/// function takes one. An optional number or duration is `int64_t` and a
/// negative value is none; a duration is milliseconds in, microseconds out
/// (R7).
pub struct weida_nng_socket_options {
    cell: Mutex<SocketOptions>,
}

impl Builder for weida_nng_socket_options {
    type Value = SocketOptions;
    fn cell(&self) -> &Mutex<SocketOptions> {
        &self.cell
    }
}

impl weida_nng_socket_options {
    pub(crate) fn of(options: SocketOptions) -> weida_nng_socket_options {
        weida_nng_socket_options {
            cell: Mutex::new(options),
        }
    }

    pub(crate) fn handle(options: SocketOptions) -> *mut weida_nng_socket_options {
        into_handle(weida_nng_socket_options::of(options))
    }
}

/// Creates options with the defaults of `SocketOptions::default`: NNG's where
/// NNG has one. Release them with `weida_nng_socket_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_new(
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    create(out, weida_nng_socket_options::of(SocketOptions::default()))
}

/// Creates a copy of `options` (`SocketOptions::clone`); NULL is the
/// defaults.
///
/// # Safety
///
/// `options` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_clone(
    options: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_socket_options,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let value = unsafe { weida_c_core::value::value_or_default(options) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_nng_socket_options::handle(value)) };
        Ok(0)
    })
}

/// `SocketOptions::recv_max_size` (`NNG_OPT_RECVMAXSZ`): the largest message
/// accepted from a peer, judged from the declared length before anything is
/// allocated. `WEIDA_NNG_RECV_MAX_SIZE_UNLIMITED` (0) is no limit.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_recv_max_size(
    o: *const weida_nng_socket_options,
    bytes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.recv_max_size = bytes) }
}

/// `SocketOptions::send_depth` (`NNG_OPT_SENDBUF`): the outgoing queue depth
/// per pipe in messages; negative is the protocol's own default.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_send_depth(
    o: *const weida_nng_socket_options,
    depth: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.send_depth = optional(depth).map(count)) }
}

/// `SocketOptions::recv_depth` (`NNG_OPT_RECVBUF`): the incoming queue depth
/// per pipe in messages; negative is `WEIDA_NNG_DEFAULT_RECV_DEPTH`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_recv_depth(
    o: *const weida_nng_socket_options,
    depth: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.recv_depth = optional(depth).map(count)) }
}

/// `SocketOptions::send_timeout` (`NNG_OPT_SENDTIMEO`), in milliseconds: how
/// long a send waits before `-WEIDA_NNG_ETIMEDOUT`; negative is for ever.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_send_timeout_ms(
    o: *const weida_nng_socket_options,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.send_timeout = optional(timeout_ms).map(ms)) }
}

/// `SocketOptions::recv_timeout` (`NNG_OPT_RECVTIMEO`), in milliseconds: how
/// long a receive waits before `-WEIDA_NNG_ETIMEDOUT`; negative is for ever.
/// Beside, not instead of, the `timeout_ms` of each call (R4), which gives
/// up with `-WEIDA_NNG_EAGAIN` and loses nothing.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_recv_timeout_ms(
    o: *const weida_nng_socket_options,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.recv_timeout = optional(timeout_ms).map(ms)) }
}

/// `SocketOptions::reconnect_min` (`NNG_OPT_RECONNMINT`), in milliseconds:
/// the first retry delay after a dialler's pipe closes.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_reconnect_min_ms(
    o: *const weida_nng_socket_options,
    reconnect_min_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.reconnect_min = ms(reconnect_min_ms)) }
}

/// `SocketOptions::reconnect_max` (`NNG_OPT_RECONNMAXT`), in milliseconds:
/// the ceiling the retry delay doubles towards; 0 is no exponential backoff.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_reconnect_max_ms(
    o: *const weida_nng_socket_options,
    reconnect_max_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.reconnect_max = ms(reconnect_max_ms)) }
}

/// `SocketOptions::max_pipes`: pipes the socket admits at once.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_max_pipes(
    o: *const weida_nng_socket_options,
    max_pipes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.max_pipes = count(max_pipes)) }
}

/// `SocketOptions::handshake_timeout`, in milliseconds: how long a
/// connection has to complete the SP handshake.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_handshake_timeout_ms(
    o: *const weida_nng_socket_options,
    handshake_timeout_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.handshake_timeout = ms(handshake_timeout_ms)) }
}

/// `SocketOptions::max_addresses`: addresses one hostname may resolve to.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_max_addresses(
    o: *const weida_nng_socket_options,
    max_addresses: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.max_addresses = count(max_addresses)) }
}

/// `SocketOptions::max_pipes_per_peer`: pipes one remote host may hold on a
/// socket's listeners.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_max_pipes_per_peer(
    o: *const weida_nng_socket_options,
    max_pipes_per_peer: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.max_pipes_per_peer = count(max_pipes_per_peer)) }
}

/// `SocketOptions::max_tls_handshakes`: TLS handshakes one listener runs at
/// once.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_max_tls_handshakes(
    o: *const weida_nng_socket_options,
    max_tls_handshakes: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.max_tls_handshakes = count(max_tls_handshakes)) }
}

/// `SocketOptions::message_timeout`, in milliseconds: how long one message
/// may take to cross a connection once its first octet has moved; negative
/// is for ever.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_message_timeout_ms(
    o: *const weida_nng_socket_options,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.message_timeout = optional(timeout_ms).map(ms)) }
}

/// `SocketOptions::idle_timeout`, in milliseconds: how long a pipe may go
/// with no octet moving before it is closed; negative is never.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_idle_timeout_ms(
    o: *const weida_nng_socket_options,
    timeout_ms: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.idle_timeout = optional(timeout_ms).map(ms)) }
}

/// `SocketOptions::sub_prefer_new` (`NNG_OPT_SUB_PREFNEW`): non-zero removes
/// the oldest queued publication to make room, zero rejects the new one.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_sub_prefer_new(
    o: *const weida_nng_socket_options,
    prefer_new: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.sub_prefer_new = prefer_new != 0) }
}

/// `SocketOptions::resend_time` (`NNG_OPT_REQ_RESENDTIME`), in milliseconds:
/// how long a REQ context waits for its reply before sending the request
/// again.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_resend_time_ms(
    o: *const weida_nng_socket_options,
    resend_time_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.resend_time = ms(resend_time_ms)) }
}

/// `SocketOptions::max_ttl` (`NNG_OPT_MAXTTL`): how many forwarder hops a
/// message may carry.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_max_ttl(
    o: *const weida_nng_socket_options,
    max_ttl: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.max_ttl = count(max_ttl)) }
}

/// `SocketOptions::survey_time` (`NNG_OPT_SURVEYOR_SURVEYTIME`), in
/// milliseconds: how long a surveyor collects responses, counted from the
/// send.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_survey_time_ms(
    o: *const weida_nng_socket_options,
    survey_time_ms: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.survey_time = ms(survey_time_ms)) }
}

/// `SocketOptions::tls`: the `tls+tcp` transport's configuration, a copy
/// taken now; NULL is none, which refuses a `tls+tcp://` endpoint.
///
/// # Safety
///
/// `o` is NULL or live options; `tls` is NULL or a live TLS configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_set_tls(
    o: *const weida_nng_socket_options,
    tls: *const weida_nng_tls_config,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        try_update(o, |o| {
            o.tls = optional_config(tls)?;
            Ok(())
        })
    }
}

/// `SocketOptions::validate`: checks everything that can be judged without
/// knowing the protocol. `-WEIDA_NNG_EINVALID_VALUE`, with the reason in the
/// message.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_validate(
    o: *const weida_nng_socket_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(o) }?.get().validate().map_err(fail)?;
        Ok(0)
    })
}

/// `SocketOptions::validate_for`: checks the half only the protocol can
/// judge and refuses an option that means nothing for it by name (a send
/// depth on REQ, a receive depth on PUSH): `-WEIDA_NNG_ENOTSUP`, or
/// `-WEIDA_NNG_EINVALID_VALUE`. `protocol` is a `WEIDA_NNG_PROTOCOL_*`
/// constant, otherwise `-WEIDA_NNG_EINVAL`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_validate_for(
    o: *const weida_nng_socket_options,
    protocol: c_int,
) -> c_int {
    guard(|| {
        let protocol = protocol_from(protocol)?;
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(o) }?
            .get()
            .validate_for(protocol)
            .map_err(fail)?;
        Ok(0)
    })
}

/// The delay before retry number `attempt`, counting from zero, under
/// `reconnect_min` and `reconnect_max` (`SocketOptions::reconnect_delay`), in
/// microseconds; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_reconnect_delay_us(
    o: *const weida_nng_socket_options,
    attempt: u32,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    read(o, 0, |o| micros(o.reconnect_delay(attempt)))
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

/// An infallible read of the options, `fallback` for a NULL handle.
fn read<T: Copy>(
    o: *const weida_nng_socket_options,
    fallback: T,
    f: impl FnOnce(&SocketOptions) -> T,
) -> T {
    // SAFETY: the caller of every export passes NULL or live options.
    guard_or(fallback, || {
        unsafe { borrow(o) }.map_or(fallback, |o| f(&o.get()))
    })
}

/// An optional read: 1 and the value in `*out`, or 0.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
unsafe fn read_optional<T>(
    o: *const weida_nng_socket_options,
    out: *mut T,
    f: impl FnOnce(&SocketOptions) -> Option<T>,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match f(&unsafe { borrow(o) }?.get()) {
            Some(value) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, value) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// `SocketOptions::recv_max_size`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_recv_max_size(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| o.recv_max_size)
}

/// `SocketOptions::send_depth`: 1 and the depth in `*out`, 0 when it is the
/// protocol's own default.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_send_depth(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.send_depth.map(|d| d as u64)) }
}

/// `SocketOptions::recv_depth`: 1 and the depth in `*out`, 0 when it is
/// `WEIDA_NNG_DEFAULT_RECV_DEPTH`.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_recv_depth(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.recv_depth.map(|d| d as u64)) }
}

/// `SocketOptions::send_timeout` in microseconds: 1 and the value in `*out`,
/// 0 when sends wait for ever.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_send_timeout_us(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.send_timeout.map(micros)) }
}

/// `SocketOptions::recv_timeout` in microseconds: 1 and the value in `*out`,
/// 0 when receives wait for ever.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_recv_timeout_us(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.recv_timeout.map(micros)) }
}

/// `SocketOptions::reconnect_min` in microseconds; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_reconnect_min_us(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| micros(o.reconnect_min))
}

/// `SocketOptions::reconnect_max` in microseconds; 0 for NULL or no backoff.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_reconnect_max_us(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| micros(o.reconnect_max))
}

/// `SocketOptions::max_pipes`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_max_pipes(
    o: *const weida_nng_socket_options,
) -> usize {
    read(o, 0, |o| o.max_pipes)
}

/// `SocketOptions::handshake_timeout` in microseconds; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_handshake_timeout_us(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| micros(o.handshake_timeout))
}

/// `SocketOptions::max_addresses`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_max_addresses(
    o: *const weida_nng_socket_options,
) -> usize {
    read(o, 0, |o| o.max_addresses)
}

/// `SocketOptions::max_pipes_per_peer`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_max_pipes_per_peer(
    o: *const weida_nng_socket_options,
) -> usize {
    read(o, 0, |o| o.max_pipes_per_peer)
}

/// `SocketOptions::max_tls_handshakes`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_max_tls_handshakes(
    o: *const weida_nng_socket_options,
) -> usize {
    read(o, 0, |o| o.max_tls_handshakes)
}

/// `SocketOptions::message_timeout` in microseconds: 1 and the value in
/// `*out`, 0 when a message may take for ever.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_message_timeout_us(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.message_timeout.map(micros)) }
}

/// `SocketOptions::idle_timeout` in microseconds: 1 and the value in `*out`,
/// 0 when an idle pipe is never closed.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_idle_timeout_us(
    o: *const weida_nng_socket_options,
    out: *mut u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { read_optional(o, out, |o| o.idle_timeout.map(micros)) }
}

/// `SocketOptions::sub_prefer_new`: 1 or 0.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_sub_prefer_new(
    o: *const weida_nng_socket_options,
) -> c_int {
    read(o, 0, |o| c_int::from(o.sub_prefer_new))
}

/// `SocketOptions::resend_time` in microseconds; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_resend_time_us(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| micros(o.resend_time))
}

/// `SocketOptions::max_ttl`; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_max_ttl(
    o: *const weida_nng_socket_options,
) -> usize {
    read(o, 0, |o| o.max_ttl)
}

/// `SocketOptions::survey_time` in microseconds; 0 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_survey_time_us(
    o: *const weida_nng_socket_options,
) -> u64 {
    read(o, 0, |o| micros(o.survey_time))
}

/// `SocketOptions::tls`: 1 and a new TLS configuration handle holding a copy
/// in `*out` (release it with `weida_nng_tls_config_drop`), 0 when there is
/// none. The private key is copied with it and can still not be read back.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_tls(
    o: *const weida_nng_socket_options,
    out: *mut *mut weida_nng_tls_config,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(o) }?.get().tls {
            Some(tls) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { hand_out(&tls, out) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// The bounds one pipe of `protocol` runs under with these options
/// (`SocketOptions::pipe_config`): a read-only handle, release it with
/// `weida_nng_pipe_config_drop`. `protocol` is a `WEIDA_NNG_PROTOCOL_*`
/// constant, otherwise `-WEIDA_NNG_EINVAL`.
///
/// # Safety
///
/// `o` is NULL or live options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_pipe_config(
    o: *const weida_nng_socket_options,
    protocol: c_int,
    out: *mut *mut weida_nng_pipe_config,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let protocol = protocol_from(protocol)?;
        // SAFETY: forwarded from this function's contract.
        let config = unsafe { borrow(o) }?.get().pipe_config(protocol);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_pipe_config { config })) };
        Ok(0)
    })
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_socket_options_drop(o: *mut weida_nng_socket_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

/// How one pipe of a protocol is bounded (`PipeConfig`), read only: the
/// depth, the octet ceiling and the behaviour at the bound of each
/// direction.
pub struct weida_nng_pipe_config {
    config: PipeConfig,
}

/// The defaults of `protocol` (`PipeConfig::of`): NNG's depths and NNG's
/// behaviour at the bound. `protocol` is a `WEIDA_NNG_PROTOCOL_*` constant,
/// otherwise `-WEIDA_NNG_EINVAL`. Release the result with
/// `weida_nng_pipe_config_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_of(
    protocol: c_int,
    out: *mut *mut weida_nng_pipe_config,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        let protocol = protocol_from(protocol)?;
        let config = PipeConfig::of(protocol);
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_pipe_config { config })) };
        Ok(0)
    })
}

/// 1 when `protocol` has a receive operation and so a use for an incoming
/// queue (`PipeConfig::receives`), 0 when it has not; -1 for a value that is
/// not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_receives(protocol: c_int) -> c_int {
    guard_or(-1, || {
        protocol_from(protocol).map_or(-1, |p| c_int::from(PipeConfig::receives(p)))
    })
}

/// `protocol`'s default send depth (`PipeConfig::default_send_depth`): 0
/// where a full queue makes the sender wait,
/// `WEIDA_NNG_DEFAULT_BROADCAST_SEND_DEPTH` where it makes the sender
/// discard; -1 for a value that is not a `WEIDA_NNG_PROTOCOL_*` constant.
///
/// # Safety
///
/// Always safe to call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_default_send_depth(protocol: c_int) -> i64 {
    guard_or(-1, || {
        protocol_from(protocol).map_or(-1, |p| PipeConfig::default_send_depth(p) as i64)
    })
}

/// `PipeConfig::outgoing.depth` (`NNG_OPT_SENDBUF`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_send_depth(
    c: *const weida_nng_pipe_config,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c.config.outgoing.depth)
    })
}

/// `PipeConfig::outgoing.max_bytes`: the octet ceiling of the outgoing
/// direction, 0 for none.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_send_max_bytes(
    c: *const weida_nng_pipe_config,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c.config.outgoing.max_bytes)
    })
}

/// `PipeConfig::outgoing.full`: a `WEIDA_NNG_FULL_*` constant; -1 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_send_full_action(
    c: *const weida_nng_pipe_config,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(c) }.map_or(-1, |c| full_action_to(c.config.outgoing.full))
    })
}

/// `PipeConfig::incoming.depth` (`NNG_OPT_RECVBUF`); 0 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_recv_depth(
    c: *const weida_nng_pipe_config,
) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c.config.incoming.depth)
    })
}

/// `PipeConfig::incoming.max_bytes`: the octet ceiling of the incoming
/// direction, 0 for none.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_recv_max_bytes(
    c: *const weida_nng_pipe_config,
) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(c) }.map_or(0, |c| c.config.incoming.max_bytes)
    })
}

/// `PipeConfig::incoming.full`: a `WEIDA_NNG_FULL_*` constant; -1 for NULL.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_recv_full_action(
    c: *const weida_nng_pipe_config,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(c) }.map_or(-1, |c| full_action_to(c.config.incoming.full))
    })
}

/// Releases a pipe configuration. NULL does nothing.
///
/// # Safety
///
/// `c` is NULL or a live pipe configuration, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_pipe_config_drop(c: *mut weida_nng_pipe_config) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(c) }));
}

/// `EndpointOptions` as a builder: what one dialler or listener configures
/// for itself, before it starts. NULL stands for the defaults wherever a
/// function takes one.
pub struct weida_nng_endpoint_options {
    cell: Mutex<EndpointOptions>,
}

impl Builder for weida_nng_endpoint_options {
    type Value = EndpointOptions;
    fn cell(&self) -> &Mutex<EndpointOptions> {
        &self.cell
    }
}

/// Creates endpoint options with `EndpointOptions::default`: the socket's
/// `recv_max_size`. Release them with `weida_nng_endpoint_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_options_new(
    out: *mut *mut weida_nng_endpoint_options,
) -> c_int {
    create(
        out,
        weida_nng_endpoint_options {
            cell: Mutex::new(EndpointOptions::default()),
        },
    )
}

/// Creates endpoint options whose `NNG_OPT_RECVMAXSZ` is `bytes` rather than
/// the socket's (`EndpointOptions::with_recv_max_size`).
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_options_with_recv_max_size(
    bytes: u64,
    out: *mut *mut weida_nng_endpoint_options,
) -> c_int {
    create(
        out,
        weida_nng_endpoint_options {
            cell: Mutex::new(EndpointOptions::with_recv_max_size(bytes)),
        },
    )
}

/// `EndpointOptions::recv_max_size`: `NNG_OPT_RECVMAXSZ` for this endpoint
/// only; negative uses the socket's.
///
/// # Safety
///
/// `o` is NULL or live endpoint options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_options_set_recv_max_size(
    o: *const weida_nng_endpoint_options,
    bytes: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |o| o.recv_max_size = optional(bytes)) }
}

/// `EndpointOptions::recv_max_size`: 1 and the limit in `*out`, 0 when the
/// endpoint uses the socket's.
///
/// # Safety
///
/// `o` is NULL or live endpoint options; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_options_recv_max_size(
    o: *const weida_nng_endpoint_options,
    out: *mut u64,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(o) }?.get().recv_max_size {
            Some(bytes) => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, bytes) };
                Ok(1)
            }
            None => Ok(0),
        }
    })
}

/// Releases endpoint options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live endpoint options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_options_drop(o: *mut weida_nng_endpoint_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_NNG_EINVALID_VALUE, WEIDA_NNG_ENOTSUP};
    use crate::machinery::WEIDA_NNG_EINVAL;
    use crate::values::{
        WEIDA_NNG_FULL_BLOCK, WEIDA_NNG_FULL_DROP, WEIDA_NNG_PROTOCOL_BUS, WEIDA_NNG_PROTOCOL_PUB,
        WEIDA_NNG_PROTOCOL_PULL, WEIDA_NNG_PROTOCOL_PUSH, WEIDA_NNG_PROTOCOL_REP,
        WEIDA_NNG_PROTOCOL_REQ, WEIDA_NNG_PROTOCOL_SUB,
    };
    use std::ptr::{null, null_mut};

    fn options() -> *mut weida_nng_socket_options {
        let mut o = null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nng_socket_options_new(&mut o) }, 0);
        o
    }

    fn value(o: *const weida_nng_socket_options) -> SocketOptions {
        // SAFETY: a live handle.
        unsafe { borrow(o) }.expect("live").get()
    }

    #[test]
    fn every_setter_lands_on_its_field_and_every_getter_reads_it_back() {
        let o = options();
        let mut tls = null_mut();
        let (mut d, mut t) = (0u64, 0u64);
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            assert_eq!(weida_nng_socket_options_set_recv_max_size(o, 4096), 0);
            assert_eq!(weida_nng_socket_options_set_send_depth(o, 3), 0);
            assert_eq!(weida_nng_socket_options_set_recv_depth(o, 5), 0);
            assert_eq!(weida_nng_socket_options_set_send_timeout_ms(o, 11), 0);
            assert_eq!(weida_nng_socket_options_set_recv_timeout_ms(o, 12), 0);
            assert_eq!(weida_nng_socket_options_set_reconnect_min_ms(o, 13), 0);
            assert_eq!(weida_nng_socket_options_set_reconnect_max_ms(o, 130), 0);
            assert_eq!(weida_nng_socket_options_set_max_pipes(o, 14), 0);
            assert_eq!(weida_nng_socket_options_set_handshake_timeout_ms(o, 15), 0);
            assert_eq!(weida_nng_socket_options_set_max_addresses(o, 16), 0);
            assert_eq!(weida_nng_socket_options_set_max_pipes_per_peer(o, 17), 0);
            assert_eq!(weida_nng_socket_options_set_max_tls_handshakes(o, 18), 0);
            assert_eq!(weida_nng_socket_options_set_message_timeout_ms(o, 19), 0);
            assert_eq!(weida_nng_socket_options_set_idle_timeout_ms(o, 20), 0);
            assert_eq!(weida_nng_socket_options_set_sub_prefer_new(o, 0), 0);
            assert_eq!(weida_nng_socket_options_set_resend_time_ms(o, 21), 0);
            assert_eq!(weida_nng_socket_options_set_max_ttl(o, 9), 0);
            assert_eq!(weida_nng_socket_options_set_survey_time_ms(o, 22), 0);
            let seen = value(o);
            assert_eq!(seen.recv_max_size, 4096);
            assert_eq!(seen.send_depth, Some(3));
            assert_eq!(seen.recv_depth, Some(5));
            assert_eq!(seen.send_timeout, Some(Duration::from_millis(11)));
            assert_eq!(seen.recv_timeout, Some(Duration::from_millis(12)));
            assert_eq!(seen.reconnect_min, Duration::from_millis(13));
            assert_eq!(seen.reconnect_max, Duration::from_millis(130));
            assert_eq!(seen.max_pipes, 14);
            assert_eq!(seen.handshake_timeout, Duration::from_millis(15));
            assert_eq!(seen.max_addresses, 16);
            assert_eq!(seen.max_pipes_per_peer, 17);
            assert_eq!(seen.max_tls_handshakes, 18);
            assert_eq!(seen.message_timeout, Some(Duration::from_millis(19)));
            assert_eq!(seen.idle_timeout, Some(Duration::from_millis(20)));
            assert!(!seen.sub_prefer_new);
            assert_eq!(seen.resend_time, Duration::from_millis(21));
            assert_eq!(seen.max_ttl, 9);
            assert_eq!(seen.survey_time, Duration::from_millis(22));

            assert_eq!(weida_nng_socket_options_recv_max_size(o), 4096);
            assert_eq!(weida_nng_socket_options_send_depth(o, &mut d), 1);
            assert_eq!(d, 3);
            assert_eq!(weida_nng_socket_options_recv_depth(o, &mut d), 1);
            assert_eq!(d, 5);
            assert_eq!(weida_nng_socket_options_send_timeout_us(o, &mut t), 1);
            assert_eq!(t, 11_000);
            assert_eq!(weida_nng_socket_options_recv_timeout_us(o, &mut t), 1);
            assert_eq!(t, 12_000);
            assert_eq!(weida_nng_socket_options_reconnect_min_us(o), 13_000);
            assert_eq!(weida_nng_socket_options_reconnect_max_us(o), 130_000);
            assert_eq!(weida_nng_socket_options_max_pipes(o), 14);
            assert_eq!(weida_nng_socket_options_handshake_timeout_us(o), 15_000);
            assert_eq!(weida_nng_socket_options_max_addresses(o), 16);
            assert_eq!(weida_nng_socket_options_max_pipes_per_peer(o), 17);
            assert_eq!(weida_nng_socket_options_max_tls_handshakes(o), 18);
            assert_eq!(weida_nng_socket_options_message_timeout_us(o, &mut t), 1);
            assert_eq!(t, 19_000);
            assert_eq!(weida_nng_socket_options_idle_timeout_us(o, &mut t), 1);
            assert_eq!(t, 20_000);
            assert_eq!(weida_nng_socket_options_sub_prefer_new(o), 0);
            assert_eq!(weida_nng_socket_options_resend_time_us(o), 21_000);
            assert_eq!(weida_nng_socket_options_max_ttl(o), 9);
            assert_eq!(weida_nng_socket_options_survey_time_us(o), 22_000);
            assert_eq!(weida_nng_socket_options_tls(o, &mut tls), 0);
            assert_eq!(weida_nng_socket_options_validate(o), 0);
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn a_negative_value_is_none_and_the_default_reads_back_as_nngs() {
        let o = options();
        let mut v = 0u64;
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            assert_eq!(weida_nng_socket_options_send_depth(o, &mut v), 0);
            assert_eq!(weida_nng_socket_options_recv_timeout_us(o, &mut v), 0);
            assert_eq!(weida_nng_socket_options_set_send_depth(o, 4), 0);
            assert_eq!(weida_nng_socket_options_set_send_depth(o, -1), 0);
            assert_eq!(value(o).send_depth, None);
            assert_eq!(weida_nng_socket_options_set_recv_timeout_ms(o, 5), 0);
            assert_eq!(weida_nng_socket_options_set_recv_timeout_ms(o, -1), 0);
            assert_eq!(value(o).recv_timeout, None);
            assert_eq!(value(o), SocketOptions::default());
            assert_eq!(weida_nng_socket_options_recv_max_size(o), 1 << 20);
            assert_eq!(weida_nng_socket_options_sub_prefer_new(o), 1);
            assert_eq!(
                weida_nng_socket_options_reconnect_delay_us(o, 5),
                100_000,
                "no backoff growth by default"
            );
            assert_eq!(
                weida_nng_socket_options_send_depth(null(), &mut v),
                -WEIDA_NNG_EINVAL
            );
            assert_eq!(weida_nng_socket_options_recv_max_size(null()), 0);
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn the_backoff_doubles_to_the_ceiling() {
        let o = options();
        // SAFETY: a live handle.
        unsafe {
            weida_nng_socket_options_set_reconnect_min_ms(o, 100);
            weida_nng_socket_options_set_reconnect_max_ms(o, 800);
            assert_eq!(weida_nng_socket_options_reconnect_delay_us(o, 0), 100_000);
            assert_eq!(weida_nng_socket_options_reconnect_delay_us(o, 2), 400_000);
            assert_eq!(weida_nng_socket_options_reconnect_delay_us(o, 9), 800_000);
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn what_the_rust_library_refuses_is_refused_where_the_owning_call_runs() {
        let o = options();
        // SAFETY: a live handle throughout.
        unsafe {
            // A setter takes any value of the C type; the library judges.
            assert_eq!(weida_nng_socket_options_set_max_pipes(o, 0), 0);
            assert_eq!(
                weida_nng_socket_options_validate(o),
                -WEIDA_NNG_EINVALID_VALUE
            );
            assert_eq!(weida_nng_socket_options_set_max_pipes(o, 1), 0);
            assert_eq!(weida_nng_socket_options_set_recv_depth(o, 9000), 0);
            assert_eq!(
                weida_nng_socket_options_validate(o),
                -WEIDA_NNG_EINVALID_VALUE,
                "past MAX_QUEUE_DEPTH"
            );
            assert_eq!(weida_nng_socket_options_set_recv_depth(o, 9), 0);
            assert_eq!(weida_nng_socket_options_validate(o), 0);

            // A buffer on a protocol with none is named and refused.
            assert_eq!(weida_nng_socket_options_set_send_depth(o, 1), 0);
            assert_eq!(
                weida_nng_socket_options_validate_for(o, WEIDA_NNG_PROTOCOL_REQ),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_socket_options_validate_for(o, WEIDA_NNG_PROTOCOL_PULL),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_socket_options_validate_for(o, WEIDA_NNG_PROTOCOL_PUSH),
                -WEIDA_NNG_ENOTSUP,
                "a receive depth on a protocol that cannot receive"
            );
            assert_eq!(weida_nng_socket_options_set_recv_depth(o, -1), 0);
            assert_eq!(
                weida_nng_socket_options_validate_for(o, WEIDA_NNG_PROTOCOL_PUSH),
                0
            );
            assert_eq!(
                weida_nng_socket_options_validate_for(o, 3),
                -WEIDA_NNG_EINVAL
            );
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn a_tls_configuration_is_copied_in_and_out() {
        let o = options();
        let mut tls = null_mut();
        let mut back = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            assert_eq!(crate::tls::weida_nng_tls_config_new(&mut tls), 0);
            assert_eq!(
                crate::tls::weida_nng_tls_config_set_server_name(tls, c"h.test".as_ptr()),
                0
            );
            assert_eq!(weida_nng_socket_options_set_tls(o, tls), 0);
            // The copy is taken at the call: a later change is not in it.
            assert_eq!(
                crate::tls::weida_nng_tls_config_set_server_name(tls, c"other".as_ptr()),
                0
            );
            assert_eq!(
                value(o)
                    .tls
                    .expect("a configuration")
                    .server_name
                    .as_deref(),
                Some("h.test")
            );
            assert_eq!(weida_nng_socket_options_tls(o, &mut back), 1);
            assert_eq!(crate::tls::weida_nng_tls_config_has_server_name(back), 1);
            assert_eq!(weida_nng_socket_options_set_tls(o, null()), 0);
            assert_eq!(value(o).tls, None);
            let mut none = null_mut();
            assert_eq!(weida_nng_socket_options_tls(o, &mut none), 0);
            assert!(none.is_null());
            crate::tls::weida_nng_tls_config_drop(tls);
            crate::tls::weida_nng_tls_config_drop(back);
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn the_pipe_config_is_the_protocols_unless_the_options_change_it() {
        let o = options();
        let mut c = null_mut();
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            assert_eq!(weida_nng_pipe_config_of(WEIDA_NNG_PROTOCOL_PUB, &mut c), 0);
            assert_eq!(weida_nng_pipe_config_send_depth(c), 128);
            assert_eq!(
                weida_nng_pipe_config_send_full_action(c),
                WEIDA_NNG_FULL_DROP
            );
            weida_nng_pipe_config_drop(c);

            assert_eq!(weida_nng_pipe_config_of(WEIDA_NNG_PROTOCOL_PUSH, &mut c), 0);
            assert_eq!(weida_nng_pipe_config_send_depth(c), 0);
            assert_eq!(
                weida_nng_pipe_config_send_full_action(c),
                WEIDA_NNG_FULL_BLOCK
            );
            assert_eq!(weida_nng_pipe_config_recv_depth(c), 0);
            assert_eq!(weida_nng_pipe_config_send_max_bytes(c), 8 * 1024 * 1024);
            weida_nng_pipe_config_drop(c);

            assert_eq!(weida_nng_socket_options_set_recv_depth(o, 7), 0);
            assert_eq!(
                weida_nng_socket_options_pipe_config(o, WEIDA_NNG_PROTOCOL_SUB, &mut c),
                0
            );
            assert_eq!(weida_nng_pipe_config_recv_depth(c), 7);
            assert_eq!(
                weida_nng_pipe_config_recv_full_action(c),
                WEIDA_NNG_FULL_BLOCK
            );
            weida_nng_pipe_config_drop(c);

            assert_eq!(weida_nng_pipe_config_receives(WEIDA_NNG_PROTOCOL_PUB), 0);
            assert_eq!(weida_nng_pipe_config_receives(WEIDA_NNG_PROTOCOL_REP), 1);
            assert_eq!(weida_nng_pipe_config_receives(1), -1);
            assert_eq!(
                weida_nng_pipe_config_default_send_depth(WEIDA_NNG_PROTOCOL_BUS),
                128
            );
            assert_eq!(
                weida_nng_pipe_config_default_send_depth(WEIDA_NNG_PROTOCOL_PUSH),
                0
            );
            assert_eq!(weida_nng_pipe_config_default_send_depth(1), -1);
            assert_eq!(weida_nng_pipe_config_of(1, &mut c), -WEIDA_NNG_EINVAL);
            weida_nng_socket_options_drop(o);
        }
    }

    #[test]
    fn endpoint_options_carry_the_one_per_endpoint_limit() {
        let mut o = null_mut();
        let mut limit = 0u64;
        // SAFETY: live handles and writable out-parameters throughout.
        unsafe {
            assert_eq!(weida_nng_endpoint_options_new(&mut o), 0);
            assert_eq!(weida_nng_endpoint_options_recv_max_size(o, &mut limit), 0);
            assert_eq!(weida_nng_endpoint_options_set_recv_max_size(o, 2048), 0);
            assert_eq!(weida_nng_endpoint_options_recv_max_size(o, &mut limit), 1);
            assert_eq!(limit, 2048);
            assert_eq!(weida_nng_endpoint_options_set_recv_max_size(o, -1), 0);
            assert_eq!(borrow(o).expect("live").get(), EndpointOptions::default());
            weida_nng_endpoint_options_drop(o);
            assert_eq!(weida_nng_endpoint_options_with_recv_max_size(77, &mut o), 0);
            assert_eq!(
                borrow(o).expect("live").get(),
                EndpointOptions::with_recv_max_size(77)
            );
            weida_nng_endpoint_options_drop(o);
        }
    }
}
