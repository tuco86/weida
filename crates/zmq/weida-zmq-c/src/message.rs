//! `Multipart` and `Message` at the ABI: one message handle, a sequence of
//! frames (docs/c/zmq.md, "Messages").

use std::ffi::c_int;
use std::sync::{Mutex, MutexGuard};

use weida_c_core::value::create;
use weida_c_core::{
    borrow, bytes, guard, guard_or, guard_void, into_handle, out_ptr, release, write_out,
};
use weida_zmq_rs::{Message, Multipart};

use crate::error::fail;

/// One ZeroMQ message (`Multipart`): one or more frames, sent and received
/// whole (all frames or none). A handle is both what a receive hands out and
/// what a send takes: build one with `weida_zmq_message_new` and
/// `weida_zmq_message_add_frame`, or `weida_zmq_message_single`. A send
/// copies it (a frame is reference counted, so the copy is of the
/// reference), so it may be changed, sent again or dropped afterwards.
///
/// A message of no frames does not exist in ZMTP: sending a handle with no
/// frame fails with `-WEIDA_ZMQ_EINVALID_VALUE`.
pub struct weida_zmq_message {
    frames: Mutex<Vec<Message>>,
}

impl weida_zmq_message {
    pub(crate) fn of(message: Multipart) -> weida_zmq_message {
        weida_zmq_message {
            frames: Mutex::new(message.into_frames()),
        }
    }

    fn frames(&self) -> MutexGuard<'_, Vec<Message>> {
        self.frames.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The library message this handle stands for, as a send takes it.
    pub(crate) fn multipart(&self) -> Result<Multipart, c_int> {
        Multipart::new(self.frames().clone()).map_err(fail)
    }
}

/// Makes a message of no frames yet; add them with
/// `weida_zmq_message_add_frame`.
///
/// # Safety
///
/// `out` is NULL or writable. Release the result with
/// `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_new(out: *mut *mut weida_zmq_message) -> c_int {
    create(
        out,
        weida_zmq_message {
            frames: Mutex::new(Vec::new()),
        },
    )
}

/// Makes a message of one frame holding a copy of `len` bytes at `data`
/// (`Multipart::single`); `data` may be NULL only when `len` is 0, the
/// message of one empty frame (`Message::empty`).
///
/// # Safety
///
/// `data` is NULL or points to `len` readable bytes; `out` is NULL or
/// writable. Release the result with `weida_zmq_message_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_single(
    data: *const u8,
    len: usize,
    out: *mut *mut weida_zmq_message,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let data = unsafe { bytes(data, len) }?;
        let message = weida_zmq_message::of(Multipart::single(data));
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(message)) };
        Ok(0)
    })
}

/// Appends a frame holding a copy of `len` bytes at `data` (`Multipart::push`);
/// `data` may be NULL only when `len` is 0, the empty frame that is the
/// envelope delimiter.
///
/// # Safety
///
/// `m` is NULL or a live message; `data` is NULL or points to `len` readable
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_add_frame(
    m: *const weida_zmq_message,
    data: *const u8,
    len: usize,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (m, data) = unsafe { (borrow(m)?, bytes(data, len)?) };
        m.frames().push(Message::from(data));
        Ok(0)
    })
}

/// How many frames the message has (`Multipart::len`); 0 for NULL and for a
/// message not yet built.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_len(m: *const weida_zmq_message) -> usize {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || unsafe { borrow(m) }.map_or(0, |m| m.frames().len()))
}

/// The bytes of the `index`th frame (`Message::as_slice`), with their number
/// in `len_out` (NULL allowed); NULL past the end. A frame of no bytes is a
/// non-NULL pointer and a length of 0.
///
/// The pointer is valid until the message is dropped: frames are only ever
/// appended, and never move.
///
/// # Safety
///
/// `m` is NULL or a live message; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_frame_data(
    m: *const weida_zmq_message,
    index: usize,
    len_out: *mut usize,
) -> *const u8 {
    weida_c_core::guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(m) = (unsafe { borrow(m) }) else {
            return std::ptr::null();
        };
        let frames = m.frames();
        let Some(frame) = frames.get(index) else {
            return std::ptr::null();
        };
        if !len_out.is_null() {
            // SAFETY: a non-NULL `len_out` is writable by the contract.
            unsafe { len_out.write(frame.len()) };
        }
        // The frame's bytes belong to its reference counted buffer, which the
        // vector's growth does not move.
        frame.as_slice().as_ptr()
    })
}

/// The payload across every frame, in bytes (`Multipart::total_bytes`): what
/// `ZMQ_MAXMSGSIZE` bounds. 0 for NULL.
///
/// # Safety
///
/// `m` is NULL or a live message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_total_bytes(m: *const weida_zmq_message) -> u64 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(m) }.map_or(0, |m| m.frames().iter().map(|f| f.len() as u64).sum())
    })
}

/// Releases a message. NULL does nothing.
///
/// # Safety
///
/// `m` is NULL or a live message, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_message_drop(m: *mut weida_zmq_message) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(m) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ptr::{null, null_mut};

    fn frame(m: *const weida_zmq_message, index: usize) -> Option<Vec<u8>> {
        let mut len = 0;
        // SAFETY: a live message and a writable length.
        let data = unsafe { weida_zmq_message_frame_data(m, index, &mut len) };
        // SAFETY: a non-NULL result points to `len` bytes.
        (!data.is_null()).then(|| unsafe { std::slice::from_raw_parts(data, len) }.to_vec())
    }

    #[test]
    fn frames_arrive_as_built_with_their_bytes_and_none_past_the_end() {
        // SAFETY: live handles and writable out-parameters.
        unsafe {
            let mut m = null_mut();
            assert_eq!(weida_zmq_message_new(&mut m), 0);
            assert_eq!(weida_zmq_message_len(m), 0);
            assert_eq!(weida_zmq_message_add_frame(m, b"a\0b".as_ptr(), 3), 0);
            assert_eq!(
                weida_zmq_message_add_frame(m, null(), 0),
                0,
                "the delimiter"
            );
            assert_eq!(weida_zmq_message_add_frame(m, b"tail".as_ptr(), 4), 0);
            assert_eq!(weida_zmq_message_len(m), 3);
            assert_eq!(
                frame(m, 0).as_deref(),
                Some(&b"a\0b"[..]),
                "an interior NUL"
            );
            assert_eq!(frame(m, 1).as_deref(), Some(&b""[..]));
            assert_eq!(frame(m, 2).as_deref(), Some(&b"tail"[..]));
            assert_eq!(frame(m, 3), None);
            assert_eq!(weida_zmq_message_total_bytes(m), 7);
            // Frames added after a pointer was handed out do not move it.
            let first = weida_zmq_message_frame_data(m, 0, null_mut());
            for _ in 0..64 {
                assert_eq!(weida_zmq_message_add_frame(m, b"x".as_ptr(), 1), 0);
            }
            assert_eq!(weida_zmq_message_frame_data(m, 0, null_mut()), first);
            weida_zmq_message_drop(m);
        }
    }

    #[test]
    fn a_single_frame_message_copies_its_bytes() {
        let mut bytes = *b"hello";
        // SAFETY: live handles, readable bytes and writable out-parameters.
        unsafe {
            let mut m = null_mut();
            assert_eq!(weida_zmq_message_single(bytes.as_ptr(), 5, &mut m), 0);
            bytes.fill(b'j');
            std::hint::black_box(&bytes);
            assert_eq!(frame(m, 0).as_deref(), Some(&b"hello"[..]));
            let mut empty = null_mut();
            assert_eq!(weida_zmq_message_single(null(), 0, &mut empty), 0);
            assert_eq!(weida_zmq_message_len(empty), 1, "one empty frame");
            assert_eq!(
                weida_zmq_message_single(null(), 3, &mut empty),
                -WEIDA_ZMQ_EINVAL
            );
            weida_zmq_message_drop(m);
            weida_zmq_message_drop(empty);
        }
    }

    #[test]
    fn a_message_of_no_frames_does_not_exist_and_null_is_refused() {
        // SAFETY: live handles, NULL on purpose.
        unsafe {
            let mut m = null_mut();
            assert_eq!(weida_zmq_message_new(&mut m), 0);
            let message = &*m;
            assert_eq!(message.multipart().err(), Some(-WEIDA_ZMQ_EINVALID_VALUE));
            assert_eq!(weida_zmq_message_add_frame(m, b"x".as_ptr(), 1), 0);
            assert_eq!(message.multipart().expect("one frame").len(), 1);
            assert_eq!(weida_zmq_message_add_frame(m, null(), 1), -WEIDA_ZMQ_EINVAL);
            assert_eq!(
                weida_zmq_message_add_frame(null(), null(), 0),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(weida_zmq_message_new(null_mut()), -WEIDA_ZMQ_EINVAL);
            assert_eq!(weida_zmq_message_len(null()), 0);
            assert!(weida_zmq_message_frame_data(null(), 0, null_mut()).is_null());
            assert_eq!(weida_zmq_message_total_bytes(null()), 0);
            weida_zmq_message_drop(m);
            weida_zmq_message_drop(null_mut());
        }
    }
}
