//! What the unit tests of the socket modules share: a context, a message and
//! the record of the last failure.

use std::ffi::CStr;
use std::ptr::{null, null_mut};

use crate::context::{weida_zmq_context, weida_zmq_context_owned};
use crate::message::{weida_zmq_message, weida_zmq_message_single};
use crate::options::{weida_zmq_socket_options, weida_zmq_socket_options_new};

/// A context with one worker and the default configuration.
pub(crate) fn context() -> *mut weida_zmq_context {
    let mut ctx = null_mut();
    // SAFETY: NULL for the defaults and a writable out-parameter.
    assert_eq!(unsafe { weida_zmq_context_owned(null(), &mut ctx) }, 0);
    ctx
}

/// The default options, to change before a socket is made from them.
pub(crate) fn options() -> *mut weida_zmq_socket_options {
    let mut o = null_mut();
    // SAFETY: a writable out-parameter.
    assert_eq!(unsafe { weida_zmq_socket_options_new(&mut o) }, 0);
    o
}

/// A message of one frame.
pub(crate) fn message(frame: &[u8]) -> *mut weida_zmq_message {
    let mut m = null_mut();
    // SAFETY: readable bytes and a writable out-parameter.
    assert_eq!(
        unsafe { weida_zmq_message_single(frame.as_ptr(), frame.len(), &mut m) },
        0
    );
    m
}

/// `weida_zmq_last_error_errno` of this thread, `None` for NULL.
pub(crate) fn errno() -> Option<String> {
    // SAFETY: read on the thread that failed, before its next failure.
    let text = unsafe { crate::machinery::weida_zmq_last_error_errno() };
    // SAFETY: a non-NULL result is a NUL-terminated string.
    (!text.is_null()).then(|| {
        unsafe { CStr::from_ptr(text) }
            .to_str()
            .expect("UTF-8")
            .to_owned()
    })
}

/// A message of several frames.
pub(crate) fn message_of(frames: &[&[u8]]) -> *mut weida_zmq_message {
    let m = message(frames[0]);
    for frame in &frames[1..] {
        // SAFETY: a live message and readable bytes.
        assert_eq!(
            unsafe { crate::message::weida_zmq_message_add_frame(m, frame.as_ptr(), frame.len()) },
            0
        );
    }
    m
}
