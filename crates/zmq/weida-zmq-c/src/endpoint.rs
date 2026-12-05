//! `Endpoint` at the ABI: a parsed `tcp://`, `ipc://` or `inproc://` address
//! (docs/c/zmq.md, "Endpoints").

use std::ffi::{c_char, c_int};
use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    text_out, write_out,
};
use weida_zmq_rs::Endpoint;
use weida_zmq_rs::endpoint::TcpHost;

use crate::error::fail;

/// `TcpHost::Any`: `*`, every interface.
pub const WEIDA_ZMQ_TCP_HOST_ANY: c_int = 0;
/// `TcpHost::Ip`: an IPv4 or IPv6 literal.
pub const WEIDA_ZMQ_TCP_HOST_IP: c_int = 1;
/// `TcpHost::Name`: a hostname or an interface name, resolved where it is
/// used.
pub const WEIDA_ZMQ_TCP_HOST_NAME: c_int = 2;

/// A parsed endpoint (`Endpoint`), read only: what `Endpoint::parse` made, or
/// what a bind or `last_endpoint` reports, the wildcard port resolved.
pub struct weida_zmq_endpoint {
    endpoint: Endpoint,
    text: CText,
    transport: CText,
    ipc_path: Option<CText>,
    inproc_name: Option<CText>,
    tcp_host: Option<CText>,
}

impl weida_zmq_endpoint {
    pub(crate) fn new(endpoint: Endpoint) -> weida_zmq_endpoint {
        weida_zmq_endpoint {
            text: CText::new(endpoint.to_string()),
            transport: CText::new(endpoint.transport()),
            ipc_path: endpoint
                .ipc_path()
                .map(|p| CText::new(p.to_string_lossy().into_owned())),
            inproc_name: endpoint.inproc_name().map(CText::new),
            tcp_host: match &endpoint {
                Endpoint::Tcp { host, .. } => Some(CText::new(host.to_string())),
                _ => None,
            },
            endpoint,
        }
    }
}

/// Parses `text` (`Endpoint::parse`): `tcp://host:port` (the port `0` or `*`
/// is the wildcard), `ipc://path` or `inproc://name`, under libzmq's own
/// length rules. Every other ZeroMQ transport fails with
/// `-WEIDA_ZMQ_EPROTONOSUPPORT`, a malformed address with
/// `-WEIDA_ZMQ_EINVALID_VALUE`.
///
/// # Safety
///
/// `text` is NULL or a NUL-terminated string; `out` is NULL or writable.
/// Release the result with `weida_zmq_endpoint_drop`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_parse(
    text: *const c_char,
    out: *mut *mut weida_zmq_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let text = unsafe { cstr(text) }?;
        let endpoint = Endpoint::parse(text).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_zmq_endpoint::new(endpoint))) };
        Ok(0)
    })
}

/// The canonical text (`Display`): what a bind reports for `tcp://*:*` is
/// `tcp://0.0.0.0:49152` here, the one way to learn the port. NUL-terminated,
/// with its exact length in `len_out` (NULL allowed) (R7). Valid until the
/// handle is dropped; NULL for NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_text(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract; the text lives as
    // long as the handle.
    string(e, len_out, |e| Some(&e.text))
}

/// `Endpoint::transport`: `"tcp"`, `"ipc"` or `"inproc"`.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_transport(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    string(e, len_out, |e| Some(&e.transport))
}

/// `Endpoint::has_wildcard_port`: 1 when the port is the wildcard, so that
/// the bound endpoint has to be read back to be useful; 0 otherwise and for
/// NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_has_wildcard_port(
    e: *const weida_zmq_endpoint,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(e) }.map_or(0, |e| c_int::from(e.endpoint.has_wildcard_port()))
    })
}

/// `Endpoint::ipc_path`: the filesystem path of an `ipc://` endpoint; NULL
/// for another transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_ipc_path(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    string(e, len_out, |e| e.ipc_path.as_ref())
}

/// `Endpoint::inproc_name`: the name of an `inproc://` endpoint; NULL for
/// another transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_inproc_name(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    string(e, len_out, |e| e.inproc_name.as_ref())
}

/// `Endpoint::Tcp`'s `host`, as `Display` writes it (`*`, `127.0.0.1`,
/// `[::1]`, a name); NULL for another transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_tcp_host(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    string(e, len_out, |e| e.tcp_host.as_ref())
}

/// What kind `Endpoint::Tcp`'s host is, a `WEIDA_ZMQ_TCP_HOST_*` constant;
/// -1 for another transport and for NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_tcp_host_kind(e: *const weida_zmq_endpoint) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| match &e.endpoint {
            Endpoint::Tcp { host, .. } => match host {
                TcpHost::Any => WEIDA_ZMQ_TCP_HOST_ANY,
                TcpHost::Ip(_) => WEIDA_ZMQ_TCP_HOST_IP,
                TcpHost::Name(_) => WEIDA_ZMQ_TCP_HOST_NAME,
            },
            _ => -1,
        })
    })
}

/// `Endpoint::Tcp`'s `port`, 0 for the wildcard; -1 for another transport and
/// for NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_tcp_port(e: *const weida_zmq_endpoint) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| match &e.endpoint {
            Endpoint::Tcp { port, .. } => c_int::from(*port),
            _ => -1,
        })
    })
}

/// Releases an endpoint. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or a live endpoint, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_endpoint_drop(e: *mut weida_zmq_endpoint) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}

/// The R7 string getter over one field of an endpoint.
fn string(
    e: *const weida_zmq_endpoint,
    len_out: *mut usize,
    field: impl FnOnce(&weida_zmq_endpoint) -> Option<&CText>,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from the caller's contract.
        let Ok(e) = (unsafe { borrow(e) }) else {
            return std::ptr::null();
        };
        // SAFETY: `len_out` is NULL or writable by the caller's contract;
        // the text lives as long as the handle.
        unsafe { text_out(field(&e), len_out) }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_ZMQ_EINVALID_VALUE, WEIDA_ZMQ_EPROTONOSUPPORT};
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use std::ffi::CStr;
    use std::ptr::{null, null_mut};

    fn parse(text: &CStr) -> *mut weida_zmq_endpoint {
        let mut e = null_mut();
        // SAFETY: a C string and a writable out-parameter.
        assert_eq!(
            unsafe { weida_zmq_endpoint_parse(text.as_ptr(), &mut e) },
            0
        );
        e
    }

    fn text(
        f: unsafe extern "C" fn(*const weida_zmq_endpoint, *mut usize) -> *const c_char,
        e: *const weida_zmq_endpoint,
    ) -> Option<String> {
        let mut len = 0;
        // SAFETY: a live endpoint and a writable length.
        let ptr = unsafe { f(e, &mut len) };
        // SAFETY: a non-NULL result points to `len` bytes.
        (!ptr.is_null()).then(|| {
            String::from_utf8(unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) }.to_vec())
                .expect("UTF-8")
        })
    }

    #[test]
    fn each_transport_reads_back_what_it_is() {
        // SAFETY: live handles.
        unsafe {
            let tcp = parse(c"tcp://127.0.0.1:5555");
            assert_eq!(
                text(weida_zmq_endpoint_transport, tcp).as_deref(),
                Some("tcp")
            );
            assert_eq!(
                text(weida_zmq_endpoint_text, tcp).as_deref(),
                Some("tcp://127.0.0.1:5555")
            );
            assert_eq!(
                text(weida_zmq_endpoint_tcp_host, tcp).as_deref(),
                Some("127.0.0.1")
            );
            assert_eq!(weida_zmq_endpoint_tcp_host_kind(tcp), WEIDA_ZMQ_TCP_HOST_IP);
            assert_eq!(weida_zmq_endpoint_tcp_port(tcp), 5555);
            assert_eq!(weida_zmq_endpoint_has_wildcard_port(tcp), 0);
            assert_eq!(text(weida_zmq_endpoint_ipc_path, tcp), None);
            assert_eq!(text(weida_zmq_endpoint_inproc_name, tcp), None);

            let any = parse(c"tcp://*:0");
            assert_eq!(text(weida_zmq_endpoint_tcp_host, any).as_deref(), Some("*"));
            assert_eq!(
                weida_zmq_endpoint_tcp_host_kind(any),
                WEIDA_ZMQ_TCP_HOST_ANY
            );
            assert_eq!(weida_zmq_endpoint_has_wildcard_port(any), 1);
            let name = parse(c"tcp://localhost:1");
            assert_eq!(
                weida_zmq_endpoint_tcp_host_kind(name),
                WEIDA_ZMQ_TCP_HOST_NAME
            );
            let v6 = parse(c"tcp://[::1]:2");
            assert_eq!(
                text(weida_zmq_endpoint_tcp_host, v6).as_deref(),
                Some("[::1]")
            );

            let ipc = parse(c"ipc:///tmp/weida-zmq-test");
            assert_eq!(
                text(weida_zmq_endpoint_transport, ipc).as_deref(),
                Some("ipc")
            );
            assert_eq!(
                text(weida_zmq_endpoint_ipc_path, ipc).as_deref(),
                Some("/tmp/weida-zmq-test")
            );
            assert_eq!(text(weida_zmq_endpoint_tcp_host, ipc), None);
            assert_eq!(weida_zmq_endpoint_tcp_port(ipc), -1);
            assert_eq!(weida_zmq_endpoint_tcp_host_kind(ipc), -1);

            let inproc = parse(c"inproc://pipeline");
            assert_eq!(
                text(weida_zmq_endpoint_inproc_name, inproc).as_deref(),
                Some("pipeline")
            );
            assert_eq!(
                text(weida_zmq_endpoint_text, inproc).as_deref(),
                Some("inproc://pipeline")
            );
            for e in [tcp, any, name, v6, ipc, inproc] {
                weida_zmq_endpoint_drop(e);
            }
        }
    }

    #[test]
    fn a_refused_address_is_the_librarys_error_and_null_is_the_abis() {
        // SAFETY: C strings, writable out-parameters, NULL on purpose.
        unsafe {
            let mut e = null_mut();
            assert_eq!(
                weida_zmq_endpoint_parse(c"pgm://eth0;239.192.1.1:5555".as_ptr(), &mut e),
                -WEIDA_ZMQ_EPROTONOSUPPORT
            );
            assert_eq!(
                weida_zmq_endpoint_parse(c"no scheme".as_ptr(), &mut e),
                -WEIDA_ZMQ_EINVALID_VALUE
            );
            assert!(e.is_null(), "nothing is written on failure");
            assert_eq!(weida_zmq_endpoint_parse(null(), &mut e), -WEIDA_ZMQ_EINVAL);
            assert_eq!(
                weida_zmq_endpoint_parse(c"inproc://a".as_ptr(), null_mut()),
                -WEIDA_ZMQ_EINVAL
            );
            assert!(text(weida_zmq_endpoint_text, null()).is_none());
            assert_eq!(weida_zmq_endpoint_tcp_port(null()), -1);
            weida_zmq_endpoint_drop(null_mut());
        }
    }
}
