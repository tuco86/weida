//! Endpoints: a parsed URL, and the dialler and listener a socket makes
//! from one (docs/c/nng.md, "Endpoints").

use std::ffi::{c_char, c_int};
use std::sync::Arc;

use weida_c_core::{
    CText, borrow, cstr, guard, guard_or, guard_ptr, guard_void, into_handle, out_ptr, release,
    text_out, write_out,
};
use weida_nng_rs::{Dialer, Endpoint, Listener};

use crate::error::fail;
use crate::values::{
    WEIDA_NNG_TRANSPORT_INPROC, WEIDA_NNG_TRANSPORT_IPC, WEIDA_NNG_TRANSPORT_TCP,
    WEIDA_NNG_TRANSPORT_TLS_TCP, host_to,
};

/// A parsed endpoint URL (`Endpoint`), read only: the transport, the host and
/// port, the path or the name. Parsed under NNG's own length rules, with
/// every transport NNG has and this library does not named absent.
pub struct weida_nng_endpoint {
    endpoint: Endpoint,
    text: CText,
    transport_name: CText,
    host: Option<CText>,
    path: Option<CText>,
    name: Option<CText>,
    server_name: Option<CText>,
}

impl weida_nng_endpoint {
    pub(crate) fn new(endpoint: Endpoint) -> weida_nng_endpoint {
        let host = match &endpoint {
            Endpoint::Tcp { host, .. } | Endpoint::TlsTcp { host, .. } => {
                Some(CText::new(host.to_string()))
            }
            _ => None,
        };
        weida_nng_endpoint {
            text: CText::new(endpoint.to_string()),
            transport_name: CText::new(endpoint.transport()),
            host,
            path: endpoint
                .ipc_path()
                .map(|path| CText::new(path.to_string_lossy().into_owned())),
            name: match &endpoint {
                Endpoint::Inproc(name) => Some(CText::new(name.as_str())),
                _ => None,
            },
            server_name: endpoint.tls_server_name().map(CText::new),
            endpoint,
        }
    }
}

/// Parses `url` (`Endpoint::parse`): `tcp://host:port`, `tls+tcp://host:port`,
/// `ipc://path` or `inproc://name`. `-WEIDA_NNG_EADDRINVAL` for a URL that
/// is not one or is over `WEIDA_NNG_MAXADDRLEN`, `-WEIDA_NNG_ENOTSUP` for a
/// transport NNG has and this library does not. Release the result with
/// `weida_nng_endpoint_drop`.
///
/// # Safety
///
/// `url` is NULL or a NUL-terminated string; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_parse(
    url: *const c_char,
    out: *mut *mut weida_nng_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let url = unsafe { cstr(url) }?;
        let endpoint = Endpoint::parse(url).map_err(fail)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_nng_endpoint::new(endpoint))) };
        Ok(0)
    })
}

/// The URL in its canonical form (`Display`), the text `NNG_OPT_URL`
/// reports: NUL-terminated, `*len_out` (NULL allowed) its length, valid
/// until the handle is dropped.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_url(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| Some(&e.text)) })
}

/// The transport as a `WEIDA_NNG_TRANSPORT_*` constant
/// (`Endpoint::transport`); -1 for NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_transport(e: *const weida_nng_endpoint) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| match e.endpoint {
            Endpoint::Tcp { .. } => WEIDA_NNG_TRANSPORT_TCP,
            Endpoint::TlsTcp { .. } => WEIDA_NNG_TRANSPORT_TLS_TCP,
            Endpoint::Ipc(_) => WEIDA_NNG_TRANSPORT_IPC,
            Endpoint::Inproc(_) => WEIDA_NNG_TRANSPORT_INPROC,
        })
    })
}

/// The transport as the name a URL starts with (`Endpoint::transport`):
/// `"tcp"`, `"tls+tcp"`, `"ipc"` or `"inproc"`.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_transport_name(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| Some(&e.transport_name)) })
}

/// What a `tcp` or `tls+tcp` endpoint names as its host, a
/// `WEIDA_NNG_HOST_*` constant (`TcpHost`); -1 for another transport or
/// NULL.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_host_kind(e: *const weida_nng_endpoint) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| match &e.endpoint {
            Endpoint::Tcp { host, .. } | Endpoint::TlsTcp { host, .. } => host_to(host),
            _ => -1,
        })
    })
}

/// The host of a `tcp` or `tls+tcp` endpoint as it is written (`TcpHost`'s
/// `Display`: `*`, an address, a bracketed IPv6 literal, a name); NULL for
/// another transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_host(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| e.host.as_ref()) })
}

/// The port of a `tcp` or `tls+tcp` endpoint: 1 and `*out`, 0 for another
/// transport. 0 is the wildcard the OS fills in.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_port(
    e: *const weida_nng_endpoint,
    out: *mut u16,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { borrow(e) }?.endpoint {
            Endpoint::Tcp { port, .. } | Endpoint::TlsTcp { port, .. } => {
                // SAFETY: `out` passed `out_ptr`.
                unsafe { write_out(out, port) };
                Ok(1)
            }
            _ => Ok(0),
        }
    })
}

/// The path of an `ipc` endpoint (`Endpoint::ipc_path`); NULL for another
/// transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_ipc_path(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| e.path.as_ref()) })
}

/// The name of an `inproc` endpoint; NULL for another transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_inproc_name(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| e.name.as_ref()) })
}

/// The host a TLS certificate is checked against (`Endpoint::tls_server_name`):
/// the name of a `tls+tcp` endpoint that names a host; NULL for an address
/// literal, the wildcard and every other transport.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_tls_server_name(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    guard_ptr(|| unsafe { text(e, len_out, |e| e.server_name.as_ref()) })
}

/// 1 when the port is the wildcard, so a listening endpoint has to be read
/// back to be useful (`Endpoint::has_wildcard_port`), 0 when it is not.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_has_wildcard_port(
    e: *const weida_nng_endpoint,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(e) }.map_or(0, |e| c_int::from(e.endpoint.has_wildcard_port()))
    })
}

/// 1 when `recv_max_size` means anything on this endpoint: every transport
/// but `inproc` (`Endpoint::enforces_recv_max_size`), 0 when it does not.
///
/// # Safety
///
/// `e` is NULL or a live endpoint.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_enforces_recv_max_size(
    e: *const weida_nng_endpoint,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(e) }.map_or(0, |e| c_int::from(e.endpoint.enforces_recv_max_size()))
    })
}

/// Releases an endpoint. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or a live endpoint, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_endpoint_drop(e: *mut weida_nng_endpoint) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}

/// A string getter of an endpoint: the text the picker selects, with its
/// length; NULL when the picker has none.
///
/// # Safety
///
/// `e` is NULL or a live endpoint; `len_out` is NULL or writable.
unsafe fn text(
    e: *const weida_nng_endpoint,
    len_out: *mut usize,
    pick: impl FnOnce(&weida_nng_endpoint) -> Option<&CText>,
) -> *const c_char {
    // SAFETY: forwarded from this function's contract.
    let Ok(e) = (unsafe { borrow(e) }) else {
        return std::ptr::null();
    };
    // SAFETY: forwarded from this function's contract; the text lives as
    // long as the handle, which `e` keeps alive for this call and the
    // caller's reference for longer.
    unsafe { text_out(pick(&e), len_out) }
}

/// A dialling endpoint of a socket (`Dialer`), made by a `_dial` op or
/// `_dial_nonblocking`.
pub struct weida_nng_dialer {
    dialer: Dialer,
    url: Arc<weida_nng_endpoint>,
}

impl weida_nng_dialer {
    pub(crate) fn new(dialer: Dialer) -> weida_nng_dialer {
        weida_nng_dialer {
            url: Arc::new(weida_nng_endpoint::new(dialer.url().clone())),
            dialer,
        }
    }
}

/// This dialler's id within its socket (`Dialer::id`, `nng_dialer_id`); 0 for
/// NULL.
///
/// # Safety
///
/// `d` is NULL or a live dialler.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_dialer_id(d: *const weida_nng_dialer) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(d) }.map_or(0, |d| d.dialer.id().get())
    })
}

/// The endpoint this dialler dials as text (`Dialer::url`, `NNG_OPT_URL`),
/// valid until the handle is dropped.
///
/// # Safety
///
/// `d` is NULL or a live dialler; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_dialer_url(
    d: *const weida_nng_dialer,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(d) = (unsafe { borrow(d) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives
        // as long as the dialler's own endpoint.
        unsafe { text_out(Some(&d.url.text), len_out) }
    })
}

/// The endpoint this dialler dials as a parsed endpoint (`Dialer::url`), a new
/// handle sharing the dialler's; release it with `weida_nng_endpoint_drop`.
///
/// # Safety
///
/// `d` is NULL or a live dialler; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_dialer_endpoint(
    d: *const weida_nng_dialer,
    out: *mut *mut weida_nng_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let d = unsafe { borrow(d) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::share(Arc::clone(&d.url))) };
        Ok(0)
    })
}

/// Stops dialling and redialling, and closes the pipes this dialler made
/// (`Dialer::close`, `nng_dialer_close`). The handle stays valid until it is
/// dropped.
///
/// # Safety
///
/// `d` is NULL or a live dialler.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_dialer_close(d: *const weida_nng_dialer) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(d) }?.dialer.close();
        Ok(0)
    })
}

/// Releases a dialler. It keeps dialling: only `weida_nng_dialer_close` (or
/// closing the socket) stops it. NULL does nothing.
///
/// # Safety
///
/// `d` is NULL or a live dialler, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_dialer_drop(d: *mut weida_nng_dialer) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(d) }));
}

/// A listening endpoint of a socket (`Listener`), made by a `_listen` op.
pub struct weida_nng_listener {
    listener: Listener,
    url: Arc<weida_nng_endpoint>,
}

impl weida_nng_listener {
    pub(crate) fn new(listener: Listener) -> weida_nng_listener {
        weida_nng_listener {
            url: Arc::new(weida_nng_endpoint::new(listener.url().clone())),
            listener,
        }
    }
}

/// This listener's id within its socket (`Listener::id`, `nng_listener_id`);
/// 0 for NULL.
///
/// # Safety
///
/// `l` is NULL or a live listener.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_listener_id(l: *const weida_nng_listener) -> u32 {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(l) }.map_or(0, |l| l.listener.id().get())
    })
}

/// The endpoint actually listened on as text (`Listener::url`,
/// `NNG_OPT_URL`): the only way to learn the port behind a wildcard. Valid
/// until the handle is dropped.
///
/// # Safety
///
/// `l` is NULL or a live listener; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_listener_url(
    l: *const weida_nng_listener,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(l) = (unsafe { borrow(l) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives
        // as long as the listener's own endpoint.
        unsafe { text_out(Some(&l.url.text), len_out) }
    })
}

/// The endpoint actually listened on as a parsed endpoint (`Listener::url`),
/// a new handle sharing the listener's; release it with
/// `weida_nng_endpoint_drop`.
///
/// # Safety
///
/// `l` is NULL or a live listener; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_listener_endpoint(
    l: *const weida_nng_listener,
    out: *mut *mut weida_nng_endpoint,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let l = unsafe { borrow(l) }?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, weida_c_core::share(Arc::clone(&l.url))) };
        Ok(0)
    })
}

/// Stops accepting and closes the pipes this listener made
/// (`Listener::close`, `nng_listener_close`). The handle stays valid until
/// it is dropped.
///
/// # Safety
///
/// `l` is NULL or a live listener.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_listener_close(l: *const weida_nng_listener) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        unsafe { borrow(l) }?.listener.close();
        Ok(0)
    })
}

/// Releases a listener. It keeps accepting: only `weida_nng_listener_close`
/// (or closing the socket) stops it. NULL does nothing.
///
/// # Safety
///
/// `l` is NULL or a live listener, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nng_listener_drop(l: *mut weida_nng_listener) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(l) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_NNG_EADDRINVAL, WEIDA_NNG_ENOTSUP};
    use crate::machinery::WEIDA_NNG_EINVAL;
    use crate::values::{WEIDA_NNG_HOST_ANY, WEIDA_NNG_HOST_IP, WEIDA_NNG_HOST_NAME};
    use std::ffi::CStr;
    use std::ptr::null_mut;

    fn parse(url: &CStr) -> *mut weida_nng_endpoint {
        let mut e = null_mut();
        // SAFETY: a C string and a writable out-parameter.
        assert_eq!(unsafe { weida_nng_endpoint_parse(url.as_ptr(), &mut e) }, 0);
        e
    }

    fn string(ptr: *const c_char, len: usize) -> Option<String> {
        if ptr.is_null() {
            return None;
        }
        // SAFETY: a getter's non-NULL result is a NUL-terminated string of
        // `len` bytes.
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        Some(String::from_utf8(bytes.to_vec()).expect("UTF-8"))
    }

    fn read(
        e: *const weida_nng_endpoint,
        getter: unsafe extern "C" fn(*const weida_nng_endpoint, *mut usize) -> *const c_char,
    ) -> Option<String> {
        let mut len = 0;
        // SAFETY: a live endpoint and a writable length.
        let ptr = unsafe { getter(e, &mut len) };
        string(ptr, len)
    }

    #[test]
    fn a_tcp_url_reads_back_by_its_parts() {
        let e = parse(c"tcp://127.0.0.1:5555");
        let mut port = 0;
        // SAFETY: a live endpoint and a writable out-parameter.
        unsafe {
            assert_eq!(weida_nng_endpoint_transport(e), WEIDA_NNG_TRANSPORT_TCP);
            assert_eq!(weida_nng_endpoint_host_kind(e), WEIDA_NNG_HOST_IP);
            assert_eq!(weida_nng_endpoint_port(e, &mut port), 1);
            assert_eq!(weida_nng_endpoint_has_wildcard_port(e), 0);
            assert_eq!(weida_nng_endpoint_enforces_recv_max_size(e), 1);
        }
        assert_eq!(port, 5555);
        assert_eq!(
            read(e, weida_nng_endpoint_url).as_deref(),
            Some("tcp://127.0.0.1:5555")
        );
        assert_eq!(
            read(e, weida_nng_endpoint_host).as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(
            read(e, weida_nng_endpoint_transport_name).as_deref(),
            Some("tcp")
        );
        assert_eq!(read(e, weida_nng_endpoint_ipc_path), None);
        assert_eq!(read(e, weida_nng_endpoint_inproc_name), None);
        assert_eq!(read(e, weida_nng_endpoint_tls_server_name), None);
        // SAFETY: a live endpoint, dropped once.
        unsafe { weida_nng_endpoint_drop(e) };
    }

    #[test]
    fn the_other_transports_and_hosts_each_read_back() {
        let tls = parse(c"tls+tcp://example.test:0");
        let any = parse(c"tcp://*:0");
        let ipc = parse(c"ipc:///tmp/weida-nng-c-test");
        let inproc = parse(c"inproc://a-name");
        // SAFETY: live endpoints throughout.
        unsafe {
            assert_eq!(
                weida_nng_endpoint_transport(tls),
                WEIDA_NNG_TRANSPORT_TLS_TCP
            );
            assert_eq!(weida_nng_endpoint_host_kind(tls), WEIDA_NNG_HOST_NAME);
            assert_eq!(weida_nng_endpoint_has_wildcard_port(tls), 1);
            assert_eq!(weida_nng_endpoint_host_kind(any), WEIDA_NNG_HOST_ANY);
            assert_eq!(weida_nng_endpoint_transport(ipc), WEIDA_NNG_TRANSPORT_IPC);
            assert_eq!(weida_nng_endpoint_host_kind(ipc), -1);
            assert_eq!(
                weida_nng_endpoint_transport(inproc),
                WEIDA_NNG_TRANSPORT_INPROC
            );
            assert_eq!(weida_nng_endpoint_enforces_recv_max_size(inproc), 0);
            let mut port = 7;
            assert_eq!(weida_nng_endpoint_port(inproc, &mut port), 0);
            assert_eq!(port, 7, "nothing is written for a transport with no port");
        }
        assert_eq!(
            read(tls, weida_nng_endpoint_tls_server_name).as_deref(),
            Some("example.test")
        );
        assert_eq!(
            read(ipc, weida_nng_endpoint_ipc_path).as_deref(),
            Some("/tmp/weida-nng-c-test")
        );
        assert_eq!(
            read(inproc, weida_nng_endpoint_inproc_name).as_deref(),
            Some("a-name")
        );
        // SAFETY: live endpoints, dropped once.
        unsafe {
            for e in [tls, any, ipc, inproc] {
                weida_nng_endpoint_drop(e);
            }
        }
    }

    #[test]
    fn a_url_the_library_refuses_is_refused_with_nngs_code() {
        let mut e = null_mut();
        let long = std::ffi::CString::new(format!("tcp://{}:1", "a".repeat(200))).expect("no NUL");
        // SAFETY: C strings and a writable out-parameter.
        unsafe {
            assert_eq!(
                weida_nng_endpoint_parse(c"orders".as_ptr(), &mut e),
                -WEIDA_NNG_EADDRINVAL
            );
            assert_eq!(
                weida_nng_endpoint_parse(long.as_ptr(), &mut e),
                -WEIDA_NNG_EADDRINVAL
            );
            assert_eq!(
                weida_nng_endpoint_parse(c"ws://host:80".as_ptr(), &mut e),
                -WEIDA_NNG_ENOTSUP
            );
            assert_eq!(
                weida_nng_endpoint_parse(std::ptr::null(), &mut e),
                -WEIDA_NNG_EINVAL
            );
        }
        assert!(e.is_null());
    }
}
