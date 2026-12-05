//! `weida_zmq_socket_options_set` and `_set_bytes`: the option table's
//! honoured rows set by libzmq's own name, in libzmq's own units, beside the
//! typed setters of `options` (docs/c/zmq.md, "Options").

use std::ffi::{c_char, c_int};
use std::time::Duration;

use weida_c_core::cstr;
use weida_c_core::value::{optional_bytes, try_update};
use weida_zmq_rs::optiontable::{Verdict, option};
use weida_zmq_rs::{CurvePublicKey, CurveSecretKey, Error, RoutingId, SocketOptions};

use crate::error::fail;
use crate::options::weida_zmq_socket_options;

/// How the generic setter takes a row.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// An integer or boolean: `weida_zmq_socket_options_set`.
    Int,
    /// Bytes or text: `weida_zmq_socket_options_set_bytes`.
    Bytes,
    /// Honoured on the context, not on a socket's options.
    Context(&'static str),
    /// Honoured by a method of the socket, not by its options.
    Method(&'static str),
}

/// What kind of value the honoured row `name` is set with.
fn kind(name: &str) -> Option<Kind> {
    Some(match name {
        "ZMQ_SNDHWM"
        | "ZMQ_RCVHWM"
        | "ZMQ_MAXMSGSIZE"
        | "ZMQ_SNDTIMEO"
        | "ZMQ_RCVTIMEO"
        | "ZMQ_RECONNECT_IVL"
        | "ZMQ_RECONNECT_IVL_MAX"
        | "ZMQ_HANDSHAKE_IVL"
        | "ZMQ_CONNECT_TIMEOUT"
        | "ZMQ_IMMEDIATE"
        | "ZMQ_BACKLOG"
        | "ZMQ_HEARTBEAT_IVL"
        | "ZMQ_HEARTBEAT_TIMEOUT"
        | "ZMQ_HEARTBEAT_TTL"
        | "ZMQ_TCP_KEEPALIVE"
        | "ZMQ_TCP_KEEPALIVE_IDLE"
        | "ZMQ_TCP_KEEPALIVE_CNT"
        | "ZMQ_TCP_KEEPALIVE_INTVL"
        | "ZMQ_ROUTER_MANDATORY"
        | "ZMQ_ROUTER_HANDOVER"
        | "ZMQ_PROBE_ROUTER"
        | "ZMQ_REQ_CORRELATE"
        | "ZMQ_REQ_RELAXED"
        | "ZMQ_XPUB_VERBOSE"
        | "ZMQ_XPUB_VERBOSER"
        | "ZMQ_XPUB_MANUAL"
        | "ZMQ_PLAIN_SERVER"
        | "ZMQ_CURVE_SERVER"
        | "ZMQ_ZAP_ENFORCE_DOMAIN" => Kind::Int,
        "ZMQ_ROUTING_ID"
        | "ZMQ_IDENTITY"
        | "ZMQ_XPUB_WELCOME_MSG"
        | "ZMQ_PLAIN_USERNAME"
        | "ZMQ_PLAIN_PASSWORD"
        | "ZMQ_CURVE_PUBLICKEY"
        | "ZMQ_CURVE_SECRETKEY"
        | "ZMQ_CURVE_SERVERKEY"
        | "ZMQ_ZAP_DOMAIN" => Kind::Bytes,
        "ZMQ_MAX_SOCKETS" => Kind::Context("weida_zmq_context_config_set_max_sockets"),
        "ZMQ_LINGER" => Kind::Context("weida_zmq_context_config_set_close_budget_ms"),
        "ZMQ_SUBSCRIBE" => Kind::Method("weida_zmq_<sub|xsub>_socket_subscribe"),
        "ZMQ_UNSUBSCRIBE" => Kind::Method("weida_zmq_<sub|xsub>_socket_unsubscribe"),
        _ => return None,
    })
}

fn invalid(message: String) -> c_int {
    fail(Error::EINVAL(message.into()))
}

/// The row `name` as the generic setters see it: its kind, or the failure
/// the table gives (a refusal, an unknown name).
fn resolve(name: &str) -> Result<Kind, c_int> {
    let Some(row) = option(name) else {
        return Err(invalid(format!(
            "{name} is not an option this library records; the table is weida_zmq_option_*"
        )));
    };
    if let Verdict::Refused(_) = row.verdict {
        return Err(fail(row.refusal().expect("a refused option refuses")));
    }
    kind(name).ok_or_else(|| {
        invalid(format!(
            "{name} is honoured but has no generic setter: this is a gap of the library"
        ))
    })
}

/// A boolean as `zmq_setsockopt` takes it: 0 or 1.
fn flag(name: &str, value: i64) -> Result<bool, c_int> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid(format!("{name} takes 0 or 1, not {value}"))),
    }
}

/// A non-negative number.
fn unsigned(name: &str, value: i64) -> Result<u64, c_int> {
    u64::try_from(value)
        .map_err(|_| invalid(format!("{name} takes a value of 0 or more, not {value}")))
}

/// A duration in milliseconds where libzmq's -1 is "none".
fn minus_one_is_none(name: &str, value: i64) -> Result<Option<Duration>, c_int> {
    match value {
        -1 => Ok(None),
        v if v >= 0 => Ok(Some(Duration::from_millis(v as u64))),
        v => Err(invalid(format!("{name} takes -1 or 0 and more, not {v}"))),
    }
}

/// A duration in milliseconds where libzmq's 0 is "none".
fn zero_is_none(name: &str, value: i64) -> Result<Option<Duration>, c_int> {
    Ok(match unsigned(name, value)? {
        0 => None,
        v => Some(Duration::from_millis(v)),
    })
}

/// Whole seconds where libzmq's -1 is "the OS's own".
fn seconds(name: &str, value: i64) -> Result<Option<Duration>, c_int> {
    match value {
        -1 => Ok(None),
        v if v >= 0 => Ok(Some(Duration::from_secs(v as u64))),
        v => Err(invalid(format!("{name} takes -1 or 0 and more, not {v}"))),
    }
}

fn count(name: &str, value: i64) -> Result<usize, c_int> {
    Ok(weida_c_core::value::count(unsigned(name, value)?))
}

/// Sets the integer row `name` to `value` in libzmq's unit.
fn apply_int(v: &mut SocketOptions, name: &str, value: i64) -> Result<(), c_int> {
    match name {
        "ZMQ_SNDHWM" => v.pipe.outgoing.hwm = count(name, value)?,
        "ZMQ_RCVHWM" => v.pipe.incoming.hwm = count(name, value)?,
        "ZMQ_MAXMSGSIZE" => v.max_message_size = unsigned(name, value)?,
        "ZMQ_SNDTIMEO" => v.send_timeout = minus_one_is_none(name, value)?,
        "ZMQ_RCVTIMEO" => v.recv_timeout = minus_one_is_none(name, value)?,
        "ZMQ_RECONNECT_IVL" => v.reconnect_ivl = minus_one_is_none(name, value)?,
        "ZMQ_RECONNECT_IVL_MAX" => v.reconnect_ivl_max = zero_is_none(name, value)?,
        "ZMQ_HANDSHAKE_IVL" => v.handshake_ivl = zero_is_none(name, value)?,
        "ZMQ_CONNECT_TIMEOUT" => v.connect_timeout = zero_is_none(name, value)?,
        "ZMQ_HEARTBEAT_IVL" => v.heartbeat_ivl = zero_is_none(name, value)?,
        "ZMQ_HEARTBEAT_TIMEOUT" => v.heartbeat_timeout = zero_is_none(name, value)?,
        "ZMQ_HEARTBEAT_TTL" => v.heartbeat_ttl = zero_is_none(name, value)?,
        "ZMQ_IMMEDIATE" => v.immediate = flag(name, value)?,
        "ZMQ_BACKLOG" => {
            v.backlog = u32::try_from(unsigned(name, value)?)
                .map_err(|_| invalid(format!("{name} takes at most {}", u32::MAX)))?;
        }
        "ZMQ_TCP_KEEPALIVE" => {
            v.tcp_keepalive = match value {
                -1 => None,
                0 => Some(false),
                1 => Some(true),
                _ => return Err(invalid(format!("{name} takes -1, 0 or 1, not {value}"))),
            };
        }
        "ZMQ_TCP_KEEPALIVE_IDLE" => v.tcp_keepalive_idle = seconds(name, value)?,
        "ZMQ_TCP_KEEPALIVE_INTVL" => v.tcp_keepalive_intvl = seconds(name, value)?,
        "ZMQ_TCP_KEEPALIVE_CNT" => {
            v.tcp_keepalive_cnt = match value {
                -1 => None,
                v if v >= 0 => Some(
                    u32::try_from(v)
                        .map_err(|_| invalid(format!("{name} takes at most {}", u32::MAX)))?,
                ),
                v => return Err(invalid(format!("{name} takes -1 or 0 and more, not {v}"))),
            };
        }
        "ZMQ_ROUTER_MANDATORY" => v.router_mandatory = flag(name, value)?,
        "ZMQ_ROUTER_HANDOVER" => v.router_handover = flag(name, value)?,
        "ZMQ_PROBE_ROUTER" => v.probe_router = flag(name, value)?,
        "ZMQ_REQ_CORRELATE" => v.req_correlate = flag(name, value)?,
        "ZMQ_REQ_RELAXED" => v.req_relaxed = flag(name, value)?,
        "ZMQ_XPUB_VERBOSE" => v.xpub_verbose = flag(name, value)?,
        "ZMQ_XPUB_VERBOSER" => v.xpub_verboser = flag(name, value)?,
        "ZMQ_XPUB_MANUAL" => v.xpub_manual = flag(name, value)?,
        "ZMQ_PLAIN_SERVER" => v.plain_server = flag(name, value)?,
        "ZMQ_CURVE_SERVER" => v.curve_server = flag(name, value)?,
        "ZMQ_ZAP_ENFORCE_DOMAIN" => v.zap_enforce_domain = flag(name, value)?,
        _ => unreachable!("{name} is not an integer row"),
    }
    Ok(())
}

fn text(name: &str, bytes: Vec<u8>) -> Result<String, c_int> {
    String::from_utf8(bytes).map_err(|_| invalid(format!("{name} takes text that is UTF-8")))
}

/// Sets the byte row `name`; `None` is NULL with a length of 0.
fn apply_bytes(v: &mut SocketOptions, name: &str, value: Option<Vec<u8>>) -> Result<(), c_int> {
    match name {
        "ZMQ_ROUTING_ID" | "ZMQ_IDENTITY" => {
            v.routing_id = value.map(|b| RoutingId::new(b).map_err(fail)).transpose()?;
        }
        "ZMQ_XPUB_WELCOME_MSG" => v.xpub_welcome_msg = value,
        "ZMQ_PLAIN_USERNAME" => v.plain_username = value.map(|b| text(name, b)).transpose()?,
        "ZMQ_PLAIN_PASSWORD" => v.plain_password = value.map(|b| text(name, b)).transpose()?,
        "ZMQ_ZAP_DOMAIN" => v.zap_domain = value.map_or(Ok(String::new()), |b| text(name, b))?,
        "ZMQ_CURVE_PUBLICKEY" => {
            v.curve_publickey = value
                .map(|b| CurvePublicKey::parse(&b).map_err(fail))
                .transpose()?;
        }
        "ZMQ_CURVE_SECRETKEY" => {
            v.curve_secretkey = value
                .map(|b| CurveSecretKey::parse(&b).map_err(fail))
                .transpose()?;
        }
        "ZMQ_CURVE_SERVERKEY" => {
            v.curve_serverkey = value
                .map(|b| CurvePublicKey::parse(&b).map_err(fail))
                .transpose()?;
        }
        _ => unreachable!("{name} is not a byte row"),
    }
    Ok(())
}

/// Sets an option of the option table by libzmq's name, as `zmq_setsockopt`
/// sets an integer or boolean option, in libzmq's own unit (milliseconds,
/// except `ZMQ_TCP_KEEPALIVE_IDLE` and `_INTVL`, which are seconds; a
/// boolean is 0 or 1; `-1` or `0` is "none" exactly where libzmq says so).
/// It lands on the same field as the typed setter of that option, and a
/// second call replaces the first.
///
/// The answer is the table's: a refused row (`weida_zmq_option_refusal`) and
/// a name the table does not have are `-WEIDA_ZMQ_EINVALID_VALUE` with the
/// reason; so is a row that takes bytes (`weida_zmq_socket_options_set_bytes`),
/// one that is set on the context (`ZMQ_MAX_SOCKETS`, `ZMQ_LINGER`:
/// `weida_zmq_context_config_set_*`) and one that is a method of the socket
/// (`ZMQ_SUBSCRIBE`, `ZMQ_UNSUBSCRIBE`), each naming where it goes. A value
/// outside the option's range is `-WEIDA_ZMQ_EINVALID_VALUE`, and the options
/// are left as they were.
///
/// # Safety
///
/// `o` is NULL or live options; `name` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set(
    o: *const weida_zmq_socket_options,
    name: *const c_char,
    value: i64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let name = match unsafe { cstr(name) } {
        Ok(name) => name,
        Err(code) => return code,
    };
    match resolve(name) {
        Ok(Kind::Int) => {}
        Ok(Kind::Bytes) => {
            return invalid(format!(
                "{name} takes bytes: use weida_zmq_socket_options_set_bytes"
            ));
        }
        Ok(Kind::Context(setter)) => {
            return invalid(format!("{name} is a context option: use {setter}"));
        }
        Ok(Kind::Method(method)) => {
            return invalid(format!("{name} is a method of the socket: use {method}"));
        }
        Err(code) => return code,
    }
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(o, |v| apply_int(v, name, value)) }
}

/// Sets a byte-valued option of the option table by libzmq's name, as
/// `zmq_setsockopt` sets a binary or string option: `ZMQ_ROUTING_ID` (and its
/// old name `ZMQ_IDENTITY`), `ZMQ_XPUB_WELCOME_MSG`, `ZMQ_PLAIN_USERNAME`,
/// `ZMQ_PLAIN_PASSWORD`, `ZMQ_ZAP_DOMAIN` (text, UTF-8) and
/// `ZMQ_CURVE_PUBLICKEY`, `_SECRETKEY`, `_SERVERKEY` (32 octets or 40
/// characters of Z85). NULL with a length of 0 is none (for `ZMQ_ZAP_DOMAIN`
/// the empty domain). The value is validated as the typed setter validates it
/// and the options are left as they were when it is refused. Answers as
/// `weida_zmq_socket_options_set` does for a row that is refused, unknown or
/// of another kind.
///
/// # Safety
///
/// `o` is NULL or live options; `name` is NULL or a NUL-terminated string;
/// `data` is NULL or points to `len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_zmq_socket_options_set_bytes(
    o: *const weida_zmq_socket_options,
    name: *const c_char,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    let name = match unsafe { cstr(name) } {
        Ok(name) => name,
        Err(code) => return code,
    };
    match resolve(name) {
        Ok(Kind::Bytes) => {}
        Ok(Kind::Int) => {
            return invalid(format!(
                "{name} takes an integer: use weida_zmq_socket_options_set"
            ));
        }
        Ok(Kind::Context(setter)) => {
            return invalid(format!("{name} is a context option: use {setter}"));
        }
        Ok(Kind::Method(method)) => {
            return invalid(format!("{name} is a method of the socket: use {method}"));
        }
        Err(code) => return code,
    }
    // SAFETY: forwarded from this function's contract.
    let value = match unsafe { optional_bytes(data, len) } {
        Ok(value) => value,
        Err(code) => return code,
    };
    // SAFETY: forwarded from this function's contract.
    unsafe { try_update(o, |v| apply_bytes(v, name, value)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_ZMQ_EINVALID_VALUE;
    use crate::machinery::WEIDA_ZMQ_EINVAL;
    use crate::options::{weida_zmq_socket_options_drop, weida_zmq_socket_options_new};
    use std::ffi::{CStr, CString};
    use std::ptr::{null, null_mut};
    use weida_c_core::value::Builder;
    use weida_zmq_rs::optiontable::OPTIONS;

    struct Options(*mut weida_zmq_socket_options);

    impl Options {
        fn new() -> Options {
            let mut o = null_mut();
            // SAFETY: a writable out-parameter.
            assert_eq!(unsafe { weida_zmq_socket_options_new(&mut o) }, 0);
            Options(o)
        }

        fn get(&self) -> SocketOptions {
            // SAFETY: a live handle.
            unsafe { weida_c_core::borrow(self.0) }.expect("live").get()
        }

        fn set(&self, name: &str, value: i64) -> c_int {
            let name = CString::new(name).expect("no NUL");
            // SAFETY: live options and a C string.
            unsafe { weida_zmq_socket_options_set(self.0, name.as_ptr(), value) }
        }

        fn set_bytes(&self, name: &str, value: Option<&[u8]>) -> c_int {
            let name = CString::new(name).expect("no NUL");
            let (data, len) = value.map_or((null(), 0), |v| (v.as_ptr(), v.len()));
            // SAFETY: live options, a C string and readable bytes.
            unsafe { weida_zmq_socket_options_set_bytes(self.0, name.as_ptr(), data, len) }
        }
    }

    impl Drop for Options {
        fn drop(&mut self) {
            // SAFETY: live options, dropped once.
            unsafe { weida_zmq_socket_options_drop(self.0) };
        }
    }

    fn message() -> String {
        // SAFETY: the record of this thread, NUL-terminated or NULL.
        let text = unsafe { crate::machinery::weida_zmq_last_error_message() };
        assert!(!text.is_null());
        // SAFETY: just checked, and valid until the next call of this thread.
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn an_integer_row_lands_on_the_field_of_its_typed_setter_in_libzmqs_unit() {
        let o = Options::new();
        assert_eq!(o.set("ZMQ_SNDHWM", 7), 0);
        assert_eq!(o.set("ZMQ_RCVHWM", 9), 0);
        assert_eq!(o.set("ZMQ_SNDTIMEO", 50), 0);
        assert_eq!(o.set("ZMQ_RCVTIMEO", 30), 0);
        assert_eq!(o.set("ZMQ_ROUTER_MANDATORY", 1), 0);
        assert_eq!(o.set("ZMQ_TCP_KEEPALIVE", 1), 0);
        assert_eq!(o.set("ZMQ_TCP_KEEPALIVE_IDLE", 60), 0);
        assert_eq!(o.set("ZMQ_TCP_KEEPALIVE_CNT", 4), 0);
        assert_eq!(o.set("ZMQ_BACKLOG", 12), 0);
        assert_eq!(o.set("ZMQ_MAXMSGSIZE", 4096), 0);
        let v = o.get();
        assert_eq!(v.pipe.outgoing.hwm, 7);
        assert_eq!(v.pipe.incoming.hwm, 9);
        assert_eq!(v.send_timeout, Some(Duration::from_millis(50)));
        assert_eq!(v.recv_timeout, Some(Duration::from_millis(30)));
        assert!(v.router_mandatory);
        assert_eq!(v.tcp_keepalive, Some(true));
        assert_eq!(v.tcp_keepalive_idle, Some(Duration::from_secs(60)));
        assert_eq!(v.tcp_keepalive_cnt, Some(4));
        assert_eq!(v.backlog, 12);
        assert_eq!(v.max_message_size, 4096);

        // The second value replaces the first; -1 and 0 are "none" where
        // libzmq says so.
        assert_eq!(o.set("ZMQ_SNDTIMEO", -1), 0);
        assert_eq!(o.set("ZMQ_HEARTBEAT_IVL", 250), 0);
        assert_eq!(o.set("ZMQ_HEARTBEAT_IVL", 0), 0);
        assert_eq!(o.set("ZMQ_RECONNECT_IVL", -1), 0);
        assert_eq!(o.set("ZMQ_TCP_KEEPALIVE", -1), 0);
        let v = o.get();
        assert_eq!(v.send_timeout, None);
        assert_eq!(v.heartbeat_ivl, None);
        assert_eq!(v.reconnect_ivl, None);
        assert_eq!(v.tcp_keepalive, None);
    }

    #[test]
    fn a_value_outside_the_options_range_is_refused_and_changes_nothing() {
        let o = Options::new();
        let before = o.get();
        for (name, value) in [
            ("ZMQ_IMMEDIATE", 2),
            ("ZMQ_ROUTER_MANDATORY", -1),
            ("ZMQ_SNDHWM", -1),
            ("ZMQ_SNDTIMEO", -2),
            ("ZMQ_HEARTBEAT_IVL", -1),
            ("ZMQ_TCP_KEEPALIVE", 2),
            ("ZMQ_TCP_KEEPALIVE_IDLE", -2),
            ("ZMQ_BACKLOG", i64::from(u32::MAX) + 1),
            ("ZMQ_TCP_KEEPALIVE_CNT", i64::MAX),
        ] {
            assert_eq!(
                o.set(name, value),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "{name} {value}"
            );
            assert!(message().contains(name), "{}", message());
        }
        assert_eq!(format!("{before:?}"), format!("{:?}", o.get()));
    }

    #[test]
    fn a_byte_row_lands_validated_and_none_is_null_with_no_length() {
        let o = Options::new();
        assert_eq!(o.set_bytes("ZMQ_ROUTING_ID", Some(b"worker-1")), 0);
        assert_eq!(o.set_bytes("ZMQ_PLAIN_USERNAME", Some(b"admin")), 0);
        assert_eq!(o.set_bytes("ZMQ_PLAIN_PASSWORD", Some(b"secret")), 0);
        assert_eq!(o.set_bytes("ZMQ_ZAP_DOMAIN", Some(b"global")), 0);
        assert_eq!(o.set_bytes("ZMQ_XPUB_WELCOME_MSG", Some(b"hello")), 0);
        let v = o.get();
        assert_eq!(
            v.routing_id.as_ref().map(|id| id.as_bytes()),
            Some(&b"worker-1"[..])
        );
        assert_eq!(v.plain_username.as_deref(), Some("admin"));
        assert_eq!(v.plain_password.as_deref(), Some("secret"));
        assert_eq!(v.zap_domain, "global");
        assert_eq!(v.xpub_welcome_msg.as_deref(), Some(&b"hello"[..]));

        // The old name is the same row; NULL clears.
        assert_eq!(o.set_bytes("ZMQ_IDENTITY", Some(b"other")), 0);
        assert_eq!(
            o.get().routing_id.as_ref().map(|id| id.as_bytes()),
            Some(&b"other"[..])
        );
        assert_eq!(o.set_bytes("ZMQ_IDENTITY", None), 0);
        assert!(o.get().routing_id.is_none());
        assert_eq!(o.set_bytes("ZMQ_ZAP_DOMAIN", None), 0);
        assert_eq!(o.get().zap_domain, "");

        // A key of either form; anything else is the library's refusal and
        // leaves the value alone.
        let z85 = [b'0'; 40];
        assert_eq!(o.set_bytes("ZMQ_CURVE_SERVERKEY", Some(&z85)), 0);
        assert!(o.get().curve_serverkey.is_some());
        assert_eq!(
            o.set_bytes("ZMQ_CURVE_SERVERKEY", Some(b"short")),
            -WEIDA_ZMQ_EINVALID_VALUE
        );
        assert!(
            o.get().curve_serverkey.is_some(),
            "a refused key changes nothing"
        );
        assert_eq!(o.set_bytes("ZMQ_CURVE_SECRETKEY", Some(&[7u8; 32])), 0);
        assert!(o.get().curve_secretkey.is_some());
        assert_eq!(
            o.set_bytes("ZMQ_ROUTING_ID", Some(b"\0zero")),
            -WEIDA_ZMQ_EINVALID_VALUE
        );
        assert_eq!(
            o.set_bytes("ZMQ_PLAIN_USERNAME", Some(&[0xff])),
            -WEIDA_ZMQ_EINVALID_VALUE
        );
    }

    #[test]
    fn a_refused_row_answers_with_its_refusal_and_an_unknown_name_with_the_table() {
        let o = Options::new();
        let refused = OPTIONS
            .iter()
            .filter(|row| matches!(row.verdict, Verdict::Refused(_)))
            .collect::<Vec<_>>();
        assert!(!refused.is_empty());
        for row in refused {
            let expected = row.refusal().expect("refused").to_string();
            assert_eq!(
                o.set(row.name, 1),
                -WEIDA_ZMQ_EINVALID_VALUE,
                "{}",
                row.name
            );
            assert_eq!(message(), expected, "{}", row.name);
            assert_eq!(o.set_bytes(row.name, Some(b"x")), -WEIDA_ZMQ_EINVALID_VALUE);
            assert_eq!(message(), expected, "{}", row.name);
        }
        assert_eq!(o.set("ZMQ_NO_SUCH_OPTION", 1), -WEIDA_ZMQ_EINVALID_VALUE);
        assert!(message().contains("ZMQ_NO_SUCH_OPTION"));
        assert_eq!(o.set_bytes("zmq_sndhwm", None), -WEIDA_ZMQ_EINVALID_VALUE);
    }

    #[test]
    fn a_row_of_another_kind_says_where_it_goes() {
        let o = Options::new();
        assert_eq!(
            o.set_bytes("ZMQ_SNDHWM", Some(b"1")),
            -WEIDA_ZMQ_EINVALID_VALUE
        );
        assert!(
            message().contains("weida_zmq_socket_options_set"),
            "{}",
            message()
        );
        assert_eq!(o.set("ZMQ_ROUTING_ID", 1), -WEIDA_ZMQ_EINVALID_VALUE);
        assert!(message().contains("set_bytes"), "{}", message());
        assert_eq!(o.set("ZMQ_LINGER", 0), -WEIDA_ZMQ_EINVALID_VALUE);
        assert!(message().contains("weida_zmq_context_config_set_close_budget_ms"));
        assert_eq!(o.set("ZMQ_MAX_SOCKETS", 10), -WEIDA_ZMQ_EINVALID_VALUE);
        assert!(message().contains("weida_zmq_context_config_set_max_sockets"));
        assert_eq!(
            o.set_bytes("ZMQ_SUBSCRIBE", Some(b"x")),
            -WEIDA_ZMQ_EINVALID_VALUE
        );
        assert!(message().contains("subscribe"), "{}", message());
    }

    #[test]
    fn every_honoured_row_of_the_table_has_a_generic_setter_or_says_where_it_goes() {
        let o = Options::new();
        for row in OPTIONS
            .iter()
            .filter(|row| matches!(row.verdict, Verdict::Honoured(_)))
        {
            let kind = kind(row.name);
            assert!(kind.is_some(), "{} is honoured and unclassified", row.name);
            match kind.expect("some") {
                Kind::Int => assert_eq!(o.set(row.name, 1), 0, "{}", row.name),
                Kind::Bytes => {
                    assert_eq!(resolve(row.name), Ok(Kind::Bytes), "{}", row.name);
                }
                Kind::Context(_) | Kind::Method(_) => {}
            }
        }
    }

    #[test]
    fn nulls_are_the_abis_own_refusal() {
        let o = Options::new();
        // SAFETY: NULL arguments are what is under test.
        unsafe {
            assert_eq!(
                weida_zmq_socket_options_set(o.0, null(), 1),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_socket_options_set(null(), c"ZMQ_SNDHWM".as_ptr(), 1),
                -WEIDA_ZMQ_EINVAL
            );
            assert_eq!(
                weida_zmq_socket_options_set_bytes(o.0, c"ZMQ_ROUTING_ID".as_ptr(), null(), 3),
                -WEIDA_ZMQ_EINVAL
            );
        }
    }
}
