//! What a connection is configured with: `ConnectionOptions` and its
//! credential forms as one builder (docs/c/nats.md, "Options"; R7).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::value::{Builder, count, create, ms, optional_str, update};
use weida_c_core::{borrow, cstr, guard, guard_or, guard_void, release};
use weida_nats_rs::Error;
use weida_nats_rs::options::{ConnectionOptions, Credentials, Signer};

use crate::error::{configuration, fail};
use crate::values::{
    WEIDA_NATS_CREDENTIALS_JWT, WEIDA_NATS_CREDENTIALS_NKEY, WEIDA_NATS_CREDENTIALS_NONE,
    WEIDA_NATS_CREDENTIALS_TOKEN, WEIDA_NATS_CREDENTIALS_USER_PASSWORD,
};

/// The credential form under construction. `Credentials::Jwt` and
/// `Credentials::Nkey` hold a `Signer`, which is the application's answer to
/// a nonce; here the form only says whether one is wanted, and the connect
/// makes it from the nonce queue it is given (docs/c/nats.md, "The nonce
/// queue").
#[derive(Clone)]
pub(crate) enum Cred {
    None,
    Token(String),
    UserPassword { user: String, password: String },
    Jwt { jwt: String, signed: bool },
    Nkey,
}

/// The value of a `weida_nats_connection_options`: the Rust options and the
/// credential form beside them. Public only because the builder impl names
/// it; the module is private.
#[derive(Clone)]
pub struct Settings {
    pub(crate) options: ConnectionOptions,
    pub(crate) credentials: Cred,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            options: ConnectionOptions::new(),
            credentials: Cred::None,
        }
    }
}

/// The largest capacity of a bounded channel (`usize::MAX >> 3`): a queue
/// asked for above it cannot be built, so it is refused as configuration
/// rather than reaching a channel that panics.
pub(crate) const MAX_QUEUE: usize = usize::MAX >> 3;

impl Settings {
    /// Refuses a queue length no channel can hold (`subscription_queue`,
    /// `outgoing_queue`), naming the option.
    pub(crate) fn check_queues(&self) -> Result<(), Error> {
        for (name, length) in [
            ("subscription_queue", self.options.subscription_queue),
            ("outgoing_queue", self.options.outgoing_queue),
        ] {
            if length > MAX_QUEUE {
                return Err(configuration(format!(
                    "{name} must be at most {MAX_QUEUE}, and is {length}: a queue of that length cannot be built"
                )));
            }
        }
        Ok(())
    }
}

impl Settings {
    /// The Rust options a connect runs with: the credential form made whole
    /// with `signer`, which is the connect's nonce queue. A form that needs a
    /// signer and got none, and a signer that nothing uses, are refused as
    /// `Error::Configuration`: the second is a queue that would never be
    /// asked, which is a mistake worth a name.
    pub(crate) fn into_options(self, signer: Option<Signer>) -> Result<ConnectionOptions, Error> {
        self.check_queues()?;
        let Settings {
            mut options,
            credentials,
        } = self;
        let needs_signer = matches!(credentials, Cred::Nkey | Cred::Jwt { signed: true, .. });
        if needs_signer && signer.is_none() {
            return Err(configuration(
                "these credentials sign the server's nonce: connect with a nonce queue",
            ));
        }
        if !needs_signer && signer.is_some() {
            return Err(configuration(
                "a nonce queue was given and these credentials sign nothing",
            ));
        }
        options.credentials = match credentials {
            Cred::None => Credentials::None,
            Cred::Token(token) => Credentials::Token(token),
            Cred::UserPassword { user, password } => Credentials::UserPassword { user, password },
            Cred::Jwt { jwt, signed } => Credentials::Jwt {
                jwt,
                signer: if signed { signer } else { None },
            },
            Cred::Nkey => match signer {
                Some(signer) => Credentials::Nkey(signer),
                None => unreachable!("an NKey needs a signer, checked above"),
            },
        };
        Ok(options)
    }
}

/// What a connection is configured with (`ConnectionOptions`) under
/// construction: one setter per field, and the credential form. A connect
/// copies it, validates it (`ConnectionOptions::validate`) and reports a
/// refusal as its op's failure, `-WEIDA_NATS_ECONFIGURATION`.
pub struct weida_nats_connection_options {
    value: Mutex<Settings>,
}

impl Builder for weida_nats_connection_options {
    type Value = Settings;
    fn cell(&self) -> &Mutex<Settings> {
        &self.value
    }
}

/// Creates options with the library's defaults (`ConnectionOptions::new`):
/// no credentials, headers and no-responders claimed, no TLS insisted on,
/// every bound at its `WEIDA_NATS_DEFAULT_*`. Release the result with
/// `weida_nats_connection_options_drop`.
///
/// # Safety
///
/// `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_new(
    out: *mut *mut weida_nats_connection_options,
) -> c_int {
    create(
        out,
        weida_nats_connection_options {
            value: Mutex::new(Settings::default()),
        },
    )
}

/// Sets `name` (`CONNECT.name`), the client name for the server's
/// monitoring and logs; NULL clears it.
///
/// # Safety
///
/// `o` is NULL or live options; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_name(
    o: *const weida_nats_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.options.name = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `echo` (`CONNECT.echo`): 0 asks the server not to send this
/// connection its own publications, any positive value asks for them, a
/// negative value sends nothing (the default). Only sent where the server's
/// `INFO.proto` is at least 1.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_echo(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe {
        update(o, |x| {
            x.options.echo = if v < 0 { None } else { Some(v != 0) };
        })
    }
}

/// Sets `tls_server_name`: the name to validate the server certificate
/// against and to put in SNI, used by `weida_nats_connection_connect_tls`
/// when the TLS terms carry no name of their own; NULL clears it (the host
/// that was dialled).
///
/// # Safety
///
/// `o` is NULL or live options; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_tls_server_name(
    o: *const weida_nats_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { optional_str(v) }?;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.options.tls_server_name = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets `inbox_prefix`: the prefix every reply inbox sits under. It must
/// end in a dot and be a subject prefix; validation refuses anything else.
///
/// # Safety
///
/// `o` is NULL or live options; `v` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_inbox_prefix(
    o: *const weida_nats_connection_options,
    v: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let v = unsafe { cstr(v) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.options.inbox_prefix = v) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the credential form to none (`Credentials::None`), the default. A
/// connect refuses a server whose `INFO` says `auth_required` with these.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_credentials_none(
    o: *const weida_nats_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.credentials = Cred::None) }
}

/// Sets the credential form to a token (`Credentials::Token`,
/// `CONNECT.auth_token`), replacing any other form.
///
/// # Safety
///
/// `o` is NULL or live options; `token` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_credentials_token(
    o: *const weida_nats_connection_options,
    token: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let token = unsafe { cstr(token) }?.to_owned();
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.credentials = Cred::Token(token)) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the credential form to a user and a password
/// (`Credentials::UserPassword`, `CONNECT.user` and `CONNECT.pass`),
/// replacing any other form. They travel in the clear unless TLS is
/// underneath: see `weida_nats_connection_options_set_require_tls`.
///
/// # Safety
///
/// `o` is NULL or live options; `user` and `password` are NULL or
/// NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_credentials_user_password(
    o: *const weida_nats_connection_options,
    user: *const c_char,
    password: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let (user, password) = unsafe { (cstr(user)?.to_owned(), cstr(password)?.to_owned()) };
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.credentials = Cred::UserPassword { user, password }) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the credential form to a user JWT (`Credentials::Jwt`,
/// `CONNECT.jwt`) as a credentials file carries it, replacing any other
/// form. With `signed_nonce` non-zero the connect answers the server's nonce
/// through the nonce queue it is given (the `Signer`); with 0 there is no
/// signer, and a server that sends a nonce fails the connect with
/// `-WEIDA_NATS_ESIGNATURE`.
///
/// # Safety
///
/// `o` is NULL or live options; `jwt` is NULL or a NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_credentials_jwt(
    o: *const weida_nats_connection_options,
    jwt: *const c_char,
    signed_nonce: c_int,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let jwt = unsafe { cstr(jwt) }?.to_owned();
        let signed = signed_nonce != 0;
        // SAFETY: forwarded from this function's contract.
        match unsafe { update(o, |x| x.credentials = Cred::Jwt { jwt, signed }) } {
            0 => Ok(0),
            code => Err(code),
        }
    })
}

/// Sets the credential form to an NKey (`Credentials::Nkey`,
/// `CONNECT.nkey` and `CONNECT.sig`), replacing any other form. The signing
/// is the application's: the connect hands the server's nonce to the nonce
/// queue it is given, and the application answers with the signature and
/// the public key. A connect with this form and no queue is
/// `-WEIDA_NATS_ECONFIGURATION`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_credentials_nkey(
    o: *const weida_nats_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.credentials = Cred::Nkey) }
}

/// Which credential form is set (`Credentials::name`, `is_some`): a
/// `WEIDA_NATS_CREDENTIALS_*` constant, `WEIDA_NATS_CREDENTIALS_NONE` for no
/// credentials; -1 for NULL.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_credentials_kind(
    o: *const weida_nats_connection_options,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(o) }.map_or(-1, |o| match o.get().credentials {
            Cred::None => WEIDA_NATS_CREDENTIALS_NONE,
            Cred::Token(_) => WEIDA_NATS_CREDENTIALS_TOKEN,
            Cred::UserPassword { .. } => WEIDA_NATS_CREDENTIALS_USER_PASSWORD,
            Cred::Jwt { .. } => WEIDA_NATS_CREDENTIALS_JWT,
            Cred::Nkey => WEIDA_NATS_CREDENTIALS_NKEY,
        })
    })
}

/// `CONNECT.verbose`: `+OK` acknowledgements; 0 is false, any other value
/// true. False by default.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_verbose(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.verbose = v != 0) }
}

/// `CONNECT.pedantic`: additional strict format checking; 0 is false, any
/// other value true.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_pedantic(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.pedantic = v != 0) }
}

/// Whether to claim `CONNECT.headers` where the server advertises them; 0 is
/// false, any other value true. True by default.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_headers(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.headers = v != 0) }
}

/// Whether to claim `CONNECT.no_responders` where headers were negotiated; 0
/// is false, any other value true. True by default; validation refuses it
/// with `headers` false.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_no_responders(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.no_responders = v != 0) }
}

/// Whether to insist on TLS even where `INFO.tls_required` is not set
/// (`CONNECT.tls_required`); 0 is false, any other value true.
/// `weida_nats_connection_connect` with it set is
/// `-WEIDA_NATS_ECONFIGURATION`: use `weida_nats_connection_connect_tls`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_require_tls(
    o: *const weida_nats_connection_options,
    v: c_int,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.require_tls = v != 0) }
}

/// Sets `ping_interval` in milliseconds: how often this client sends its own
/// PING (`WEIDA_NATS_DEFAULT_PING_INTERVAL_MS`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_ping_interval_ms(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.ping_interval = ms(v)) }
}

/// Sets `max_pings_out`: how many unanswered PINGs make the connection stale
/// (`WEIDA_NATS_DEFAULT_MAX_PINGS_OUT`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_pings_out(
    o: *const weida_nats_connection_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_pings_out = v) }
}

/// Sets `max_subscriptions`: how many subscriptions one connection may hold
/// (`WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_subscriptions(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_subscriptions = count(v)) }
}

/// Sets `max_pending_requests`: how many requests may be outstanding on the
/// inbox (`WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_pending_requests(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_pending_requests = count(v)) }
}

/// Sets `subscription_queue`: how many messages may wait for one
/// subscription's reader; a message for a full queue is dropped and counted
/// (`WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_subscription_queue(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.subscription_queue = count(v)) }
}

/// Sets `max_queued_bytes`: how many octets of delivered messages may wait
/// for readers over the whole connection
/// (`WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_queued_bytes(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_queued_bytes = count(v)) }
}

/// Sets `outgoing_queue`: how many operations may be queued for the driver
/// before a caller waits (`WEIDA_NATS_DEFAULT_OUTGOING_QUEUE`). Zero is
/// refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_outgoing_queue(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.outgoing_queue = count(v)) }
}

/// Sets `refusal_queue`: how many refusals the connection keeps for a reader
/// of `weida_nats_connection_refusals` that falls behind
/// (`WEIDA_NATS_DEFAULT_REFUSAL_QUEUE`); validation refuses 0 and anything
/// above `WEIDA_NATS_MAX_REFUSAL_QUEUE`.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_refusal_queue(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.refusal_queue = count(v)) }
}

/// Sets `max_connect_urls`: how many entries of `INFO.connect_urls` are
/// retained (`WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS`); a preference, not a
/// refusal.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_connect_urls(
    o: *const weida_nats_connection_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_connect_urls = v) }
}

/// Sets `max_header_entries`: how many `name: value` entries one header block
/// may hold (`WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES`).
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_header_entries(
    o: *const weida_nats_connection_options,
    v: u32,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_header_entries = v) }
}

/// Sets `max_control_line`: the largest control line this client will write,
/// in octets (`WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_control_line(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_control_line = count(v)) }
}

/// Sets `max_inbound_control_line`: the largest control line this client
/// accepts from the server, `INFO` aside
/// (`WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_inbound_control_line(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_inbound_control_line = count(v)) }
}

/// Sets `max_info_line`: the largest `INFO` line this client accepts
/// (`WEIDA_NATS_DEFAULT_MAX_INFO_LINE`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_info_line(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_info_line = count(v)) }
}

/// Sets `max_inbound_payload`: the largest `MSG` or `HMSG` this client
/// accepts, headers included, in octets
/// (`WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD`). Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_inbound_payload(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_inbound_payload = v) }
}

/// Sets `handshake_timeout` in milliseconds: the whole handshake, and how
/// long `flush`, `subscribe`, `close` and the inbox registration wait for the
/// driver (`WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_handshake_timeout_ms(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.handshake_timeout = ms(v)) }
}

/// Sets `write_timeout` in milliseconds: how long the socket may accept
/// nothing while output waits for it (`WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS`).
/// Zero is refused by validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_write_timeout_ms(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.write_timeout = ms(v)) }
}

/// Sets `max_resolved_addresses`: how many addresses a hostname may expand to
/// (`WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES`). Zero is refused by
/// validation.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_set_max_resolved_addresses(
    o: *const weida_nats_connection_options,
    v: u64,
) -> c_int {
    // SAFETY: forwarded from this function's contract.
    unsafe { update(o, |x| x.options.max_resolved_addresses = count(v)) }
}

/// Refuses an unusable configuration before a byte is sent
/// (`ConnectionOptions::validate`). The connect functions validate too; this
/// is for a caller that wants the verdict earlier.
/// `-WEIDA_NATS_ECONFIGURATION` naming the rule.
///
/// # Safety
///
/// `o` is NULL or live options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_validate(
    o: *const weida_nats_connection_options,
) -> c_int {
    guard(|| {
        // SAFETY: forwarded from this function's contract.
        let o = unsafe { borrow(o) }?;
        let settings = o.get();
        settings.check_queues().map_err(fail)?;
        settings.options.validate().map_err(fail)?;
        Ok(0)
    })
}

/// Releases options. NULL does nothing.
///
/// # Safety
///
/// `o` is NULL or live options, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_nats_connection_options_drop(o: *mut weida_nats_connection_options) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(o) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WEIDA_NATS_ECONFIGURATION;
    use crate::machinery::WEIDA_NATS_EINVAL;
    use std::time::Duration;
    use weida_nats_rs::options::NonceSignature;

    fn options() -> *mut weida_nats_connection_options {
        let mut o = std::ptr::null_mut();
        // SAFETY: a writable out-parameter.
        assert_eq!(unsafe { weida_nats_connection_options_new(&mut o) }, 0);
        o
    }

    fn read(o: *const weida_nats_connection_options) -> Settings {
        // SAFETY: live options.
        unsafe { borrow(o) }.expect("live").get()
    }

    #[test]
    fn a_new_builder_is_the_rust_librarys_default() {
        let o = options();
        let value = read(o);
        let default = ConnectionOptions::new();
        assert_eq!(value.options.subscription_queue, default.subscription_queue);
        assert_eq!(value.options.ping_interval, default.ping_interval);
        assert!(value.options.headers && value.options.no_responders);
        assert!(matches!(value.credentials, Cred::None));
        // SAFETY: live options, dropped once.
        unsafe { weida_nats_connection_options_drop(o) };
    }

    #[test]
    fn every_setter_lands_on_its_field() {
        let o = options();
        // SAFETY: live options and NUL-terminated strings.
        unsafe {
            assert_eq!(
                weida_nats_connection_options_set_name(o, c"worker".as_ptr()),
                0
            );
            assert_eq!(weida_nats_connection_options_set_verbose(o, 1), 0);
            assert_eq!(weida_nats_connection_options_set_pedantic(o, 1), 0);
            assert_eq!(weida_nats_connection_options_set_headers(o, 0), 0);
            assert_eq!(weida_nats_connection_options_set_no_responders(o, 0), 0);
            assert_eq!(weida_nats_connection_options_set_echo(o, 0), 0);
            assert_eq!(weida_nats_connection_options_set_require_tls(o, 1), 0);
            assert_eq!(
                weida_nats_connection_options_set_tls_server_name(o, c"nats.example".as_ptr()),
                0
            );
            assert_eq!(weida_nats_connection_options_set_ping_interval_ms(o, 8), 0);
            assert_eq!(weida_nats_connection_options_set_max_pings_out(o, 9), 0);
            assert_eq!(
                weida_nats_connection_options_set_inbox_prefix(o, c"app.replies.".as_ptr()),
                0
            );
            assert_eq!(
                weida_nats_connection_options_set_max_subscriptions(o, 10),
                0
            );
            assert_eq!(
                weida_nats_connection_options_set_max_pending_requests(o, 11),
                0
            );
            assert_eq!(
                weida_nats_connection_options_set_subscription_queue(o, 12),
                0
            );
            assert_eq!(weida_nats_connection_options_set_max_queued_bytes(o, 13), 0);
            assert_eq!(weida_nats_connection_options_set_outgoing_queue(o, 14), 0);
            assert_eq!(weida_nats_connection_options_set_refusal_queue(o, 15), 0);
            assert_eq!(weida_nats_connection_options_set_max_connect_urls(o, 16), 0);
            assert_eq!(
                weida_nats_connection_options_set_max_header_entries(o, 17),
                0
            );
            assert_eq!(weida_nats_connection_options_set_max_control_line(o, 18), 0);
            assert_eq!(
                weida_nats_connection_options_set_max_inbound_control_line(o, 19),
                0
            );
            assert_eq!(weida_nats_connection_options_set_max_info_line(o, 20), 0);
            assert_eq!(
                weida_nats_connection_options_set_max_inbound_payload(o, 21),
                0
            );
            assert_eq!(
                weida_nats_connection_options_set_handshake_timeout_ms(o, 22),
                0
            );
            assert_eq!(weida_nats_connection_options_set_write_timeout_ms(o, 23), 0);
            assert_eq!(
                weida_nats_connection_options_set_max_resolved_addresses(o, 24),
                0
            );
        }
        let v = read(o).options;
        assert_eq!(v.name.as_deref(), Some("worker"));
        assert!(v.verbose && v.pedantic && v.require_tls);
        assert!(!v.headers && !v.no_responders);
        assert_eq!(v.echo, Some(false));
        assert_eq!(v.tls_server_name.as_deref(), Some("nats.example"));
        assert_eq!(v.ping_interval, Duration::from_millis(8));
        assert_eq!(v.max_pings_out, 9);
        assert_eq!(v.inbox_prefix, "app.replies.");
        assert_eq!(v.max_subscriptions, 10);
        assert_eq!(v.max_pending_requests, 11);
        assert_eq!(v.subscription_queue, 12);
        assert_eq!(v.max_queued_bytes, 13);
        assert_eq!(v.outgoing_queue, 14);
        assert_eq!(v.refusal_queue, 15);
        assert_eq!(v.max_connect_urls, 16);
        assert_eq!(v.max_header_entries, 17);
        assert_eq!(v.max_control_line, 18);
        assert_eq!(v.max_inbound_control_line, 19);
        assert_eq!(v.max_info_line, 20);
        assert_eq!(v.max_inbound_payload, 21);
        assert_eq!(v.handshake_timeout, Duration::from_millis(22));
        assert_eq!(v.write_timeout, Duration::from_millis(23));
        assert_eq!(v.max_resolved_addresses, 24);
        // SAFETY: live options, dropped once.
        unsafe { weida_nats_connection_options_drop(o) };
    }

    #[test]
    fn optional_text_and_echo_clear_and_a_bad_string_changes_nothing() {
        let o = options();
        // SAFETY: live options; NULL is the case under test where it appears.
        unsafe {
            assert_eq!(weida_nats_connection_options_set_name(o, c"n".as_ptr()), 0);
            assert_eq!(
                weida_nats_connection_options_set_name(o, std::ptr::null()),
                0
            );
            assert_eq!(read(o).options.name, None);
            assert_eq!(weida_nats_connection_options_set_echo(o, 1), 0);
            assert_eq!(read(o).options.echo, Some(true));
            assert_eq!(weida_nats_connection_options_set_echo(o, -1), 0);
            assert_eq!(read(o).options.echo, None);
            assert_eq!(
                weida_nats_connection_options_set_inbox_prefix(o, std::ptr::null()),
                -WEIDA_NATS_EINVAL
            );
            assert_eq!(read(o).options.inbox_prefix, "_INBOX.");
            assert_eq!(
                weida_nats_connection_options_set_name(std::ptr::null(), c"x".as_ptr()),
                -WEIDA_NATS_EINVAL
            );
            weida_nats_connection_options_drop(o);
        }
    }

    #[test]
    fn a_credential_form_replaces_the_one_before_it() {
        let o = options();
        // SAFETY: live options and NUL-terminated strings.
        unsafe {
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_NONE
            );
            assert_eq!(
                weida_nats_connection_options_set_credentials_token(o, c"t0k3n".as_ptr()),
                0
            );
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_TOKEN
            );
            assert_eq!(
                weida_nats_connection_options_set_credentials_user_password(
                    o,
                    c"alice".as_ptr(),
                    c"hunter2".as_ptr()
                ),
                0
            );
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_USER_PASSWORD
            );
            assert_eq!(
                weida_nats_connection_options_set_credentials_jwt(o, c"ey.jwt".as_ptr(), 1),
                0
            );
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_JWT
            );
            assert_eq!(weida_nats_connection_options_set_credentials_nkey(o), 0);
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_NKEY
            );
            assert_eq!(weida_nats_connection_options_set_credentials_none(o), 0);
            assert_eq!(
                weida_nats_connection_options_credentials_kind(o),
                WEIDA_NATS_CREDENTIALS_NONE
            );
            assert_eq!(
                weida_nats_connection_options_credentials_kind(std::ptr::null()),
                -1
            );
            weida_nats_connection_options_drop(o);
        }
    }

    fn signer() -> Signer {
        Signer::new(|_| {
            Ok(NonceSignature {
                signature: "sig".into(),
                public_key: Some("UPUB".into()),
            })
        })
    }

    /// The two credential forms that sign need a queue, and the others
    /// refuse one.
    #[test]
    fn the_signing_forms_need_a_queue_and_the_others_refuse_one() {
        let with = |cred| Settings {
            credentials: cred,
            ..Settings::default()
        };
        let jwt = |signed| Cred::Jwt {
            jwt: "ey.jwt".into(),
            signed,
        };

        assert!(with(Cred::Nkey).into_options(None).is_err());
        let nkey = with(Cred::Nkey)
            .into_options(Some(signer()))
            .expect("signed");
        assert_eq!(nkey.credentials.name(), "nkey");

        assert!(with(jwt(true)).into_options(None).is_err());
        let signed = with(jwt(true))
            .into_options(Some(signer()))
            .expect("signed");
        assert!(matches!(
            signed.credentials,
            Credentials::Jwt {
                signer: Some(_),
                ..
            }
        ));
        let unsigned = with(jwt(false)).into_options(None).expect("no signer");
        assert!(matches!(
            unsigned.credentials,
            Credentials::Jwt { signer: None, .. }
        ));

        for cred in [
            Cred::None,
            Cred::Token("t".into()),
            Cred::UserPassword {
                user: "u".into(),
                password: "p".into(),
            },
            jwt(false),
        ] {
            with(cred.clone())
                .into_options(None)
                .expect("no queue needed");
            let refused = with(cred).into_options(Some(signer()));
            assert!(matches!(refused, Err(Error::Configuration(_))));
        }
    }

    #[test]
    fn validation_is_the_rust_librarys_and_names_the_rule() {
        let o = options();
        // SAFETY: live options.
        unsafe {
            assert_eq!(weida_nats_connection_options_validate(o), 0);
            assert_eq!(weida_nats_connection_options_set_headers(o, 0), 0);
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            let text = std::ffi::CStr::from_ptr(crate::weida_nats_last_error_message());
            assert!(text.to_str().expect("UTF-8").contains("no_responders"));
            assert_eq!(weida_nats_connection_options_set_no_responders(o, 0), 0);
            assert_eq!(weida_nats_connection_options_validate(o), 0);
            assert_eq!(weida_nats_connection_options_set_max_pings_out(o, 0), 0);
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            assert_eq!(weida_nats_connection_options_set_max_pings_out(o, 2), 0);
            assert_eq!(
                weida_nats_connection_options_set_refusal_queue(o, 70_000),
                0
            );
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            weida_nats_connection_options_drop(o);
        }
    }

    #[test]
    fn a_zero_timeout_is_refused_by_validation() {
        let o = options();
        // SAFETY: live options.
        unsafe {
            assert_eq!(weida_nats_connection_options_set_write_timeout_ms(o, 0), 0);
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            weida_nats_connection_options_drop(o);
        }
    }

    #[test]
    fn a_queue_no_channel_can_hold_is_refused_by_validation_and_the_connect() {
        let o = options();
        // SAFETY: live options.
        unsafe {
            assert_eq!(
                weida_nats_connection_options_set_subscription_queue(o, MAX_QUEUE as u64),
                0
            );
            assert_eq!(weida_nats_connection_options_validate(o), 0);
            assert_eq!(
                weida_nats_connection_options_set_subscription_queue(o, MAX_QUEUE as u64 + 1),
                0
            );
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            let text = std::ffi::CStr::from_ptr(crate::weida_nats_last_error_message());
            assert!(text.to_str().expect("UTF-8").contains("subscription_queue"));
            assert_eq!(
                weida_nats_connection_options_set_subscription_queue(o, 8),
                0
            );
            assert_eq!(
                weida_nats_connection_options_set_outgoing_queue(o, u64::MAX),
                0
            );
            assert_eq!(
                weida_nats_connection_options_validate(o),
                -WEIDA_NATS_ECONFIGURATION
            );
            weida_nats_connection_options_drop(o);
        }
        let mut settings = Settings::default();
        settings.options.subscription_queue = MAX_QUEUE + 1;
        assert!(matches!(
            settings.into_options(None),
            Err(Error::Configuration(_))
        ));
    }
}
