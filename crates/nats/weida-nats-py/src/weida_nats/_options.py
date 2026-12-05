"""`**options`: every `CONNECT` field and every bound, read from keywords.

One function reads them, and both surfaces call it, so `connect` and
`sync.connect` cannot come to differ about what an option is called or what it
defaults to. The defaults are not written here at all: they are
`ConnectionOptions::new`'s, which is where the library states for each bound
whether it is the protocol's or its own.

# An unknown keyword is refused

`connect("127.0.0.1", 4222, ping_intervall=5)` raises
`weida_nats.Configuration` naming every keyword there is. A `**options` that
silently ignores what it does not recognise is a configuration surface where a
typo means "the default, forever", and the library's own rule is to refuse an
unusable configuration where it was configured rather than correct it
silently (`docs/decisions/0013-competitor-libraries.md` section 4.4 item 4).
The library's own `validate` runs here too, so a refusal arrives in the
caller's thread before anything is dialled.

# The credential forms

The reference's four forms are alternatives, and the library makes that
structural with one credential setting, so this reads at most one of them:

| Keywords | Form |
| --- | --- |
| `token=` | token |
| `user=`, `password=` | user and password |
| `jwt=`, optionally `signer=` | JWT, signing the nonce when a signer is given |
| `nkey_signer=` | NKey, always signing the nonce |

`signer` and `nkey_signer` are callables (see `_nonce`), because the signing is
the caller's.
"""

from typing import Any, Dict, List, Optional, Tuple

from weida_nats._convert import MAX_QUEUE, c_string, integer, millis
from weida_nats._errors import Configuration, check
from weida_nats._handle import Handle
from weida_nats._native import ffi, lib
from weida_nats._nonce import Signer
from weida_nats._values import _configured, _made

_U32 = 2**32 - 1
_U64 = 2**64 - 1


def _flag(name: str, value: Any) -> int:
    return 1 if value else 0


# keyword: (C setter, how the value is read). The setter takes the value last.
_SETTERS: Dict[str, Tuple[str, str]] = {
    "name": ("name", "optional_str"),
    "verbose": ("verbose", "flag"),
    "pedantic": ("pedantic", "flag"),
    "headers": ("headers", "flag"),
    "no_responders": ("no_responders", "flag"),
    "echo": ("echo", "flag"),
    "require_tls": ("require_tls", "flag"),
    "tls_server_name": ("tls_server_name", "optional_str"),
    "ping_interval": ("ping_interval_ms", "seconds"),
    "max_pings_out": ("max_pings_out", "u32"),
    "inbox_prefix": ("inbox_prefix", "str"),
    "max_subscriptions": ("max_subscriptions", "u64"),
    "max_pending_requests": ("max_pending_requests", "u64"),
    "subscription_queue": ("subscription_queue", "queue"),
    "max_queued_bytes": ("max_queued_bytes", "u64"),
    "outgoing_queue": ("outgoing_queue", "queue"),
    "refusal_queue": ("refusal_queue", "u64"),
    "max_connect_urls": ("max_connect_urls", "u32"),
    "max_header_entries": ("max_header_entries", "u32"),
    "max_control_line": ("max_control_line", "u64"),
    "max_inbound_control_line": ("max_inbound_control_line", "u64"),
    "max_info_line": ("max_info_line", "u64"),
    "max_inbound_payload": ("max_inbound_payload", "u64"),
    "handshake_timeout": ("handshake_timeout_ms", "seconds"),
    "write_timeout": ("write_timeout_ms", "seconds"),
    "max_resolved_addresses": ("max_resolved_addresses", "u64"),
}

_CREDENTIALS = ("token", "user", "password", "jwt", "signer", "nkey_signer")

#: Every keyword `connect` accepts besides `tls` and `worker_threads`.
KEYWORDS = tuple(_SETTERS) + _CREDENTIALS


def _value(kind: str, name: str, value: Any):
    """`value` as the argument the setter of `kind` takes."""
    if kind == "flag":
        return _flag(name, value)
    if kind == "seconds":
        return millis(name, value)
    if kind == "u32":
        return integer(name, value, _U32)
    if kind == "u64":
        return integer(name, value, _U64)
    if kind == "queue":
        return integer(name, value, MAX_QUEUE)
    if kind == "str":
        return c_string(name, value)
    # optional_str
    return ffi.NULL if value is None else ffi.new("char[]", c_string(name, value))


def _credentials(ptr, options: Dict[str, Any]) -> Optional[Signer]:
    """Folds the credential keywords into the one form a `CONNECT` carries and
    returns the signer that form needs, if any."""
    token = options.get("token")
    user, password = options.get("user"), options.get("password")
    jwt = options.get("jwt")
    signer, nkey_signer = options.get("signer"), options.get("nkey_signer")
    named = [
        token is not None,
        user is not None or password is not None,
        jwt is not None,
        nkey_signer is not None,
    ]
    if sum(named) > 1:
        raise Configuration(
            "a CONNECT carries one credential form: give token, or user and password, "
            "or jwt, or nkey_signer - not several"
        )
    if token is not None:
        check(lib.weida_nats_connection_options_set_credentials_token(ptr, c_string("token", token)))
        return None
    if user is not None or password is not None:
        if user is None or password is None:
            raise Configuration(
                "user and password go together: CONNECT.user without CONNECT.pass is a "
                "credential the server cannot check"
            )
        check(
            lib.weida_nats_connection_options_set_credentials_user_password(
                ptr, c_string("user", user), c_string("password", password)
            )
        )
        return None
    if jwt is not None:
        check(
            lib.weida_nats_connection_options_set_credentials_jwt(
                ptr, c_string("jwt", jwt), 0 if signer is None else 1
            )
        )
        return signer
    if nkey_signer is not None:
        check(lib.weida_nats_connection_options_set_credentials_nkey(ptr))
        return nkey_signer
    if signer is not None:
        raise Configuration(
            "signer signs the nonce for a jwt credential; give jwt as well, or use "
            "nkey_signer for the NKey form"
        )
    return None


def native(options: Dict[str, Any]) -> Tuple[Handle, Optional[Signer]]:
    """The C options of these keywords, validated by the library, and the
    signer the credential form needs (or `None`). Raises `Configuration`
    naming what is wrong."""
    for key in options:
        if key not in _SETTERS and key not in _CREDENTIALS:
            raise Configuration(
                f"{key} is not a connection option. The options are: {', '.join(KEYWORDS)}"
            )
    for key in ("signer", "nkey_signer"):
        if options.get(key) is not None and not callable(options[key]):
            raise TypeError("a signer is called with the server's nonce as bytes, so it must be callable")
    out_signer: List[Optional[Signer]] = []

    def settings(ptr) -> None:
        for key, value in options.items():
            if key in _CREDENTIALS or (key == "echo" and value is None):
                continue
            setter, kind = _SETTERS[key]
            argument = _value(kind, key, value)
            check(getattr(lib, f"weida_nats_connection_options_set_{setter}")(ptr, argument))
        out_signer.append(_credentials(ptr, options))
        check(lib.weida_nats_connection_options_validate(ptr))

    ptr = _made(lib.weida_nats_connection_options_new, "weida_nats_connection_options *")
    _configured(ptr, lib.weida_nats_connection_options_drop, settings)
    return Handle(ptr, lib.weida_nats_connection_options_drop), out_signer[0]

