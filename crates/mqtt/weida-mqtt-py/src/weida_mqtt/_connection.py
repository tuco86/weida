"""The context and the client, for both surfaces.

# Three objects and not one

`Context` owns the reactor, `Client` is the application's end of one
connection, and the events are the stream of what arrived on it. They are
separate because their lifetimes are: a `Client` dies with its connection, a
`Context` outlives many, and the events may be handed to a different task
from the one that publishes, which is the shape an MQTT program actually has,
one task publishing and one consuming.

The two surfaces differ only in how they wait. Everything that starts an
operation, decodes its result or reads a getter is here, once; `sync` and
`asyncio` add the methods that wait (`op.result()` against `await
op.result_async()`), so the surfaces cannot disagree about what an operation
does.
"""

import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from weida_mqtt._auth import Authenticator, Serving
from weida_mqtt._convert import c_string, integer, optional_millis, text
from weida_mqtt._errors import _DISCONNECT, Runtime, check
from weida_mqtt._handle import Handle
from weida_mqtt._native import ffi, lib
from weida_mqtt._ops import CONNECT, DISCONNECT, PING, PUBLISH, REAUTHENTICATE, SUBSCRIBE, UNSUBSCRIBE, Op
from weida_mqtt._session import Session
from weida_mqtt._values import Completion, ConnectOptions, Message, Subscription

_I64_MAX = 2**63 - 1


class ContextBase:
    """A context owning a reactor of `worker_threads` threads (one per core
    by default). The reactor is the library's and the caller never sees it:
    no asyncio loop drives it, and none is needed. It shuts down in the
    background once the context and every client, events and op made from it
    are gone, so dropping the context first is fine."""

    # The classes `connect` makes; the surface fills them in.
    _client_class: type
    _events_class: type

    def __init__(self, *, worker_threads: Optional[int] = None) -> None:
        if worker_threads is None:
            threads = os.cpu_count() or 1
        else:
            threads = integer("worker_threads", worker_threads, 2**64 - 1, 1)
        out = ffi.new("weida_mqtt_context **")
        check(lib.weida_mqtt_context_owned(threads, out))
        self._core = Handle(out[0], lib.weida_mqtt_context_drop)

    @classmethod
    def owned(cls, worker_threads: Optional[int] = None):
        """The same as the constructor, named."""
        return cls(worker_threads=worker_threads)

    @classmethod
    def current(cls):
        """Always raises `Runtime`: `libweida_mqtt` owns its reactor and has
        no constructor that joins an ambient one, and a plain Python process
        has none to join. Kept so a caller that tried it learns why."""
        raise Runtime("there is no ambient reactor: a Context owns its own")

    @classmethod
    def sharing(cls, other: "ContextBase"):
        """A second context on `other`'s reactor."""
        context = object.__new__(cls)
        context._core = other._core
        return context

    def _start_connect(
        self,
        address: str,
        session: Optional[Session],
        options: Optional[ConnectOptions],
        authenticator: Optional[Authenticator],
    ) -> Tuple[Op, Optional[Serving]]:
        if options is None:
            options = ConnectOptions()
        elif not isinstance(options, ConnectOptions):
            raise TypeError("options is a weida_mqtt.ConnectOptions")
        if session is not None and not isinstance(session, Session):
            raise TypeError("session is a weida_mqtt.Session")
        serving = None if authenticator is None else Serving(authenticator)
        with options._native() as native:
            op = Op.start(
                CONNECT,
                self._core._p(),
                c_string("address", address),
                native,
                ffi.NULL if session is None else session._p(),
                ffi.NULL if serving is None else serving.queue,
            )
        return op, serving

    def _connected(self, results: tuple, session: Optional[Session], serving: Optional[Serving]):
        """The `(client, events)` of a finished connect."""
        client_ptr, events_ptr = results
        client = self._client_class(client_ptr, self._core, session, serving)
        events = self._events_class(events_ptr, self._core)
        if session is not None:
            session._connected(client.server["receive_maximum"])
        return client, events


def _codes(ptr) -> List[int]:
    """The per-filter reason codes of a SUBACK or UNSUBACK, one per filter in
    the order the filters were sent, and the handle dropped."""
    try:
        return [lib.weida_mqtt_reason_codes_at(ptr, index) for index in range(lib.weida_mqtt_reason_codes_len(ptr))]
    finally:
        lib.weida_mqtt_reason_codes_drop(ptr)


class ClientBase(Handle):
    """The application's end of one connection: the getters, and the start
    and decoding of every operation."""

    def __init__(self, ptr, core, session: Optional[Session], serving: Optional[Serving]) -> None:
        super().__init__(ptr, lib.weida_mqtt_client_drop, core)
        self._session = session
        # A queue serves its connection for as long as the connection lives.
        self._serving = serving

    def _publish_op(self, message: Message) -> Op:
        if not isinstance(message, Message):
            raise TypeError("message is a weida_mqtt.Message")
        with message._native() as native:
            return Op.start(PUBLISH, self._p(), native)

    @staticmethod
    def _completion(outs: tuple) -> Completion:
        return Completion._of(outs[0], outs[1])

    def _subscribe_op(self, subscriptions: Sequence[Subscription], subscription_id: Optional[int]) -> Op:
        for subscription in subscriptions:
            if not isinstance(subscription, Subscription):
                raise TypeError("subscriptions is a list of weida_mqtt.Subscription")
        identifier = -1 if subscription_id is None else integer("subscription_id", subscription_id, _I64_MAX)
        handles = []
        try:
            for subscription in subscriptions:
                handles.append(subscription._build())
            array = ffi.new("const weida_mqtt_subscription *[]", handles) if handles else ffi.NULL
            return Op.start(SUBSCRIBE, self._p(), array, len(handles), identifier)
        finally:
            for handle in handles:
                lib.weida_mqtt_subscription_drop(handle)

    def _unsubscribe_op(self, filters: Sequence[str]) -> Op:
        if isinstance(filters, str):
            raise TypeError("filters is a list of str, not one str")
        buffers = [ffi.new("char[]", c_string("filter", filter_)) for filter_ in filters]
        array = ffi.new("const char *[]", buffers) if buffers else ffi.NULL
        return Op.start(UNSUBSCRIBE, self._p(), array, len(buffers))

    @staticmethod
    def _unpack_codes(outs: tuple) -> List[int]:
        return _codes(outs[0])

    def _disconnect_op(self, reason_code: int, session_expiry: Optional[float]) -> Op:
        integer("reason_code", reason_code, 255)
        if reason_code not in _DISCONNECT:
            raise ValueError(f"0x{reason_code:02X} is not a DISCONNECT reason code (3.14.2.1)")
        return Op.start(DISCONNECT, self._p(), reason_code, optional_millis("session_expiry", session_expiry))

    def _ping_op(self) -> Op:
        return Op.start(PING, self._p())

    def _reauthenticate_op(self) -> Op:
        return Op.start(REAUTHENTICATE, self._p())

    @property
    def client_id(self) -> str:
        """The Client Identifier in force: the one that was sent, or the one
        the server assigned to a zero-length request ([MQTT-3.1.3-6])."""
        return text(lib.weida_mqtt_client_client_id, self._p()) or ""

    @property
    def session_present(self) -> bool:
        """`Session Present` from CONNACK."""
        return bool(lib.weida_mqtt_client_session_present(self._p()))

    @property
    def is_encrypted(self) -> bool:
        """Whether the transport is encrypted (a `Tls` was given).

        The User Name, the Password and every byte of `Authentication Data`
        travel in the CONNECT, and on a plain connection they travel in the
        clear, so this is the question a client asks about what protected
        them."""
        return bool(lib.weida_mqtt_client_is_encrypted(self._p()))

    @property
    def keep_alive(self) -> Optional[float]:
        """The keep-alive interval in force, in seconds: the client's, or the
        server's `Server Keep Alive` where it sent one ([MQTT-3.2.2-21]).
        `None` means the mechanism is off."""
        out = ffi.new("uint64_t *")
        if lib.weida_mqtt_client_keep_alive_us(self._p(), out) != 1:
            return None
        return out[0] / 1_000_000

    @property
    def response_information(self) -> Optional[str]:
        """`Response Information` from CONNACK, where the server offered one."""
        return text(lib.weida_mqtt_client_response_information, self._p())

    def response_topic(self, suffix: str = "") -> Optional[str]:
        """A Response Topic under the namespace the server offered, or `None`
        where it offered none.

        `None` is the answer and not an omission: without `Response
        Information` there is no protocol-level way to learn which topics
        this client may publish replies on, and inventing one would be
        inventing a namespace the server never granted. A caller in that
        position knows its reply topic out of band and sets
        `Message(response_topic=...)`."""
        out = ffi.new("weida_mqtt_text **")
        if check(lib.weida_mqtt_client_response_topic(self._p(), c_string("suffix", suffix), out)) == 0:
            return None
        try:
            return text(lib.weida_mqtt_text_data, out[0]) or ""
        finally:
            lib.weida_mqtt_text_drop(out[0])

    @property
    def server(self) -> Dict[str, Any]:
        """Everything the server declared in CONNACK, as a dict of 14 keys,
        with the protocol's defaults applied to what it left out.

        A dict rather than attributes because a caller most often logs the
        lot, and because a declaration absent from the CONNACK and a
        declaration equal to the default are the same thing to a client."""
        out = ffi.new("weida_mqtt_server_limits **")
        check(lib.weida_mqtt_client_server_limits(self._p(), out))
        limits = out[0]
        try:
            packet_size = ffi.new("uint32_t *")
            keep_alive = ffi.new("uint64_t *")
            expiry = ffi.new("uint64_t *")
            has_packet_size = lib.weida_mqtt_server_limits_maximum_packet_size(limits, packet_size)
            has_keep_alive = lib.weida_mqtt_server_limits_server_keep_alive_us(limits, keep_alive)
            has_expiry = lib.weida_mqtt_server_limits_session_expiry_interval_us(limits, expiry)
            return {
                "maximum_qos": lib.weida_mqtt_server_limits_maximum_qos(limits),
                "retain_available": bool(lib.weida_mqtt_server_limits_retain_available(limits)),
                "receive_maximum": lib.weida_mqtt_server_limits_receive_maximum(limits),
                "maximum_packet_size": packet_size[0] if has_packet_size == 1 else None,
                "topic_alias_maximum": lib.weida_mqtt_server_limits_topic_alias_maximum(limits),
                "wildcard_subscription_available": bool(
                    lib.weida_mqtt_server_limits_wildcard_subscription_available(limits)
                ),
                "subscription_identifiers_available": bool(
                    lib.weida_mqtt_server_limits_subscription_identifiers_available(limits)
                ),
                "shared_subscription_available": bool(
                    lib.weida_mqtt_server_limits_shared_subscription_available(limits)
                ),
                "server_keep_alive": keep_alive[0] / 1_000_000 if has_keep_alive == 1 else None,
                "session_expiry_interval": expiry[0] / 1_000_000 if has_expiry == 1 else None,
                "assigned_client_identifier": text(lib.weida_mqtt_server_limits_assigned_client_identifier, limits),
                "response_information": text(lib.weida_mqtt_server_limits_response_information, limits),
                "server_reference": text(lib.weida_mqtt_server_limits_server_reference, limits),
                "reason_string": text(lib.weida_mqtt_server_limits_reason_string, limits),
            }
        finally:
            lib.weida_mqtt_server_limits_drop(limits)

    @property
    def session(self) -> Optional[Session]:
        """The session this connection runs on, where one was given to
        `connect_session`."""
        return self._session
