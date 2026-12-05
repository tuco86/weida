"""The client half of an MQTT session, held by the caller.

It is a separate object because its lifetime is: the session outlives every
connection made on it, which is the whole of what "resumption" means. 4.1's
client-side session state is the unacknowledged QoS 1 and 2 exchanges, and
they live here rather than in a `Client`.

**It is in memory.** A process that exits loses it, and a process that
restarts and reconnects with `clean_start=False` will be told `Session
Present` 1 by a broker that still holds its half, with nothing here to match
it against, which "MUST close the Network Connection" ([MQTT-3.2.2-4]) and
arrives as `SessionPresentWithoutState`. The answer is `clean_start=True`, and
that is a real cost of MQTT's session model rather than a shortcoming of this
binding.
"""

from typing import List, Optional, Tuple

from weida_mqtt._convert import c_string, text
from weida_mqtt._errors import check
from weida_mqtt._handle import Handle
from weida_mqtt._native import ffi, lib
from weida_mqtt._values import ConnectOptions, matches

# `Limits::max_inflight`, which has no keyword: the library holds the send
# quota to it whatever the server declares.
_MAX_INFLIGHT = 1024


class Session(Handle):
    """The client half of an MQTT session, keyed by `client_id`.

    `options` supplies the limits (`receive_maximum` and the queue sizes) the
    session starts from; pass the options the connections will use.
    """

    def __init__(self, client_id: str, options: Optional[ConnectOptions] = None) -> None:
        options = ConnectOptions(client_id) if options is None else options
        limits = options._limits()
        try:
            out = ffi.new("weida_mqtt_session **")
            check(lib.weida_mqtt_session_new(c_string("client_id", client_id), limits, out))
        finally:
            lib.weida_mqtt_limits_drop(limits)
        super().__init__(out[0], lib.weida_mqtt_session_drop)
        self._own_receive_maximum = (
            options.receive_maximum
            if options.receive_maximum is not None
            else lib.WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM
        )
        # What the server's CONNACK declared the last time this session was
        # connected; see `send_quota`.
        self._server_receive_maximum: Optional[int] = None

    @property
    def client_id(self) -> str:
        """The Client Identifier this session is keyed by: the key to session
        state."""
        return text(lib.weida_mqtt_session_client_id, self._p()) or ""

    @property
    def in_flight(self) -> int:
        """Unacknowledged QoS 1 and 2 exchanges: the whole of 4.1's
        client-side session state."""
        return lib.weida_mqtt_session_in_flight(self._p())

    @property
    def awaiting_pubrel(self) -> int:
        """Received QoS 2 identifiers awaiting their PUBREL."""
        return lib.weida_mqtt_session_awaiting_pubrel(self._p())

    @property
    def is_empty(self) -> bool:
        """Whether there is nothing to resume: no unacknowledged outbound
        message and no unreleased inbound QoS 2 identifier."""
        return bool(lib.weida_mqtt_session_is_empty(self._p()))

    @property
    def receive_maximum(self) -> int:
        """This client's own declared `Receive Maximum`, which is a
        **different** number from `send_quota` and is not overwritten by the
        server's (3.1.2.11.3 against 3.2.2.3.3)."""
        return self._own_receive_maximum

    @property
    def send_quota(self) -> int:
        """How many more QoS 1 or 2 publishes may be in flight before the
        next one stalls: the smaller of the server's `Receive Maximum` (this
        client's own until a CONNACK has declared one) and the library's
        in-flight ceiling (1024, with no keyword), minus what is outstanding.

        Derived here from `in_flight` and the CONNACK of the last connection
        made on this session: libweida_mqtt exports no getter for the
        library's own figure (docs/libraries/mqtt-py.md, "What the C library
        lacks")."""
        base = self._server_receive_maximum
        if base is None:
            base = self._own_receive_maximum
        return max(0, min(base, _MAX_INFLIGHT) - self.in_flight)

    @property
    def subscriptions(self) -> List[Tuple[str, int, Optional[int]]]:
        """The filters this session believes it is subscribed to, as
        `(filter, granted_qos, subscription_id)` triples.

        A **mirror** and not an authority: 4.1 lists subscriptions under the
        server's half of the session, so the server is the one that replaces a
        re-subscribed filter. The client keeps this so it can tell which of
        its own filters a delivery matched where the server sends no
        Subscription Identifier, and it is discarded with the session."""
        out = ffi.new("weida_mqtt_subscriptions **")
        check(lib.weida_mqtt_session_subscriptions(self._p(), out))
        snapshot = out[0]
        try:
            identifier = ffi.new("uint32_t *")
            records = []
            for index in range(lib.weida_mqtt_subscriptions_len(snapshot)):
                filter_ = text(lib.weida_mqtt_subscriptions_filter, snapshot, index) or ""
                granted = lib.weida_mqtt_subscriptions_granted(snapshot, index)
                has_identifier = check(lib.weida_mqtt_subscriptions_identifier(snapshot, index, identifier))
                records.append((filter_, granted, identifier[0] if has_identifier == 1 else None))
            return records
        finally:
            lib.weida_mqtt_subscriptions_drop(snapshot)

    def matching(self, topic: str) -> List[str]:
        """Which of this session's filters select `topic`.

        The answer to a server that declared `Subscription Identifiers
        Available` 0: MQTT's matcher, run locally. More than one may match,
        because overlapping subscriptions are permitted."""
        return [filter_ for filter_, _, _ in self.subscriptions if matches(filter_, topic)]

    def clear(self) -> None:
        """Throws the whole session away, as Clean Start 1 does before
        connecting."""
        check(lib.weida_mqtt_session_clear(self._p()))

    def _connected(self, receive_maximum: int) -> None:
        """A connection on this session got its CONNACK."""
        self._server_receive_maximum = receive_maximum

    def __repr__(self) -> str:
        if self._ptr is None:
            return "Session(dropped)"
        return (
            f"Session(client_id={self.client_id!r}, in_flight={self.in_flight}, "
            f"subscriptions={len(self.subscriptions)})"
        )
