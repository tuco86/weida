"""weida for Python, over the C ABI (`libweida`) with cffi.

The API mirrors the C ABI (docs/c/README.md): one class per handle, one
method per function. This module is the synchronous surface;
`weida.asyncio` has the same classes with coroutines for every method that
waits, and both share the value classes defined here.
"""

from weida._enums import (
    Acknowledgement,
    Alpn,
    Ask,
    Backpressure,
    Congestion,
    Deduplication,
    DeliveryLevel,
    Discovery,
    Durability,
    ErrorCode,
    GiveUp,
    IdentityEventKind,
    IncomingKind,
    LocalClients,
    LossCause,
    OrderingMode,
    OutboxFull,
    PeerEventKind,
    ProducerNaming,
    ReceivedKind,
    ReportMode,
)
from weida._blob import Bits, Blob, PieceList, TreeHasher, blob_id_of
from weida._errors import (
    AlreadyRegistered,
    Again,
    Canceled,
    Closed,
    ConnectionLost,
    DatagramsUnavailable,
    Expired,
    Indeterminate,
    InvalidAddress,
    InvalidArgument,
    InvalidEndpointPath,
    InvalidFingerprint,
    Interrupted,
    Io,
    LimitExceeded,
    Negotiation,
    NoParkedConnection,
    NoReply,
    NotConnected,
    Panic,
    Protocol,
    Rejected,
    RuntimeFailure,
    Tls,
    TooLarge,
    Transport,
    UnknownEndpoint,
    Unsupported,
    Untrusted,
    WeidaError,
)
from weida._errors import check as _check
from weida._native import ffi as _ffi
from weida._native import lib as _lib
from weida._resolver import Lookup
from weida._stats import (
    ConnectionStats,
    PathStats,
    PeerEvent,
    RemoteStats,
    TransportStats,
    UdpCounts,
)
from weida._sync import (
    Acceptor,
    Binding,
    BusMember,
    Consumer,
    Cursors,
    Delivery,
    Dish,
    FanOut,
    Fetch,
    Flow,
    Handoff,
    IdentityEvents,
    Incoming,
    IncomingFlow,
    IncomingRequest,
    IncomingTransfer,
    Listener,
    LocalBinding,
    Order,
    OutgoingTransfer,
    Paired,
    Peer,
    PeerEvents,
    Piece,
    PipeBinding,
    Publisher,
    Puller,
    Pusher,
    Radio,
    Received,
    Relay,
    RelayRequest,
    Replier,
    ReplyStream,
    Reporter,
    Requester,
    Respondent,
    Runtime,
    SeedSession,
    Seeder,
    Segment,
    Subscriber,
    SurveyRun,
    Surveyor,
    Swarm,
    UnixBinding,
)
from weida._values import (
    ANY_KEY,
    ClientTls,
    CursorEntry,
    CursorSet,
    DishDrops,
    Drained,
    FlowMeta,
    FlowStats,
    Gap,
    GuaranteeSet,
    Identity,
    IdentityEvent,
    IdentitySource,
    IncomingFlowStats,
    IncomingMeta,
    Limits,
    LocalPrincipal,
    Message,
    ReconnectPolicy,
    RuntimeConfig,
    ServerTls,
    TopicDrops,
    TransferMeta,
    Trust,
    TrustSource,
    WeakIdentitySource,
    WeakTrustSource,
    WindowsPrincipal,
)


def version() -> str:
    """The version of the loaded `libweida`."""
    return _ffi.string(_lib.weida_version()).decode()


def strerror(code: int) -> str:
    """The C ABI's text for a status code, positive or negative; "unknown
    error" for any other."""
    return _ffi.string(_lib.weida_strerror(code)).decode()


def new_trace() -> str:
    """A fresh sampled W3C traceparent for `TransferMeta(trace=...)`; weida
    never starts a trace on its own."""
    buffer = _ffi.new("char[]", _lib.WEIDA_TRACEPARENT_LEN + 1)
    _check(_lib.weida_new_trace(buffer, len(buffer)))
    return _ffi.string(buffer).decode()


# The `Limits.datagram_receive_bytes` a profile with flows uses.
DEFAULT_DATAGRAM_RECEIVE_BYTES: int = _lib.WEIDA_DEFAULT_DATAGRAM_RECEIVE_BYTES

# How many layers a segment carries: 0 to MAX_SEGMENT_LAYERS - 1.
MAX_SEGMENT_LAYERS: int = _lib.WEIDA_MAX_SEGMENT_LAYERS

# The first cursor level an application may name; the levels below it are
# weida's own, the `Acknowledgement` members.
CURSOR_LEVEL_APPLICATION_FLOOR: int = _lib.WEIDA_CURSOR_LEVEL_APPLICATION_FLOOR

# The bytes of a blob's root, its BLAKE3 hash.
BLOB_ID_LEN: int = _lib.WEIDA_BLOB_ID_LEN

# The most pieces a blob may have.
MAX_PIECES: int = _lib.WEIDA_MAX_PIECES

# The smallest, the largest and the default piece size, as a power of two.
PIECE_SIZE_MIN_LOG2: int = _lib.WEIDA_PIECE_SIZE_MIN_LOG2
PIECE_SIZE_MAX_LOG2: int = _lib.WEIDA_PIECE_SIZE_MAX_LOG2
PIECE_SIZE_DEFAULT_LOG2: int = _lib.WEIDA_PIECE_SIZE_DEFAULT_LOG2


__all__ = [
    # Values.
    "ANY_KEY",
    "Bits",
    "Blob",
    "ClientTls",
    "ConnectionStats",
    "CursorEntry",
    "CursorSet",
    "DishDrops",
    "Drained",
    "FlowMeta",
    "FlowStats",
    "Gap",
    "GuaranteeSet",
    "Identity",
    "IdentityEvent",
    "IdentitySource",
    "Incoming",
    "IncomingFlowStats",
    "IncomingMeta",
    "Limits",
    "Lookup",
    "LocalPrincipal",
    "Message",
    "Order",
    "PathStats",
    "PeerEvent",
    "Piece",
    "PieceList",
    "Received",
    "ReconnectPolicy",
    "RemoteStats",
    "RuntimeConfig",
    "ServerTls",
    "TopicDrops",
    "TransferMeta",
    "TransportStats",
    "Trust",
    "TreeHasher",
    "TrustSource",
    "UdpCounts",
    "WeakIdentitySource",
    "WeakTrustSource",
    "WindowsPrincipal",
    # Enumerations.
    "Acknowledgement",
    "Alpn",
    "Ask",
    "Backpressure",
    "Congestion",
    "Deduplication",
    "DeliveryLevel",
    "Discovery",
    "Durability",
    "ErrorCode",
    "GiveUp",
    "IdentityEventKind",
    "IncomingKind",
    "LocalClients",
    "LossCause",
    "OrderingMode",
    "OutboxFull",
    "PeerEventKind",
    "ProducerNaming",
    "ReceivedKind",
    "ReportMode",
    "BLOB_ID_LEN",
    "CURSOR_LEVEL_APPLICATION_FLOOR",
    "DEFAULT_DATAGRAM_RECEIVE_BYTES",
    "MAX_PIECES",
    "MAX_SEGMENT_LAYERS",
    "PIECE_SIZE_DEFAULT_LOG2",
    "PIECE_SIZE_MAX_LOG2",
    "PIECE_SIZE_MIN_LOG2",
    # Handles.
    "Acceptor",
    "Binding",
    "BusMember",
    "Consumer",
    "Cursors",
    "Delivery",
    "Dish",
    "FanOut",
    "Fetch",
    "Flow",
    "Handoff",
    "IdentityEvents",
    "IncomingFlow",
    "IncomingRequest",
    "IncomingTransfer",
    "Listener",
    "LocalBinding",
    "OutgoingTransfer",
    "Paired",
    "Peer",
    "PeerEvents",
    "PipeBinding",
    "Publisher",
    "Puller",
    "Pusher",
    "Radio",
    "Relay",
    "RelayRequest",
    "Replier",
    "ReplyStream",
    "Reporter",
    "Requester",
    "Respondent",
    "Runtime",
    "SeedSession",
    "Seeder",
    "Segment",
    "Subscriber",
    "SurveyRun",
    "Surveyor",
    "Swarm",
    "UnixBinding",
    # Errors.
    "WeidaError",
    "AlreadyRegistered",
    "Again",
    "Canceled",
    "Closed",
    "ConnectionLost",
    "DatagramsUnavailable",
    "Expired",
    "Indeterminate",
    "InvalidAddress",
    "InvalidArgument",
    "InvalidEndpointPath",
    "InvalidFingerprint",
    "Interrupted",
    "Io",
    "LimitExceeded",
    "Negotiation",
    "NoParkedConnection",
    "NoReply",
    "NotConnected",
    "Panic",
    "Protocol",
    "Rejected",
    "RuntimeFailure",
    "Tls",
    "TooLarge",
    "Transport",
    "UnknownEndpoint",
    "Unsupported",
    "Untrusted",
    "blob_id_of",
    "new_trace",
    "strerror",
    "version",
]
