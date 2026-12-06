package mqtt

// #include "weida_mqtt_go.h"
import "C"

import "git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"

// Code is a status code of libweida_mqtt (docs/c/mqtt.md, "Errors"),
// positive.
type Code int

// The 19 variants of the library's error, in declaration order, and the
// ABI's own five codes.
const (
	CodeConnectionRefused             Code = C.WEIDA_MQTT_ECONNECTION_REFUSED
	CodeServerDisconnected            Code = C.WEIDA_MQTT_ESERVER_DISCONNECTED
	CodeConnectionClosed              Code = C.WEIDA_MQTT_ECONNECTION_CLOSED
	CodeUnavailable                   Code = C.WEIDA_MQTT_EUNAVAILABLE
	CodeUnexpectedPacket              Code = C.WEIDA_MQTT_EUNEXPECTED_PACKET
	CodeAuthenticationMethodMismatch  Code = C.WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH
	CodeAuthenticationFailed          Code = C.WEIDA_MQTT_EAUTHENTICATION_FAILED
	CodeSessionPresentWithoutState    Code = C.WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE
	CodeQuotaExhausted                Code = C.WEIDA_MQTT_EQUOTA_EXHAUSTED
	CodeReceiveMaximumExceeded        Code = C.WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED
	CodeInvalidTopic                  Code = C.WEIDA_MQTT_EINVALID_TOPIC
	CodeAcknowledgementLengthMismatch Code = C.WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH
	CodeProtocol                      Code = C.WEIDA_MQTT_EPROTOCOL
	CodeEncode                        Code = C.WEIDA_MQTT_EENCODE
	CodeConfiguration                 Code = C.WEIDA_MQTT_ECONFIGURATION
	CodeTimeout                       Code = C.WEIDA_MQTT_ETIMEOUT
	CodeNotConnected                  Code = C.WEIDA_MQTT_ENOT_CONNECTED
	CodeIO                            Code = C.WEIDA_MQTT_EIO
	CodeRuntime                       Code = C.WEIDA_MQTT_ERUNTIME

	CodeAgain  Code = C.WEIDA_MQTT_EAGAIN
	CodeIntr   Code = C.WEIDA_MQTT_EINTR
	CodeInval  Code = C.WEIDA_MQTT_EINVAL
	CodeClosed Code = C.WEIDA_MQTT_ECLOSED
	CodePanic  Code = C.WEIDA_MQTT_EPANIC
)

// String is the code's description (weida_mqtt_strerror), "unknown error"
// for a code the library does not define.
func (c Code) String() string {
	return C.GoString(C.weida_mqtt_strerror(C.int(c)))
}

// Kind is what failed, named as the Python package's exception class for
// it (docs/libraries/mqtt-py.md §9.3): one Kind per MQTT reason-code name,
// deduplicated across packets (NotAuthorized is 0x87 in CONNACK, PUBACK,
// SUBACK, UNSUBACK and DISCONNECT alike), one per failure MQTT gives no
// byte, four for the ABI's own codes, and KindMqttError for a code this
// package does not know. A Kind is an error, so errors.Is(err,
// mqtt.KindNotAuthorized) is Python's `except NotAuthorized`.
type Kind string

func (k Kind) Error() string { return string(k) }

// ReasonCode is the MQTT reason code byte the kind is named for, and false
// for a kind MQTT gives no byte.
func (k Kind) ReasonCode() (byte, bool) {
	b, ok := reasonOfKind[k]
	return b, ok
}

// The 36 kinds named for MQTT reason codes.
const (
	KindAdministrativeAction                Kind = "AdministrativeAction"
	KindBadAuthenticationMethod             Kind = "BadAuthenticationMethod"
	KindBadUserNameOrPassword               Kind = "BadUserNameOrPassword"
	KindBanned                              Kind = "Banned"
	KindClientIdentifierNotValid            Kind = "ClientIdentifierNotValid"
	KindConnectionRateExceeded              Kind = "ConnectionRateExceeded"
	KindDisconnectWithWillMessage           Kind = "DisconnectWithWillMessage"
	KindImplementationSpecificError         Kind = "ImplementationSpecificError"
	KindKeepAliveTimeout                    Kind = "KeepAliveTimeout"
	KindMalformedPacket                     Kind = "MalformedPacket"
	KindMaximumConnectTime                  Kind = "MaximumConnectTime"
	KindMessageRateTooHigh                  Kind = "MessageRateTooHigh"
	KindNormalDisconnection                 Kind = "NormalDisconnection"
	KindNotAuthorized                       Kind = "NotAuthorized"
	KindPacketTooLarge                      Kind = "PacketTooLarge"
	KindPayloadFormatInvalid                Kind = "PayloadFormatInvalid"
	KindProtocolError                       Kind = "ProtocolError"
	KindQosNotSupported                     Kind = "QosNotSupported"
	KindQuotaExceeded                       Kind = "QuotaExceeded"
	KindReceiveMaximumExceeded              Kind = "ReceiveMaximumExceeded"
	KindRetainNotSupported                  Kind = "RetainNotSupported"
	KindServerBusy                          Kind = "ServerBusy"
	KindServerMoved                         Kind = "ServerMoved"
	KindServerShuttingDown                  Kind = "ServerShuttingDown"
	KindServerUnavailable                   Kind = "ServerUnavailable"
	KindSessionTakenOver                    Kind = "SessionTakenOver"
	KindSharedSubscriptionsNotSupported     Kind = "SharedSubscriptionsNotSupported"
	KindSubscriptionIdentifiersNotSupported Kind = "SubscriptionIdentifiersNotSupported"
	KindSuccess                             Kind = "Success"
	KindTopicAliasInvalid                   Kind = "TopicAliasInvalid"
	KindTopicFilterInvalid                  Kind = "TopicFilterInvalid"
	KindTopicNameInvalid                    Kind = "TopicNameInvalid"
	KindUnspecifiedError                    Kind = "UnspecifiedError"
	KindUnsupportedProtocolVersion          Kind = "UnsupportedProtocolVersion"
	KindUseAnotherServer                    Kind = "UseAnotherServer"
	KindWildcardSubscriptionsNotSupported   Kind = "WildcardSubscriptionsNotSupported"
)

// The 14 kinds of failures MQTT gives no byte.
const (
	KindConnectionClosed              Kind = "ConnectionClosed"
	KindNotConnected                  Kind = "NotConnected"
	KindTimeout                       Kind = "Timeout"
	KindConfiguration                 Kind = "Configuration"
	KindInvalidTopic                  Kind = "InvalidTopic"
	KindUnexpectedPacket              Kind = "UnexpectedPacket"
	KindAuthenticationMethodMismatch  Kind = "AuthenticationMethodMismatch"
	KindAuthenticationFailed          Kind = "AuthenticationFailed"
	KindSessionPresentWithoutState    Kind = "SessionPresentWithoutState"
	KindQuotaExhausted                Kind = "QuotaExhausted"
	KindAcknowledgementLengthMismatch Kind = "AcknowledgementLengthMismatch"
	KindEncodeError                   Kind = "EncodeError"
	KindIo                            Kind = "Io"
	KindRuntime                       Kind = "Runtime"
)

// The four kinds of the ABI's own codes, and the base: the kind of a code
// this package does not know.
const (
	KindInvalidArgument Kind = "InvalidArgument"
	KindClosed          Kind = "Closed"
	KindPanic           Kind = "Panic"
	KindInterrupted     Kind = "Interrupted"

	KindMqttError Kind = "MqttError"
)

// reasonOfKind is the byte of each kind named for a reason code.
var reasonOfKind = map[Kind]byte{
	KindAdministrativeAction:                0x98,
	KindBadAuthenticationMethod:             0x8C,
	KindBadUserNameOrPassword:               0x86,
	KindBanned:                              0x8A,
	KindClientIdentifierNotValid:            0x85,
	KindConnectionRateExceeded:              0x9F,
	KindDisconnectWithWillMessage:           0x04,
	KindImplementationSpecificError:         0x83,
	KindKeepAliveTimeout:                    0x8D,
	KindMalformedPacket:                     0x81,
	KindMaximumConnectTime:                  0xA0,
	KindMessageRateTooHigh:                  0x96,
	KindNormalDisconnection:                 0x00,
	KindNotAuthorized:                       0x87,
	KindPacketTooLarge:                      0x95,
	KindPayloadFormatInvalid:                0x99,
	KindProtocolError:                       0x82,
	KindQosNotSupported:                     0x9B,
	KindQuotaExceeded:                       0x97,
	KindReceiveMaximumExceeded:              0x93,
	KindRetainNotSupported:                  0x9A,
	KindServerBusy:                          0x89,
	KindServerMoved:                         0x9D,
	KindServerShuttingDown:                  0x8B,
	KindServerUnavailable:                   0x88,
	KindSessionTakenOver:                    0x8E,
	KindSharedSubscriptionsNotSupported:     0x9E,
	KindSubscriptionIdentifiersNotSupported: 0xA1,
	KindSuccess:                             0x00,
	KindTopicAliasInvalid:                   0x94,
	KindTopicFilterInvalid:                  0x8F,
	KindTopicNameInvalid:                    0x90,
	KindUnspecifiedError:                    0x80,
	KindUnsupportedProtocolVersion:          0x84,
	KindUseAnotherServer:                    0x9C,
	KindWildcardSubscriptionsNotSupported:   0xA2,
}

// connectKinds is the kind of each CONNACK reason code: every
// WEIDA_MQTT_CONNECT_* constant of the header, as the kind of its name
// (TestEveryConnectAndDisconnectConstantIsTheKindOfItsNameAndByte holds it
// to the header).
var connectKinds = map[int]Kind{
	C.WEIDA_MQTT_CONNECT_SUCCESS:                       KindSuccess,
	C.WEIDA_MQTT_CONNECT_UNSPECIFIED_ERROR:             KindUnspecifiedError,
	C.WEIDA_MQTT_CONNECT_MALFORMED_PACKET:              KindMalformedPacket,
	C.WEIDA_MQTT_CONNECT_PROTOCOL_ERROR:                KindProtocolError,
	C.WEIDA_MQTT_CONNECT_IMPLEMENTATION_SPECIFIC_ERROR: KindImplementationSpecificError,
	C.WEIDA_MQTT_CONNECT_UNSUPPORTED_PROTOCOL_VERSION:  KindUnsupportedProtocolVersion,
	C.WEIDA_MQTT_CONNECT_CLIENT_IDENTIFIER_NOT_VALID:   KindClientIdentifierNotValid,
	C.WEIDA_MQTT_CONNECT_BAD_USER_NAME_OR_PASSWORD:     KindBadUserNameOrPassword,
	C.WEIDA_MQTT_CONNECT_NOT_AUTHORIZED:                KindNotAuthorized,
	C.WEIDA_MQTT_CONNECT_SERVER_UNAVAILABLE:            KindServerUnavailable,
	C.WEIDA_MQTT_CONNECT_SERVER_BUSY:                   KindServerBusy,
	C.WEIDA_MQTT_CONNECT_BANNED:                        KindBanned,
	C.WEIDA_MQTT_CONNECT_BAD_AUTHENTICATION_METHOD:     KindBadAuthenticationMethod,
	C.WEIDA_MQTT_CONNECT_TOPIC_NAME_INVALID:            KindTopicNameInvalid,
	C.WEIDA_MQTT_CONNECT_PACKET_TOO_LARGE:              KindPacketTooLarge,
	C.WEIDA_MQTT_CONNECT_QUOTA_EXCEEDED:                KindQuotaExceeded,
	C.WEIDA_MQTT_CONNECT_PAYLOAD_FORMAT_INVALID:        KindPayloadFormatInvalid,
	C.WEIDA_MQTT_CONNECT_RETAIN_NOT_SUPPORTED:          KindRetainNotSupported,
	C.WEIDA_MQTT_CONNECT_QOS_NOT_SUPPORTED:             KindQosNotSupported,
	C.WEIDA_MQTT_CONNECT_USE_ANOTHER_SERVER:            KindUseAnotherServer,
	C.WEIDA_MQTT_CONNECT_SERVER_MOVED:                  KindServerMoved,
	C.WEIDA_MQTT_CONNECT_CONNECTION_RATE_EXCEEDED:      KindConnectionRateExceeded,
}

// disconnectKinds is the kind of each DISCONNECT reason code: every
// WEIDA_MQTT_DISCONNECT_* constant of the header, as the kind of its name.
var disconnectKinds = map[int]Kind{
	C.WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION:                   KindNormalDisconnection,
	C.WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE:           KindDisconnectWithWillMessage,
	C.WEIDA_MQTT_DISCONNECT_UNSPECIFIED_ERROR:                      KindUnspecifiedError,
	C.WEIDA_MQTT_DISCONNECT_MALFORMED_PACKET:                       KindMalformedPacket,
	C.WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR:                         KindProtocolError,
	C.WEIDA_MQTT_DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR:          KindImplementationSpecificError,
	C.WEIDA_MQTT_DISCONNECT_NOT_AUTHORIZED:                         KindNotAuthorized,
	C.WEIDA_MQTT_DISCONNECT_SERVER_BUSY:                            KindServerBusy,
	C.WEIDA_MQTT_DISCONNECT_SERVER_SHUTTING_DOWN:                   KindServerShuttingDown,
	C.WEIDA_MQTT_DISCONNECT_KEEP_ALIVE_TIMEOUT:                     KindKeepAliveTimeout,
	C.WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER:                     KindSessionTakenOver,
	C.WEIDA_MQTT_DISCONNECT_TOPIC_FILTER_INVALID:                   KindTopicFilterInvalid,
	C.WEIDA_MQTT_DISCONNECT_TOPIC_NAME_INVALID:                     KindTopicNameInvalid,
	C.WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED:               KindReceiveMaximumExceeded,
	C.WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID:                    KindTopicAliasInvalid,
	C.WEIDA_MQTT_DISCONNECT_PACKET_TOO_LARGE:                       KindPacketTooLarge,
	C.WEIDA_MQTT_DISCONNECT_MESSAGE_RATE_TOO_HIGH:                  KindMessageRateTooHigh,
	C.WEIDA_MQTT_DISCONNECT_QUOTA_EXCEEDED:                         KindQuotaExceeded,
	C.WEIDA_MQTT_DISCONNECT_ADMINISTRATIVE_ACTION:                  KindAdministrativeAction,
	C.WEIDA_MQTT_DISCONNECT_PAYLOAD_FORMAT_INVALID:                 KindPayloadFormatInvalid,
	C.WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED:                   KindRetainNotSupported,
	C.WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED:                      KindQosNotSupported,
	C.WEIDA_MQTT_DISCONNECT_USE_ANOTHER_SERVER:                     KindUseAnotherServer,
	C.WEIDA_MQTT_DISCONNECT_SERVER_MOVED:                           KindServerMoved,
	C.WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED:     KindSharedSubscriptionsNotSupported,
	C.WEIDA_MQTT_DISCONNECT_CONNECTION_RATE_EXCEEDED:               KindConnectionRateExceeded,
	C.WEIDA_MQTT_DISCONNECT_MAXIMUM_CONNECT_TIME:                   KindMaximumConnectTime,
	C.WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED: KindSubscriptionIdentifiersNotSupported,
	C.WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED:   KindWildcardSubscriptionsNotSupported,
}

// unavailableKinds is what a refused feature earns: the kind of the code
// the server would have sent had the packet been allowed to leave.
var unavailableKinds = map[int]Kind{
	0x9A: KindRetainNotSupported,
	0x9B: KindQosNotSupported,
	0x9E: KindSharedSubscriptionsNotSupported,
	0xA1: KindSubscriptionIdentifiersNotSupported,
	0xA2: KindWildcardSubscriptionsNotSupported,
	0x94: KindTopicAliasInvalid,
}

// plainKinds is the kind of each code that carries no reason byte to
// choose by.
var plainKinds = map[Code]Kind{
	CodeConnectionClosed:              KindConnectionClosed,
	CodeUnexpectedPacket:              KindUnexpectedPacket,
	CodeAuthenticationMethodMismatch:  KindAuthenticationMethodMismatch,
	CodeAuthenticationFailed:          KindAuthenticationFailed,
	CodeSessionPresentWithoutState:    KindSessionPresentWithoutState,
	CodeQuotaExhausted:                KindQuotaExhausted,
	CodeReceiveMaximumExceeded:        KindReceiveMaximumExceeded,
	CodeInvalidTopic:                  KindInvalidTopic,
	CodeAcknowledgementLengthMismatch: KindAcknowledgementLengthMismatch,
	CodeEncode:                        KindEncodeError,
	CodeConfiguration:                 KindConfiguration,
	CodeTimeout:                       KindTimeout,
	CodeNotConnected:                  KindNotConnected,
	CodeIO:                            KindIo,
	CodeRuntime:                       KindRuntime,
	// The ABI's own codes: EAGAIN is the caller's wait giving up, which
	// is what Timeout means to the caller of a receive.
	CodeAgain:  KindTimeout,
	CodeIntr:   KindInterrupted,
	CodeInval:  KindInvalidArgument,
	CodeClosed: KindClosed,
	CodePanic:  KindPanic,
}

// kindOf is the kind of the code c with the MQTT reason byte it came with
// (-1 or 0 for none: the record says 0, an event -1), Python's
// _errors.class_of.
func kindOf(c Code, reason int) Kind {
	pick := func(table map[int]Kind, fallback Kind) Kind {
		if k, ok := table[reason]; ok {
			return k
		}
		return fallback
	}
	switch c {
	case CodeConnectionRefused:
		return pick(connectKinds, KindUnspecifiedError)
	case CodeServerDisconnected:
		return pick(disconnectKinds, KindUnspecifiedError)
	case CodeUnavailable:
		return pick(unavailableKinds, KindConfiguration)
	case CodeProtocol:
		// The client's judgement that the server broke the protocol: the
		// kind is the code this client would send in its DISCONNECT, which
		// the decoder chose (0x81 for bytes that did not parse, 0x82 for
		// ones that said something illegal); 0 is none, not a normal
		// disconnection.
		if reason == 0 {
			return KindProtocolError
		}
		return pick(disconnectKinds, KindProtocolError)
	}
	if k, ok := plainKinds[c]; ok {
		return k
	}
	return KindMqttError
}

// Error is a failure of libweida_mqtt, with the record the failing call
// left, or the error of the event that ended a connection.
//
// errors.Is matches it against the sentinel of its code
// (errors.Is(err, mqtt.ErrConnectionRefused)) and against its Kind
// (errors.Is(err, mqtt.KindNotAuthorized)); errors.As gives the record.
type Error struct {
	Code Code
	// Kind is what failed, the Python package's exception class.
	Kind Kind
	// Message is the library's text (Python's cause), or the code's
	// description when the failure has none.
	Message string
	// ReasonCode is the MQTT reason code byte of Kind, -1 for a kind MQTT
	// gives no byte.
	ReasonCode int
	// Condition is the rule or wait that failed when the library names
	// one, "" otherwise.
	Condition string
	// OSCode is the raw OS error of a KindIo failure that carried one.
	OSCode int
	// Cause is, for a failed connect or re-authentication, why the
	// authenticator refused (AuthRequest.Refuse) or what ended its serving
	// loop (ErrAuthenticatorStopped, ErrAuthenticatorPanicked, its context's
	// error): Python's __cause__. Unwrap returns it.
	Cause error
}

func (e *Error) Error() string {
	return "weida_mqtt: " + e.Message
}

// Is reports whether target is an *Error with the same code or the Kind
// of this error.
func (e *Error) Is(target error) bool {
	switch t := target.(type) {
	case *Error:
		return t.Code == e.Code
	case Kind:
		return t == e.Kind
	}
	return false
}

// Unwrap is the authenticator's cause, nil for none.
func (e *Error) Unwrap() error { return e.Cause }

// One sentinel per code, for errors.Is.
var (
	ErrConnectionRefused             = sentinel(CodeConnectionRefused)
	ErrServerDisconnected            = sentinel(CodeServerDisconnected)
	ErrConnectionClosed              = sentinel(CodeConnectionClosed)
	ErrUnavailable                   = sentinel(CodeUnavailable)
	ErrUnexpectedPacket              = sentinel(CodeUnexpectedPacket)
	ErrAuthenticationMethodMismatch  = sentinel(CodeAuthenticationMethodMismatch)
	ErrAuthenticationFailed          = sentinel(CodeAuthenticationFailed)
	ErrSessionPresentWithoutState    = sentinel(CodeSessionPresentWithoutState)
	ErrQuotaExhausted                = sentinel(CodeQuotaExhausted)
	ErrReceiveMaximumExceeded        = sentinel(CodeReceiveMaximumExceeded)
	ErrInvalidTopic                  = sentinel(CodeInvalidTopic)
	ErrAcknowledgementLengthMismatch = sentinel(CodeAcknowledgementLengthMismatch)
	ErrProtocol                      = sentinel(CodeProtocol)
	ErrEncode                        = sentinel(CodeEncode)
	ErrConfiguration                 = sentinel(CodeConfiguration)
	ErrTimeout                       = sentinel(CodeTimeout)
	ErrNotConnected                  = sentinel(CodeNotConnected)
	ErrIO                            = sentinel(CodeIO)
	ErrRuntime                       = sentinel(CodeRuntime)

	ErrAgain  = sentinel(CodeAgain)
	ErrIntr   = sentinel(CodeIntr)
	ErrInval  = sentinel(CodeInval)
	ErrClosed = sentinel(CodeClosed)
	ErrPanic  = sentinel(CodePanic)
)

func sentinel(c Code) *Error {
	return newError(c, -1, c.String(), "", 0)
}

// newError is the error of the code c with the reason byte it came with
// (-1 or 0 for none) and the record's text, condition and OS error.
func newError(c Code, reason int, message, condition string, osCode int) *Error {
	k := kindOf(c, reason)
	err := &Error{Code: c, Kind: k, Message: message, ReasonCode: -1, Condition: condition}
	if b, ok := k.ReasonCode(); ok {
		err.ReasonCode = int(b)
	}
	if k == KindIo {
		err.OSCode = osCode
	}
	if err.Message == "" {
		err.Message = c.String()
	}
	return err
}

// failure is the error of a failure of libweida_mqtt (lib's Error).
func failure(f internal.Failure) error {
	return newError(Code(f.Code), f.Reason, f.Message, f.Condition, f.OSCode)
}
