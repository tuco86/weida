package mqtt

// The unit tier: MQTT's reason codes as Kinds, the mapping from what the
// library recorded, and what every *Error carries (the Python package's
// tests/unit/test_errors.py). No socket.

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// coded are the 36 kinds named for MQTT reason codes, with their bytes.
var coded = map[Kind]byte{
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

// uncoded are the 14 kinds of failures MQTT gives no byte.
var uncoded = []Kind{
	KindConnectionClosed, KindNotConnected, KindTimeout, KindConfiguration, KindInvalidTopic,
	KindUnexpectedPacket, KindAuthenticationMethodMismatch, KindAuthenticationFailed,
	KindSessionPresentWithoutState, KindQuotaExhausted, KindAcknowledgementLengthMismatch,
	KindEncodeError, KindIo, KindRuntime,
}

// abi are the kinds of the C ABI's own codes.
var abi = []Kind{KindInvalidArgument, KindClosed, KindPanic, KindInterrupted}

func TestTheFamilyIsThe51KindsOfThePythonPackageAndTheABICodes(t *testing.T) {
	if len(coded)+len(uncoded)+1 != 51 {
		t.Fatalf("%d coded and %d uncoded kinds and the base are not Python's 51 classes", len(coded), len(uncoded))
	}
	seen := map[Kind]bool{KindMqttError: true}
	for k := range coded {
		seen[k] = true
	}
	for _, k := range append(append([]Kind{}, uncoded...), abi...) {
		if seen[k] {
			t.Errorf("%s twice", k)
		}
		seen[k] = true
	}
	// Every kind the mapping can answer is one of the family.
	for _, table := range []map[int]Kind{connectKinds, disconnectKinds, unavailableKinds} {
		for _, k := range table {
			if !seen[k] {
				t.Errorf("the mapping answers %s, which is no kind of the family", k)
			}
		}
	}
	for _, k := range plainKinds {
		if !seen[k] {
			t.Errorf("the mapping answers %s, which is no kind of the family", k)
		}
	}
}

func TestACodedKindCarriesItsByte(t *testing.T) {
	for k, b := range coded {
		got, ok := k.ReasonCode()
		if !ok || got != b {
			t.Errorf("%s: byte 0x%02X %v, want 0x%02X", k, got, ok, b)
		}
	}
}

func TestAFailureWithNoByteHasNone(t *testing.T) {
	for _, k := range append(append([]Kind{KindMqttError}, uncoded...), abi...) {
		if b, ok := k.ReasonCode(); ok {
			t.Errorf("%s carries the byte 0x%02X", k, b)
		}
	}
}

func TestEveryCodeMatchesItsSentinel(t *testing.T) {
	sentinels := map[Code]*Error{
		CodeConnectionRefused: ErrConnectionRefused, CodeServerDisconnected: ErrServerDisconnected,
		CodeConnectionClosed: ErrConnectionClosed, CodeUnavailable: ErrUnavailable,
		CodeUnexpectedPacket: ErrUnexpectedPacket, CodeAuthenticationMethodMismatch: ErrAuthenticationMethodMismatch,
		CodeAuthenticationFailed: ErrAuthenticationFailed, CodeSessionPresentWithoutState: ErrSessionPresentWithoutState,
		CodeQuotaExhausted: ErrQuotaExhausted, CodeReceiveMaximumExceeded: ErrReceiveMaximumExceeded,
		CodeInvalidTopic: ErrInvalidTopic, CodeAcknowledgementLengthMismatch: ErrAcknowledgementLengthMismatch,
		CodeProtocol: ErrProtocol, CodeEncode: ErrEncode, CodeConfiguration: ErrConfiguration,
		CodeTimeout: ErrTimeout, CodeNotConnected: ErrNotConnected, CodeIO: ErrIO, CodeRuntime: ErrRuntime,
		CodeAgain: ErrAgain, CodeIntr: ErrIntr, CodeInval: ErrInval, CodeClosed: ErrClosed, CodePanic: ErrPanic,
	}
	if len(sentinels) != 24 {
		t.Fatalf("%d sentinels for the 19 library codes and the 5 of the ABI", len(sentinels))
	}
	for code, s := range sentinels {
		if s.Code != code || code.String() == "unknown error" || s.Message != code.String() {
			t.Errorf("code %d: sentinel %+v, description %q", code, s, code.String())
		}
		failure := fmt.Errorf("wrapped: %w", newError(code, -1, "detail", "", 0))
		for other, o := range sentinels {
			if got := errors.Is(failure, o); got != (other == code) {
				t.Errorf("errors.Is(code %d, sentinel of %d) = %v", code, other, got)
			}
		}
	}
}

func TestAnUnknownCodeIsAnUnknownError(t *testing.T) {
	if got := Code(9999).String(); got != "unknown error" {
		t.Fatalf("Code(9999).String() = %q", got)
	}
}

func TestAnErrorCarriesItsCodeKindAndMessage(t *testing.T) {
	err := error(newError(CodeConnectionRefused, 0x87, "the broker said no", "", 0))
	var failure *Error
	if !errors.As(err, &failure) {
		t.Fatal("no *Error")
	}
	if failure.Kind != KindNotAuthorized || failure.ReasonCode != 0x87 || failure.Message != "the broker said no" ||
		failure.Condition != "" || err.Error() != "weida_mqtt: the broker said no" {
		t.Errorf("%+v, %q", failure, err.Error())
	}
	// The kind is what a caller branches on, Python's `except NotAuthorized`.
	if !errors.Is(err, KindNotAuthorized) || errors.Is(err, KindBanned) || !errors.Is(err, ErrConnectionRefused) {
		t.Error("errors.Is does not match the kind and the code alone")
	}
	cause := errors.New("the keyring is locked")
	failure.Cause = cause
	if !errors.Is(err, cause) || errors.Unwrap(err) != cause {
		t.Error("the cause is not unwrapped")
	}
}

func TestARefusedConnectIsTheKindOfItsConnackCode(t *testing.T) {
	expect(t, CodeConnectionRefused, 0x87, KindNotAuthorized)
	expect(t, CodeConnectionRefused, 0x86, KindBadUserNameOrPassword)
}

func TestAServerDisconnectIsTheKindOfItsDisconnectCode(t *testing.T) {
	expect(t, CodeServerDisconnected, 0x8E, KindSessionTakenOver)
	expect(t, CodeServerDisconnected, 0x00, KindNormalDisconnection)
}

func TestARefusedFeatureIsTheKindOfTheCodeTheServerWouldHaveSent(t *testing.T) {
	for reason, k := range map[int]Kind{
		0x9A: KindRetainNotSupported, 0x9B: KindQosNotSupported, 0x9E: KindSharedSubscriptionsNotSupported,
		0xA1: KindSubscriptionIdentifiersNotSupported, 0xA2: KindWildcardSubscriptionsNotSupported,
		0x94: KindTopicAliasInvalid,
	} {
		expect(t, CodeUnavailable, reason, k)
	}
	expect(t, CodeUnavailable, 0, KindConfiguration)
}

func TestAProtocolFailureIsTheCodeThisClientWouldSend(t *testing.T) {
	expect(t, CodeProtocol, 0x81, KindMalformedPacket)
	expect(t, CodeProtocol, 0x82, KindProtocolError)
	expect(t, CodeProtocol, -1, KindProtocolError)
	// 0 is no byte, not a normal disconnection.
	expect(t, CodeProtocol, 0, KindProtocolError)
}

func TestAReasonByteNoKindNamesIsNotSilentlyAnotherKind(t *testing.T) {
	expect(t, CodeConnectionRefused, 0x42, KindUnspecifiedError)
	if err := newError(CodeConnectionRefused, 0x42, "x", "", 0); err.ReasonCode != 0x80 {
		t.Errorf("the byte of UnspecifiedError is 0x80, not 0x%02X", err.ReasonCode)
	}
}

func TestTheFailuresWithNoByteMapOneToOne(t *testing.T) {
	for code, k := range map[Code]Kind{
		CodeConnectionClosed: KindConnectionClosed, CodeUnexpectedPacket: KindUnexpectedPacket,
		CodeAuthenticationFailed: KindAuthenticationFailed, CodeReceiveMaximumExceeded: KindReceiveMaximumExceeded,
		CodeInvalidTopic: KindInvalidTopic, CodeNotConnected: KindNotConnected, CodeTimeout: KindTimeout,
		CodeIO: KindIo, CodeRuntime: KindRuntime, CodeEncode: KindEncodeError,
	} {
		expect(t, code, -1, k)
	}
}

func TestACallersOwnWaitGivingUpIsATimeout(t *testing.T) {
	// EAGAIN is not the library's Timeout (a connect that ran out) but means
	// the same to the caller of a receive; a Go caller's own wait ends
	// with its context's error instead and never sees it.
	expect(t, CodeAgain, -1, KindTimeout)
	expect(t, CodeIntr, -1, KindInterrupted)
	expect(t, CodeInval, -1, KindInvalidArgument)
	expect(t, CodeClosed, -1, KindClosed)
	expect(t, CodePanic, -1, KindPanic)
}

func TestACodeThisPackageDoesNotKnowIsTheBaseAndSaysSo(t *testing.T) {
	err := newError(Code(4242), -1, "from a newer library", "", 0)
	if err.Kind != KindMqttError || err.Message != "from a newer library" || err.ReasonCode != -1 || err.Code != 4242 {
		t.Errorf("%+v", err)
	}
}

func TestAnIoFailureCarriesTheOSError(t *testing.T) {
	if err := newError(CodeIO, -1, "refused", "", 111); err.Kind != KindIo || err.OSCode != 111 {
		t.Errorf("%+v", err)
	}
	if err := newError(CodeTimeout, -1, "late", "", 111); err.OSCode != 0 {
		t.Errorf("an OS error on a failure that is no Io: %+v", err)
	}
}

func TestARefusedTopicFilterCarriesTheRuleItBroke(t *testing.T) {
	err := CheckTopicFilter("a/#/b")
	var failure *Error
	if !errors.As(err, &failure) || !errors.Is(err, ErrInvalidTopic) || failure.Kind != KindInvalidTopic {
		t.Fatalf("%v, want ErrInvalidTopic", err)
	}
	if failure.ReasonCode != -1 || !strings.Contains(failure.Message, "#") || failure.Condition == "" {
		t.Errorf("the grammar has no code, the text names the #, the condition the rule: %+v", failure)
	}
}

func TestASuccessIsReturned(t *testing.T) {
	if ok, err := Matches("a/+", "a/b"); !ok || err != nil {
		t.Errorf("Matches: %v %v", ok, err)
	}
}

func TestTheABICodesAreNotConfusedWithAnEarlierFailure(t *testing.T) {
	// An earlier failure leaves a record on the thread; the ABI's own codes
	// must not read it, whether the library returned them or the Go side.
	_ = CheckTopicFilter("a/#/b")
	_, err := (Subscription{Filter: "a", RetainHandling: 4}).build()
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != CodeInval || strings.Contains(failure.Message, "#") {
		t.Errorf("an EINVAL of the library after an InvalidTopic: %v", err)
	}
	s := must(NewSession("c", nil))(t)
	s.Close()
	_ = CheckTopicFilter("a/#/b")
	if err := s.Clear(); !errors.As(err, &failure) || failure.Kind != KindClosed || strings.Contains(failure.Message, "#") {
		t.Errorf("an ECLOSED of the Go side after an InvalidTopic: %v", err)
	}
	if err := lib.Fail(internal.EINVAL, ""); err.(*Error).Message != CodeInval.String() {
		t.Errorf("a failure the Go side makes without a text: %v", err)
	}
}

func expect(t *testing.T, code Code, reason int, want Kind) {
	t.Helper()
	if got := kindOf(code, reason); got != want {
		t.Errorf("code %d, reason %d: %s, want %s", code, reason, got, want)
	}
}

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }
