package amqp

// The unit tier: AMQP's error conditions and this client's failures as
// Kinds, the mapping from what the library recorded, and what every *Error
// carries (the Python package's tests/unit/test_errors.py). No socket.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }

// client are the kinds of the 17 variants of the library's error, in
// declaration order.
var client = []Kind{
	KindIo, KindRuntime, KindDecode, KindEncode, KindBadProtocolHeader, KindSecurityLayerRequired,
	KindVersionMismatch, KindSasl, KindNoSharedSaslMechanism, KindTls, KindClosed, KindLocal,
	KindIdleTimeout, KindWriteTimeout, KindHandshakeTimeout, KindConnectionGone, KindConfiguration,
}

// abi are the kinds of the C ABI's own codes.
var abi = []Kind{KindTimeout, KindInterrupted, KindInvalidArgument, KindHandleClosed, KindPanic}

// conditions is the specification's table (Part 2 sections 2.8.15 to
// 2.8.18, Part 4 section 4.5.8), written out again.
var conditions = map[Kind]string{
	"InternalError":             "amqp:internal-error",
	"NotFound":                  "amqp:not-found",
	"UnauthorizedAccess":        "amqp:unauthorized-access",
	"DecodeError":               "amqp:decode-error",
	"ResourceLimitExceeded":     "amqp:resource-limit-exceeded",
	"NotAllowed":                "amqp:not-allowed",
	"InvalidField":              "amqp:invalid-field",
	"NotImplemented":            "amqp:not-implemented",
	"ResourceLocked":            "amqp:resource-locked",
	"PreconditionFailed":        "amqp:precondition-failed",
	"ResourceDeleted":           "amqp:resource-deleted",
	"IllegalState":              "amqp:illegal-state",
	"FrameSizeTooSmall":         "amqp:frame-size-too-small",
	"ConnectionForced":          "amqp:connection:forced",
	"ConnectionFramingError":    "amqp:connection:framing-error",
	"ConnectionRedirect":        "amqp:connection:redirect",
	"SessionWindowViolation":    "amqp:session:window-violation",
	"SessionErrantLink":         "amqp:session:errant-link",
	"SessionHandleInUse":        "amqp:session:handle-in-use",
	"SessionUnattachedHandle":   "amqp:session:unattached-handle",
	"LinkDetachForced":          "amqp:link:detach-forced",
	"LinkTransferLimitExceeded": "amqp:link:transfer-limit-exceeded",
	"LinkMessageSizeExceeded":   "amqp:link:message-size-exceeded",
	"LinkRedirect":              "amqp:link:redirect",
	"LinkStolen":                "amqp:link:stolen",
	"TransactionUnknownId":      "amqp:transaction:unknown-id",
	"TransactionRollback":       "amqp:transaction:rollback",
	"TransactionTimeout":        "amqp:transaction:timeout",
}

// codes are the library's 17 codes and the ABI's five, in their order.
var codes = []Code{
	CodeIO, CodeRuntime, CodeDecode, CodeEncode, CodeBadProtocolHeader, CodeSecurityLayerRequired,
	CodeVersionMismatch, CodeSASL, CodeNoSharedSASLMechanism, CodeTLS, CodeConnectionClosed, CodeLocal,
	CodeIdleTimeout, CodeWriteTimeout, CodeHandshakeTimeout, CodeConnectionGone, CodeConfiguration,
	CodeAgain, CodeIntr, CodeInval, CodeClosed, CodePanic,
}

func TestTheFamilyIsThe17VariantsThe28ConditionsAndTheABICodes(t *testing.T) {
	if len(client)+len(conditions)+1 != 46 {
		t.Fatal("the 45 kinds and the base of the previous binding")
	}
	for i, c := range codes {
		want := append(slices.Clone(client), abi...)[i]
		if got := kindOf(c, ""); got != want {
			t.Errorf("code %d is %s, want %s", c, got, want)
		}
	}
	if len(plainKinds) != len(client)+len(abi) {
		t.Errorf("%d codes have a kind", len(plainKinds))
	}
	for k := range conditions {
		if slices.Contains(client, k) || slices.Contains(abi, k) {
			t.Errorf("the condition %s would shadow a failure of the client", k)
		}
	}
}

func TestTheConditionTableIsTheSpecifications(t *testing.T) {
	if !maps.Equal(Conditions, conditions) {
		t.Errorf("Conditions = %v", Conditions)
	}
	if symbols := slices.Collect(maps.Values(conditions)); len(slices.Compact(slices.Sorted(slices.Values(symbols)))) != 28 {
		t.Error("28 distinct symbols")
	}
}

func TestAConditionIsItsOwnKind(t *testing.T) {
	for k, symbol := range conditions {
		got, ok := k.Symbol()
		if !ok || got != symbol {
			t.Errorf("%s.Symbol() = %q %v", k, got, ok)
		}
		for _, c := range []Code{CodeConnectionClosed, CodeLocal} {
			err := newError(c, 0, "why", symbol, 0)
			if err.Kind != k || !errors.Is(err, k) || err.Condition != symbol || err.Message != "why" {
				t.Errorf("%s closed with %s: %+v", c, symbol, err)
			}
		}
	}
}

func TestAFailureOfTheClientHasNoSymbol(t *testing.T) {
	for _, k := range append(slices.Clone(client), abi...) {
		if _, ok := k.Symbol(); ok {
			t.Errorf("%s has a symbol", k)
		}
	}
	for _, c := range codes {
		if err := newError(c, 0, "why", "", 0); err.Condition != "" || (c != CodeSASL && err.ReasonCode != -1) {
			t.Errorf("%s: %+v", c, err)
		}
	}
}

func TestEveryCodeMatchesItsSentinelAndHasADescription(t *testing.T) {
	sentinels := []*Error{
		ErrIO, ErrRuntime, ErrDecode, ErrEncode, ErrBadProtocolHeader, ErrSecurityLayerRequired,
		ErrVersionMismatch, ErrSASL, ErrNoSharedSASLMechanism, ErrTLS, ErrConnectionClosed, ErrLocal,
		ErrIdleTimeout, ErrWriteTimeout, ErrHandshakeTimeout, ErrConnectionGone, ErrConfiguration,
		ErrAgain, ErrIntr, ErrInval, ErrClosed, ErrPanic,
	}
	for i, c := range codes {
		if c.String() == "" || c.String() == "unknown error" {
			t.Errorf("code %d: %q", c, c.String())
		}
		err := failure(internal.Failure{Code: int(c), Max: -1})
		for j, s := range sentinels {
			if errors.Is(err, s) != (i == j) {
				t.Errorf("errors.Is(%s, sentinel %d) = %v", c, j, !(i == j))
			}
		}
		if err.(*Error).Message != c.String() {
			t.Errorf("%s without a record says %q", c, err.(*Error).Message)
		}
	}
}

func TestACodeThisPackageDoesNotKnowIsTheBaseAndSaysSo(t *testing.T) {
	err := failure(internal.Failure{Code: 4242, Message: "from a newer library", Max: -1}).(*Error)
	if err.Kind != KindAmqpError || err.Code != 4242 || err.Message != "from a newer library" {
		t.Errorf("%+v", err)
	}
	if Code(4242).String() != "unknown error" {
		t.Errorf("%q", Code(4242).String())
	}
}

func TestAConditionBeatsTheVariantThatCarriedIt(t *testing.T) {
	for _, c := range []Code{CodeConnectionClosed, CodeLocal} {
		if kindOf(c, "amqp:link:stolen") != KindLinkStolen || kindOf(c, "amqp:resource-limit-exceeded") != KindResourceLimitExceeded {
			t.Errorf("%s: the condition did not win", c)
		}
	}
}

func TestAVendorConditionFallsBackToTheVariant(t *testing.T) {
	// A symbol outside the specification's table has no kind of its own.
	if kindOf(CodeConnectionClosed, "com.microsoft:timeout") != KindClosed || kindOf(CodeLocal, "com.microsoft:timeout") != KindLocal {
		t.Error("a vendor condition did not fall back")
	}
	err := newError(CodeConnectionClosed, 0, "closed: com.microsoft:timeout", "com.microsoft:timeout", 0)
	if err.Condition != "com.microsoft:timeout" || !errors.Is(err, ErrConnectionClosed) || !errors.Is(err, KindClosed) {
		t.Errorf("%+v", err)
	}
}

func TestAConditionMeansNothingToAFailureThatIsNotAClose(t *testing.T) {
	if kindOf(CodeIO, "amqp:link:stolen") != KindIo {
		t.Error("an Io failure took a condition's kind")
	}
}

func TestAClientSideFailureKeepsItsVariantName(t *testing.T) {
	err := newError(CodeHandshakeTimeout, 0, "timed out", "open", 0)
	if err.Kind != KindHandshakeTimeout || err.Condition != "open" {
		t.Errorf("%+v: the step is the condition", err)
	}
	if kindOf(CodeConnectionGone, "") != KindConnectionGone {
		t.Error("ConnectionGone")
	}
}

func TestTheNamesThatReadAlikeStayApart(t *testing.T) {
	// The peer closing the connection is not a handle that was closed, and
	// a deadline of the library is not the caller's own wait giving up.
	for c, k := range map[Code]Kind{
		CodeConnectionClosed: KindClosed, CodeClosed: KindHandleClosed, CodeAgain: KindTimeout,
		CodeHandshakeTimeout: KindHandshakeTimeout, CodeConfiguration: KindConfiguration, CodeInval: KindInvalidArgument,
	} {
		if kindOf(c, "") != k {
			t.Errorf("%s is %s, want %s", c, kindOf(c, ""), k)
		}
	}
	if errors.Is(ErrClosed, ErrConnectionClosed) || errors.Is(ErrConnectionClosed, KindHandleClosed) {
		t.Error("a closed handle and a closed connection are one")
	}
}

func TestARefusedSASLCarriesItsCode(t *testing.T) {
	err := failure(internal.Failure{Code: int(CodeSASL), Reason: SASLCodeAuth, Message: "refused", Max: -1}).(*Error)
	if err.Kind != KindSasl || err.ReasonCode != SASLCodeAuth {
		t.Errorf("%+v", err)
	}
}

func TestAnIoFailureCarriesTheOSErrorAndOnlyIt(t *testing.T) {
	if err := failure(internal.Failure{Code: int(CodeIO), OSCode: 111, Max: -1}).(*Error); err.OSCode != 111 || err.Kind != KindIo {
		t.Errorf("%+v", err)
	}
	if err := failure(internal.Failure{Code: int(CodeTLS), OSCode: 111, Max: -1}).(*Error); err.OSCode != 0 {
		t.Errorf("a Tls failure carries an OS error: %+v", err)
	}
}

func TestAnErrorReadsAsItsMessage(t *testing.T) {
	err := newError(CodeConnectionClosed, 0, "no such queue", "amqp:not-found", 0)
	if err.Error() != "weida_amqp: no such queue" || err.Kind != KindNotFound || err.Kind.Error() != "NotFound" {
		t.Errorf("%v %s", err, err.Kind)
	}
	var as *Error
	if !errors.As(error(err), &as) || as != err {
		t.Error("errors.As")
	}
}

func TestARefusedOptionNamesTheValue(t *testing.T) {
	// 511 is below the 512 both peers MUST accept.
	_, err := (&ConnectOptions{MaxFrameSize: 511}).Validate()
	var refused *Error
	if !errors.As(err, &refused) || refused.Kind != KindConfiguration || !strings.Contains(refused.Message, "MIN-MAX-FRAME-SIZE") {
		t.Fatalf("%v, want Configuration naming MIN-MAX-FRAME-SIZE", err)
	}
}

func TestTheABICodesRecordNothingAndAreNotConfusedWithAnEarlierFailure(t *testing.T) {
	// An earlier failure of this thread leaves a record; a closed handle
	// reads none.
	if _, err := (&ConnectOptions{MaxFrameSize: 511}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Fatal(err)
	}
	c := must(NewContext(1))(t)
	c.Close()
	_, err := c.Connect(context.Background(), "127.0.0.1", 1, nil)
	var closed *Error
	if !errors.As(err, &closed) || closed.Kind != KindHandleClosed || closed.Message != CodeClosed.String() {
		t.Fatalf("%v, want HandleClosed with no record", err)
	}
}

func TestAnOutcomeErrorNamesItsDeliveryAndUnwraps(t *testing.T) {
	err := error(&OutcomeError{DeliveryID: 7, Err: context.DeadlineExceeded})
	var o *OutcomeError
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &o) || o.DeliveryID != 7 || !strings.Contains(err.Error(), "delivery 7") {
		t.Errorf("%v", err)
	}
}
