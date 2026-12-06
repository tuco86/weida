package nats

// The unit tier: the library's failures as Kinds, the mapping from what the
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

// library are the kinds of the variants of weida_nats::Error, in the
// library's order (codes 1 to 25): the Python package's classes.
var library = []Kind{
	KindIo, KindRuntime, KindDecode, KindEncode, KindProtocol, KindServer, KindAuthenticationRequired,
	KindNonceMissing, KindSignature, KindTlsRequired, KindTlsUnsupported, KindTls, KindPayloadTooLarge,
	KindControlLineTooLong, KindHeadersUnsupported, KindNoResponders, KindRequestTimeout,
	KindStaleConnection, KindHandshakeTimeout, KindWriteTimeout, KindConnectionGone,
	KindTooManySubscriptions, KindTooManyPendingRequests, KindInvalidSubject, KindConfiguration,
}

// libraryNames are the Python package's class names of the same, in order.
var libraryNames = []string{
	"Io", "Runtime", "Decode", "Encode", "Protocol", "Server", "AuthenticationRequired", "NonceMissing",
	"Signature", "TlsRequired", "TlsUnsupported", "Tls", "PayloadTooLarge", "ControlLineTooLong",
	"HeadersUnsupported", "NoResponders", "RequestTimeout", "StaleConnection", "HandshakeTimeout",
	"WriteTimeout", "ConnectionGone", "TooManySubscriptions", "TooManyPendingRequests", "InvalidSubject",
	"Configuration",
}

// abi are the kinds of the C ABI's own codes, Python's four classes.
var abi = map[Kind]string{
	KindInvalidArgument: "InvalidArgument", KindClosed: "Closed", KindPanic: "Panic", KindInterrupted: "Interrupted",
}

func TestTheFamilyIsTheLibrarysEnumAndTheABICodes(t *testing.T) {
	if len(library) != 25 {
		t.Fatalf("%d kinds, one per variant of weida_nats::Error is 25", len(library))
	}
	seen := map[Kind]bool{KindNatsError: true}
	for i, k := range library {
		// The codes are the library's declaration order, each the class of
		// its name.
		if got := kindOf(Code(i + 1)); got != k || string(k) != libraryNames[i] {
			t.Errorf("code %d: kind %s, want %s (%s)", i+1, got, k, libraryNames[i])
		}
		seen[k] = true
	}
	for k, name := range abi {
		if string(k) != name || seen[k] {
			t.Errorf("%s: twice, or not Python's %s", k, name)
		}
		seen[k] = true
	}
	for c, k := range kinds {
		if !seen[k] {
			t.Errorf("code %d maps to %s, which is no kind of the family", c, k)
		}
	}
	if KindNatsError != "NatsError" {
		t.Errorf("the base is %s", KindNatsError)
	}
}

func TestTheTwoFailuresOfRequestReplyAreDistinctKinds(t *testing.T) {
	noResponders := newError(CodeNoResponders, "nobody", "", -1, 0)
	timeout := newError(CodeRequestTimeout, "the window closed", "", -1, 0)
	if errors.Is(noResponders, KindRequestTimeout) || errors.Is(noResponders, ErrRequestTimeout) ||
		errors.Is(timeout, KindNoResponders) || errors.Is(timeout, ErrNoResponders) {
		t.Error("a 503 and a closed window are one kind")
	}
	if !errors.Is(noResponders, KindNoResponders) || !errors.Is(timeout, KindRequestTimeout) {
		t.Error("each is not its own kind")
	}
}

func TestAnErrorCarriesItsCodeKindAndMessage(t *testing.T) {
	err := error(newError(CodePayloadTooLarge, "17 octets is above the bound", "", -1, 0))
	var failure *Error
	if !errors.As(err, &failure) {
		t.Fatal("no *Error")
	}
	if failure.Kind != KindPayloadTooLarge || failure.Message != "17 octets is above the bound" || failure.Condition != "" ||
		failure.Max != -1 || failure.OSCode != 0 || err.Error() != "weida_nats: 17 octets is above the bound" {
		t.Errorf("%+v, %q", failure, err.Error())
	}
	if !errors.Is(err, KindPayloadTooLarge) || errors.Is(err, KindIo) || !errors.Is(err, ErrPayloadTooLarge) {
		t.Error("errors.Is does not match the kind and the code alone")
	}
	cause := errors.New("the key is locked")
	failure.Cause = cause
	if !errors.Is(err, cause) || errors.Unwrap(err) != cause {
		t.Error("the cause is not unwrapped")
	}
}

func TestEveryCodeMatchesItsSentinel(t *testing.T) {
	sentinels := map[Code]*Error{
		CodeIO: ErrIO, CodeRuntime: ErrRuntime, CodeDecode: ErrDecode, CodeEncode: ErrEncode,
		CodeProtocol: ErrProtocol, CodeServer: ErrServer, CodeAuthenticationRequired: ErrAuthenticationRequired,
		CodeNonceMissing: ErrNonceMissing, CodeSignature: ErrSignature, CodeTLSRequired: ErrTLSRequired,
		CodeTLSUnsupported: ErrTLSUnsupported, CodeTLS: ErrTLS, CodePayloadTooLarge: ErrPayloadTooLarge,
		CodeControlLineTooLong: ErrControlLineTooLong, CodeHeadersUnsupported: ErrHeadersUnsupported,
		CodeNoResponders: ErrNoResponders, CodeRequestTimeout: ErrRequestTimeout,
		CodeStaleConnection: ErrStaleConnection, CodeHandshakeTimeout: ErrHandshakeTimeout,
		CodeWriteTimeout: ErrWriteTimeout, CodeConnectionGone: ErrConnectionGone,
		CodeTooManySubscriptions: ErrTooManySubscriptions, CodeTooManyPendingRequests: ErrTooManyPendingRequests,
		CodeInvalidSubject: ErrInvalidSubject, CodeConfiguration: ErrConfiguration,
		CodeAgain: ErrAgain, CodeIntr: ErrIntr, CodeInval: ErrInval, CodeClosed: ErrClosed, CodePanic: ErrPanic,
	}
	if len(sentinels) != 30 {
		t.Fatalf("%d sentinels for the 25 library codes and the 5 of the ABI", len(sentinels))
	}
	for code, s := range sentinels {
		if s.Code != code || code.String() == "unknown error" || s.Message != code.String() {
			t.Errorf("code %d: sentinel %+v, description %q", code, s, code.String())
		}
		failure := fmt.Errorf("wrapped: %w", newError(code, "detail", "", -1, 0))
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

func TestACallersOwnWaitGivingUpIsARequestTimeout(t *testing.T) {
	// EAGAIN is not the library's RequestTimeout (a window that closed)
	// but means the same to the caller of a receive; a Go caller's own
	// wait ends with its context's error instead and never sees it.
	if k := kindOf(CodeAgain); k != KindRequestTimeout {
		t.Errorf("EAGAIN is %s", k)
	}
}

func TestTheOtherABICodes(t *testing.T) {
	for code, want := range map[Code]Kind{
		CodeIntr: KindInterrupted, CodeInval: KindInvalidArgument, CodeClosed: KindClosed, CodePanic: KindPanic,
	} {
		if k := kindOf(code); k != want {
			t.Errorf("code %d is %s, want %s", code, k, want)
		}
	}
}

func TestACodeThisPackageDoesNotKnowIsTheBaseAndSaysSo(t *testing.T) {
	err := newError(Code(4242), "from a newer library", "", -1, 0)
	if err.Kind != KindNatsError || err.Code != 4242 || err.Message != "from a newer library" {
		t.Errorf("%+v", err)
	}
}

func TestAnIoFailureCarriesTheOSError(t *testing.T) {
	if err := newError(CodeIO, "refused", "", -1, 111); err.Kind != KindIo || err.OSCode != 111 {
		t.Errorf("%+v", err)
	}
	if err := newError(CodeTLS, "refused", "", -1, 111); err.OSCode != 0 {
		t.Errorf("an OS error on a failure that is no Io: %+v", err)
	}
}

func TestTheBoundAndTheRuleAreFields(t *testing.T) {
	if err := newError(CodePayloadTooLarge, "too large", "", 16, 0); err.Max != 16 {
		t.Errorf("%+v", err)
	}
	if err := newError(CodeInvalidSubject, "bad", "an empty token", -1, 0); err.Condition != "an empty token" || err.Max != -1 {
		t.Errorf("%+v", err)
	}
}

func TestARefusedSubjectCarriesTheRuleItBroke(t *testing.T) {
	err := CheckPublishSubject("a..b")
	var failure *Error
	if !errors.As(err, &failure) || !errors.Is(err, ErrInvalidSubject) || failure.Kind != KindInvalidSubject {
		t.Fatalf("%v, want ErrInvalidSubject", err)
	}
	if failure.Message == "" || failure.Condition == "" || failure.Max != -1 {
		t.Errorf("the library names the rule: %+v", failure)
	}
}

func TestASuccessIsReturned(t *testing.T) {
	if ok, err := Matches("a.*", "a.b"); !ok || err != nil {
		t.Errorf("a.* and a.b: %v %v", ok, err)
	}
	if ok, err := Matches("a.*", "a.b.c"); ok || err != nil {
		t.Errorf("a.* and a.b.c: %v %v", ok, err)
	}
}

func TestTheABICodesAreNotConfusedWithAnEarlierFailure(t *testing.T) {
	// An earlier failure leaves a record on the thread; the ABI's own codes
	// must not read it, whether the library returned them or the Go side.
	_ = CheckPublishSubject("a..b")
	s := must(NewSigner())(t)
	s.Close()
	err := s.SetBound(0)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindClosed || failure.Condition != "" || strings.Contains(failure.Message, "token") {
		t.Errorf("an ECLOSED after an InvalidSubject: %+v", err)
	}
	if err := lib.Fail(internal.EINVAL, ""); err.(*Error).Message != CodeInval.String() {
		t.Errorf("a failure the Go side makes without a text: %v", err)
	}
}

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }
