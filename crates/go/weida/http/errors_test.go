package http

// The unit tier: the 14 variants of the Rust Error as Kinds, the mapping
// from what the library recorded, and what every *Error carries (the
// Python package's tests/unit/test_errors.py). No socket.

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// variants are the kinds of the Rust Error's variants, in the library's
// code order (docs/c/http.md: codes 1 to 14).
var variants = []Kind{
	KindIo, KindRuntime, KindDecodeError, KindEncodeError, KindTls, KindTimeout, KindProtocolError,
	KindReset, KindGoingAway, KindConnectionClosed, KindTooLarge, KindUnsupported, KindConfiguration,
	KindInvalidUrl,
}

// abi are the kinds of the C ABI's own codes.
var abi = []Kind{KindInvalidArgument, KindClosed, KindPanic, KindInterrupted}

// sentinels is every code with its sentinel.
var sentinels = map[Code]*Error{
	CodeIO: ErrIO, CodeRuntime: ErrRuntime, CodeDecode: ErrDecode, CodeEncode: ErrEncode, CodeTLS: ErrTLS,
	CodeTimeout: ErrTimeout, CodeProtocol: ErrProtocol, CodeReset: ErrReset, CodeGoingAway: ErrGoingAway,
	CodeConnectionClosed: ErrConnectionClosed, CodeTooLarge: ErrTooLarge, CodeUnsupported: ErrUnsupported,
	CodeConfiguration: ErrConfiguration, CodeInvalidURL: ErrInvalidURL,
	CodeAgain: ErrAgain, CodeIntr: ErrIntr, CodeInval: ErrInval, CodeClosed: ErrClosed, CodePanic: ErrPanic,
}

func TestTheFamilyIsThe14VariantsAndTheABICodes(t *testing.T) {
	seen := map[Kind]bool{}
	for _, k := range append(append([]Kind{}, variants...), abi...) {
		if seen[k] {
			t.Errorf("%s twice", k)
		}
		seen[k] = true
	}
	// Every kind the mapping answers is one of the family, and every one of
	// the family is answered for some code.
	answered := map[Kind]bool{}
	for code, k := range kinds {
		if !seen[k] {
			t.Errorf("code %d is %s, which is no kind of the family", code, k)
		}
		answered[k] = true
	}
	if len(answered) != len(seen) {
		t.Errorf("%d kinds answered for the %d of the family", len(answered), len(seen))
	}
}

func TestTheCodesAreTheLibrarysInDeclarationOrder(t *testing.T) {
	for i, k := range variants {
		if got := kindOf(Code(i + 1)); got != k {
			t.Errorf("code %d is %s, want %s", i+1, got, k)
		}
	}
}

func TestEveryCodeMatchesItsSentinel(t *testing.T) {
	if len(sentinels) != 19 {
		t.Fatalf("%d sentinels for the 14 library codes and the 5 of the ABI", len(sentinels))
	}
	for code, s := range sentinels {
		if s.Code != code || code.String() == "unknown error" || s.Message != code.String() {
			t.Errorf("code %d: sentinel %+v, description %q", code, s, code.String())
		}
		failure := fmt.Errorf("wrapped: %w", newError(internal.Failure{Code: int(code), Message: "detail", Max: -1}))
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
	err := error(newError(internal.Failure{Code: int(CodeInvalidURL), Message: "why", Max: -1}))
	var failure *Error
	if !errors.As(err, &failure) {
		t.Fatal("no *Error")
	}
	if failure.Kind != KindInvalidUrl || failure.Message != "why" || failure.Condition != "" ||
		failure.OSCode != 0 || failure.ReasonCode != -1 || failure.Max != -1 || err.Error() != "weida_http: why" {
		t.Errorf("%+v, %q", failure, err.Error())
	}
	// The kind is what a caller branches on, Python's `except InvalidUrl`.
	if !errors.Is(err, KindInvalidUrl) || errors.Is(err, KindIo) || !errors.Is(err, ErrInvalidURL) {
		t.Error("errors.Is does not match the kind and the code alone")
	}
}

func TestACodeIsItsKind(t *testing.T) {
	for code, k := range map[Code]Kind{
		CodeIO: KindIo, CodeTimeout: KindTimeout, CodeProtocol: KindProtocolError, CodeReset: KindReset,
		CodeGoingAway: KindGoingAway, CodeConnectionClosed: KindConnectionClosed, CodeTooLarge: KindTooLarge,
		CodeUnsupported: KindUnsupported, CodeConfiguration: KindConfiguration, CodeInvalidURL: KindInvalidUrl,
		CodeIntr: KindInterrupted, CodeInval: KindInvalidArgument, CodeClosed: KindClosed, CodePanic: KindPanic,
	} {
		if got := kindOf(code); got != k {
			t.Errorf("code %d: %s, want %s", code, got, k)
		}
	}
}

func TestACallersOwnWaitGivingUpIsATimeout(t *testing.T) {
	// EAGAIN is not the library's Timeout (a step that ran out) but means
	// the same to the caller of a blocking call; a Go caller's own wait
	// ends with its context's error instead and never sees it.
	if got := kindOf(CodeAgain); got != KindTimeout {
		t.Errorf("EAGAIN is %s", got)
	}
	if errors.Is(ErrAgain, ErrTimeout) || !errors.Is(ErrAgain, KindTimeout) || !errors.Is(ErrTimeout, KindTimeout) {
		t.Error("EAGAIN and ETIMEOUT are two codes of one kind")
	}
}

func TestACodeTheHeaderDoesNotHaveIsTheBase(t *testing.T) {
	err := newError(internal.Failure{Code: 77, Message: "unheard of", Max: -1})
	if err.Kind != KindHttpError || err.Code != 77 || err.Message != "unheard of" {
		t.Errorf("%+v", err)
	}
}

func TestAnIoFailureKeepsTheOSError(t *testing.T) {
	if err := newError(internal.Failure{Code: int(CodeIO), Message: "refused", OSCode: 111, Max: -1}); err.Kind != KindIo || err.OSCode != 111 {
		t.Errorf("%+v", err)
	}
	if err := newError(internal.Failure{Code: int(CodeTimeout), OSCode: 111, Max: -1}); err.OSCode != 0 {
		t.Errorf("an OS error on a failure that is no Io: %+v", err)
	}
}

func TestAResetKeepsTheCodeAndATooLargeTheCap(t *testing.T) {
	reset := newError(internal.Failure{Code: int(CodeReset), Reason: 8, Max: -1})
	if reset.Kind != KindReset || reset.ReasonCode != 8 || reset.Max != -1 {
		t.Errorf("%+v", reset)
	}
	// 0 is a reset code of its own (HTTP/2's NO_ERROR), not none.
	if zero := newError(internal.Failure{Code: int(CodeReset), Max: -1}); zero.ReasonCode != 0 {
		t.Errorf("%+v", zero)
	}
	large := newError(internal.Failure{Code: int(CodeTooLarge), Max: 4, Reason: 3})
	if large.Kind != KindTooLarge || large.Max != 4 || large.ReasonCode != -1 {
		t.Errorf("%+v", large)
	}
	if other := newError(internal.Failure{Code: int(CodeDecode), Max: 4, Reason: 3}); other.Max != -1 || other.ReasonCode != -1 {
		t.Errorf("a cap or a reset code on a failure that is neither: %+v", other)
	}
}

func TestTheConditionIsKept(t *testing.T) {
	err := newError(internal.Failure{Code: int(CodeTimeout), Message: "slow", Condition: "the TCP connect", Max: -1})
	if err.Condition != "the TCP connect" {
		t.Errorf("%+v", err)
	}
}

func TestAURLTheLibraryRefusesNamesTheRule(t *testing.T) {
	_, err := ParseURL("ftp://example.test/")
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindInvalidUrl || !strings.Contains(failure.Message, "ftp") {
		t.Errorf("%v, want InvalidUrl naming the input", err)
	}
}

func TestAnABICodeIsNotConfusedWithAnEarlierFailure(t *testing.T) {
	// An earlier failure leaves a record on the thread; the ABI's own codes
	// must not read it, whether the library returned them or the Go side.
	_, _ = ParseURL("ftp://example.test/")
	c := must(NewClient(nil, nil))(t)
	c.Close()
	_, err := c.Request(t.Context(), MethodGet, "http://127.0.0.1:1/", nil, nil)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindClosed || strings.Contains(failure.Message, "ftp") {
		t.Errorf("an ECLOSED of the Go side after an InvalidUrl: %v", err)
	}
	_, _ = ParseURL("ftp://example.test/")
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	_, err = s.BindTCP(t.Context(), "localhost:80")
	if !errors.As(err, &failure) || failure.Kind != KindInvalidArgument || strings.Contains(failure.Message, "ftp") {
		t.Errorf("an EINVAL of the library after an InvalidUrl: %v", err)
	}
	if err := lib.Fail(internal.EINVAL, ""); err.(*Error).Message != CodeInval.String() {
		t.Errorf("a failure the Go side makes without a text: %v", err)
	}
}

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }
