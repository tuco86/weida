package nng

// The unit tier: NNG's errno vocabulary as Kinds, the mapping from what
// the library recorded, and what every *Error carries (the Python
// package's tests/unit/test_errors.py). No socket does I/O.

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// nngKinds are the 23 names of the Python package's classes for the
// library's variants.
var nngKinds = []Kind{
	KindESTATE, KindETIMEDOUT, KindECLOSED, KindEMSGSIZE, KindECONNREFUSED, KindECONNABORTED,
	KindECONNRESET, KindEUNREACHABLE, KindEADDRINUSE, KindEADDRINVAL, KindENOTSUP, KindEINVAL,
	KindEAGAIN, KindEPROTO, KindEPEERAUTH, KindEPERM, KindENOENT, KindEREADONLY, KindEWRITEONLY,
	KindECANCELED, KindEINTR, KindENOFILES, KindESYSERR,
}

// abiKinds are the kinds the C ABI adds: its own codes that have no NNG
// name.
var abiKinds = []Kind{KindInvalidArgument, KindClosed, KindPanic}

// sentinels is every code with its sentinel.
var sentinels = map[Code]*Error{
	CodeState: ErrState, CodeTimedOut: ErrTimedOut, CodeObjectClosed: ErrObjectClosed, CodeMsgSize: ErrMsgSize,
	CodeConnRefused: ErrConnRefused, CodeConnAborted: ErrConnAborted, CodeConnReset: ErrConnReset,
	CodeUnreachable: ErrUnreachable, CodeAddrInUse: ErrAddrInUse, CodeAddrInval: ErrAddrInval, CodeNotSup: ErrNotSup,
	CodeInvalidValue: ErrInvalidValue, CodeWouldBlock: ErrWouldBlock, CodeProto: ErrProto, CodePeerAuth: ErrPeerAuth,
	CodePerm: ErrPerm, CodeNoEnt: ErrNoEnt, CodeReadOnly: ErrReadOnly, CodeWriteOnly: ErrWriteOnly,
	CodeCanceled: ErrCanceled, CodeInterrupted: ErrInterrupted, CodeNoFiles: ErrNoFiles, CodeSysErr: ErrSysErr,
	CodeAgain: ErrAgain, CodeIntr: ErrIntr, CodeInval: ErrInval, CodeClosed: ErrClosed, CodePanic: ErrPanic,
}

func TestTheFamilyIsThe23KindsAndTheABICodes(t *testing.T) {
	if len(nngKinds) != 23 {
		t.Fatalf("%d kinds for the library's 23 variants", len(nngKinds))
	}
	family := map[Kind]bool{}
	for _, k := range append(append([]Kind{}, nngKinds...), abiKinds...) {
		if family[k] {
			t.Errorf("%s twice", k)
		}
		family[k] = true
	}
	for code, k := range kinds {
		if !family[k] {
			t.Errorf("code %d is %s, which is no kind of the family", code, k)
		}
	}
	for _, k := range nngKinds {
		if !strings.HasPrefix(string(k), "E") || strings.ToUpper(string(k)) != string(k) {
			t.Errorf("%s is not named for NNG's errno", k)
		}
	}
}

func TestEveryVariantOfTheLibraryHasItsOwnKind(t *testing.T) {
	seen := map[Kind]Code{}
	for code := Code(1); code <= 23; code++ {
		k := code.Kind()
		if k == KindNngError {
			t.Errorf("code %d has no kind", code)
		}
		if other, ok := seen[k]; ok {
			t.Errorf("codes %d and %d are both %s", other, code, k)
		}
		seen[k] = code
	}
	if len(seen) != 23 {
		t.Errorf("%d kinds for the 23 variants", len(seen))
	}
}

func TestEveryCodeMatchesItsSentinel(t *testing.T) {
	if len(sentinels) != 28 {
		t.Fatalf("%d sentinels for the library's 23 codes and the ABI's 5", len(sentinels))
	}
	for code, s := range sentinels {
		if s.Code != code || code.String() == "unknown error" || s.Message != code.String() || s.Kind != code.Kind() {
			t.Errorf("code %d: sentinel %+v, description %q", code, s, code.String())
		}
		failure := fmt.Errorf("wrapped: %w", newError(code, "detail", ""))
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

func TestAnErrorCarriesItsKindCauseAndCondition(t *testing.T) {
	err := error(newError(CodeState, "NNG_ESTATE: no request is outstanding", "NNG_ESTATE"))
	e := failed(t, err, KindESTATE)
	if e.Message != "no request is outstanding" || e.Condition != "NNG_ESTATE" || e.Code != CodeState {
		t.Errorf("%+v", e)
	}
	// The text is the library's again, condition first.
	if err.Error() != "weida_nng: NNG_ESTATE: no request is outstanding" {
		t.Errorf("%q", err.Error())
	}
	if !errors.Is(err, ErrState) || errors.Is(err, KindETIMEDOUT) || errors.Is(err, ErrTimedOut) {
		t.Error("errors.Is matches more than the code and the kind")
	}
	cause := errors.New("the gate's loop went away")
	e.Cause = cause
	if !errors.Is(err, cause) || errors.Unwrap(err) != cause {
		t.Error("the cause is not unwrapped")
	}
	if plain := newError(CodeClosed, "", ""); plain.Error() != "weida_nng: "+CodeClosed.String() || plain.Condition != "" {
		t.Errorf("an ABI code: %q, condition %q", plain.Error(), plain.Condition)
	}
}

func TestTheFourNamesThatReadLikeAnABICodeAreTheNNGNames(t *testing.T) {
	for code, want := range map[Code]Kind{
		CodeObjectClosed: KindECLOSED, CodeInvalidValue: KindEINVAL, CodeWouldBlock: KindEAGAIN, CodeInterrupted: KindEINTR,
	} {
		if got := code.Kind(); got != want {
			t.Errorf("code %d is %s, want %s", code, got, want)
		}
	}
}

func TestTheABIsOwnCodesAreNotThoseFour(t *testing.T) {
	for code, want := range map[Code]Kind{
		CodeClosed: KindClosed, CodeInval: KindInvalidArgument, CodePanic: KindPanic, CodeIntr: KindEINTR,
	} {
		if got := code.Kind(); got != want {
			t.Errorf("code %d is %s, want %s", code, got, want)
		}
	}
}

func TestACallersOwnWaitGivingUpIsATimeout(t *testing.T) {
	// The ABI's EAGAIN is not the library's ETIMEDOUT (a bound the library
	// kept ran out) but means the same to the caller of a blocking
	// receive; a Go caller's own wait ends with its context's error and
	// never sees it.
	if got := CodeAgain.Kind(); got != KindETIMEDOUT {
		t.Errorf("the ABI's EAGAIN is %s", got)
	}
}

func TestACodeThisPackageDoesNotKnowIsTheBaseAndSaysSo(t *testing.T) {
	err := newError(Code(4242), "from a newer library", "")
	if err.Kind != KindNngError || err.Message != "from a newer library" || err.Code != 4242 {
		t.Errorf("%+v", err)
	}
}

func TestTheLibrarysMessageLosesItsConditionPrefixInTheMessage(t *testing.T) {
	err := failure(internal.Failure{Code: int(CodeState), Message: "NNG_ESTATE: no request is outstanding", Condition: "NNG_ESTATE", Max: -1})
	e := failed(t, err, KindESTATE)
	if e.Message != "no request is outstanding" || e.Condition != "NNG_ESTATE" {
		t.Errorf("%+v", e)
	}
}

func TestNothingIsStrippedThatIsNotThePrefix(t *testing.T) {
	if e := newError(CodeInvalidValue, "max_ttl is zero", "NNG_EINVAL"); e.Message != "max_ttl is zero" {
		t.Errorf("%q", e.Message)
	}
}

func TestAReceiveThatWouldBlockIsNNGsEAGAIN(t *testing.T) {
	e := failed(t, wouldBlock(), KindEAGAIN)
	if errors.Is(e, KindETIMEDOUT) || e.Code != CodeWouldBlock || e.Condition != "NNG_EAGAIN" {
		t.Errorf("%+v", e)
	}
}

func TestARefusedTransportCarriesTheReasonAndItsNNGName(t *testing.T) {
	c := newContext(t)
	s := held(NewPullSocket(c, nil))(t)
	_, err := s.DialNowait("ws://127.0.0.1:1")
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("%v, want a refusal", err)
	}
	if !strings.HasPrefix(e.Condition, "NNG_E") || strings.HasPrefix(e.Message, e.Condition) || e.Message == "" {
		t.Errorf("the condition %q and the cause %q", e.Condition, e.Message)
	}
}

func TestTheABICodesAreNotConfusedWithAnEarlierFailure(t *testing.T) {
	// An earlier failure leaves a record on the thread; the ABI's own codes
	// must not read it, whether the library returned them or the Go side.
	c := newContext(t)
	s := must(NewPullSocket(c, nil))(t)
	s.DialNowait("ws://127.0.0.1:1")
	_, err := s.DialNowait("inproc://a\x00b")
	e := failed(t, err, KindInvalidArgument)
	if strings.Contains(e.Message, "ws") || e.Condition != "" || !strings.Contains(e.Message, "url") {
		t.Errorf("a NUL in the URL after a refused transport: %+v", e)
	}
	s.Close()
	s.DialNowait("ws://127.0.0.1:1")
	_, err = s.DialNowait("inproc://closed")
	e = failed(t, err, KindClosed)
	if strings.Contains(e.Message, "ws") || e.Condition != "" {
		t.Errorf("a closed socket after a refused transport: %+v", e)
	}
	if err := lib.Fail(internal.EINVAL, ""); err.(*Error).Message != CodeInval.String() {
		t.Errorf("a failure the Go side makes without a text: %v", err)
	}
}
