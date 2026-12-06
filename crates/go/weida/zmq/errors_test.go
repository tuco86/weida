package zmq

// The unit tier: libzmq's errno vocabulary as Kinds, the mapping from what
// the library recorded, and what every *Error carries (the Python package's
// tests/unit/test_errors.py). No socket binds or connects.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// errnos are the 19 errno names, the Python package's classes under
// ZmqError.
var errnos = []Kind{
	KindEAGAIN, KindEFSM, KindETERM, KindEHOSTUNREACH, KindEMFILE, KindEINVAL, KindEPROTONOSUPPORT,
	KindENOCOMPATPROTO, KindEACCES, KindEADDRINUSE, KindEADDRNOTAVAIL, KindENOTSOCK, KindEINTR,
	KindEMTHREAD, KindEMSGSIZE, KindENOTSUP, KindETIMEDOUT, KindENOENT, KindEIO,
}

// abiKinds are the kinds of the C ABI's own four other codes.
var abiKinds = []Kind{KindInvalidArgument, KindClosed, KindPanic, KindInterrupted}

func TestTheFamilyIsThe19ErrnosAndTheABICodes(t *testing.T) {
	seen := map[Kind]bool{}
	for _, k := range kinds {
		seen[k] = true
	}
	want := append(append([]Kind{}, errnos...), abiKinds...)
	if len(seen) != len(want) || len(errnos) != 19 {
		t.Errorf("%d kinds over the codes, want the 19 errnos and the four of the ABI", len(seen))
	}
	for _, k := range want {
		if !seen[k] {
			t.Errorf("no code has the kind %s", k)
		}
	}
	for _, k := range errnos {
		if string(k) != k.Error() || !strings.HasPrefix(string(k), "E") {
			t.Errorf("the kind %q is not its errno name", k)
		}
	}
}

func TestTheLibrarysNamesThatTheABIRenamedMapBack(t *testing.T) {
	// EINVAL and EINTR are the library's; the ABI's own codes of the same
	// names are the caller's mistake and a signal.
	for code, want := range map[Code]Kind{
		CodeInvalidValue: KindEINVAL, CodeInterrupted: KindEINTR,
		CodeInval: KindInvalidArgument, CodeIntr: KindInterrupted, CodeAgain: KindEAGAIN,
	} {
		if got := kindOf(code); got != want {
			t.Errorf("code %d is %s, want %s", code, got, want)
		}
	}
}

func TestEveryCodeMatchesItsSentinelAndItsKind(t *testing.T) {
	sentinels := map[Code]*Error{
		CodeFSM: ErrFSM, CodeTerm: ErrTerm, CodeHostUnreach: ErrHostUnreach, CodeMFile: ErrMFile,
		CodeInvalidValue: ErrInvalidValue, CodeProtoNoSupport: ErrProtoNoSupport, CodeNoCompatProto: ErrNoCompatProto,
		CodeAccess: ErrAccess, CodeAddrInUse: ErrAddrInUse, CodeAddrNotAvail: ErrAddrNotAvail, CodeNotSock: ErrNotSock,
		CodeInterrupted: ErrInterrupted, CodeMThread: ErrMThread, CodeMsgSize: ErrMsgSize, CodeNotSup: ErrNotSup,
		CodeTimedOut: ErrTimedOut, CodeNoEnt: ErrNoEnt, CodeIO: ErrIO,
		CodeAgain: ErrAgain, CodeIntr: ErrIntr, CodeInval: ErrInval, CodeClosed: ErrClosed, CodePanic: ErrPanic,
	}
	if len(sentinels) != len(kinds) {
		t.Fatalf("%d sentinels for %d codes", len(sentinels), len(kinds))
	}
	for code, sentinel := range sentinels {
		err := failure(internal.Failure{Code: int(code), Message: "why", Max: -1})
		if !errors.Is(err, sentinel) || !errors.Is(err, kindOf(code)) {
			t.Errorf("code %d does not match its sentinel %v or its kind", code, sentinel)
		}
		if code.String() == "" || code.String() == "unknown error" {
			t.Errorf("code %d has no description", code)
		}
		for other, s := range sentinels {
			if other != code && errors.Is(err, s) {
				t.Errorf("code %d matches the sentinel of %d", code, other)
			}
		}
	}
}

func TestAFailureCarriesItsErrnoAndItsCause(t *testing.T) {
	err := failure(internal.Failure{Code: int(CodeFSM), Errno: "EFSM", Message: "EFSM: a REQ socket must receive", Max: -1})
	e := failed(t, err)
	if e.Kind != KindEFSM || e.Errno != "EFSM" || e.Message != "a REQ socket must receive" {
		t.Errorf("%#v", e)
	}
	if got := err.Error(); got != "weida_zmq: EFSM: a REQ socket must receive" {
		t.Errorf("Error() = %q", got)
	}
	// A failure of the ABI's own has no errno, and its message is the
	// code's description where the record has none.
	closed := failed(t, failure(internal.Failure{Code: int(CodeClosed), Max: -1}))
	if closed.Errno != "" || closed.Message != CodeClosed.String() || closed.Kind != KindClosed {
		t.Errorf("%#v", closed)
	}
}

func TestACodeThisPackageDoesNotKnowIsTheBaseAndSaysSo(t *testing.T) {
	e := failed(t, failure(internal.Failure{Code: 4242, Message: "from a newer library", Max: -1}))
	if e.Kind != KindZmqError || e.Code != 4242 || e.Message != "from a newer library" {
		t.Errorf("%#v", e)
	}
	if Code(4242).String() != "unknown error" {
		t.Errorf("an unknown code is %q", Code(4242).String())
	}
}

func TestEveryFailureOfAnEndpointIsItsOwnKind(t *testing.T) {
	// The Python package's test_every_failure_is_its_own_class_under_one_base:
	// what the library refuses before anything is dialled or bound.
	ctx := t.Context()
	socket := keep(t, must(NewDealerSocket(newContext(t, nil), nil))(t))
	unsupported := failed(t, socket.Connect(ctx, "udp://127.0.0.1:5555"))
	if unsupported.Kind != KindEPROTONOSUPPORT || unsupported.Errno != "EPROTONOSUPPORT" || unsupported.Message == "" {
		t.Errorf("a transport the library does not implement: %#v", unsupported)
	}
	if err := socket.Unbind(ctx, "inproc://never-bound"); !errors.Is(err, ErrNoEnt) {
		t.Errorf("unbinding what was never bound: %v", err)
	}
	malformed := failed(t, socket.Connect(ctx, "tcp://"))
	if !errors.Is(malformed, ErrInvalidValue) || malformed.Errno != "EINVAL" || malformed.Message == "" {
		t.Errorf("a malformed endpoint is the library's EINVAL with its words: %#v", malformed)
	}
}

func TestTheLibrarysEagainIsToldFromTheCallersOwnWait(t *testing.T) {
	// ZMQ_RCVTIMEO running out is the library's answer, an *Error of
	// EAGAIN with its errno; the caller's own wait giving up is its
	// context's error.
	c := newContext(t, nil)
	sink := keep(t, must(NewPullSocket(c, SocketOptions{"ZMQ_RCVTIMEO": time.Duration(0)}))(t))
	library := failed(t, func() error { _, err := sink.Recv(t.Context()); return err }())
	if library.Code != CodeAgain || library.Errno != "EAGAIN" {
		t.Errorf("an expired ZMQ_RCVTIMEO: %#v", library)
	}
	plain := keep(t, must(NewPullSocket(c, nil))(t))
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := plain.Recv(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("a receive whose context ended: %v", err)
	}
	// A nowait receive that finds nothing is the library's EAGAIN.
	if _, err := plain.RecvNowait(); !errors.Is(err, ErrAgain) {
		t.Errorf("RecvNowait on an empty queue: %v", err)
	}
}
