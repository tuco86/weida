package internal

// The unit tier: handles, records, values and the TLS terms, with Go values
// standing in for C handles. No descriptor, socket or file is touched.

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// testError is the error of testLib: its failure.
type testError struct{ Failure }

func (e *testError) Error() string { return fmt.Sprintf("test: %d %s", e.Code, e.Message) }

var testLib = &Library{Name: "test", Error: func(f Failure) error { return &testError{f} }}

func codeOf(err error) int {
	var e *testError
	if errors.As(err, &e) {
		return e.Code
	}
	return 0
}

// thing is a value owning a stand-in handle: its "C pointer" is a counter
// of its own allocation, which the drop counts on (the cleanup must not
// reach the value itself).
type thing struct{ h Handle }

func newThing() *thing {
	t := &thing{}
	return Track(t, &t.h, unsafe.Pointer(new(atomic.Int32)), func(p unsafe.Pointer) {
		(*atomic.Int32)(p).Add(1)
	})
}

func (t *thing) drops() int32 { return (*atomic.Int32)(t.h.own.ptr).Load() }

func TestCloseDropsOnceAndLaterCallsAreClosed(t *testing.T) {
	a := newThing()
	a.h.Close()
	a.h.Close()
	if got := a.drops(); got != 1 {
		t.Errorf("%d drops, want 1", got)
	}
	called := false
	if rc := a.h.Call(func(unsafe.Pointer) int { called = true; return 0 }); rc != -ECLOSED || called {
		t.Errorf("Call on a closed handle: %d, called %v", rc, called)
	}
	if !a.h.Closed() {
		t.Error("not Closed")
	}
}

func TestConsumeHandsThePointerOnWithoutADropAndClosesTheAttached(t *testing.T) {
	a, b := newThing(), newThing()
	a.h.Attach(&b.h)
	var got unsafe.Pointer
	if rc := a.h.Consume(func(p unsafe.Pointer) int { got = p; return 0 }); rc != 0 || got == nil {
		t.Fatalf("Consume: %d, pointer %v", rc, got)
	}
	if a.drops() != 0 || b.drops() != 1 {
		t.Errorf("drops after Consume: the consumed %d (want 0), the attached %d (want 1)", a.drops(), b.drops())
	}
	if rc := a.h.Consume(func(unsafe.Pointer) int { return 0 }); rc != -ECLOSED {
		t.Errorf("a second Consume: %d", rc)
	}
}

func TestAttachingToAClosedHandleClosesAtOnce(t *testing.T) {
	a, b := newThing(), newThing()
	a.h.Close()
	a.h.Attach(&b.h)
	if !b.h.Closed() || b.drops() != 1 {
		t.Errorf("attached to a closed handle: closed %v, drops %d", b.h.Closed(), b.drops())
	}
}

func TestAnUnreachableValueIsDroppedWithWhatIsAttachedToIt(t *testing.T) {
	b := newThing()
	counter := func() *atomic.Int32 {
		a := newThing()
		a.h.Attach(&b.h)
		return (*atomic.Int32)(a.h.own.ptr)
	}()
	for counter.Load() == 0 || !b.h.Closed() {
		runtime.GC()
		runtime.Gosched()
	}
	if got := b.drops(); got != 1 {
		t.Errorf("the attached handle dropped %d times", got)
	}
}

func TestCallAllLocksEachHandleOnceAndRefusesAClosedOne(t *testing.T) {
	a, b := newThing(), newThing()
	var got []unsafe.Pointer
	if rc := CallAll([]*Handle{&b.h, &a.h, &b.h}, func(ps []unsafe.Pointer) int { got = ps; return 0 }); rc != 0 {
		t.Fatalf("CallAll: %d", rc)
	}
	if !slices.Equal(got, []unsafe.Pointer{b.h.own.ptr, a.h.own.ptr, b.h.own.ptr}) {
		t.Errorf("pointers %v, not in the handles' order", got)
	}
	a.h.Close()
	called := false
	if rc := CallAll([]*Handle{&b.h, &a.h}, func([]unsafe.Pointer) int { called = true; return 0 }); rc != -ECLOSED || called {
		t.Errorf("CallAll with a closed handle: %d, called %v", rc, called)
	}
	// Every lock was released: a Close, which takes the write lock, returns.
	b.h.Close()
}

func TestAnAccessWaitsForTheEndOfTheOpThatHoldsTheHandle(t *testing.T) {
	a := newThing()
	ended := a.h.OpStarted()
	var held atomic.Bool
	held.Store(true)
	var tries atomic.Int32
	access := testkit.Async(func() (struct{}, error) {
		return struct{}{}, testLib.Access(t.Context(), &a.h, func(unsafe.Pointer, *Record) int {
			tries.Add(1)
			if held.Load() {
				return -EAGAIN
			}
			return 0
		})
	})
	for tries.Load() == 0 {
		runtime.Gosched()
	}
	held.Store(false)
	ended()
	ended()
	testkit.Must(testkit.Await(access))(t)
	if a.h.opsIdle() != nil {
		t.Error("an op counted after it ended")
	}
}

// librarysAgain is a try answering libweida_zmq's own EAGAIN: -EAGAIN with
// libzmq's errno name in the record, as its generated record copies it.
func librarysAgain(e *Record) int {
	errno, err := CString[byte](testLib, "EAGAIN")
	if err != nil {
		panic(err)
	}
	e.code = EAGAIN
	*(**byte)(unsafe.Pointer(&e.errno_name)) = errno
	return -EAGAIN
}

func TestTheLibrarysOwnEagainEndsAWaitAndAnAccess(t *testing.T) {
	noFd := func(*int64, *Record) int {
		t.Error("the wait parked")
		return -EINVAL
	}
	isLibrarys := func(err error) bool {
		var f *testError
		return errors.As(err, &f) && f.Code == EAGAIN && f.Errno == "EAGAIN"
	}
	if err := testLib.Wait(t.Context(), nil, noFd, librarysAgain); !isLibrarys(err) {
		t.Errorf("a wait on the library's own EAGAIN: %v", err)
	}
	a := newThing()
	tries := 0
	err := testLib.Access(t.Context(), &a.h, func(_ unsafe.Pointer, e *Record) int {
		tries++
		return librarysAgain(e)
	})
	if !isLibrarys(err) || tries != 1 {
		t.Errorf("an access answered the library's own EAGAIN after %d tries: %v", tries, err)
	}
}

// closer is a result a take hands on, closed with the handle that keeps it.
type closer struct{ closed atomic.Bool }

func (c *closer) Close() error { c.closed.Store(true); return nil }

func TestAResultGivenBackIsTheNextTakesBeforeTheLibraryIsAsked(t *testing.T) {
	a := newThing()
	first, second := &closer{}, &closer{}
	a.h.GiveBack(first)
	a.h.GiveBack(second)
	ask := func(unsafe.Pointer, *Record) (*closer, int) {
		t.Fatal("the library was asked")
		return nil, 0
	}
	noFd := func(unsafe.Pointer, *int64, *Record) int {
		t.Fatal("the descriptor was asked")
		return 0
	}
	for _, want := range []*closer{first, second} {
		if got := testkit.Must(Take(t.Context(), testLib, &a.h, noFd, ask))(t); got != want {
			t.Errorf("Take returned %p, want %p", got, want)
		}
	}
	kept := &closer{}
	a.h.GiveBack(kept)
	a.h.Close()
	if !kept.closed.Load() || first.closed.Load() {
		t.Errorf("closing the handle closed the kept result: %v, the taken one: %v", kept.closed.Load(), first.closed.Load())
	}
	late := &closer{}
	a.h.GiveBack(late)
	if !late.closed.Load() {
		t.Error("a result given back to a closed handle stays open")
	}
}

func TestAFailureTakesTheRecordOfItsOwnCodeOnly(t *testing.T) {
	var e Record
	if f := e.Take(-ECLOSED); f.Code != ECLOSED || f.Message != "" || f.Max != -1 {
		t.Errorf("the failure of an empty record: %+v", f)
	}
	if f := (*Record)(nil).Take(-EINVAL); f.Code != EINVAL || f.Max != -1 {
		t.Errorf("the failure of no record: %+v", f)
	}
	if err := testLib.Check(0, &e); err != nil {
		t.Errorf("Check(0) = %v", err)
	}
	if err := testLib.Check(-EAGAIN, &e); codeOf(err) != EAGAIN {
		t.Errorf("Check(-EAGAIN) = %v", err)
	}
	if err := testLib.Fail(EINVAL, "a reason"); codeOf(err) != EINVAL || !strings.Contains(err.Error(), "a reason") {
		t.Errorf("Fail = %v", err)
	}
}

func TestValuesCrossAsCopies(t *testing.T) {
	if _, err := CString[byte](testLib, "a\x00b"); codeOf(err) != EINVAL {
		t.Errorf("a NUL in a string: %v", err)
	}
	if p, err := OptCString[byte](testLib, nil); p != nil || err != nil {
		t.Errorf("OptCString(nil) = %v, %v", p, err)
	}
	ps, err := CStrings[byte](testLib, []string{"one", "two"})
	if err != nil {
		t.Fatal(err)
	}
	if got := []string{String(ps[0], 3), String(ps[1], 3)}; !slices.Equal(got, []string{"one", "two"}) {
		t.Errorf("CStrings read back %q", got)
	}
	FreeAll(ps)
	if _, err := CStrings[byte](testLib, []string{"ok", "no\x00"}); codeOf(err) != EINVAL {
		t.Errorf("CStrings with a NUL: %v", err)
	}

	text := []byte("lent text")
	if got := String(&text[0], 4); got != "lent" {
		t.Errorf("String = %q", got)
	}
	var none *byte
	if String(none, 3) != "" || OptString(none, 3) != nil || Bytes(none, 3) != nil {
		t.Error("NULL read as a value")
	}
	if got := OptString(&text[5], 4); got == nil || *got != "text" {
		t.Errorf("OptString = %v", got)
	}
	got := Bytes(&text[0], uint64(len(text)))
	text[0] = 'X'
	if string(got) != "lent text" {
		t.Errorf("Bytes is no copy: %q", got)
	}
	if got := Bytes(&text[0], 0); got == nil || len(got) != 0 {
		t.Errorf("Bytes of length 0 = %v", got)
	}
	if BytesIn[byte](nil) != nil {
		t.Error("BytesIn(nil) is not NULL")
	}
	if got := List(3, func(i int) int { return i * i }); !slices.Equal(got, []int{0, 1, 4}) {
		t.Errorf("List = %v", got)
	}
}

func TestANamedStringNamesItsArgument(t *testing.T) {
	if _, err := CStringArg[byte](testLib, "Topic", "a\x00b"); codeOf(err) != EINVAL || !strings.Contains(err.Error(), "Topic holds a NUL byte") {
		t.Errorf("a NUL in a named string: %v", err)
	}
	p := testkit.Must(CStringArg[byte](testLib, "Topic", "a/b"))(t)
	defer Free(p)
	if got := String(p, 3); got != "a/b" {
		t.Errorf("read back %q", got)
	}
}

func TestDurationsCrossAsRoundedMilliseconds(t *testing.T) {
	for d, want := range map[time.Duration]int64{
		0: 0, 400 * time.Microsecond: 0, 600 * time.Microsecond: 1, 1500 * time.Millisecond: 1500,
		math.MaxInt64: math.MaxInt64 / int64(time.Millisecond),
	} {
		if got := testkit.Must(Millis(testLib, "x", d))(t); got != want {
			t.Errorf("%v: %d ms, want %d", d, got, want)
		}
	}
	if _, err := Millis(testLib, "Delay", -time.Nanosecond); codeOf(err) != EINVAL || !strings.Contains(err.Error(), "Delay is negative") {
		t.Errorf("a negative duration: %v", err)
	}
	if got := testkit.Must(OptMillis(testLib, "x", nil))(t); got != -1 {
		t.Errorf("none: %d, want -1", got)
	}
	zero := time.Duration(0)
	if got := testkit.Must(OptMillis(testLib, "x", &zero))(t); got != 0 {
		t.Errorf("zero: %d, want 0", got)
	}
	if Micros(1500) != 1500*time.Microsecond || Micros(math.MaxUint64) != math.MaxInt64 {
		t.Errorf("Micros: %v, %v", Micros(1500), Micros(math.MaxUint64))
	}
}

func TestASeqYieldsUntilTheEndOrItsError(t *testing.T) {
	items := []int{1, 2, 3}
	next := func() (int, bool, error) {
		if len(items) == 0 {
			return 0, false, nil
		}
		v := items[0]
		items = items[1:]
		return v, true, nil
	}
	var got []int
	for v, err := range Seq(next) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if !slices.Equal(got, []int{1, 2, 3}) {
		t.Errorf("Seq yielded %v", got)
	}

	asked := 0
	for range Seq(func() (int, bool, error) { asked++; return asked, true, nil }) {
		break
	}
	if asked != 1 {
		t.Errorf("a break asked %d times, want 1", asked)
	}
	failure := errors.New("failure")
	var errs []error
	for _, err := range Seq(func() (int, bool, error) { return 0, true, failure }) {
		errs = append(errs, err)
	}
	if len(errs) != 1 || errs[0] != failure {
		t.Errorf("errors yielded: %v", errs)
	}
}

// builder records what BuildTLSClient asked of a library.
type builder struct {
	calls []string
	fail  string
}

func (b *builder) funcs(serverName bool) *TLSClientFuncs {
	step := func(name string) int {
		b.calls = append(b.calls, name)
		if name == b.fail {
			return -21
		}
		return 0
	}
	f := &TLSClientFuncs{
		New: func(*Record) (unsafe.Pointer, int) { return unsafe.Pointer(b), step("new") },
		AddAnchorsPEM: func(_ unsafe.Pointer, p []byte, _ *Record) int {
			n := 0
			for rest := p; ; n++ {
				var block *pem.Block
				if block, rest = pem.Decode(rest); block == nil {
					break
				}
			}
			return step(fmt.Sprintf("anchors %d", n))
		},
		AddAnchorsPath: func(_ unsafe.Pointer, path string, _ *Record) int { return step("path " + path) },
		SetIdentityPEM: func(_ unsafe.Pointer, chain, key []byte, _ *Record) int {
			return step(fmt.Sprintf("identity %v %v", strings.Contains(string(chain), "CERTIFICATE"), strings.Contains(string(key), "PRIVATE KEY")))
		},
		SetVerify: func(_ unsafe.Pointer, verify bool, _ *Record) int { return step(fmt.Sprintf("verify %v", verify)) },
		Drop:      func(unsafe.Pointer) { b.calls = append(b.calls, "drop") },
	}
	if serverName {
		f.SetServerName = func(_ unsafe.Pointer, name string, _ *Record) int { return step("server name " + name) }
	}
	return f
}

func selfSigned(t *testing.T) (*x509.Certificate, tls.Certificate) {
	t.Helper()
	key := testkit.Must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"go"}}
	der := testkit.Must(x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key))(t)
	return testkit.Must(x509.ParseCertificate(der))(t), tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestTheClientTermsAreBuiltInOrderAndDroppedOnAFailure(t *testing.T) {
	cert, identity := selfSigned(t)
	terms := &TLSClient{
		RootCAs:            []*x509.Certificate{cert, cert},
		RootCAsPEM:         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}),
		RootCAFiles:        []string{"/a.pem"},
		Certificate:        &identity,
		ServerName:         "example.org",
		InsecureSkipVerify: true,
	}
	b := &builder{}
	if _, err := testLib.BuildTLSClient(terms, b.funcs(true)); err != nil {
		t.Fatal(err)
	}
	want := []string{"new", "anchors 2", "anchors 1", "path /a.pem", "identity true true", "server name example.org", "verify false"}
	if !slices.Equal(b.calls, want) {
		t.Errorf("calls %q, want %q", b.calls, want)
	}

	b = &builder{fail: "path /a.pem"}
	if _, err := testLib.BuildTLSClient(terms, b.funcs(true)); codeOf(err) != 21 {
		t.Errorf("a failing step: %v", err)
	}
	if b.calls[len(b.calls)-1] != "drop" {
		t.Errorf("a failing build did not drop: %q", b.calls)
	}

	b = &builder{}
	if _, err := testLib.BuildTLSClient(&TLSClient{}, b.funcs(false)); err != nil || !slices.Equal(b.calls, []string{"new", "verify true"}) {
		t.Errorf("empty terms: %v, calls %q", err, b.calls)
	}
}

func TestClientTermsTheLibraryCannotTakeAreRefusedBeforeItIsAsked(t *testing.T) {
	_, identity := selfSigned(t)
	for name, terms := range map[string]*TLSClient{
		"two identities":          {Certificate: &identity, CertificatePEM: []byte("c"), KeyPEM: []byte("k")},
		"a chain without its key": {CertificatePEM: []byte("c")},
		"a server name":           {ServerName: "example.org"},
		"a NUL in a file name":    {RootCAFiles: []string{"a\x00"}},
		"a nil anchor":            {RootCAs: []*x509.Certificate{nil}},
	} {
		b := &builder{}
		if _, err := testLib.BuildTLSClient(terms, b.funcs(false)); codeOf(err) != EINVAL || len(b.calls) != 0 {
			t.Errorf("%s: %v, calls %q", name, err, b.calls)
		}
	}
}

// signer hides its key's type: the libraries cannot read the key out of it.
type signer struct{ crypto.Signer }

func TestAnIdentityIsItsPEMAndAKeyThatStaysInItsStoreIsCase2(t *testing.T) {
	cert, identity := selfSigned(t)
	chain, key, err := IdentityPEM(testLib, identity)
	if err != nil {
		t.Fatal(err)
	}
	back := testkit.Must(tls.X509KeyPair(chain, key))(t)
	if !slices.EqualFunc(back.Certificate, identity.Certificate, slices.Equal[[]byte]) {
		t.Error("the chain does not read back")
	}
	_, _, err = IdentityPEM(testLib, tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: signer{identity.PrivateKey.(crypto.Signer)}})
	if codeOf(err) != EINVAL || !strings.Contains(err.Error(), "case 2") {
		t.Errorf("a signer: %v", err)
	}
	if _, _, err := IdentityPEM(testLib, tls.Certificate{}); codeOf(err) != EINVAL {
		t.Errorf("no certificate: %v", err)
	}
	if _, err := AnchorsPEM(testLib, nil); codeOf(err) != EINVAL {
		t.Errorf("no anchor: %v", err)
	}
}
