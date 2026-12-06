//go:build integration

package http

// The integration tier: the package's own client against its own server on
// loopback, plain HTTP/1.1 (the Python package's
// tests/integration/test_asyncio.py and test_sync.py: Go has one surface, so
// a case both have is one test here).

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestAPlainRequestReadsBackItsHeadFieldsAndBody(t *testing.T) {
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	r := must(c.Request(t.Context(), MethodGet, base+"/three", must(NewFields("x-extra", "1"))(t), nil))(t)
	defer r.Body.Close()
	if r.Status != StatusOK || r.Version != HTTP11 {
		t.Errorf("%s", r)
	}
	for name, want := range map[string]string{"x-method": "GET", "x-path": "/three", "x-version": "HTTP/1.1", "x-scheme": "http", "content-length": "3"} {
		if got, _ := r.Header.Get(name); got != want {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
	if !r.Header.Has("date") {
		t.Error("no date field")
	}
	if n, ok := r.Body.ContentLength(); !ok || n != 3 {
		t.Errorf("content length %d %v", n, ok)
	}
	if body := must(r.Body.ReadAll(t.Context(), 1024))(t); string(body) != "abc" {
		t.Errorf("body %q", body)
	}
	a.stop(t)
}

func TestAMegabytePostedIsEchoedAndARequestFieldComesBack(t *testing.T) {
	a, base := startApp(t, nil)
	sent := pattern(1 << 20)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, base+"/echo", must(NewFields("x-in", "hello"))(t), sent))(t)
	defer r.Body.Close()
	if out, _ := r.Header.Get("x-out"); out != "hello" {
		t.Errorf("x-out %q", out)
	}
	if body := must(r.Body.ReadAll(t.Context(), 2<<20))(t); !bytes.Equal(body, sent) {
		t.Errorf("%d bytes echoed of %d", len(body), len(sent))
	}
	a.stop(t)
}

func TestABodyIsAStreamOfChunksEndingWithTrailers(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, base+"/stream", nil, nil))(t)
	defer r.Body.Close()
	if _, ok := r.Body.ContentLength(); ok {
		t.Error("a response with no length declares one")
	}
	if trailers := must(r.Body.Trailers())(t); trailers != nil {
		t.Errorf("trailers before the end: %v", trailers)
	}
	var all []byte
	for chunk, err := range r.Body.Chunks(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if len(chunk) == 0 {
			t.Error("an empty chunk")
		}
		all = append(all, chunk...)
	}
	if string(all) != "onetwothree" {
		t.Errorf("%q", all)
	}
	want := must(NewFields("x-end", "done"))(t)
	if trailers := must(r.Body.Trailers())(t); !trailers.Equal(want) {
		t.Errorf("trailers %v", trailers)
	}
	for chunk, err := range r.Body.Chunks(t.Context()) {
		t.Errorf("an ended body yields %q, %v", chunk, err)
	}
	if _, err := r.Body.Next(t.Context()); err != io.EOF {
		t.Errorf("Next after the end: %v, want io.EOF", err)
	}
	a.stop(t)
}

func TestAStreamedUploadCarriesItsTrailersToTheServer(t *testing.T) {
	a, base := startApp(t, nil)
	ctx := t.Context()
	o := must(newHTTPClient(t, nil).Open(ctx, MethodPut, base+"/trailers", must(NewFields("content-type", "application/octet-stream"))(t)))(t)
	defer o.Close()
	for _, part := range [][]byte{[]byte("part one "), {}, pattern(100_000)} {
		if err := o.Write(ctx, part); err != nil {
			t.Fatal(err)
		}
	}
	// The writer of io.Copy is a write per part too.
	if _, err := io.Copy(o.Writer(ctx), bytes.NewReader(pattern(50_000))); err != nil {
		t.Fatal(err)
	}
	r := must(o.Finish(ctx, must(NewFields("x-in", "from the client"))(t)))(t)
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(ctx, 100))(t); r.Status != StatusOK || string(body) != "from the client" {
		t.Errorf("%s: %q", r, body)
	}
	if err := o.Write(ctx, []byte("late")); !errors.Is(err, ErrConnectionClosed) {
		t.Errorf("a write after the finish: %v, want ErrConnectionClosed", err)
	}
	a.stop(t)
}

func TestAStreamedUploadWithoutTrailers(t *testing.T) {
	a, base := startApp(t, nil)
	ctx := t.Context()
	o := must(newHTTPClient(t, nil).Open(ctx, MethodPost, base+"/echo", nil))(t)
	must(0, o.Write(ctx, []byte("abc")))(t)
	r := must(o.Finish(ctx, nil))(t)
	o.Close()
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(ctx, 100))(t); string(body) != "abc" {
		t.Errorf("%q", body)
	}
	a.stop(t)
}

func TestABodyPastTheCapIsRefusedWithTheCapRecorded(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, base+"/stream", nil, nil))(t)
	defer r.Body.Close()
	_, err := r.Body.ReadAll(t.Context(), 4)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindTooLarge || failure.Max != 4 {
		t.Errorf("%v, want TooLarge with the cap 4", err)
	}
	a.stop(t)
}

func TestADeclaredLengthPastTheCapIsRefusedBeforeAnythingIsRead(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, base+"/echo", nil, pattern(1000)))(t)
	defer r.Body.Close()
	_, err := r.Body.ReadAll(t.Context(), 10)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindTooLarge || failure.Max != 10 {
		t.Errorf("%v, want TooLarge with the cap 10", err)
	}
	a.stop(t)
}

func TestNoCapIsAskedForByName(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, base+"/echo", nil, pattern(5000)))(t)
	defer r.Body.Close()
	if body := must(r.Body.ReadAll(t.Context(), NoCap))(t); !bytes.Equal(body, pattern(5000)) {
		t.Errorf("%d bytes", len(body))
	}
	a.stop(t)
}

func TestAReadAllAfterSomeChunksCollectsTheRestAndLosesNoByte(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, base+"/echo", nil, pattern(300_000)))(t)
	defer r.Body.Close()
	first := must(r.Body.Next(t.Context()))(t)
	rest := must(r.Body.ReadAll(t.Context(), 1<<20))(t)
	if !bytes.Equal(append(first, rest...), pattern(300_000)) {
		t.Errorf("%d and %d bytes", len(first), len(rest))
	}
	a.stop(t)
}

func TestACapCountsTheChunksAlreadyTaken(t *testing.T) {
	a, base := startApp(t, nil)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, base+"/echo", nil, pattern(300_000)))(t)
	defer r.Body.Close()
	taken := must(r.Body.Next(t.Context()))(t)
	if _, err := r.Body.ReadAll(t.Context(), uint64(len(taken)+10)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("%v, want ErrTooLarge", err)
	}
	a.stop(t)
}

func TestTheBodyIsAnIOReaderThatLosesNoByte(t *testing.T) {
	// A Read keeps what does not fit for the next Read, Next or ReadAll.
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	sent := pattern(300_000)
	whole := must(c.Request(t.Context(), MethodPost, base+"/echo", nil, sent))(t)
	if body := must(io.ReadAll(whole.Body))(t); !bytes.Equal(body, sent) {
		t.Errorf("io.ReadAll: %d bytes", len(body))
	}
	whole.Body.Close()

	mixed := must(c.Request(t.Context(), MethodPost, base+"/echo", nil, sent))(t)
	defer mixed.Body.Close()
	small := make([]byte, 7)
	n := must(mixed.Body.Read(small))(t)
	next := must(mixed.Body.Next(t.Context()))(t)
	more := make([]byte, 5)
	m := must(mixed.Body.Read(more))(t)
	rest := must(mixed.Body.ReadAll(t.Context(), NoCap))(t)
	got := append(append(append(small[:n:n], next...), more[:m]...), rest...)
	if !bytes.Equal(got, sent) {
		t.Errorf("Read, Next, Read, ReadAll: %d bytes, not the %d sent", len(got), len(sent))
	}
	a.stop(t)
}

func TestAStatusAndAMethodAreWhatThePeerWrote(t *testing.T) {
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	missing, body := get(t, c, base+"/nowhere")
	if missing.Status != StatusNotFound || missing.Status.IsSuccess() || len(body) != 0 {
		t.Errorf("%s: %q", missing, body)
	}
	if n, ok := missing.Body.ContentLength(); !ok || n != 0 {
		t.Errorf("content length %d %v", n, ok)
	}
	head := must(c.Request(t.Context(), MethodHead, base+"/three", nil, nil))(t)
	defer head.Body.Close()
	if method, _ := head.Header.Get("x-method"); head.Status != StatusOK || method != "HEAD" {
		t.Errorf("%s, x-method %q", head, method)
	}
	if body := must(head.Body.ReadAll(t.Context(), 10))(t); len(body) != 0 {
		t.Errorf("HEAD: %q", body)
	}
	a.stop(t)
}

func TestAnExchangeNobodyAnswersIsAnswered500(t *testing.T) {
	a, base := startApp(t, nil)
	if r, _ := get(t, newHTTPClient(t, nil), base+"/forget"); r.Status != StatusInternalServerError {
		t.Errorf("%s", r)
	}
	a.stop(t)
}

func TestAStatusTheLibraryRefusesFailsTheRespondAndSpendsTheExchange(t *testing.T) {
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	if r, _ := get(t, c, base+"/refuse"); r.Status != StatusInternalServerError {
		t.Errorf("%s", r)
	}
	if err := <-a.refused; !errors.Is(err, ErrProtocol) {
		t.Errorf("the respond: %v, want ErrProtocol", err)
	}
	if r, _ := get(t, c, base+"/nowhere"); r.Status != StatusNotFound {
		t.Errorf("after it: %s", r)
	}
	a.stop(t)
}

func TestAnExchangeIsAnsweredOnce(t *testing.T) {
	ctx := t.Context()
	server := must(NewServer(nil, nil))(t)
	defer server.Close()
	where := must(server.BindTCP(ctx, "127.0.0.1:0"))(t)
	c := newHTTPClient(t, nil)
	request := testkit.Async(func() (*Response, error) {
		return c.Request(ctx, MethodGet, "http://"+where.String()+"/", nil, nil)
	})
	x := must(server.Accept(ctx))(t)
	defer x.Close()
	if x.Method != MethodGet || x.Path != "/" || x.Scheme != "http" || x.Version != HTTP11 ||
		!strings.HasPrefix(x.Peer, "127.0.0.1:") || x.Authority != where.String() {
		t.Errorf("%+v", x)
	}
	must(0, x.Respond(ctx, StatusNoContent, nil, nil))(t)
	if err := x.Respond(ctx, StatusOK, nil, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a second answer: %v, want ErrClosed", err)
	}
	if _, err := x.RespondStream(ctx, StatusOK, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a second answer as a stream: %v, want ErrClosed", err)
	}
	r := must(testkit.Await(request))(t)
	r.Body.Close()
	if r.Status != StatusNoContent {
		t.Errorf("%s", r)
	}
	must(0, server.Shutdown(ctx))(t)
}

func TestFiftyRequestsInFlightFromFiftyGoroutinesAreEachAnswered(t *testing.T) {
	// One client serves every goroutine (Python: fifty tasks of the
	// asyncio surface, eight threads of the blocking one).
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	echoed := make([][]byte, 50)
	failed := make([]error, 50)
	var wg sync.WaitGroup
	for n := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := c.Request(t.Context(), MethodPost, base+"/echo", nil, pattern(1000+n))
			if err != nil {
				failed[n] = err
				return
			}
			defer r.Body.Close()
			echoed[n], failed[n] = r.Body.ReadAll(t.Context(), 1<<20)
		}()
	}
	wg.Wait()
	for n := range 50 {
		if failed[n] != nil || !bytes.Equal(echoed[n], pattern(1000+n)) {
			t.Errorf("request %d: %v, %d bytes", n, failed[n], len(echoed[n]))
		}
	}
	a.stop(t)
}

func TestShuttingTheServerDownEndsTheIterationAndRefusesAccept(t *testing.T) {
	a, _ := startApp(t, nil)
	a.stop(t)
	if _, err := a.server.Accept(t.Context()); !errors.Is(err, ErrConnectionClosed) {
		t.Errorf("%v, want ErrConnectionClosed", err)
	}
	for x, err := range a.server.Exchanges(t.Context()) {
		t.Errorf("after the shutdown: %v, %v", x, err)
	}
}

func TestAConnectToAPortNobodyListensOnFailsWithTheTransport(t *testing.T) {
	_, err := newHTTPClient(t, nil).Request(t.Context(), MethodGet, "http://127.0.0.1:"+freePort(t)+"/", nil, nil)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindIo || failure.OSCode == 0 {
		t.Errorf("%v, want Io with the OS error", err)
	}
}

func TestAClientIsUsableAfterAFailureAndAfterARefusal(t *testing.T) {
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	if _, err := c.Request(t.Context(), MethodGet, "ftp://x/", nil, nil); !errors.Is(err, ErrInvalidURL) {
		t.Errorf("%v", err)
	}
	if _, err := c.Request(t.Context(), MethodConnect, base, nil, nil); !errors.Is(err, ErrUnsupported) {
		t.Errorf("%v", err)
	}
	if _, err := c.Request(t.Context(), MethodGet, "http://127.0.0.1:"+freePort(t)+"/", nil, nil); !errors.Is(err, ErrIO) {
		t.Errorf("%v", err)
	}
	if r, _ := get(t, c, base+"/three"); r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	a.stop(t)
}

func TestConnectionsAreReusedAndReleasedWithTheBody(t *testing.T) {
	a, base := startApp(t, nil)
	c := newHTTPClient(t, nil)
	for range 5 {
		if _, body := get(t, c, base+"/three"); string(body) != "abc" {
			t.Errorf("%q", body)
		}
	}
	// A body closed unread releases its connection.
	for range 3 {
		r := must(c.Request(t.Context(), MethodGet, base+"/three", nil, nil))(t)
		r.Body.Close()
	}
	if r, _ := get(t, c, base+"/three"); r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	a.stop(t)
}

func TestTheRequestHeadIsWhatTheClientWrote(t *testing.T) {
	ctx := t.Context()
	server := must(NewServer(nil, nil))(t)
	defer server.Close()
	where := must(server.BindTCP(ctx, "127.0.0.1:0"))(t)
	header := must(NewFields("X-A", "1", "x-a", "2"))(t)
	must(0, header.AddSensitive("authorization", "Bearer secret"))(t)
	c := newHTTPClient(t, nil)
	request := testkit.Async(func() (*Response, error) {
		return c.Request(ctx, "PROPFIND", "http://"+where.String()+"/a/b?c=d", header, []byte("body"))
	})
	x := must(server.Accept(ctx))(t)
	defer x.Close()
	if x.Method != "PROPFIND" || x.Path != "/a/b?c=d" || x.Scheme != "http" {
		t.Errorf("%+v", x)
	}
	if got := x.Header.Values("x-a"); len(got) != 2 || got[0] != "1" || got[1] != "2" {
		t.Errorf("x-a: %v", got)
	}
	if auth, _ := x.Header.Get("authorization"); auth != "Bearer secret" || x.Header.Has("host") {
		t.Errorf("%v", x.Header)
	}
	if body := must(x.Body.ReadAll(ctx, 100))(t); string(body) != "body" {
		t.Errorf("%q", body)
	}
	must(0, x.Respond(ctx, StatusOK, nil, nil))(t)
	must(testkit.Await(request))(t).Body.Close()
	must(0, server.Shutdown(ctx))(t)
}
