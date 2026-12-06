//go:build integration

package http

// The integration tier against scripted peers: what the package's own
// server would never send, read by its client, and what its own client
// would never send, read by its server (the Python package's
// tests/integration/test_peer.py and peer.py). A peer is a net listener or
// a net connection and a few lines.

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// peer accepts connections one after another; for each it reads a request
// head (up to the blank line), records it, sends the next script entry
// (its parts one after the other) and closes.
type peer struct {
	listener net.Listener
	url      string
	port     int

	mu       sync.Mutex
	requests [][]byte
	done     chan struct{}
}

func scripted(t *testing.T, script ...[]string) *peer {
	t.Helper()
	l := must(net.Listen("tcp", "127.0.0.1:0"))(t)
	p := &peer{listener: l, port: l.Addr().(*net.TCPAddr).Port, done: make(chan struct{})}
	p.url = "http://127.0.0.1:" + strconv.Itoa(p.port) + "/"
	t.Cleanup(func() {
		l.Close()
		<-p.done
	})
	go func() {
		defer close(p.done)
		for _, parts := range script {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			head := readHead(conn)
			p.mu.Lock()
			p.requests = append(p.requests, head)
			p.mu.Unlock()
			for _, part := range parts {
				if _, err := io.WriteString(conn, part); err != nil {
					break
				}
			}
			conn.Close()
		}
	}()
	return p
}

// readHead reads up to and with the blank line that ends a head, or what
// came before the connection ended.
func readHead(conn net.Conn) []byte {
	var head []byte
	buf := make([]byte, 65536)
	for !bytes.Contains(head, []byte("\r\n\r\n")) {
		n, err := conn.Read(buf)
		head = append(head, buf[:n]...)
		if err != nil {
			break
		}
	}
	return head
}

// fetch is one request to a peer that answers with script, and the body of
// what it answered, or the failure.
func fetch(t *testing.T, options *ClientOptions, script ...string) (*Response, []byte, error) {
	t.Helper()
	p := scripted(t, script)
	r, err := newHTTPClient(t, options).Request(t.Context(), MethodGet, p.url, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	t.Cleanup(func() { r.Body.Close() })
	body, err := r.Body.ReadAll(t.Context(), 100)
	return r, body, err
}

// rawExchange sends request on a fresh connection to port and returns
// everything the server answered until it closed.
func rawExchange(t *testing.T, port string, request string) string {
	t.Helper()
	conn := must(net.Dial("tcp", "127.0.0.1:"+port))(t)
	defer conn.Close()
	must(io.WriteString(conn, request))(t)
	answer, _ := io.ReadAll(conn)
	return string(answer)
}

// field is the value of the field name in the head of answer, false when
// there is none.
func field(answer, name string) (string, bool) {
	head, _, _ := strings.Cut(answer, "\r\n\r\n")
	lines := bufio.NewScanner(strings.NewReader(head))
	lines.Scan()
	for lines.Scan() {
		key, value, _ := strings.Cut(lines.Text(), ":")
		if strings.EqualFold(strings.TrimSpace(key), name) {
			return strings.TrimSpace(value), true
		}
	}
	return "", false
}

func TestOurClientReadsAChunkedBodyWithTrailers(t *testing.T) {
	r, body, err := fetch(t, nil, "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-end\r\n\r\n"+
		"3\r\nabc\r\n2\r\nde\r\n0\r\nx-end: done\r\n\r\n")
	if err != nil || r.Status != StatusOK || r.Version != HTTP11 || string(body) != "abcde" {
		t.Fatalf("%v: %v, %q", r, err, body)
	}
	if _, ok := r.Body.ContentLength(); ok {
		t.Error("a chunked body declares a length")
	}
	if trailers := must(r.Body.Trailers())(t); !trailers.Equal(must(NewFields("x-end", "done"))(t)) {
		t.Errorf("trailers %v", trailers)
	}
}

func TestAChunkedBodyArrivesAsTheChunksThePeerFramed(t *testing.T) {
	p := scripted(t, []string{"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n", "3\r\nabc\r\n", "0\r\n\r\n"})
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodGet, p.url, nil, nil))(t)
	defer r.Body.Close()
	var chunks []string
	for chunk, err := range r.Body.Chunks(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		chunks = append(chunks, string(chunk))
	}
	if len(chunks) != 1 || chunks[0] != "abc" {
		t.Errorf("%q", chunks)
	}
	if trailers := must(r.Body.Trailers())(t); trailers.Len() != 0 {
		t.Errorf("a chunked body that ends with no trailers has %v", trailers)
	}
}

func TestAnHTTP10BodyEndsWhereTheConnectionDoes(t *testing.T) {
	r, body, err := fetch(t, nil, "HTTP/1.0 200 OK\r\nx-a: 1\r\n\r\nhello")
	if err != nil || r.Status != StatusOK || string(body) != "hello" {
		t.Fatalf("%v: %v, %q", r, err, body)
	}
	if r.Version != HTTP11 {
		t.Errorf("%s: the only HTTP/1 version an HTTPVersion names is 1.1", r.Version)
	}
}

func TestInterimResponsesAreSkipped(t *testing.T) {
	r, body, err := fetch(t, nil, "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
	if err != nil || r.Status != StatusOK || string(body) != "ok" {
		t.Errorf("%v: %v, %q", r, err, body)
	}
}

func TestASwitchOfProtocolsIsRefused(t *testing.T) {
	_, _, err := fetch(t, nil, "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\n\r\n")
	if !errors.Is(err, ErrProtocol) {
		t.Errorf("%v, want ErrProtocol", err)
	}
}

func TestRepeatedFieldsArriveInOrder(t *testing.T) {
	r, _, err := fetch(t, nil, "HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nx: y\r\nSet-Cookie: b=2\r\ncontent-length: 0\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Header.Values("set-cookie"); len(got) != 2 || got[0] != "a=1" || got[1] != "b=2" {
		t.Errorf("set-cookie %q", got)
	}
	var names []string
	for name := range r.Header.All() {
		names = append(names, name)
	}
	if strings.Join(names, " ") != "set-cookie x set-cookie content-length" {
		t.Errorf("%q", names)
	}
}

func TestAResponseThatIsNotHTTPIsADecodeFailure(t *testing.T) {
	_, _, err := fetch(t, nil, "this is not http\r\n\r\n")
	if !errors.Is(err, ErrDecode) && !errors.Is(err, ErrProtocol) {
		t.Errorf("%v, want ErrDecode or ErrProtocol", err)
	}
}

func TestAConnectionThatDropsMidBodyFailsTheRead(t *testing.T) {
	_, _, err := fetch(t, nil, "HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc")
	if !errors.As(err, new(*Error)) || errors.Is(err, ErrTooLarge) {
		t.Errorf("%v, want the failure of the transport", err)
	}
}

func TestAConnectionThatDropsBeforeTheHeadFailsTheRequest(t *testing.T) {
	if _, _, err := fetch(t, nil, ""); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a failure", err)
	}
}

func TestAHeadPastTheLimitIsRefused(t *testing.T) {
	options := &ClientOptions{Limits: Limits{MaxHeadBytes: 256}}
	_, _, err := fetch(t, options, "HTTP/1.1 200 OK\r\nx-big: "+strings.Repeat("a", 1000)+"\r\ncontent-length: 0\r\n\r\n")
	if !errors.Is(err, ErrTooLarge) && !errors.Is(err, ErrDecode) {
		t.Errorf("%v, want ErrTooLarge or ErrDecode", err)
	}
}

func TestARequestIsSentAsTheWireExpectsIt(t *testing.T) {
	p := scripted(t, []string{"HTTP/1.1 204 No Content\r\n\r\n"})
	header := must(NewFields("X-Thing", "1", "x-thing", "2"))(t)
	r := must(newHTTPClient(t, nil).Request(t.Context(), MethodPost, p.url+"x?y=1", header, []byte("data")))(t)
	r.Body.Close()
	p.listener.Close()
	<-p.done
	head := string(p.requests[0])
	if !strings.HasPrefix(head, "POST /x?y=1 HTTP/1.1\r\n") {
		t.Errorf("%q", head)
	}
	if host, _ := field(head, "host"); host != "127.0.0.1:"+strconv.Itoa(p.port) {
		t.Errorf("host %q", host)
	}
	if length, _ := field(head, "content-length"); length != "4" {
		t.Errorf("content-length %q", length)
	}
	if strings.Count(head, "x-thing:") != 2 {
		t.Errorf("%q", head)
	}
}

// rawApp is the application on loopback and its port, for a raw client.
func rawApp(t *testing.T, options *ServerOptions) (*app, string) {
	t.Helper()
	a, base := startApp(t, options)
	return a, base[strings.LastIndexByte(base, ':')+1:]
}

func TestOurServerAnswersAPlainRequest(t *testing.T) {
	a, port := rawApp(t, nil)
	answer := rawExchange(t, port, "GET /three HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
	length, _ := field(answer, "content-length")
	if !strings.HasPrefix(answer, "HTTP/1.1 200 OK\r\n") || length != "3" || !strings.HasSuffix(answer, "\r\n\r\nabc") {
		t.Errorf("%q", answer)
	}
	if date, ok := field(answer, "date"); !ok || date == "" {
		t.Errorf("no date: %q", answer)
	}
	a.stop(t)
}

func TestHTTP10IsAnsweredAndClosed(t *testing.T) {
	a, port := rawApp(t, nil)
	if answer := rawExchange(t, port, "GET /three HTTP/1.0\r\n\r\n"); !strings.HasPrefix(answer, "HTTP/1.1 200") || !strings.HasSuffix(answer, "abc") {
		t.Errorf("%q", answer)
	}
	a.stop(t)
}

func TestPipelinedRequestsAreAnsweredInOrder(t *testing.T) {
	a, port := rawApp(t, nil)
	answer := rawExchange(t, port, "GET /three HTTP/1.1\r\nhost: x\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
	ok, missing := strings.Index(answer, "HTTP/1.1 200"), strings.Index(answer, "HTTP/1.1 404")
	if ok < 0 || missing < 0 || ok > missing {
		t.Errorf("%q", answer)
	}
	a.stop(t)
}

func TestAMalformedRequestIsRefusedAndNeverReachesTheApplication(t *testing.T) {
	a, port := rawApp(t, nil)
	answer := rawExchange(t, port, "NOT A REQUEST\r\n\r\n")
	if answer != "" && !strings.HasPrefix(answer, "HTTP/1.1 400") && !strings.HasPrefix(answer, "HTTP/1.1 505") {
		t.Errorf("%q", answer)
	}
	a.stop(t)
}

func TestATransferCodingOtherThanChunkedIsRefused(t *testing.T) {
	a, port := rawApp(t, nil)
	answer := rawExchange(t, port, "POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: gzip\r\nconnection: close\r\n\r\n")
	if answer != "" && !strings.HasPrefix(answer, "HTTP/1.1 501") && !strings.HasPrefix(answer, "HTTP/1.1 400") {
		t.Errorf("%q", answer)
	}
	a.stop(t)
}

func TestARequestHeadPastTheLimitNeverReachesTheApplication(t *testing.T) {
	a, port := rawApp(t, &ServerOptions{Limits: Limits{MaxHeadBytes: 512}})
	answer := rawExchange(t, port, "GET /three HTTP/1.1\r\nhost: x\r\nx-big: "+strings.Repeat("a", 2000)+"\r\n\r\n")
	if strings.Contains(answer, "200 OK") {
		t.Errorf("%q", answer)
	}
	a.stop(t)
}

func TestTheRequestHeadIsWhatARawClientWrote(t *testing.T) {
	s, base := boundServer(t)
	port := base[strings.LastIndexByte(base, ':')+1:]
	type seen struct {
		method, path, authority, scheme string
		values                          []string
	}
	got := make(chan seen, 1)
	go func() {
		x, err := s.Accept(t.Context())
		if err != nil {
			got <- seen{method: err.Error()}
			return
		}
		defer x.Close()
		got <- seen{x.Method, x.Path, x.Authority, x.Scheme, x.Header.Values("x-a")}
		x.Respond(t.Context(), StatusOK, nil, nil)
	}()
	rawExchange(t, port, "PROPFIND /a/b?c=d HTTP/1.1\r\nHost: example.test:81\r\nX-A: 1\r\nx-a: 2\r\nconnection: close\r\n\r\n")
	if h := <-got; h.method != "PROPFIND" || h.path != "/a/b?c=d" || h.authority != "example.test:81" || h.scheme != "http" ||
		len(h.values) != 2 || h.values[0] != "1" || h.values[1] != "2" {
		t.Errorf("%+v", h)
	}
	must(0, s.Shutdown(t.Context()))(t)
}
