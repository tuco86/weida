//go:build integration

package zmq

// The integration tier against libzmq: this package and pyzmq over libzmq
// in a Python subprocess (testdata/pyzmq_peer.py, the JavaScript package's
// peer), the Python package's tests/integration/test_interop.py. Every
// pairing both implementations support, each with this package as the
// bound and as the connecting side and in either role of the pattern (four
// runs per pattern), and PLAIN and CURVE with the security server on each
// side in turn. Which Python: the command WEIDA_ZMQ_PYTHON names (words
// split on spaces), else `uv run --offline --no-project --with pyzmq
// python`, which answers from uv's cache only, so a run never downloads.
// Where neither imports zmq, every test here skips, naming the command that
// makes one available.

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// pythonCommand is the Python that runs the peer.
func pythonCommand() []string {
	if named := os.Getenv("WEIDA_ZMQ_PYTHON"); named != "" {
		return strings.Fields(named)
	}
	return []string{"uv", "run", "--offline", "--no-project", "--with", "pyzmq", "python"}
}

// pyzmqInfo is what the probe found: pyzmq's and libzmq's versions and
// whether libzmq has CURVE.
type pyzmqInfo struct {
	pyzmq, libzmq string
	curve         bool
}

var probePyzmq = sync.OnceValues(func() (pyzmqInfo, error) {
	command := pythonCommand()
	out, err := exec.Command(command[0], append(command[1:], "-c",
		"import json, zmq; print(json.dumps([zmq.__version__, zmq.zmq_version(), bool(zmq.has('curve'))]))")...).Output()
	if err != nil {
		return pyzmqInfo{}, err
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	var fields []any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &fields); err != nil || len(fields) != 3 {
		return pyzmqInfo{}, fmt.Errorf("the probe said %q", out)
	}
	return pyzmqInfo{fields[0].(string), fields[1].(string), fields[2].(bool)}, nil
})

// needPyzmq is pyzmq's information, or a skip naming the command that makes
// it available.
func needPyzmq(t *testing.T) pyzmqInfo {
	t.Helper()
	info, err := probePyzmq()
	if err != nil {
		t.Skipf("pyzmq is absent (%v): set WEIDA_ZMQ_PYTHON to a Python that imports zmq, or put pyzmq in uv's "+
			"cache once with: uv run --no-project --with pyzmq python -c 'import zmq'", err)
	}
	return info
}

// needCurve is needPyzmq for a test that also needs libzmq's CURVE.
func needCurve(t *testing.T) {
	t.Helper()
	if !needPyzmq(t).curve {
		t.Skip("the installed libzmq has no CURVE; it needs libsodium")
	}
}

// pyzmq is one peer process: requests answered in order.
type pyzmq struct {
	in     io.WriteCloser
	out    *bufio.Scanner
	cmd    *exec.Cmd
	closed bool
}

func startPyzmq(t *testing.T) *pyzmq {
	t.Helper()
	command := pythonCommand()
	cmd := exec.Command(command[0], append(command[1:], "testdata/pyzmq_peer.py")...)
	cmd.Stderr = os.Stderr
	in := must(cmd.StdinPipe())(t)
	out := must(cmd.StdoutPipe())(t)
	ok(t, cmd.Start())
	p := &pyzmq{in: in, out: bufio.NewScanner(out), cmd: cmd}
	p.out.Buffer(nil, 16<<20)
	t.Cleanup(func() {
		if !p.closed {
			p.request(t, map[string]any{"op": "close"})
		}
		p.in.Close()
		p.cmd.Wait()
	})
	return p
}

// request sends one request and returns its answer; a failure in the peer
// fails the test with its words.
func (p *pyzmq) request(t *testing.T, request map[string]any) map[string]any {
	t.Helper()
	line := must(json.Marshal(request))(t)
	if _, err := p.in.Write(append(line, '\n')); err != nil {
		t.Fatalf("the pyzmq peer: %v", err)
	}
	if !p.out.Scan() {
		t.Fatalf("the pyzmq peer ended before answering %s: %v", line, p.out.Err())
	}
	var answer map[string]any
	ok(t, json.Unmarshal(p.out.Bytes(), &answer))
	if e, failed := answer["error"]; failed {
		t.Fatalf("pyzmq: %v", e)
	}
	if request["op"] == "close" {
		p.closed = true
	}
	return answer
}

// end is one end of an exchange, spoken by this package or by libzmq.
type end interface {
	kind() string
	bind(t *testing.T) string
	connect(t *testing.T, endpoint string)
	subscribe(t *testing.T, prefix []byte)
	send(t *testing.T, m Multipart)
	recv(t *testing.T) Multipart
	tryRecv(t *testing.T) (Multipart, bool)
}

// foreign is a socket of the pyzmq peer.
type foreign struct {
	p     *pyzmq
	id    float64
	kind_ string
}

func (p *pyzmq) socket(t *testing.T, kind string) *foreign {
	t.Helper()
	return &foreign{p, p.request(t, map[string]any{"op": "socket", "kind": kind})["id"].(float64), kind}
}

func (f *foreign) kind() string { return f.kind_ }

func (f *foreign) bind(t *testing.T) string {
	return f.p.request(t, map[string]any{"op": "bind", "id": f.id})["endpoint"].(string)
}

func (f *foreign) connect(t *testing.T, endpoint string) {
	f.p.request(t, map[string]any{"op": "connect", "id": f.id, "endpoint": endpoint})
}

func (f *foreign) subscribe(t *testing.T, prefix []byte) {
	f.p.request(t, map[string]any{"op": "subscribe", "id": f.id, "prefix": hex.EncodeToString(prefix)})
}

// set is a socket attribute of pyzmq's (plain_server, curve_secretkey, ...).
func (f *foreign) set(t *testing.T, name string, value any) {
	if b, ok := value.([]byte); ok {
		value = hex.EncodeToString(b)
	}
	f.p.request(t, map[string]any{"op": "set", "id": f.id, "name": name, "value": value})
}

func (f *foreign) send(t *testing.T, m Multipart) {
	encoded := make([]string, len(m))
	for i, frame := range m {
		encoded[i] = hex.EncodeToString(frame)
	}
	f.p.request(t, map[string]any{"op": "send", "id": f.id, "frames": encoded})
}

func unhex(t *testing.T, frames any) Multipart {
	var m Multipart
	for _, frame := range frames.([]any) {
		m = append(m, must(hex.DecodeString(frame.(string)))(t))
	}
	return m
}

func (f *foreign) recv(t *testing.T) Multipart {
	return unhex(t, f.p.request(t, map[string]any{"op": "recv", "id": f.id})["frames"])
}

func (f *foreign) tryRecv(t *testing.T) (Multipart, bool) {
	frames := f.p.request(t, map[string]any{"op": "try_recv", "id": f.id})["frames"]
	if frames == nil {
		return nil, false
	}
	return unhex(t, frames), true
}

// native is a socket of this package.
type native struct {
	kind_  string
	socket closer
}

func newNative(t *testing.T, c *Context, kind string, options SocketOptions) *native {
	t.Helper()
	makers := map[string]func() (closer, error){
		"REQ":    func() (closer, error) { return NewReqSocket(c, options) },
		"REP":    func() (closer, error) { return NewRepSocket(c, options) },
		"DEALER": func() (closer, error) { return NewDealerSocket(c, options) },
		"ROUTER": func() (closer, error) { return NewRouterSocket(c, options) },
		"PUB":    func() (closer, error) { return NewPubSocket(c, options) },
		"SUB":    func() (closer, error) { return NewSubSocket(c, options) },
		"XPUB":   func() (closer, error) { return NewXPubSocket(c, options) },
		"XSUB":   func() (closer, error) { return NewXSubSocket(c, options) },
		"PUSH":   func() (closer, error) { return NewPushSocket(c, options) },
		"PULL":   func() (closer, error) { return NewPullSocket(c, options) },
		"PAIR":   func() (closer, error) { return NewPairSocket(c, options) },
	}
	return &native{kind, keep(t, must(makers[kind]())(t))}
}

func (n *native) kind() string { return n.kind_ }

func (n *native) bind(t *testing.T) string {
	return must(n.socket.(interface {
		Bind(context.Context, string) (string, error)
	}).Bind(t.Context(), "tcp://127.0.0.1:0"))(t)
}

func (n *native) connect(t *testing.T, endpoint string) {
	ok(t, n.socket.(interface {
		Connect(context.Context, string) error
	}).Connect(t.Context(), endpoint))
}

func (n *native) subscribe(t *testing.T, prefix []byte) {
	ok(t, n.socket.(interface {
		Subscribe(context.Context, []byte) error
	}).Subscribe(t.Context(), prefix))
}

func (n *native) send(t *testing.T, m Multipart) {
	ctx := t.Context()
	switch s := n.socket.(type) {
	case interface {
		Send(context.Context, Multipart) error
	}:
		ok(t, s.Send(ctx, m))
	case interface {
		Send(context.Context, Multipart) (Sent, error)
	}:
		must(s.Send(ctx, m))(t)
	case interface {
		Send(context.Context, Multipart) (Published, error)
	}:
		must(s.Send(ctx, m))(t)
	default:
		t.Fatalf("a %s does not send", n.kind_)
	}
}

func (n *native) receiver() interface {
	Recv(context.Context) (Multipart, error)
} {
	return n.socket.(interface {
		Recv(context.Context) (Multipart, error)
	})
}

func (n *native) recv(t *testing.T) Multipart { return must(n.receiver().Recv(t.Context()))(t) }

func (n *native) tryRecv(t *testing.T) (Multipart, bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	m, err := n.receiver().Recv(ctx)
	if err == context.DeadlineExceeded {
		return nil, false
	}
	ok(t, err)
	return m, true
}

// exchange is one message each way, in whatever shape the pattern requires.
func exchange(t *testing.T, initiator, responder end) {
	t.Helper()
	switch pattern := initiator.kind() + "/" + responder.kind(); pattern {
	case "PUB/SUB", "XPUB/XSUB":
		publisher, subscriber := initiator, responder
		if subscriber.kind() == "SUB" {
			// A SUB's subscription travels with its session, so it is set
			// once: subscriptions are additive and not idempotent.
			subscriber.subscribe(t, []byte("topic"))
		}
		// The slow joiner, which applies to the subscription too: an XSUB's
		// subscription is a message sent upstream, and a publisher with no
		// peer yet drops what it is given. So both are retried until
		// something crosses.
		for {
			if subscriber.kind() == "XSUB" {
				subscriber.send(t, frames("\x01topic"))
			}
			publisher.send(t, frames("topic", "payload"))
			if got, arrived := subscriber.tryRecv(t); arrived {
				if !got.Equal(frames("topic", "payload")) {
					t.Fatalf("%s: %q", pattern, got)
				}
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	case "PUSH/PULL":
		initiator.send(t, frames("task"))
		if got := responder.recv(t); !got.Equal(frames("task")) {
			t.Fatalf("%q", got)
		}
	case "PAIR/PAIR":
		initiator.send(t, frames("ping"))
		if got := responder.recv(t); !got.Equal(frames("ping")) {
			t.Fatalf("%q", got)
		}
		responder.send(t, frames("pong"))
		if got := initiator.recv(t); !got.Equal(frames("pong")) {
			t.Fatalf("%q", got)
		}
	default:
		// The request-reply family: the envelope is the pattern, so what a
		// ROUTER sees and what a REQ sends differ by exactly the frames the
		// RFC names.
		if initiator.kind() == "DEALER" {
			initiator.send(t, frames("", "question"))
		} else {
			initiator.send(t, frames("question"))
		}
		request := responder.recv(t)
		if string(request[len(request)-1]) != "question" {
			t.Fatalf("%s: the request %q", pattern, request)
		}
		if responder.kind() == "ROUTER" {
			reply := append(Multipart{}, request[:len(request)-1]...)
			responder.send(t, append(reply, []byte("answer")))
		} else {
			responder.send(t, frames("answer"))
		}
		if reply := initiator.recv(t); string(reply[len(reply)-1]) != "answer" {
			t.Fatalf("%s: the reply %q", pattern, reply)
		}
	}
}

func TestEveryPairingBothImplementationsSupport(t *testing.T) {
	needPyzmq(t)
	for _, pairing := range [][2]string{
		{"REQ", "REP"}, {"DEALER", "ROUTER"}, {"DEALER", "REP"}, {"REQ", "ROUTER"},
		{"PUSH", "PULL"}, {"PUB", "SUB"}, {"XPUB", "XSUB"}, {"PAIR", "PAIR"},
	} {
		for _, nativeFirst := range []bool{true, false} {
			for _, nativeBinds := range []bool{true, false} {
				role, binding := "initiator", "binding"
				if !nativeFirst {
					role = "responder"
				}
				if !nativeBinds {
					binding = "connecting"
				}
				t.Run(fmt.Sprintf("%s-%s/this-package-the-%s-%s", pairing[0], pairing[1], role, binding), func(t *testing.T) {
					c := newContext(t, ContextOptions{"worker_threads": 2})
					peer := startPyzmq(t)
					var first, second end
					if nativeFirst {
						first, second = newNative(t, c, pairing[0], nil), peer.socket(t, pairing[1])
					} else {
						first, second = peer.socket(t, pairing[0]), newNative(t, c, pairing[1], nil)
					}
					binder, dialler := first, second
					if nativeBinds != nativeFirst {
						binder, dialler = second, first
					}
					dialler.connect(t, binder.bind(t))
					exchange(t, first, second)
				})
			}
		}
	}
}

// zapOnce is a ZAP handler in Go that checks one request and answers it
// with a 200 for userID.
func zapOnce(t *testing.T, c *Context, check func(*ZapRequest), userID string) *zapHandler {
	return startZap(t, c, func(r *ZapRequest) (Multipart, error) {
		check(r)
		return ZapAllowed(r.RequestID, userID, nil)
	})
}

func TestPlainWithThisPackageAsTheServer(t *testing.T) {
	// A ZAP handler written in Go authorizes a libzmq client.
	needPyzmq(t)
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	peer := startPyzmq(t)
	handler := zapOnce(t, c, func(r *ZapRequest) {
		if r.Mechanism != "PLAIN" || r.Plain == nil || string(r.Plain.Username) != "admin" || string(r.Plain.Password) != "secret" {
			t.Errorf("the request %+v", r)
		}
	}, "admin")
	server := keep(t, must(NewPullSocket(c, SocketOptions{"ZMQ_PLAIN_SERVER": true, "ZMQ_ZAP_DOMAIN": "interop"}))(t))
	endpoint := must(server.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	client := peer.socket(t, "PUSH")
	client.set(t, "plain_username", []byte("admin"))
	client.set(t, "plain_password", []byte("secret"))
	client.connect(t, endpoint)
	client.send(t, frames("plain from libzmq"))
	expect(t, server, frames("plain from libzmq"))
	if len(handler.asked()) != 1 {
		t.Errorf("the handler was asked %d times", len(handler.asked()))
	}
}

func TestPlainWithLibzmqAsTheServer(t *testing.T) {
	// libzmq's own authenticator, and this package as the PLAIN client.
	needPyzmq(t)
	c := newContext(t, ContextOptions{"worker_threads": 2})
	peer := startPyzmq(t)
	peer.request(t, map[string]any{"op": "auth_plain", "passwords": map[string]string{"admin": "secret"}})
	server := peer.socket(t, "PULL")
	server.set(t, "plain_server", true)
	endpoint := server.bind(t)
	client := newNative(t, c, "PUSH", SocketOptions{"ZMQ_PLAIN_USERNAME": "admin", "ZMQ_PLAIN_PASSWORD": "secret"})
	client.connect(t, endpoint)
	client.send(t, frames("plain from weida"))
	if got := server.recv(t); !got.Equal(frames("plain from weida")) {
		t.Errorf("%q", got)
	}
}

func TestCurveWithThisPackageAsTheServer(t *testing.T) {
	// CURVE, with the boxes opened by libsodium on the other side.
	needCurve(t)
	ctx := t.Context()
	serverPublic, serverSecret := must2(CurveKeypair())(t)
	clientPublic, clientSecret := must2(CurveKeypair())(t)
	c := newContext(t, ContextOptions{"worker_threads": 2})
	peer := startPyzmq(t)
	zapOnce(t, c, func(r *ZapRequest) {
		if r.Mechanism != "CURVE" || len(r.Credentials) != 1 || string(r.Credentials[0]) != string(clientPublic.Bytes()) {
			t.Errorf("the request %+v", r)
		}
	}, "curve-client")
	sink := keep(t, must(NewPullSocket(c, SocketOptions{
		"ZMQ_CURVE_SERVER": true, "ZMQ_CURVE_SECRETKEY": serverSecret, "ZMQ_ZAP_DOMAIN": "interop",
	}))(t))
	endpoint := must(sink.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	source := peer.socket(t, "PUSH")
	source.set(t, "curve_serverkey", []byte(serverPublic.Z85()))
	source.set(t, "curve_publickey", []byte(clientPublic.Z85()))
	source.set(t, "curve_secretkey", []byte(clientSecret.Z85()))
	source.connect(t, endpoint)
	source.send(t, frames("curve from libzmq"))
	expect(t, sink, frames("curve from libzmq"))
}

func TestCurveWithLibzmqAsTheServer(t *testing.T) {
	needCurve(t)
	serverPublic, serverSecret := must2(CurveKeypair())(t)
	clientPublic, clientSecret := must2(CurveKeypair())(t)
	c := newContext(t, ContextOptions{"worker_threads": 2})
	peer := startPyzmq(t)
	peer.request(t, map[string]any{"op": "auth_curve_any"})
	sink := peer.socket(t, "PULL")
	sink.set(t, "curve_server", true)
	sink.set(t, "curve_secretkey", []byte(serverSecret.Z85()))
	sink.set(t, "curve_publickey", []byte(serverPublic.Z85()))
	endpoint := sink.bind(t)
	source := newNative(t, c, "PUSH", SocketOptions{
		"ZMQ_CURVE_SERVERKEY": serverPublic, "ZMQ_CURVE_PUBLICKEY": clientPublic, "ZMQ_CURVE_SECRETKEY": clientSecret,
	})
	source.connect(t, endpoint)
	source.send(t, frames("curve from weida"))
	if got := sink.recv(t); !got.Equal(frames("curve from weida")) {
		t.Errorf("%q", got)
	}
}

func TestARepOfThisPackageAnswersALibzmqReq(t *testing.T) {
	// The Python package's "the asyncio surface also speaks to libzmq":
	// here a receive of this package parked before libzmq's REQ connects,
	// woken by what libzmq sends.
	needPyzmq(t)
	ctx := t.Context()
	c := newContext(t, ContextOptions{"worker_threads": 2})
	peer := startPyzmq(t)
	server := keep(t, must(NewRepSocket(c, nil))(t))
	endpoint := must(server.Bind(ctx, "tcp://127.0.0.1:0"))(t)
	received := testkit.Async(func() (Multipart, error) { return server.Recv(ctx) })
	testkit.UntilParked(t, "receiver.Recv", 1)
	client := peer.socket(t, "REQ")
	client.connect(t, endpoint)
	client.send(t, frames("from libzmq"))
	if got := must(testkit.Await(received))(t); !got.Equal(frames("from libzmq")) {
		t.Errorf("%q", got)
	}
	must(server.Send(ctx, frames("from weida")))(t)
	if got := client.recv(t); !got.Equal(frames("from weida")) {
		t.Errorf("%q", got)
	}
}
