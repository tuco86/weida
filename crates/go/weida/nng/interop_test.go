//go:build integration

package nng

// The integration tier: this package against the NNG C library, in both
// roles (the Python package's tests/integration/test_interop.py). The peer
// is pynng, which bundles and builds the NNG C library itself, run as a
// subprocess through `uv run --offline --no-project --with pynng python`
// with testdata/pynng-peer.py, the scenarios the JavaScript, JVM and BEAM
// packages run: the reference implementation on the wire, its version
// asserted rather than assumed.
//
// --offline keeps the suite off the network: pynng comes from uv's cache,
// which `uv run --no-project --with pynng python -c "import pynng"` fills.
// Where uv or a cached pynng is absent (the CI, plan README §5 answer 4),
// every test here skips naming that command.

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
)

const fillTheCache = `pynng is absent from uv's cache (or uv is): fill it with uv run --no-project --with pynng python -c "import pynng"`

func peerCommand(args ...string) *exec.Cmd {
	return exec.Command("uv", append([]string{"run", "--offline", "--no-project", "--with", "pynng", "python", "testdata/pynng-peer.py"}, args...)...)
}

// pynngVersions is pynng's version and its NNG C library's, "" where the
// peer cannot run.
var pynngVersions = sync.OnceValue(func() string {
	out, err := peerCommand("version").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
})

func requirePeer(t *testing.T) {
	t.Helper()
	if pynngVersions() == "" {
		t.Skip(fillTheCache)
	}
}

// peer is the C library's side of one scenario.
type peer struct {
	cmd   *exec.Cmd
	lines *bufio.Scanner
	stdin io.WriteCloser
	// failed ends when the peer exits with a failure, with its stderr as
	// the cause: a wait of this side gives up instead of hanging.
	failed context.Context
	exited chan error
}

func startPeer(t *testing.T, scenario, url string) *peer {
	t.Helper()
	cmd := peerCommand(scenario, url)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	r, w := must2(os.Pipe())(t)
	cmd.Stdout = w
	stdin := must(cmd.StdinPipe())(t)
	done(t, cmd.Start())
	w.Close()
	failed, fail := context.WithCancelCause(bg)
	p := &peer{cmd: cmd, lines: bufio.NewScanner(r), stdin: stdin, failed: failed, exited: make(chan error, 1)}
	go func() {
		err := cmd.Wait()
		if err != nil {
			fail(fmt.Errorf("the pynng peer failed: %v: %s", err, stderr.String()))
		}
		p.exited <- err
	}()
	t.Cleanup(func() {
		cmd.Process.Kill()
		r.Close()
	})
	return p
}

// line is the next line the peer printed.
func (p *peer) line(t *testing.T) string {
	t.Helper()
	if !p.lines.Scan() {
		t.Fatalf("the peer said nothing more: %v", context.Cause(p.failed))
	}
	return p.lines.Text()
}

// finish ends the peer's input (it closes its socket) and waits for it to
// exit cleanly.
func (p *peer) finish(t *testing.T) {
	t.Helper()
	p.stdin.Close()
	if err := <-p.exited; err != nil {
		t.Fatal(context.Cause(p.failed))
	}
}

// freeURL is a loopback address nobody listens on, released before it is
// dialled: pynng's listeners take a concrete port.
func freeURL(t *testing.T) string {
	t.Helper()
	l := must(net.Listen("tcp", "127.0.0.1:0"))(t)
	defer l.Close()
	return "tcp://" + l.Addr().String()
}

func TestTheCLibraryIsTheOneThisTestClaims(t *testing.T) {
	requirePeer(t)
	versions := strings.Fields(pynngVersions())
	if len(versions) != 2 || !strings.HasPrefix(versions[1], "1.") {
		t.Fatalf("pynng and an NNG 1.x C library, not %q", pynngVersions())
	}
	t.Logf("pynng %s over NNG %s", versions[0], versions[1])
}

func TestARequestFromTheCLibraryIsAnsweredByThisPackage(t *testing.T) {
	requirePeer(t)
	c := newContext(t)
	server := held(NewRepSocket(c, nil))(t)
	url := must(server.Listen(bg, "tcp://127.0.0.1:0", nil))(t)
	p := startPeer(t, "req-dial", url)
	if got := must(server.Recv(p.failed))(t); string(got) != "from C" {
		t.Fatalf("%q", got)
	}
	done(t, server.Send(p.failed, []byte("from Go")))
	if got := p.line(t); got != "from Go" {
		t.Fatalf("%q", got)
	}
	p.finish(t)
}

func TestARequestFromThisPackageIsAnsweredByTheCLibrary(t *testing.T) {
	requirePeer(t)
	c := newContext(t)
	url := freeURL(t)
	p := startPeer(t, "rep-listen", url)
	if got := p.line(t); got != "ready" {
		t.Fatalf("%q", got)
	}
	client := held(NewReqSocket(c, nil))(t)
	must(client.Dial(p.failed, url, nil))(t)
	done(t, client.Send(p.failed, []byte("ping")))
	if got := must(client.Recv(p.failed))(t); string(got) != "re:ping" {
		t.Fatalf("%q", got)
	}
	p.finish(t)
}

func TestAPublicationFromTheCLibraryIsFilteredByThisSubscriber(t *testing.T) {
	requirePeer(t)
	c := newContext(t)
	url := freeURL(t)
	p := startPeer(t, "pub-listen", url)
	if got := p.line(t); got != "ready" {
		t.Fatalf("%q", got)
	}
	subscriber := held(NewSubSocket(c, &SocketOptions{Subscribe: [][]byte{[]byte("weather.")}}))(t)
	must(subscriber.Dial(p.failed, url, nil))(t)
	if got := must(subscriber.Recv(p.failed))(t); string(got) != "weather.rain" {
		t.Fatalf("%q", got)
	}
	if subscriber.Discarded() != 1 {
		t.Errorf("%d discarded: the C library's sports.result was dropped here", subscriber.Discarded())
	}
	p.finish(t)
}

func TestWorkPushedByThisPackageIsPulledByTheCLibrary(t *testing.T) {
	requirePeer(t)
	c := newContext(t)
	url := freeURL(t)
	p := startPeer(t, "pull-listen", url)
	if got := p.line(t); got != "ready" {
		t.Fatalf("%q", got)
	}
	pusher := held(NewPushSocket(c, nil))(t)
	must(pusher.Dial(p.failed, url, nil))(t)
	done(t, pusher.Send(p.failed, []byte("task")))
	if got := p.line(t); got != "task" {
		t.Fatalf("%q", got)
	}
	p.finish(t)
}

func TestASurveyFromTheCLibraryIsAnsweredByThisRespondent(t *testing.T) {
	requirePeer(t)
	c := newContext(t)
	url := freeURL(t)
	p := startPeer(t, "surveyor-listen", url)
	if got := p.line(t); got != "ready" {
		t.Fatalf("%q", got)
	}
	respondent := held(NewRespondentSocket(c, nil))(t)
	must(respondent.Dial(p.failed, url, nil))(t)
	if got := must(respondent.Recv(p.failed))(t); string(got) != "who is there" {
		t.Fatalf("%q", got)
	}
	done(t, respondent.Send(p.failed, []byte("here")))
	if got := p.line(t); got != "here" {
		t.Fatalf("%q", got)
	}
	p.finish(t)
}
