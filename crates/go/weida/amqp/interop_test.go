//go:build integration

package amqp

// The integration tier against fe2o3-amqp 0.18, a foreign peer and not a
// script: a client checked only against a server written by the same hand
// is checked against one opinion twice (the Python package's
// tests/integration/test_interop.py, the BEAM package's
// weida_amqp_interop_io_tests). The peer is the Rust example
// crates/amqp/weida-amqp/examples/fe2o3_peer.rs, run as a child process for
// one connection: it announces its port on its first line and exits 0 once
// its own assertions passed. It needs no broker; where it has not been
// built the tests skip with the command that builds it.

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const buildFe2o3 = "cargo build -p weida-amqp --example fe2o3_peer"

// fe2o3Binary is the built example under $CARGO_TARGET_DIR, else the
// workspace's target/, in the debug or the release profile; "" for none.
func fe2o3Binary() string {
	var roots []string
	if dir := os.Getenv("CARGO_TARGET_DIR"); dir != "" {
		roots = append(roots, dir)
	}
	_, file, _, _ := runtime.Caller(0)
	roots = append(roots, filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "target"))
	for _, root := range roots {
		for _, profile := range []string{"debug", "release"} {
			candidate := filepath.Join(root, profile, "examples", "fe2o3_peer")
			if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
				return candidate
			}
		}
	}
	return ""
}

// fe2o3 is one fe2o3-amqp connection as a child process.
type fe2o3 struct {
	cmd    *exec.Cmd
	port   uint16
	stderr bytes.Buffer
}

// startFe2o3 starts the peer in role (receiver: it accepts one delivery;
// sender: it sends one and waits for its outcome), or skips naming the
// command that builds it.
func startFe2o3(t *testing.T, role string) *fe2o3 {
	t.Helper()
	binary := fe2o3Binary()
	if binary == "" {
		t.Skip("the fe2o3-amqp peer has not been built: " + buildFe2o3)
	}
	f := &fe2o3{cmd: exec.Command(binary, role)}
	f.cmd.Stderr = &f.stderr
	stdout, err := f.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := f.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if f.cmd.ProcessState == nil {
			f.cmd.Process.Kill()
			f.cmd.Wait()
		}
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "PORT ") {
		t.Fatalf("the peer announced %q: %v", line, err)
	}
	port, err := strconv.ParseUint(strings.TrimSpace(strings.TrimPrefix(line, "PORT ")), 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	f.port = uint16(port)
	return f
}

// finish waits for the peer to exit and asserts it was satisfied.
func (f *fe2o3) finish(t *testing.T) {
	t.Helper()
	if err := f.cmd.Wait(); err != nil {
		t.Errorf("the peer: %v\n%s", err, f.stderr.String())
	}
}

func fe2o3Connect(t *testing.T, f *fe2o3) *Connection {
	t.Helper()
	conn, err := Connect(t.Context(), "127.0.0.1", f.port, &ConnectOptions{ContainerID: "weida-amqp-go", IdleTimeOut: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestASendIsAcceptedByAFe2o3Receiver(t *testing.T) {
	// A foreign implementation's disposition, as a Go outcome.
	f := startFe2o3(t, "receiver")
	conn := fe2o3Connect(t, f)
	session := must(conn.Begin(t.Context(), nil))(t)
	defer session.Close()
	sender := must(session.Attach(t.Context(), "go-sender", Sender, "q1", nil))(t)
	defer sender.Close()
	outcome := must(sender.Send(t.Context(), &Message{Body: Data([]byte("from weida-amqp-go"))}))(t)
	if outcome == nil || outcome.Kind != Accepted || outcome.MayBeRedelivered {
		t.Errorf("%v", outcome)
	}
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
	f.finish(t)
}

func TestADeliveryFromAFe2o3SenderIsSettledFromGo(t *testing.T) {
	// The other direction: credit granted from Go, the peer's message
	// arriving with its sections, and the accept reaching it as a
	// disposition: the peer's own send returns only once that outcome
	// landed, so the assertion is the peer's.
	f := startFe2o3(t, "sender")
	conn := fe2o3Connect(t, f)
	session := must(conn.Begin(t.Context(), nil))(t)
	defer session.Close()
	receiver := must(session.Attach(t.Context(), "go-receiver", Receiver, "q1", nil))(t)
	defer receiver.Close()
	if err := receiver.GrantCredit(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	delivery := must(receiver.NextDelivery(t.Context()))(t)
	if body := must(delivery.Sections())(t).Body; body.Kind != BodyValue || body.Value != "from fe2o3-amqp" {
		t.Errorf("%#v", body)
	}
	if err := receiver.Accept(t.Context(), delivery.ID); err != nil {
		t.Fatal(err)
	}
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
	f.finish(t)
}

func TestAPipelinedSendIsSettledByTheSamePeer(t *testing.T) {
	// The send without its wait, and the wait for its outcome apart, from
	// a goroutine of its own.
	f := startFe2o3(t, "receiver")
	conn := fe2o3Connect(t, f)
	session := must(conn.Begin(t.Context(), nil))(t)
	defer session.Close()
	sender := must(session.Attach(t.Context(), "go-sender", Sender, "q1", nil))(t)
	defer sender.Close()
	sent := must(sender.SendNowait(t.Context(), &Message{Body: Data([]byte("pipelined"))}))(t)
	outcome := make(chan *Outcome, 1)
	go func() {
		o, err := sender.Settled(t.Context(), sent.DeliveryID)
		if err != nil {
			t.Error(err)
		}
		outcome <- o
	}()
	if o := <-outcome; o == nil || o.Kind != Accepted {
		t.Errorf("%v", o)
	}
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
	f.finish(t)
}
