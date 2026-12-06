//go:build integration

package nats

// The integration tier against a real nats-server (the Python package's
// tests/integration/test_interop.py, one test per surface there, and the
// JVM package's additions). The scripted server proves the sequence; it
// cannot prove interoperability, since a server this repository wrote
// agrees with a client this repository wrote by construction. Each test
// starts its own server on loopback at a port it chooses (`-a 127.0.0.1
// -p -1`, read back from its log, readiness observed in the log rather
// than slept on) and skips, naming the ways to install one, where
// nats-server is not on PATH.

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

const needsServer = "needs nats-server: `brew install nats-server`, `pacman -S nats-server`, " +
	"a release tarball from github.com/nats-io/nats-server/releases, " +
	"`go install github.com/nats-io/nats-server/v2@latest` or `docker run -p 4222:4222 nats:2`"

// listening is the line the server logs once it accepts clients, with the
// port it chose.
var listening = regexp.MustCompile(`Listening for client connections on \S*:(\d+)`)

// natsServer is a supervised nats-server: Core NATS on loopback, no
// cluster, no JetStream, no monitoring, and only flags every 2.x server
// knows (`--no_sys_acc` is gone from 2.15). stop kills it; the test's
// cleanup does too.
type natsServer struct {
	port uint16
	cmd  *exec.Cmd
}

func startNatsServer(t *testing.T) *natsServer {
	t.Helper()
	binary, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip(needsServer)
	}
	cmd := exec.Command(binary, "-a", "127.0.0.1", "-p", "-1")
	stderr := must(cmd.StderrPipe())(t)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	n := &natsServer{cmd: cmd}
	t.Cleanup(n.stop)
	lines := bufio.NewScanner(stderr)
	var log []string
	for lines.Scan() {
		line := lines.Text()
		log = append(log, line)
		if found := listening.FindStringSubmatch(line); found != nil {
			n.port = uint16(must(strconv.Atoi(found[1]))(t))
		}
		if strings.Contains(line, "Server is ready") {
			break
		}
	}
	if n.port == 0 {
		t.Fatalf("nats-server named no client port before it was ready:\n%s", strings.Join(log, "\n"))
	}
	// The rest of the log is read and dropped, so that the server never
	// blocks on a full pipe.
	go io.Copy(io.Discard, stderr)
	return n
}

func (n *natsServer) stop() {
	n.cmd.Process.Kill()
	n.cmd.Wait()
}

func connectedTo(t *testing.T, n *natsServer) *Connection {
	t.Helper()
	c, err := Connect(t.Context(), "127.0.0.1", n.port, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestTheRoundTripAgainstNatsServer(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	if !must(c.HeadersSupported())(t) || must(c.Info())(t).ServerID == nil {
		t.Error("the server's INFO announces no headers or no id")
	}
	orders := subscribed(t, c, "orders.>")
	must(0, c.Publish(t.Context(), "orders.created", []byte("one")))(t)
	if m := next(t, orders); string(m.Payload) != "one" || m.Subject != "orders.created" {
		t.Errorf("%v", m)
	}
	echo := subscribed(t, c, "service.echo")
	answered := testkit.Async(func() (struct{}, error) {
		request, err := echo.Next(t.Context())
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, c.Publish(t.Context(), *request.ReplyTo, []byte("pong"))
	})
	if reply := must(c.Request(t.Context(), "service.echo", []byte("ping"), patient))(t); string(reply.Payload) != "pong" {
		t.Errorf("%s", reply.Payload)
	}
	must(testkit.Await(answered))(t)
	if _, err := c.Request(t.Context(), "nobody.listening", []byte("?"), patient); !errors.Is(err, ErrNoResponders) {
		t.Errorf("%v, want NoResponders, the server's 503", err)
	}
	shutdown(t, c)
}

func TestAResponderOnAnotherConnectionAnswersARequester(t *testing.T) {
	// Python's synchronous surface: the responder is a connection of its
	// own, served from another goroutine.
	n := startNatsServer(t)
	responder := connectedTo(t, n)
	echo := subscribed(t, responder, "service.echo")
	must(0, responder.Flush(t.Context()))(t)
	answered := testkit.Async(func() (struct{}, error) {
		request, err := echo.Next(t.Context())
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, responder.Publish(t.Context(), *request.ReplyTo, []byte("pong"))
	})
	client := connectedTo(t, n)
	if reply := must(client.Request(t.Context(), "service.echo", []byte("ping"), patient))(t); string(reply.Payload) != "pong" {
		t.Errorf("%s", reply.Payload)
	}
	if _, err := client.Request(t.Context(), "nobody.listening", []byte("?"), patient); !errors.Is(err, ErrNoResponders) {
		t.Errorf("%v, want NoResponders", err)
	}
	must(testkit.Await(answered))(t)
	shutdown(t, client)
	shutdown(t, responder)
}

func TestHeadersAndAReplySubjectCrossNatsServer(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	traced := subscribed(t, c, "orders.>")
	must(0, c.Flush(t.Context()))(t)
	sent := []Header{{"Trace-Id", "abc"}, {"Link", "a"}, {"Link", "b"}}
	must(0, c.PublishWith(t.Context(), "orders.created", PublishOptions{ReplyTo: "replies.here", Headers: sent, Payload: []byte("body")}))(t)
	m := next(t, traced)
	if !slices.Equal(m.Headers, sent) || m.ReplyTo == nil || *m.ReplyTo != "replies.here" || string(m.Payload) != "body" {
		t.Errorf("%+v", m)
	}
	shutdown(t, c)
}

func TestAQueueGroupGetsOneCopyPerPublicationFromNatsServer(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	var members []*Subscription
	for range 2 {
		member := must(c.SubscribeWithQueueGroup(t.Context(), "work.>", "builders"))(t)
		defer member.Close()
		members = append(members, member)
	}
	loner := subscribed(t, c, "work.>")
	must(0, c.Flush(t.Context()))(t)
	for i := range 4 {
		must(0, c.Publish(t.Context(), "work.item", []byte(strconv.Itoa(i))))(t)
	}
	must(0, c.Flush(t.Context()))(t)
	// The loner gets every copy, the group one copy of each between its
	// members; once the loner has the last, the group's are all queued.
	for range 4 {
		next(t, loner)
	}
	got := 0
	for _, member := range members {
		for {
			m, err := member.TryNext()
			if err != nil {
				t.Fatal(err)
			}
			if m == nil {
				break
			}
			got++
		}
	}
	if got != 4 {
		t.Errorf("the group got %d copies of 4 publications", got)
	}
	shutdown(t, c)
}

func TestUnsubscribeAfterACountIsHonouredByNatsServerAndTheClient(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	orders := subscribed(t, c, "orders.>")
	must(0, orders.UnsubscribeAfter(t.Context(), 2))(t)
	must(0, c.Flush(t.Context()))(t)
	for _, p := range []string{"1", "2", "3"} {
		must(0, c.Publish(t.Context(), "orders.a", []byte(p)))(t)
	}
	var got []string
	for m, err := range orders.Messages(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(m.Payload))
	}
	if !slices.Equal(got, []string{"1", "2"}) {
		t.Errorf("%q", got)
	}
	shutdown(t, c)
}

func TestRequestManyCollectsEveryResponderOfNatsServer(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	var answered []<-chan testkit.Result[struct{}]
	for _, name := range []string{"a", "b"} {
		responder := subscribed(t, c, "service.fan")
		answered = append(answered, testkit.Async(func() (struct{}, error) {
			request, err := responder.Next(t.Context())
			if err != nil {
				return struct{}{}, err
			}
			return struct{}{}, c.Publish(t.Context(), *request.ReplyTo, []byte(name))
		}))
	}
	must(0, c.Flush(t.Context()))(t)
	replies := must(c.RequestMany(t.Context(), "service.fan", nil, patient, 2))(t)
	var got []string
	for _, r := range replies {
		got = append(got, string(r.Payload))
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("%q", got)
	}
	for _, a := range answered {
		must(testkit.Await(a))(t)
	}
	shutdown(t, c)
}

func TestAPayloadAboveNatsServersMaxPayloadIsRefusedBeforeTheWire(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	limit := must(c.MaxPayload())(t)
	err := c.Publish(t.Context(), "orders.big", bytes.Repeat([]byte("x"), int(limit)+1))
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindPayloadTooLarge || failure.Max != int64(limit) {
		t.Errorf("%v, want PayloadTooLarge with the bound %d", err, limit)
	}
	// The server never saw it, so the connection lives.
	must(0, c.Flush(t.Context()))(t)
	shutdown(t, c)
}

func TestTheConnectionEndsWhenNatsServerGoesAway(t *testing.T) {
	n := startNatsServer(t)
	c := connectedTo(t, n)
	orders := subscribed(t, c, "orders.>")
	ending := testkit.Async(func() (State, error) { return c.Closed(t.Context()) })
	testkit.UntilParked(t, "(*Connection).Closed", 1)
	n.stop()
	if state := must(testkit.Await(ending))(t); state.IsUsable() {
		t.Errorf("%v", state)
	}
	// The subscription ends with the connection.
	if m, err := orders.Next(t.Context()); err != io.EOF {
		t.Errorf("%v, %v, want io.EOF", m, err)
	}
}
