//go:build integration

package nats

// The NATS server the integration tests play against, scripted in Go (the
// Python package's tests/integration/scripted.py and tls_peer.py): a
// listener on a loopback port the kernel chose, with the server half
// written by hand, because that is the only way to assert what the client
// put on the wire and in what order. It routes: SUB is recorded, a
// publication is delivered to every matching subscription by the sid that
// subscription chose (one copy per queue group), a request nobody is
// subscribed to gets the NATS/1.0 503 where the client negotiated it, and
// UNSUB <sid> <max> stops delivery at the count. None of it is client
// behaviour. With TLS terms it upgrades each connection in place after its
// INFO, as a NATS server does.

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fullInfo is an INFO that offers everything this client can claim:
// headers, so no_responders is negotiable, and protocol level 1.
func fullInfo() map[string]any {
	return map[string]any{
		"server_id": "SCRIPTED", "server_name": "scripted", "version": "2.14.0",
		"proto": 1, "max_payload": 1048576, "headers": true,
	}
}

// subjectMatches is the server's rule: `*` is exactly one token, `>` one
// or more, last.
func subjectMatches(pattern, subject string) bool {
	tokens, parts := strings.Split(pattern, "."), strings.Split(subject, ".")
	for i, token := range tokens {
		if token == ">" {
			return i < len(parts)
		}
		if i >= len(parts) || token != "*" && token != parts[i] {
			return false
		}
	}
	return len(tokens) == len(parts)
}

// wireOp is one operation the client sent, flat enough to assert on.
type wireOp struct {
	verb                         string
	subject, replyTo, queueGroup string // "" for none
	sid                          int
	payload                      []byte
	headers                      []Header
	status                       int // -1 for none
	description                  string
	maxMsgs                      int // -1 for none
}

// render is the operation as one assertable line; `-` stands for an absent
// optional argument (Python's Op.render).
func (o *wireOp) render() string {
	dash := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	switch o.verb {
	case "PUB":
		return fmt.Sprintf("PUB %s %s %s", o.subject, dash(o.replyTo), dash(string(o.payload)))
	case "HPUB":
		status := "-"
		if o.status >= 0 {
			status = strconv.Itoa(o.status)
		}
		return fmt.Sprintf("HPUB %s %s %s %s", o.subject, dash(o.replyTo), status, dash(string(o.payload)))
	case "SUB":
		return fmt.Sprintf("SUB %s %s %d", o.subject, dash(o.queueGroup), o.sid)
	case "UNSUB":
		maxMsgs := "-"
		if o.maxMsgs >= 0 {
			maxMsgs = strconv.Itoa(o.maxMsgs)
		}
		return fmt.Sprintf("UNSUB %d %s", o.sid, maxMsgs)
	}
	return o.verb
}

type scriptedSub struct {
	pattern, queueGroup string
	sid, delivered      int
	maxMsgs             int
}

type responder struct {
	subject string
	payload []byte
}

// server is the scripted server. Every wait of a test on it is unbounded:
// go test's -timeout is the hang guard.
type server struct {
	port     uint16
	listener net.Listener
	info     map[string]any
	tls      *tls.Config

	mu         sync.Mutex
	conn       net.Conn
	connect    map[string]any
	subs       []*scriptedSub
	responders []responder
	handshakes []tls.ConnectionState
	failures   []string

	ops       chan *wireOp
	connected chan struct{}
}

// startServer starts a server that sends info (fullInfo for nil); terms,
// when not nil, make it upgrade to TLS after the INFO. The test's cleanup
// stops it.
func startServer(t *testing.T, info map[string]any, terms *tls.Config) *server {
	t.Helper()
	if info == nil {
		info = fullInfo()
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &server{
		port: uint16(l.Addr().(*net.TCPAddr).Port), listener: l, info: info, tls: terms,
		ops: make(chan *wireOp, 1<<12), connected: make(chan struct{}, 64),
	}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	t.Cleanup(s.stop)
	return s
}

// stop ends the connection and the listener. The transport is closed on
// purpose: NATS has no CLOSE verb, so a server going away is the transport
// ending.
func (s *server) stop() {
	s.listener.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		s.conn.Close()
	}
}

func (s *server) serve(conn net.Conn) {
	defer conn.Close()
	info, _ := json.Marshal(s.info)
	if _, err := conn.Write(append(append([]byte("INFO "), info...), "\r\n"...)); err != nil {
		return
	}
	if s.tls != nil {
		upgraded := tls.Server(conn, s.tls)
		if err := upgraded.Handshake(); err != nil {
			s.mu.Lock()
			s.failures = append(s.failures, err.Error())
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		s.handshakes = append(s.handshakes, upgraded.ConnectionState())
		s.mu.Unlock()
		conn = upgraded
	}
	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()
	s.connected <- struct{}{}
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		op, err := s.read(r, strings.TrimRight(line, "\r\n"))
		if err != nil {
			return
		}
		if op == nil {
			continue
		}
		s.route(op)
		s.ops <- op
	}
}

func (s *server) read(r *bufio.Reader, line string) (*wireOp, error) {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil, nil
	}
	op := &wireOp{verb: strings.ToUpper(parts[0]), status: -1, maxMsgs: -1}
	switch op.verb {
	case "PING":
		s.write([]byte("PONG\r\n"))
	case "PONG":
	case "CONNECT":
		var connect map[string]any
		if err := json.Unmarshal([]byte(line[len("CONNECT "):]), &connect); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.connect = connect
		s.mu.Unlock()
	case "SUB":
		// SUB <subject> [queue group] <sid>
		op.subject = parts[1]
		if len(parts) == 4 {
			op.queueGroup = parts[2]
		}
		op.sid, _ = strconv.Atoi(parts[len(parts)-1])
	case "UNSUB":
		op.sid, _ = strconv.Atoi(parts[1])
		if len(parts) == 3 {
			op.maxMsgs, _ = strconv.Atoi(parts[2])
		}
	case "PUB":
		// PUB <subject> [reply-to] <#bytes>
		op.subject = parts[1]
		if len(parts) == 4 {
			op.replyTo = parts[2]
		}
		n, _ := strconv.Atoi(parts[len(parts)-1])
		payload, err := readPayload(r, n)
		if err != nil {
			return nil, err
		}
		op.payload = payload
	case "HPUB":
		// HPUB <subject> [reply-to] <#header bytes> <#total bytes>
		op.subject = parts[1]
		if len(parts) == 5 {
			op.replyTo = parts[2]
		}
		headerLen, _ := strconv.Atoi(parts[len(parts)-2])
		total, _ := strconv.Atoi(parts[len(parts)-1])
		body, err := readPayload(r, total)
		if err != nil {
			return nil, err
		}
		op.headers, op.status, op.description = parseBlock(body[:headerLen])
		op.payload = body[headerLen:]
	default:
		return nil, fmt.Errorf("the client wrote an unknown operation: %q", line)
	}
	return op, nil
}

func readPayload(r *bufio.Reader, n int) ([]byte, error) {
	body := make([]byte, n+2)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	if !bytes.HasSuffix(body, []byte("\r\n")) {
		return nil, fmt.Errorf("a payload is followed by CRLF")
	}
	return body[:n], nil
}

// block is `NATS/1.0[ status[ description]]` and its `name: value` lines.
func block(headers []Header, status int, description string) []byte {
	line := "NATS/1.0"
	if status >= 0 {
		line += " " + strconv.Itoa(status)
		if description != "" {
			line += " " + description
		}
	}
	out := line + "\r\n"
	for _, h := range headers {
		out += h.Name + ": " + h.Value + "\r\n"
	}
	return []byte(out + "\r\n")
}

// parseBlock is the inverse, for asserting what the client sent.
func parseBlock(raw []byte) (headers []Header, status int, description string) {
	lines := strings.Split(string(raw), "\r\n")
	status = -1
	tail := strings.TrimSpace(strings.TrimPrefix(lines[0], "NATS/1.0"))
	if tail != "" {
		code, text, _ := strings.Cut(tail, " ")
		status, _ = strconv.Atoi(code)
		description = text
	}
	headers = []Header{}
	for _, entry := range lines[1:] {
		if entry == "" {
			continue
		}
		name, value, _ := strings.Cut(entry, ":")
		headers = append(headers, Header{name, strings.TrimSpace(value)})
	}
	return headers, status, description
}

func (s *server) route(op *wireOp) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch op.verb {
	case "SUB":
		s.subs = append(s.subs, &scriptedSub{pattern: op.subject, queueGroup: op.queueGroup, sid: op.sid, maxMsgs: -1})
		return
	case "UNSUB":
		kept := s.subs[:0]
		for _, sub := range s.subs {
			switch {
			case sub.sid != op.sid:
			case op.maxMsgs < 0 || sub.delivered >= op.maxMsgs:
				continue
			default:
				sub.maxMsgs = op.maxMsgs
			}
			kept = append(kept, sub)
		}
		s.subs = kept
		return
	case "PUB", "HPUB":
	default:
		return
	}
	answered := false
	for _, r := range s.responders {
		if subjectMatches(r.subject, op.subject) && op.replyTo != "" {
			s.deliver(op.replyTo, r.payload, nil, -1, "", "")
			answered = true
		}
	}
	// The reply subject travels with the publication: what a responder
	// answers to.
	delivered := s.deliver(op.subject, op.payload, op.headers, op.status, op.description, op.replyTo)
	if delivered || answered || op.replyTo == "" {
		return
	}
	// No interest in the request's subject, so the fast no-responder
	// answer, which is only sent where the client negotiated it.
	if s.connect["no_responders"] == true && s.connect["headers"] == true {
		s.deliver(op.replyTo, nil, nil, NoResponders, "", "")
	}
}

// deliver writes one copy per matching subscription, one per queue group;
// headers nil and status -1 is a MSG. The lock is held.
func (s *server) deliver(subject string, payload []byte, headers []Header, status int, description, replyTo string) bool {
	var chosen []*scriptedSub
	groups := map[string]bool{}
	for _, sub := range s.subs {
		if !subjectMatches(sub.pattern, subject) {
			continue
		}
		if sub.queueGroup != "" {
			if groups[sub.queueGroup] {
				continue
			}
			groups[sub.queueGroup] = true
		}
		chosen = append(chosen, sub)
	}
	for _, sub := range chosen {
		if headers != nil || status >= 0 {
			s.writeLocked(hmsg(subject, sub.sid, payload, headers, status, description, replyTo))
		} else {
			s.writeLocked(msg(subject, sub.sid, payload, replyTo))
		}
		sub.delivered++
		if sub.maxMsgs >= 0 && sub.delivered >= sub.maxMsgs {
			s.removeLocked(sub)
		}
	}
	return len(chosen) > 0
}

func (s *server) removeLocked(gone *scriptedSub) {
	kept := s.subs[:0]
	for _, sub := range s.subs {
		if sub != gone {
			kept = append(kept, sub)
		}
	}
	s.subs = kept
}

// msg is `MSG <subject> <sid> [reply-to] <#bytes>`.
func msg(subject string, sid int, payload []byte, replyTo string) []byte {
	head := fmt.Sprintf("MSG %s %d", subject, sid)
	if replyTo != "" {
		head += " " + replyTo
	}
	return append(append([]byte(fmt.Sprintf("%s %d\r\n", head, len(payload))), payload...), "\r\n"...)
}

// hmsg is `HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>`.
func hmsg(subject string, sid int, payload []byte, headers []Header, status int, description, replyTo string) []byte {
	b := block(headers, status, description)
	head := fmt.Sprintf("HMSG %s %d", subject, sid)
	if replyTo != "" {
		head += " " + replyTo
	}
	out := []byte(fmt.Sprintf("%s %d %d\r\n", head, len(b), len(b)+len(payload)))
	return append(append(append(out, b...), payload...), "\r\n"...)
}

func (s *server) write(b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeLocked(b)
}

func (s *server) writeLocked(b []byte) {
	if s.conn != nil {
		s.conn.Write(b)
	}
}

// waitConnected waits for the next client's connection (after its TLS
// handshake, when the server speaks TLS).
func (s *server) waitConnected() { <-s.connected }

// respondTo answers every request published to subject with payload: the
// responder of a test whose requester cannot be its own.
func (s *server) respondTo(subject string, payload []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responders = append(s.responders, responder{subject, payload})
}

// op is the next operation the client sent.
func (s *server) op() *wireOp { return <-s.ops }

// opsUntil is the operations up to and including the first with verb:
// the handshake writes a CONNECT and a PING before anything a test asked
// for.
func (s *server) opsUntil(verb string) []*wireOp {
	var got []*wireOp
	for {
		got = append(got, s.op())
		if got[len(got)-1].verb == verb {
			return got
		}
	}
}

// rendered is the rendered operations up to and including verb.
func (s *server) rendered(verb string) []string {
	var lines []string
	for _, op := range s.opsUntil(verb) {
		lines = append(lines, op.render())
	}
	return lines
}

// send writes raw octets to the client.
func (s *server) send(b []byte) { s.write(b) }

func (s *server) sendMsg(subject string, sid uint64, payload []byte) {
	s.write(msg(subject, int(sid), payload, ""))
}

func (s *server) sendInfo(info map[string]any) {
	b, _ := json.Marshal(info)
	s.write(append(append([]byte("INFO "), b...), "\r\n"...))
}

// connectLine is the last CONNECT the client sent.
func (s *server) connectLine() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connect
}

// listenSilently is the port of a peer that accepts connections and never
// sends an INFO: a connect to it waits until its context ends. The test's
// cleanup closes it and what it accepted.
func listenSilently(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range held {
			conn.Close()
		}
	})
	return uint16(l.Addr().(*net.TCPAddr).Port)
}
