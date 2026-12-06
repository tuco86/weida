//go:build integration

package amqp

// A scripted AMQP 1.0 peer: the other end of a few exchanges over a
// loopback socket, plain, TLS from the first octet or TLS layered after the
// TLS protocol header (the Python package's tests/integration/peer.py, the
// BEAM package's weida_amqp_peer). Not a broker: it holds no nodes and
// remembers nothing beyond one link, and it is written by hand so the
// assertions are about what this package put on the wire: its encoder and
// its reader are its own, independent of the package's codec.
//
// Two rules the specification fixes and the peer follows: role is a
// boolean where true means receiver, and an answering attach echoes the
// client's link name, because that is what correlates it.

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
)

// Part 2 section 2.7's descriptors, and the others the scripts use.
const (
	pOPEN        = 0x10
	pBEGIN       = 0x11
	pATTACH      = 0x12
	pFLOW        = 0x13
	pTRANSFER    = 0x14
	pDISPOSITION = 0x15
	pDETACH      = 0x16
	pEND         = 0x17
	pCLOSE       = 0x18
	pERROR       = 0x1D
	pSOURCE      = 0x28
	pTARGET      = 0x29

	pACCEPTED = 0x24
	pREJECTED = 0x25
	pRELEASED = 0x26
	pMODIFIED = 0x27

	pHEADER        = 0x70
	pDELIVERYANN   = 0x71
	pMESSAGEANN    = 0x72
	pPROPERTIES    = 0x73
	pAPPLICATION   = 0x74
	pDATA          = 0x75
	pAMQPSEQUENCE  = 0x76
	pAMQPVALUE     = 0x77
	pSASLMECHS     = 0x40
	pSASLINIT      = 0x41
	pSASLOUTCOME   = 0x44
	peerChannel    = 4
	peerLinkHandle = 11
)

var (
	amqpHeader = []byte("AMQP\x00\x01\x00\x00")
	saslHeader = []byte("AMQP\x03\x01\x00\x00")
	tlsHeader  = []byte("AMQP\x02\x01\x00\x00")
)

// ---- encoding ----

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func variableOf(small, large byte, b []byte) []byte {
	if len(b) < 256 {
		return cat([]byte{small, byte(len(b))}, b)
	}
	return cat([]byte{large}, binary.BigEndian.AppendUint32(nil, uint32(len(b))), b)
}

func pstr(s string) []byte    { return variableOf(0xA1, 0xB1, []byte(s)) }
func psym(s string) []byte    { return variableOf(0xA3, 0xB3, []byte(s)) }
func pbin(b []byte) []byte    { return variableOf(0xA0, 0xB0, b) }
func pushort(v int) []byte    { return binary.BigEndian.AppendUint16([]byte{0x60}, uint16(v)) }
func pnull() []byte           { return []byte{0x40} }
func pbool(v bool) []byte     { return map[bool][]byte{true: {0x41}, false: {0x42}}[v] }
func psmalluint(v int) []byte { return []byte{0x52, byte(v)} }

func puint(v int) []byte {
	switch {
	case v == 0:
		return []byte{0x43}
	case v < 256:
		return psmalluint(v)
	}
	return binary.BigEndian.AppendUint32([]byte{0x70}, uint32(v))
}

// described is a described list with a smallulong descriptor, always
// list32: these tests care about correctness, not compactness.
func described(code byte, items ...[]byte) []byte {
	body := cat(items...)
	out := binary.BigEndian.AppendUint32([]byte{0x00, 0x53, code, 0xD0}, uint32(len(body)+4))
	return cat(binary.BigEndian.AppendUint32(out, uint32(len(items))), body)
}

// perror is an error: a condition symbol and a description.
func perror(condition, description string) []byte {
	return described(pERROR, psym(condition), pstr(description))
}

// psymbols is an array8 of sym8 elements.
func psymbols(texts ...string) []byte {
	var elements []byte
	for _, s := range texts {
		elements = append(append(elements, byte(len(s))), s...)
	}
	return cat([]byte{0xE0, byte(len(elements) + 2), byte(len(texts)), 0xA3}, elements)
}

// pframe is one AMQP frame (type 0, Part 2 section 2.3.1); a payload
// follows its performative.
func pframe(channel int, body []byte, payload ...byte) []byte {
	b := cat(body, payload)
	out := binary.BigEndian.AppendUint32(nil, uint32(8+len(b)))
	out = append(out, 2, 0)
	return cat(binary.BigEndian.AppendUint16(out, uint16(channel)), b)
}

// saslFrame is one SASL frame (type 1) on channel 0.
func saslFrame(body []byte) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(8+len(body)))
	return cat(append(out, 2, 1, 0, 0), body)
}

func dataSection(b []byte) []byte  { return cat([]byte{0x00, 0x53, pDATA}, pbin(b)) }
func valueSection(s string) []byte { return cat([]byte{0x00, 0x53, pAMQPVALUE}, pstr(s)) }

// ---- reading ----

// psymbol, pdescribed and pmap are what the peer's reader makes of a
// symbol, a described value and a map; a string is a string, a binary a
// []byte, an unsigned integer a uint64, a signed one an int64.
type (
	psymbol    string
	pdescribed struct {
		code  any
		value any
	}
	pmap []any
)

type preader struct {
	b  []byte
	at int
}

func (r *preader) take(n int) []byte {
	if r.at+n > len(r.b) {
		panic(fmt.Errorf("the peer read past the end of % x", r.b))
	}
	v := r.b[r.at : r.at+n]
	r.at += n
	return v
}

func (r *preader) value() any {
	code := r.take(1)[0]
	if code == 0x00 {
		d := r.value()
		return pdescribed{d, r.value()}
	}
	return r.as(code)
}

func (r *preader) as(code byte) any {
	be := binary.BigEndian
	switch code {
	case 0x40:
		return nil
	case 0x41:
		return true
	case 0x42:
		return false
	case 0x56:
		return r.take(1)[0] != 0
	case 0x43, 0x44:
		return uint64(0)
	case 0x45:
		return []any{}
	case 0x50, 0x52, 0x53:
		return uint64(r.take(1)[0])
	case 0x51, 0x54, 0x55:
		return int64(int8(r.take(1)[0]))
	case 0x60:
		return uint64(be.Uint16(r.take(2)))
	case 0x70:
		return uint64(be.Uint32(r.take(4)))
	case 0x71:
		return int64(int32(be.Uint32(r.take(4))))
	case 0x80:
		return be.Uint64(r.take(8))
	case 0x81, 0x83:
		return int64(be.Uint64(r.take(8)))
	case 0x98:
		return append([]byte{}, r.take(16)...)
	case 0xA0, 0xA1, 0xA3, 0xB0, 0xB1, 0xB3:
		n := int(r.take(1)[0])
		if code >= 0xB0 {
			r.at--
			n = int(be.Uint32(r.take(4)))
		}
		b := r.take(n)
		switch code {
		case 0xA0, 0xB0:
			return append([]byte{}, b...)
		case 0xA3, 0xB3:
			return psymbol(b)
		}
		return string(b)
	case 0xC0, 0xC1, 0xD0, 0xD1:
		var size, count int
		if code < 0xD0 {
			size, count = int(r.take(1)[0]), int(r.take(1)[0])
			size--
		} else {
			size, count = int(be.Uint32(r.take(4))), int(be.Uint32(r.take(4)))
			size -= 4
		}
		inner := &preader{b: r.take(size)}
		items := make([]any, 0, count)
		for range count {
			items = append(items, inner.value())
		}
		if code == 0xC1 || code == 0xD1 {
			return pmap(items)
		}
		return items
	case 0xE0, 0xF0:
		var size, count int
		if code == 0xE0 {
			size, count = int(r.take(1)[0]), int(r.take(1)[0])
			size--
		} else {
			size, count = int(be.Uint32(r.take(4))), int(be.Uint32(r.take(4)))
			size -= 4
		}
		inner := &preader{b: r.take(size)}
		element := inner.take(1)[0]
		items := make([]any, 0, count)
		for range count {
			items = append(items, inner.as(element))
		}
		return items
	}
	panic(fmt.Errorf("the peer cannot read the constructor 0x%02x", code))
}

// field is the i-th field of a performative, nil past its end.
func field(fields []any, i int) any {
	if i < len(fields) {
		return fields[i]
	}
	return nil
}

// ---- the exchanges ----

// pconn is one accepted connection, read a frame at a time.
type pconn struct {
	c          net.Conn
	r          *bufio.Reader
	deliveryID int
}

func (c *pconn) write(b []byte) {
	if _, err := c.c.Write(b); err != nil {
		panic(fmt.Errorf("the peer writing: %w", err))
	}
}

func (c *pconn) read(n int) []byte {
	b := make([]byte, n)
	if _, err := io.ReadFull(c.r, b); err != nil {
		panic(fmt.Errorf("the peer reading %d octets: %w", n, err))
	}
	return b
}

// frame is the next frame's type and body.
func (c *pconn) frame() (byte, []byte) {
	head := c.read(8)
	size := binary.BigEndian.Uint32(head)
	return head[5], c.read(int(size) - 8)
}

// performative is the next performative, past the empty frames of a
// keep-alive: its code, its fields, and what follows its list (a
// transfer's payload).
func (c *pconn) performative() (byte, []any, []byte) {
	for {
		_, body := c.frame()
		if len(body) == 0 {
			continue
		}
		r := &preader{b: body}
		d, ok := r.value().(pdescribed)
		if !ok {
			panic(fmt.Errorf("a frame that is no performative: % x", body))
		}
		fields, _ := d.value.([]any)
		return byte(d.code.(uint64)), fields, body[r.at:]
	}
}

// must is the next performative, which must be code.
func (c *pconn) must(code byte) []any {
	got, fields, _ := c.performative()
	if got != code {
		panic(fmt.Errorf("the peer read performative 0x%02x, want 0x%02x", got, code))
	}
	return fields
}

// expect reads performatives until one of code and returns its fields.
func (c *pconn) expect(code byte) []any {
	for {
		if got, fields, _ := c.performative(); got == code {
			return fields
		}
	}
}

// sasl is the SASL layer of a server that offers mechanism and accepts
// the client's init: what the client sent, its mechanism and initial
// response (nil for none). Before handshake.
func (c *pconn) sasl(mechanism string) (string, []byte) {
	if got := c.read(8); string(got) != string(saslHeader) {
		panic(fmt.Errorf("the SASL header, not %q", got))
	}
	c.write(saslHeader)
	c.write(saslFrame(described(pSASLMECHS, psymbols(mechanism))))
	_, body := c.frame()
	r := &preader{b: body}
	init := r.value().(pdescribed)
	fields := init.value.([]any)
	if init.code.(uint64) != pSASLINIT {
		panic(fmt.Errorf("sasl-init, not 0x%x", init.code))
	}
	response, _ := field(fields, 1).([]byte)
	c.write(saslFrame(described(pSASLOUTCOME, []byte{0x50, 0})))
	return string(fields[0].(psymbol)), response
}

// handshake answers the protocol header and the client's open as a peer
// called "scripted-peer" with max-frame-size 65536 and channel-max 15,
// offering capabilities.
func (c *pconn) handshake(capabilities ...string) {
	if got := c.read(8); string(got) != string(amqpHeader) {
		panic(fmt.Errorf("the AMQP header, not %q", got))
	}
	c.write(amqpHeader)
	c.must(pOPEN)
	items := [][]byte{pstr("scripted-peer"), pnull(), puint(65536), pushort(15)}
	if len(capabilities) > 0 {
		items = append(items, pnull(), pnull(), pnull(), psymbols(capabilities...))
	}
	c.write(pframe(0, described(pOPEN, items...)))
}

// answerBegin answers the client's begin on channel 4: remote-channel 0
// (the client's), next-outgoing-id 0, incomingWindow, outgoing-window
// 400, handle-max 255.
func (c *pconn) answerBegin(incomingWindow int) {
	c.must(pBEGIN)
	c.write(pframe(peerChannel, described(pBEGIN, pushort(0), puint(0), puint(incomingWindow), puint(400), puint(255))))
}

// answerAttach answers the client's attach on handle 11 in the role
// opposite the client's (peerIsSender is this peer's), with settle modes
// mixed and first and termini "q": the client's attach fields.
func (c *pconn) answerAttach(peerIsSender bool) []any {
	return c.answerAttachWith(peerIsSender, described(pSOURCE, pstr("q")), described(pTARGET, pstr("q")))
}

func (c *pconn) answerAttachWith(peerIsSender bool, source, target []byte) []any {
	fields := c.must(pATTACH)
	initial := pnull()
	if peerIsSender {
		initial = puint(0)
	}
	c.write(pframe(peerChannel, described(pATTACH,
		pstr(fields[0].(string)), puint(peerLinkHandle), pbool(!peerIsSender), []byte{0x50, 2}, []byte{0x50, 0},
		source, target, pnull(), pbool(false), initial)))
	return fields
}

// grantCredit is a flow carrying credit for handle 11, for a client that
// is the sender. A frame names the link by the sending end's handle.
func (c *pconn) grantCredit(credit int) {
	c.write(pframe(peerChannel, described(pFLOW, puint(0), puint(400), puint(0), puint(400), puint(peerLinkHandle),
		puint(0), puint(credit), puint(0), pbool(false), pbool(false))))
}

// readTransfer is the next transfer's payload.
func (c *pconn) readTransfer() []byte {
	code, _, payload := c.performative()
	if code != pTRANSFER {
		panic(fmt.Errorf("a transfer, not 0x%02x", code))
	}
	return payload
}

// settle is a settled disposition from the receiver of delivery 0 with
// state (a described outcome).
func (c *pconn) settle(state []byte) {
	c.write(pframe(peerChannel, described(pDISPOSITION, pbool(true), puint(0), pnull(), pbool(true), state)))
}

// sendTransfer is a transfer on handle 11 with the next delivery-id and
// the tag t-<id>.
func (c *pconn) sendTransfer(payload []byte, settled bool) {
	id := c.deliveryID
	c.deliveryID++
	c.write(pframe(peerChannel, described(pTRANSFER, puint(peerLinkHandle), puint(id), pbin([]byte(fmt.Sprintf("t-%d", id))),
		puint(0), pbool(settled), pbool(false)), payload...))
}

func (c *pconn) sendDetach(err []byte) {
	c.write(pframe(peerChannel, described(pDETACH, puint(peerLinkHandle), pbool(true), err)))
}

func (c *pconn) sendEnd(err []byte)   { c.write(pframe(peerChannel, described(pEND, err))) }
func (c *pconn) sendClose(err []byte) { c.write(pframe(0, described(pCLOSE, err))) }

// expectClose reads until the client's close and answers it.
func (c *pconn) expectClose() {
	c.expect(pCLOSE)
	c.sendClose(pnull())
}

// closed returns once the client closed the socket.
func (c *pconn) closed() {
	if _, err := io.Copy(io.Discard, c.r); err != nil && !errors.Is(err, net.ErrClosed) {
		return
	}
}

// ---- the listener ----

// tlsMode is how a peer speaks TLS: not at all, from the first octet, or
// after the TLS protocol header.
type tlsMode int

const (
	plain tlsMode = iota
	direct
	layered
)

// peer is a listener on a free loopback port that runs script on each
// connection it accepts, in a goroutine of its own.
type peer struct {
	port     uint16
	listener net.Listener
	// accepting is closed once the accepting goroutine returned, after
	// which no connection is added to done.
	accepting chan struct{}

	mu         sync.Mutex
	failures   []error
	handshakes []tls.ConnectionState
	tlsErrors  []error
	done       sync.WaitGroup
}

// startPeer starts a plain peer; the test's cleanup closes its listener.
func startPeer(t *testing.T, script func(*pconn)) *peer {
	return startTLSPeer(t, plain, nil, script)
}

// startTLSPeer starts a peer speaking TLS in mode with config.
func startTLSPeer(t *testing.T, mode tlsMode, config *tls.Config, script func(*pconn)) *peer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &peer{port: uint16(l.Addr().(*net.TCPAddr).Port), listener: l, accepting: make(chan struct{})}
	go func() {
		defer close(p.accepting)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			p.done.Add(1)
			go p.serve(conn, mode, config, script)
		}
	}()
	t.Cleanup(func() { l.Close() })
	return p
}

func (p *peer) serve(conn net.Conn, mode tlsMode, config *tls.Config, script func(*pconn)) {
	defer p.done.Done()
	defer conn.Close()
	defer func() {
		if v := recover(); v != nil {
			err, ok := v.(error)
			if !ok {
				err = fmt.Errorf("%v", v)
			}
			p.mu.Lock()
			p.failures = append(p.failures, err)
			p.mu.Unlock()
		}
	}()
	if mode == layered {
		head := make([]byte, 8)
		if _, err := io.ReadFull(conn, head); err != nil || string(head) != string(tlsHeader) {
			panic(fmt.Errorf("the TLS protocol header, not %q: %v", head, err))
		}
		if _, err := conn.Write(tlsHeader); err != nil {
			panic(err)
		}
	}
	if mode != plain {
		server := tls.Server(conn, config)
		if err := server.HandshakeContext(context.Background()); err != nil {
			p.mu.Lock()
			p.tlsErrors = append(p.tlsErrors, err)
			p.mu.Unlock()
			return
		}
		p.mu.Lock()
		p.handshakes = append(p.handshakes, server.ConnectionState())
		p.mu.Unlock()
		conn = server
	}
	script(&pconn{c: conn, r: bufio.NewReader(conn)})
}

// finish stops accepting and waits until every script ran to its end.
func (p *peer) finish() {
	p.listener.Close()
	<-p.accepting
	p.done.Wait()
}

// ok stops the peer, waits until every script ran to its end and fails the
// test on what one raised.
func (p *peer) ok(t *testing.T) {
	t.Helper()
	p.finish()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, err := range p.failures {
		t.Errorf("the scripted peer: %v", err)
	}
}

// seen is what the TLS layer saw of each client, once the peer stopped and
// every script ran.
func (p *peer) seen() ([]tls.ConnectionState, []error) {
	p.finish()
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]tls.ConnectionState{}, p.handshakes...), append([]error{}, p.tlsErrors...)
}

// ---- the client's side ----

// connectTo connects to the peer as container "test" with options; the
// test's end closes the connection.
func connectTo(t *testing.T, p *peer, options *ConnectOptions) *Connection {
	t.Helper()
	if options == nil {
		options = &ConnectOptions{}
	}
	if options.ContainerID == "" {
		options.ContainerID = "test"
	}
	conn, err := Connect(t.Context(), "127.0.0.1", p.port, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// begun is a session on a connection to the peer.
func begun(t *testing.T, p *peer) (*Connection, *Session) {
	t.Helper()
	conn := connectTo(t, p, nil)
	session, err := conn.Begin(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return conn, session
}

// attached is a link attached in role to address on a session of its own.
func attached(t *testing.T, p *peer, name string, role Role, address string, options *AttachOptions) (*Connection, *Session, *Link) {
	t.Helper()
	conn, session := begun(t, p)
	link, err := session.Attach(t.Context(), name, role, address, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { link.Close() })
	return conn, session, link
}

// done closes the connection the AMQP way and waits for the peer's
// scripts, which must have raised nothing.
func done(t *testing.T, p *peer, conn *Connection) {
	t.Helper()
	if err := conn.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
}

// sendingPeer is a receiver's peer: the handshake, the begin, the answering
// attach as a sender, the client's flow.
func (c *pconn) sendingPeer() {
	c.handshake()
	c.answerBegin(400)
	c.answerAttach(true)
	c.expect(pFLOW)
}

// receivingPeer is a sender's peer up to its grant of credit.
func (c *pconn) receivingPeer(credit int) {
	c.handshake()
	c.answerBegin(400)
	c.answerAttach(false)
	c.grantCredit(credit)
}
