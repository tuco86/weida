//go:build integration

package mqtt

// A scripted MQTT 5.0 peer: the broker's side of a few packets over a
// loopback socket (the Python package's tests/integration/peer.py). No
// broker could be made to misbehave on cue for what the tests that use it
// are about (a TLS handshake, the AUTH rounds, a publish never
// acknowledged), so the peer reads a packet at a time and answers what the
// test's script says.

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
)

// The packet types the scripts use.
const (
	pCONNECT     = 1
	pCONNACK     = 2
	pPUBLISH     = 3
	pPUBACK      = 4
	pSUBSCRIBE   = 8
	pSUBACK      = 9
	pUNSUBSCRIBE = 10
	pUNSUBACK    = 11
	pDISCONNECT  = 14
	pAUTH        = 15
)

func varint(v int) []byte {
	var out []byte
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v != 0 {
			b |= 0x80
		}
		out = append(out, b)
		if v == 0 {
			return out
		}
	}
}

func u16(v int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }

func str(s string) []byte { return append(u16(len(s)), s...) }

func bin(b []byte) []byte { return append(u16(len(b)), b...) }

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func packet(kind, flags byte, body []byte) []byte {
	return cat([]byte{kind<<4 | flags}, varint(len(body)), body)
}

// prop is one property: its identifier and encoded value.
type prop struct {
	id    byte
	value []byte
}

func props(ps ...prop) []byte {
	var body []byte
	for _, p := range ps {
		body = append(append(body, p.id), p.value...)
	}
	return cat(varint(len(body)), body)
}

func connack(sessionPresent bool, reason byte, properties []byte) []byte {
	flags := byte(0)
	if sessionPresent {
		flags = 1
	}
	return packet(pCONNACK, 0, cat([]byte{flags, reason}, properties))
}

func authPacket(reason byte, method string, data []byte) []byte {
	ps := []prop{{0x15, str(method)}}
	if data != nil {
		ps = append(ps, prop{0x16, bin(data)})
	}
	return packet(pAUTH, 0, cat([]byte{reason}, props(ps...)))
}

func suback(id int, codes ...byte) []byte {
	return packet(pSUBACK, 0, cat(u16(id), []byte{0}, codes))
}

func unsuback(id int, codes ...byte) []byte {
	return packet(pUNSUBACK, 0, cat(u16(id), []byte{0}, codes))
}

func publishPacket(topic string, payload []byte, qos byte, id int) []byte {
	body := str(topic)
	if qos > 0 {
		body = append(body, u16(id)...)
	}
	return packet(pPUBLISH, qos<<1, cat(body, []byte{0}, payload))
}

// The kind of each property's value (3.1.2.11 and the rest of 2.2.2.2).
var propertyKinds = map[byte]string{
	0x01: "byte", 0x02: "u32", 0x03: "str", 0x08: "str", 0x09: "bin", 0x0B: "varint",
	0x11: "u32", 0x12: "str", 0x13: "u16", 0x15: "str", 0x16: "bin", 0x17: "byte",
	0x18: "u32", 0x19: "byte", 0x1A: "str", 0x1C: "str", 0x1F: "str", 0x21: "u16",
	0x22: "u16", 0x23: "u16", 0x24: "byte", 0x25: "byte", 0x26: "pair", 0x27: "u32",
	0x28: "byte", 0x29: "byte", 0x2A: "byte",
}

// reader reads a packet body front to back.
type reader struct {
	b   []byte
	off int
}

func (r *reader) byte() byte { v := r.b[r.off]; r.off++; return v }
func (r *reader) u16() int   { v := binary.BigEndian.Uint16(r.b[r.off:]); r.off += 2; return int(v) }
func (r *reader) u32() int   { v := binary.BigEndian.Uint32(r.b[r.off:]); r.off += 4; return int(v) }
func (r *reader) bytes() []byte {
	n := r.u16()
	v := r.b[r.off : r.off+n]
	r.off += n
	return v
}

func (r *reader) varint() int {
	v, shift := 0, 0
	for {
		b := r.byte()
		v |= int(b&0x7F) << shift
		if b&0x80 == 0 {
			return v
		}
		shift += 7
	}
}

// properties reads a property block: each identifier's values in order,
// an int, a string, []byte or a [2]string pair.
func (r *reader) properties() map[byte][]any {
	n := r.varint()
	end := r.off + n
	found := map[byte][]any{}
	for r.off < end {
		id := r.byte()
		var v any
		switch propertyKinds[id] {
		case "byte":
			v = int(r.byte())
		case "u16":
			v = r.u16()
		case "u32":
			v = r.u32()
		case "varint":
			v = r.varint()
		case "str":
			v = string(r.bytes())
		case "bin":
			v = append([]byte{}, r.bytes()...)
		case "pair":
			v = [2]string{string(r.bytes()), string(r.bytes())}
		default:
			panic(fmt.Sprintf("property 0x%02X", id))
		}
		found[id] = append(found[id], v)
	}
	return found
}

// connect is what a CONNECT said.
type connect struct {
	clientID   string
	flags      byte
	keepAlive  int
	properties map[byte][]any
}

func parseConnect(body []byte) connect {
	r := &reader{b: body}
	r.bytes() // protocol name
	r.byte()  // version
	c := connect{flags: r.byte()}
	c.keepAlive = r.u16()
	c.properties = r.properties()
	c.clientID = string(r.bytes())
	return c
}

// authOf is what an AUTH said: its reason and properties.
func authOf(body []byte) (byte, map[byte][]any) {
	if len(body) == 0 {
		return 0, map[byte][]any{}
	}
	r := &reader{b: body, off: 1}
	return body[0], r.properties()
}

// link is one accepted connection, read a packet at a time.
type link struct {
	conn net.Conn
	r    *bufio.Reader
}

// read is the next packet's type, flags and body.
func (l *link) read() (kind, flags byte, body []byte, err error) {
	first, err := l.r.ReadByte()
	if err != nil {
		return 0, 0, nil, err
	}
	n, shift := 0, 0
	for {
		b, err := l.r.ReadByte()
		if err != nil {
			return 0, 0, nil, err
		}
		n |= int(b&0x7F) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
	}
	body = make([]byte, n)
	if _, err := io.ReadFull(l.r, body); err != nil {
		return 0, 0, nil, err
	}
	return first >> 4, first & 0x0F, body, nil
}

// must is read for a script, which stops (and fails its test) when the
// client went away.
func (l *link) must(want byte) []byte {
	kind, _, body, err := l.read()
	if err != nil {
		panic(fmt.Errorf("waiting for packet type %d: %w", want, err))
	}
	if kind != want {
		panic(fmt.Errorf("packet type %d, want %d", kind, want))
	}
	return body
}

func (l *link) send(b []byte) {
	if _, err := l.conn.Write(b); err != nil {
		panic(err)
	}
}

// drain reads and ignores everything until the client goes.
func (l *link) drain() {
	for {
		if _, _, _, err := l.read(); err != nil {
			return
		}
	}
}

// peer is a listener on a free loopback port that runs script on each
// connection it accepts, in a goroutine of its own.
type peer struct {
	address  string
	listener net.Listener

	mu       sync.Mutex
	failures []error
	done     sync.WaitGroup
}

// startPeer starts a peer; tlsConfig, when not nil, makes it speak TLS.
// The test's cleanup closes the listener; a test that expects its scripts
// to run through calls ok.
func startPeer(t *testing.T, tlsConfig *tls.Config, script func(*link)) *peer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &peer{address: l.Addr().String(), listener: l}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			if tlsConfig != nil {
				conn = tls.Server(conn, tlsConfig)
			}
			p.done.Add(1)
			go p.serve(conn, script)
		}
	}()
	t.Cleanup(func() { l.Close() })
	return p
}

func (p *peer) serve(conn net.Conn, script func(*link)) {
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
	script(&link{conn: conn, r: bufio.NewReader(conn)})
}

// ok waits until every script ran to its end (the client went away) and
// fails the test on what one raised.
func (p *peer) ok(t *testing.T) {
	t.Helper()
	p.done.Wait()
	for _, err := range p.failed() {
		t.Errorf("the scripted peer: %v", err)
	}
}

func (p *peer) failed() []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]error{}, p.failures...)
}

// plain is a peer that answers the CONNECT with a CONNACK and then reads
// and ignores everything: it never acknowledges a publish.
func plain(t *testing.T) *peer {
	return startPeer(t, nil, func(l *link) {
		l.must(pCONNECT)
		l.send(connack(false, 0, props()))
		l.drain()
	})
}
