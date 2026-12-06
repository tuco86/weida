package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"crypto/subtle"
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The three ZeroMQ identities are three types that convert to nothing else
// (decision 0013 §4.4 item 6): a CURVE key, a routing id and a ZAP user id
// are different claims about different things, and none of them is a weida
// identity.

// CurveKey is a CURVE key: 32 octets of X25519, given as the octets or as 40
// characters of Z85. One type for both halves of a pair, as libzmq has one
// option type for ZMQ_CURVE_PUBLICKEY, _SECRETKEY and _SERVERKEY.
//
// Because the type cannot know whether it holds a secret, it treats every
// key as one: it prints as "zmq.CurveKey(redacted)" under every fmt verb, so
// a log line or a test failure cannot carry a secret key (Bytes and Z85 are
// the deliberate way to write a key down), and Equal compares every octet
// however early two keys differ. A CurveKey is comparable, so it can be a
// map key: Go's map hash is seeded per process.
type CurveKey struct{ octets [CurveKeyLen]byte }

// NewCurveKey is the key of 32 octets or 40 characters of Z85, as
// zmq_setsockopt takes one (weida_zmq_curve_public_key_parse); anything else
// is ErrInvalidValue.
func NewCurveKey(key []byte) (CurveKey, error) {
	var k CurveKey
	data, n := bytesArg(key)
	var e internal.Record
	if err := check(C.go_zmq_curve_public_key_parse(data, n, (*C.uint8_t)(&k.octets[0]), rec(&e)), &e); err != nil {
		return CurveKey{}, err
	}
	return k, nil
}

// ParseCurveKey is NewCurveKey of a key's Z85 text, the form a
// configuration file holds.
func ParseCurveKey(z85 string) (CurveKey, error) {
	return NewCurveKey([]byte(z85))
}

// CurveKeypair is a fresh key pair, as zmq_curve_keypair returns one.
func CurveKeypair() (public, secret CurveKey, err error) {
	var e internal.Record
	rc := C.go_zmq_curve_keypair((*C.uint8_t)(&public.octets[0]), (*C.uint8_t)(&secret.octets[0]), rec(&e))
	if err := check(rc, &e); err != nil {
		return CurveKey{}, CurveKey{}, err
	}
	return public, secret, nil
}

// Bytes is a copy of the 32 octets.
func (k CurveKey) Bytes() []byte { return append([]byte(nil), k.octets[:]...) }

// Z85 is the 40-character Z85 form.
func (k CurveKey) Z85() string {
	var out [CurveKeyTextLen + 1]C.char
	var e internal.Record
	if err := check(C.go_zmq_curve_public_key_to_z85((*C.uint8_t)(&k.octets[0]), &out[0], rec(&e)), &e); err != nil {
		panic(err) // 32 octets always have a Z85 form
	}
	return C.GoString(&out[0])
}

// PublicKey is the public key these octets derive, treating them as a secret
// key: X25519 derives one from the other, which is why a CURVE server need
// not be told its own public key.
func (k CurveKey) PublicKey() (CurveKey, error) {
	var public CurveKey
	var e internal.Record
	rc := C.go_zmq_curve_secret_key_public_key((*C.uint8_t)(&k.octets[0]), C.size_t(len(k.octets)), (*C.uint8_t)(&public.octets[0]), rec(&e))
	if err := check(rc, &e); err != nil {
		return CurveKey{}, err
	}
	return public, nil
}

// Equal reports whether k and other are the same key, comparing every octet
// in constant time.
func (k CurveKey) Equal(other CurveKey) bool {
	return subtle.ConstantTimeCompare(k.octets[:], other.octets[:]) == 1
}

func (k CurveKey) String() string   { return "zmq.CurveKey(redacted)" }
func (k CurveKey) GoString() string { return k.String() }

// Format prints the key redacted under every verb.
func (k CurveKey) Format(f fmt.State, _ rune) { fmt.Fprint(f, k.String()) }

// RoutingID is ZMQ_ROUTING_ID: 1 to 255 octets a socket asserts about
// itself, the first of them not zero (libzmq generates those). It is not
// authenticated: a peer picks its own.
type RoutingID struct{ id string }

// NewRoutingID is the routing id of these octets, checked by the library's
// rule (weida_zmq_routing_key_announced): ErrInvalidValue for none, more than
// 255 or a zero first octet.
func NewRoutingID(id []byte) (RoutingID, error) {
	data, n := bytesArg(id)
	var key *C.weida_zmq_routing_key
	var e internal.Record
	if err := check(C.go_zmq_routing_key_announced(data, n, &key, rec(&e)), &e); err != nil {
		return RoutingID{}, err
	}
	C.weida_zmq_routing_key_drop(key)
	return RoutingID{string(id)}, nil
}

// Bytes is a copy of the octets, as they go on the wire.
func (r RoutingID) Bytes() []byte { return []byte(r.id) }

func (r RoutingID) String() string { return fmt.Sprintf("zmq.RoutingID(%q)", r.id) }

// ZapUserID is the user id a ZAP handler returned with a 200: a string the
// handler chose, which proves that that handler said yes and nothing else.
// It is not a key, not a routing id and not a weida principal.
type ZapUserID string

// RoutingKey is what a ROUTER addresses a peer by: the routing id the peer
// announced, or one the socket generated for a peer that announced none.
type RoutingKey struct {
	// Key is the octets, the first frame of a message to the peer.
	Key []byte
	// Generated reports whether the socket made the key up.
	Generated bool
}

// routingKeys copies a routing key list out and drops it.
func routingKeys(l *C.weida_zmq_routing_keys) ([]RoutingKey, error) {
	defer C.weida_zmq_routing_keys_drop(l)
	keys := make([]RoutingKey, 0, int(C.weida_zmq_routing_keys_len(l)))
	for i := range cap(keys) {
		var k *C.weida_zmq_routing_key
		var e internal.Record
		if err := check(C.go_zmq_routing_keys_at(l, C.size_t(i), &k, rec(&e)), &e); err != nil {
			return nil, err
		}
		var n C.size_t
		data := C.weida_zmq_routing_key_data(k, &n)
		keys = append(keys, RoutingKey{Key: internal.Bytes(data, n), Generated: C.weida_zmq_routing_key_is_generated(k) == 1})
		C.weida_zmq_routing_key_drop(k)
	}
	return keys, nil
}

// Credentials are what the kernel attributes to a local (ipc://) peer: an
// observation, never a reason to authorize.
type Credentials struct {
	UID, GID uint32
	// PID is -1 where the platform reports none.
	PID int64
}

// Peer is one of a socket's connections, as a snapshot: what the peer
// announced, what a ZAP handler said about it and what the kernel says about
// a local one.
type Peer struct {
	// ID names the peer within its socket, never reused.
	ID uint64
	// Connected reports whether a connection was up.
	Connected bool
	// Announced reports whether the handshake finished, which is when the
	// routing id means anything.
	Announced bool
	// Attempts counts the connect attempts made for the peer, how a
	// reconnect loop shows without a monitor.
	Attempts uint64
	// Endpoint is the endpoint this socket dialled, "" for a peer that
	// arrived on a bound one.
	Endpoint string
	// RoutingID is the routing id the peer announced, nil for none.
	RoutingID *RoutingID
	// UserID is the user id a ZAP handler returned for the connection, nil
	// when no handler named one.
	UserID *ZapUserID
	// Credentials are the kernel's for an ipc:// peer, nil for others.
	Credentials *Credentials
}

func (p Peer) String() string {
	state := "disconnected"
	if p.Connected {
		state = "connected"
	}
	if p.UserID != nil {
		return fmt.Sprintf("zmq.Peer(%d %s user=%s)", p.ID, state, *p.UserID)
	}
	return fmt.Sprintf("zmq.Peer(%d %s)", p.ID, state)
}

// peers copies a peer list out and drops it.
func peers(l *C.weida_zmq_peers) ([]Peer, error) {
	defer C.weida_zmq_peers_drop(l)
	out := make([]Peer, 0, int(C.weida_zmq_peers_len(l)))
	for i := range cap(out) {
		var p *C.weida_zmq_peer
		var e internal.Record
		if err := check(C.go_zmq_peers_at(l, C.size_t(i), &p, rec(&e)), &e); err != nil {
			return nil, err
		}
		peer, err := copyPeer(p)
		C.weida_zmq_peer_drop(p)
		if err != nil {
			return nil, err
		}
		out = append(out, peer)
	}
	return out, nil
}

func copyPeer(p *C.weida_zmq_peer) (Peer, error) {
	peer := Peer{
		ID:        uint64(C.weida_zmq_peer_id(p)),
		Connected: C.weida_zmq_peer_connected(p) == 1,
		Announced: C.weida_zmq_peer_announced(p) == 1,
		Attempts:  uint64(C.weida_zmq_peer_attempts(p)),
	}
	var endpoint *C.weida_zmq_endpoint
	var e internal.Record
	rc := C.go_zmq_peer_endpoint(p, &endpoint, rec(&e))
	if err := check(rc, &e); err != nil {
		return Peer{}, err
	}
	if rc == 1 {
		peer.Endpoint = endpointText(endpoint)
	}
	var n C.size_t
	identity := C.weida_zmq_peer_identity(p, &n)
	if identity != nil {
		peer.RoutingID = &RoutingID{string(internal.Bytes(identity, n))}
	}
	user := C.weida_zmq_peer_user_id(p, &n)
	if text := internal.OptString(user, n); text != nil {
		id := ZapUserID(*text)
		peer.UserID = &id
	}
	var uid, gid C.uint32_t
	var pid C.int64_t
	rc = C.go_zmq_peer_credentials(p, &uid, &gid, &pid, rec(&e))
	if err := check(rc, &e); err != nil {
		return Peer{}, err
	}
	if rc == 1 {
		peer.Credentials = &Credentials{UID: uint32(uid), GID: uint32(gid), PID: int64(pid)}
	}
	return peer, nil
}
