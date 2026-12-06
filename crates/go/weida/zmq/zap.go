package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// ZAP (27/ZAP) needs no callback: a handler is an ordinary RepSocket bound
// to ZapEndpoint on the context whose sockets it serves. It receives a
// request (DecodeZapRequest reads it), and sends back the frames ZapAllowed
// or ZapRefused make. A PLAIN server always asks the handler; NULL and
// CURVE servers ask when a ZAP domain is set. A refused connection never
// delivers a message: the socket's monitor reports
// EventHandshakeFailedAuth.

// ZapEndpoint is where a ZAP handler binds its REP socket:
// "inproc://zeromq.zap.01".
var ZapEndpoint = C.GoString(C.weida_zmq_zap_endpoint())

// ZapStatus is a ZAP reply's status code.
type ZapStatus int

const (
	ZapAllowedStatus         ZapStatus = C.WEIDA_ZMQ_ZAP_STATUS_ALLOWED
	ZapTemporaryError        ZapStatus = C.WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR
	ZapAuthenticationFailure ZapStatus = C.WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE
	ZapInternalError         ZapStatus = C.WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR
)

// String is the three octets the status is on the wire, "200" and so on.
func (s ZapStatus) String() string {
	if code := C.weida_zmq_zap_status_code(C.int(s)); code != nil {
		return C.GoString(code)
	}
	return fmt.Sprintf("ZapStatus(%d)", int(s))
}

// PlainCredentials are a PLAIN request's user name and password.
type PlainCredentials struct {
	Username, Password []byte
}

// ZapRequest is one authorization question a handler reads off its REP
// socket.
type ZapRequest struct {
	// RequestID is the opaque blob the reply echoes.
	RequestID []byte
	// Domain is ZMQ_ZAP_DOMAIN, whose meaning is the application's.
	Domain string
	// Address is the peer's address: an IP for tcp://, "" for the local
	// transports.
	Address string
	// Identity is the peer's self-asserted Identity property, empty when it
	// announced none.
	Identity []byte
	// Mechanism is "NULL", "PLAIN" or "CURVE".
	Mechanism string
	// Credentials are the mechanism's frames: PLAIN's user name and
	// password, CURVE's client long-term public key (32 octets).
	Credentials [][]byte
	// Plain is a PLAIN request's credentials, nil for another mechanism.
	Plain *PlainCredentials
	// LocalPrincipal is what the kernel attributes to an ipc:// peer, nil
	// for others.
	LocalPrincipal *Credentials
}

// DecodeZapRequest reads the frames of a request the library sent to the
// handler; a message that is not 27/ZAP's request is ErrNoCompatProto.
func DecodeZapRequest(m Multipart) (*ZapRequest, error) {
	var r *C.weida_zmq_zap_request
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		var e internal.Record
		return check(C.go_zmq_zap_request_decode(msg, &r, rec(&e)), &e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_zmq_zap_request_drop(r)
	var n C.size_t
	req := &ZapRequest{}
	id := C.weida_zmq_zap_request_request_id(r, &n)
	req.RequestID = internal.Bytes(id, n)
	domain := C.weida_zmq_zap_request_domain(r, &n)
	req.Domain = internal.String(domain, n)
	address := C.weida_zmq_zap_request_address(r, &n)
	req.Address = internal.String(address, n)
	identity := C.weida_zmq_zap_request_identity(r, &n)
	req.Identity = internal.Bytes(identity, n)
	mechanism := C.weida_zmq_zap_request_mechanism(r, &n)
	req.Mechanism = internal.String(mechanism, n)
	req.Credentials = internal.List(C.weida_zmq_zap_request_credential_count(r), func(i C.size_t) []byte {
		var n C.size_t
		frame := C.weida_zmq_zap_request_credential(r, i, &n)
		return internal.Bytes(frame, n)
	})
	var user, password *C.uint8_t
	var userLen, passwordLen C.size_t
	var e internal.Record
	rc := C.go_zmq_zap_request_plain_credentials(r, &user, &userLen, &password, &passwordLen, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		req.Plain = &PlainCredentials{Username: internal.Bytes(user, userLen), Password: internal.Bytes(password, passwordLen)}
	}
	var uid, gid C.uint32_t
	var pid C.int64_t
	rc = C.go_zmq_zap_request_local_principal(r, &uid, &gid, &pid, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		req.LocalPrincipal = &Credentials{UID: uint32(uid), GID: uint32(gid), PID: int64(pid)}
	}
	return req, nil
}

func (r *ZapRequest) String() string {
	return fmt.Sprintf("zmq.ZapRequest(%s domain=%q address=%q)", r.Mechanism, r.Domain, r.Address)
}

// ZapAllowed is the reply of a 200 to the request requestID names, for the
// handler to send on its REP socket: userID is what the connection is known
// by (Peer.UserID), metadata the bytes of the ZAP metadata block that go to
// the peer (nil for none).
func ZapAllowed(requestID []byte, userID string, metadata []byte) (Multipart, error) {
	user, err := cString("userID", userID)
	if err != nil {
		return nil, err
	}
	defer internal.Free(user)
	id, idLen := bytesArg(requestID)
	meta, metaLen := bytesArg(metadata)
	var reply *C.weida_zmq_zap_reply
	var e internal.Record
	if err := check(C.go_zmq_zap_reply_allowed(id, idLen, user, meta, metaLen, &reply, rec(&e)), &e); err != nil {
		return nil, err
	}
	return encodeReply(reply)
}

// ZapRefused is the reply of a refusal (ZapTemporaryError,
// ZapAuthenticationFailure, ZapInternalError) with a status text for the
// logs; ErrInval for a status that is none of them.
func ZapRefused(requestID []byte, status ZapStatus, text string) (Multipart, error) {
	t, err := cString("text", text)
	if err != nil {
		return nil, err
	}
	defer internal.Free(t)
	id, idLen := bytesArg(requestID)
	var reply *C.weida_zmq_zap_reply
	var e internal.Record
	if err := check(C.go_zmq_zap_reply_refused(id, idLen, C.int(status), t, &reply, rec(&e)), &e); err != nil {
		return nil, err
	}
	return encodeReply(reply)
}

func encodeReply(reply *C.weida_zmq_zap_reply) (Multipart, error) {
	defer C.weida_zmq_zap_reply_drop(reply)
	var out *C.weida_zmq_message
	var e internal.Record
	if err := check(C.go_zmq_zap_reply_encode(reply, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeMessage(out), nil
}

// ZapReply is a handler's answer as a client of the handler, or a test of
// one, reads it.
type ZapReply struct {
	RequestID []byte
	Status    ZapStatus
	Text      string
	// UserID is a 200's user id, nil when the reply carries none.
	UserID   *ZapUserID
	Metadata []byte
}

// Allowed reports whether the reply is a 200.
func (r *ZapReply) Allowed() bool { return r.Status == ZapAllowedStatus }

// DecodeZapReply reads the frames of a reply; a message that is not 27/ZAP's
// reply is ErrNoCompatProto.
func DecodeZapReply(m Multipart) (*ZapReply, error) {
	var r *C.weida_zmq_zap_reply
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		var e internal.Record
		return check(C.go_zmq_zap_reply_decode(msg, &r, rec(&e)), &e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_zmq_zap_reply_drop(r)
	var n C.size_t
	reply := &ZapReply{Status: ZapStatus(C.weida_zmq_zap_reply_status(r))}
	id := C.weida_zmq_zap_reply_request_id(r, &n)
	reply.RequestID = internal.Bytes(id, n)
	text := C.weida_zmq_zap_reply_text(r, &n)
	reply.Text = internal.String(text, n)
	user := C.weida_zmq_zap_reply_user_id(r, &n)
	if u := internal.OptString(user, n); u != nil {
		id := ZapUserID(*u)
		reply.UserID = &id
	}
	metadata := C.weida_zmq_zap_reply_metadata(r, &n)
	reply.Metadata = internal.Bytes(metadata, n)
	return reply, nil
}
