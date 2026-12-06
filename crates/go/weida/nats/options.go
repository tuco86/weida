package nats

// #include <stdlib.h>
// #include "weida_nats_go.h"
import "C"

import (
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// TLS is the client side of TLS for a connection: the trust anchors the
// server's chain must lead to (RootCAs, RootCAsPEM, RootCAFiles, read when
// the connect builds the terms), the client's own certificate and key for a
// server whose INFO says tls_verify, the name the server's certificate must
// carry (ServerName, else ConnectOptions.TLSServerName, else the host) and
// InsecureSkipVerify, which accepts any certificate and exists for a test
// against a throwaway one. There is no default trust store, and verifying
// with no anchor is refused by the connect (ErrConfiguration), since it
// could only fail every handshake.
//
// Handing terms over is asking for TLS whatever the server's INFO says:
// NATS upgrades the connection in place after its INFO (there is no second
// port), and the handshake completes before any ordinary traffic. A server
// whose INFO demands TLS and a connect that gave none is ErrTLSRequired.
type TLS = internal.TLSClient

// tlsFuncs are libweida_nats's client TLS builder functions.
var tlsFuncs = internal.TLSClientFuncs{
	New: func(e *internal.Record) (unsafe.Pointer, int) {
		var out *C.weida_nats_tls_client
		rc := C.go_nats_tls_client_new(&out, rec(e))
		return unsafe.Pointer(out), int(rc)
	},
	AddAnchorsPEM: func(b unsafe.Pointer, pem []byte, e *internal.Record) int {
		return int(C.go_nats_tls_client_add_anchors_pem((*C.weida_nats_tls_client)(b), bytesIn(pem), C.size_t(len(pem)), rec(e)))
	},
	AddAnchorsPath: func(b unsafe.Pointer, path string, e *internal.Record) int {
		p := C.CString(path)
		defer C.free(unsafe.Pointer(p))
		return int(C.go_nats_tls_client_add_anchors_path((*C.weida_nats_tls_client)(b), p, rec(e)))
	},
	SetIdentityPEM: func(b unsafe.Pointer, chain, key []byte, e *internal.Record) int {
		return int(C.go_nats_tls_client_set_identity_pem((*C.weida_nats_tls_client)(b),
			bytesIn(chain), C.size_t(len(chain)), bytesIn(key), C.size_t(len(key)), rec(e)))
	},
	SetServerName: func(b unsafe.Pointer, name string, e *internal.Record) int {
		p := C.CString(name)
		defer C.free(unsafe.Pointer(p))
		return int(C.go_nats_tls_client_set_server_name((*C.weida_nats_tls_client)(b), p, rec(e)))
	},
	SetVerify: func(b unsafe.Pointer, verify bool, e *internal.Record) int {
		v := C.int(C.WEIDA_NATS_TLS_VERIFY_NONE)
		if verify {
			v = C.WEIDA_NATS_TLS_VERIFY_PEER
		}
		return int(C.go_nats_tls_client_set_verify((*C.weida_nats_tls_client)(b), v, rec(e)))
	},
	Drop: func(b unsafe.Pointer) { C.weida_nats_tls_client_drop((*C.weida_nats_tls_client)(b)) },
}

// ConnectOptions is every CONNECT field and every bound of a connection,
// the Python package's 32 keywords of connect as fields, and its tls and
// worker_threads. The zero value of every field is the library's default
// (ConnectionOptions::new, the Default* constants), which the package does
// not restate: a field left at zero is not handed to the library. Where
// Go's zero value is a value the library takes, the field is a pointer, nil
// for the default (Headers, NoResponders, Echo, MaxConnectURLs,
// MaxHeaderEntries); every other bound refuses 0 anyway. A string option
// is sent when not "".
//
// The options are judged where they are built: Validate builds them, runs
// the library's validation and builds the TLS terms, and every connect does
// so before it starts, so a refusal (ErrConfiguration naming the option,
// ErrInval for a string with a NUL) arrives before anything is dialled.
type ConnectOptions struct {
	// Name is CONNECT.name, the client's name in the server's monitoring.
	Name string
	// Verbose asks for +OK acknowledgements; Pedantic for strict format
	// checking.
	Verbose  bool
	Pedantic bool
	// Headers claims CONNECT.headers where the server offers them, and
	// NoResponders CONNECT.no_responders, which needs headers; nil is the
	// default, true.
	Headers      *bool
	NoResponders *bool
	// Echo is CONNECT.echo: false asks the server not to send this
	// connection its own publications; nil sends nothing (the server's
	// default, echo on).
	Echo *bool
	// RequireTLS insists on TLS where the server's INFO does not require
	// it; a connect without TLS terms is then ErrConfiguration.
	RequireTLS bool
	// TLSServerName is the name the server's certificate must carry when
	// the TLS terms name none; "" for the host that was dialled.
	TLSServerName string
	// PingInterval is how often this client sends its own PING,
	// MaxPingsOut how many unanswered PINGs make the connection stale.
	PingInterval time.Duration
	MaxPingsOut  uint32
	// InboxPrefix is the prefix every reply inbox sits under, ending in a
	// dot; "" for InboxPrefix.
	InboxPrefix string
	// MaxSubscriptions and MaxPendingRequests bound the subscription table
	// and the requests outstanding on the inbox.
	MaxSubscriptions   uint64
	MaxPendingRequests uint64
	// SubscriptionQueue is how many messages wait for one subscription's
	// reader, MaxQueuedBytes how many octets of them over the connection;
	// a copy for a full queue is dropped and counted
	// (Subscription.Dropped). At most 2^61 - 1.
	SubscriptionQueue uint64
	MaxQueuedBytes    uint64
	// OutgoingQueue is how many operations wait for the driver before a
	// caller waits; at most 2^61 - 1.
	OutgoingQueue uint64
	// RefusalQueue is how many refusals are kept for a reader that falls
	// behind (Refusals.Lost), 1 to MaxRefusalQueue.
	RefusalQueue uint64
	// MaxConnectURLs is how many entries of INFO.connect_urls are kept, 0
	// none; MaxHeaderEntries how many entries one header block may hold.
	MaxConnectURLs   *uint32
	MaxHeaderEntries *uint32
	// The control lines and payloads, in octets: the largest control line
	// this client writes, the largest it accepts (INFO aside), the largest
	// INFO, the largest MSG or HMSG.
	MaxControlLine        uint64
	MaxInboundControlLine uint64
	MaxInfoLine           uint64
	MaxInboundPayload     uint64
	// HandshakeTimeout bounds the whole handshake, and how long Flush,
	// Subscribe, Shutdown and the inbox wait for the driver; WriteTimeout
	// how long the socket may take nothing while output waits.
	HandshakeTimeout time.Duration
	WriteTimeout     time.Duration
	// MaxResolvedAddresses is how many addresses a host name may expand
	// to.
	MaxResolvedAddresses uint64

	// The credentials, at most one form: Token; User and Password, which go
	// together; JWT, signing the server's nonce when Signer is not nil; or
	// NKeySigner, the NKey form, which always signs. The signing is the
	// caller's: a signer is the queue of the server's nonces (Signer).
	Token      string
	User       string
	Password   string
	JWT        string
	Signer     *Signer
	NKeySigner *Signer

	// TLS is the TLS terms, nil for a plain TCP connection.
	TLS *TLS
	// WorkerThreads is the size of the reactor Connect makes for the
	// connection; 0 is one, which is enough for a driver whose work is a
	// socket and a timer. ConnectSharing takes the other's reactor and
	// refuses it.
	WorkerThreads int
}

// Validate builds the options as a connect does, runs the library's
// validation and builds the TLS terms: nil, or the refusal
// (ErrConfiguration naming the option, ErrInval for a string with a NUL).
// Verifying with no anchor is the connect's refusal, where the library
// builds the terms into a configuration.
func (o *ConnectOptions) Validate() error {
	opts, _, err := o.build()
	if err != nil {
		return err
	}
	C.weida_nats_connection_options_drop(opts)
	if o == nil || o.TLS == nil {
		return nil
	}
	b, err := lib.BuildTLSClient(o.TLS, &tlsFuncs)
	if err != nil {
		return err
	}
	tlsFuncs.Drop(b)
	return nil
}

// build is the options as a validated C handle, which the caller drops,
// and the signer their credential form needs; nil options are the
// defaults.
func (o *ConnectOptions) build() (*C.weida_nats_connection_options, *Signer, error) {
	if o == nil {
		o = &ConnectOptions{}
	}
	if o.WorkerThreads < 0 {
		return nil, nil, configuration("WorkerThreads is at least 1, not %d", o.WorkerThreads)
	}
	var out *C.weida_nats_connection_options
	var e internal.Record
	if err := check(C.go_nats_connection_options_new(&out, rec(&e)), &e); err != nil {
		return nil, nil, err
	}
	signer, err := o.configure(out)
	if err == nil {
		err = check(C.go_nats_connection_options_validate(out, rec(&e)), &e)
	}
	if err != nil {
		C.weida_nats_connection_options_drop(out)
		return nil, nil, err
	}
	return out, signer, nil
}

func (o *ConnectOptions) configure(out *C.weida_nats_connection_options) (*Signer, error) {
	var e internal.Record
	var steps []func() C.int
	flags := []struct {
		set bool
		f   func() C.int
	}{
		{o.Verbose, func() C.int { return C.go_nats_connection_options_set_verbose(out, 1, rec(&e)) }},
		{o.Pedantic, func() C.int { return C.go_nats_connection_options_set_pedantic(out, 1, rec(&e)) }},
		{o.RequireTLS, func() C.int { return C.go_nats_connection_options_set_require_tls(out, 1, rec(&e)) }},
		{o.Headers != nil, func() C.int { return C.go_nats_connection_options_set_headers(out, flag(*o.Headers), rec(&e)) }},
		{o.NoResponders != nil, func() C.int {
			return C.go_nats_connection_options_set_no_responders(out, flag(*o.NoResponders), rec(&e))
		}},
		{o.Echo != nil, func() C.int { return C.go_nats_connection_options_set_echo(out, flag(*o.Echo), rec(&e)) }},
		{o.MaxPingsOut != 0, func() C.int {
			return C.go_nats_connection_options_set_max_pings_out(out, C.uint32_t(o.MaxPingsOut), rec(&e))
		}},
		{o.MaxConnectURLs != nil, func() C.int {
			return C.go_nats_connection_options_set_max_connect_urls(out, C.uint32_t(*o.MaxConnectURLs), rec(&e))
		}},
		{o.MaxHeaderEntries != nil, func() C.int {
			return C.go_nats_connection_options_set_max_header_entries(out, C.uint32_t(*o.MaxHeaderEntries), rec(&e))
		}},
	}
	for _, f := range flags {
		if f.set {
			steps = append(steps, f.f)
		}
	}
	counts := []struct {
		v   uint64
		set func(C.uint64_t) C.int
	}{
		{o.MaxSubscriptions, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_max_subscriptions(out, v, rec(&e)) }},
		{o.MaxPendingRequests, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_max_pending_requests(out, v, rec(&e))
		}},
		{o.SubscriptionQueue, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_subscription_queue(out, v, rec(&e))
		}},
		{o.MaxQueuedBytes, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_max_queued_bytes(out, v, rec(&e)) }},
		{o.OutgoingQueue, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_outgoing_queue(out, v, rec(&e)) }},
		{o.RefusalQueue, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_refusal_queue(out, v, rec(&e)) }},
		{o.MaxControlLine, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_max_control_line(out, v, rec(&e)) }},
		{o.MaxInboundControlLine, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_max_inbound_control_line(out, v, rec(&e))
		}},
		{o.MaxInfoLine, func(v C.uint64_t) C.int { return C.go_nats_connection_options_set_max_info_line(out, v, rec(&e)) }},
		{o.MaxInboundPayload, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_max_inbound_payload(out, v, rec(&e))
		}},
		{o.MaxResolvedAddresses, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_max_resolved_addresses(out, v, rec(&e))
		}},
	}
	durations := []struct {
		name string
		d    time.Duration
		set  func(C.uint64_t) C.int
	}{
		{"PingInterval", o.PingInterval, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_ping_interval_ms(out, v, rec(&e))
		}},
		{"HandshakeTimeout", o.HandshakeTimeout, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_handshake_timeout_ms(out, v, rec(&e))
		}},
		{"WriteTimeout", o.WriteTimeout, func(v C.uint64_t) C.int {
			return C.go_nats_connection_options_set_write_timeout_ms(out, v, rec(&e))
		}},
	}
	for _, d := range durations {
		if d.d == 0 {
			continue
		}
		ms, err := millis(d.name, d.d)
		if err != nil {
			return nil, err
		}
		steps = append(steps, func() C.int { return d.set(C.uint64_t(ms)) })
	}
	for _, c := range counts {
		if c.v != 0 {
			steps = append(steps, func() C.int { return c.set(C.uint64_t(c.v)) })
		}
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			return nil, err
		}
	}
	texts := []struct {
		name, value string
		set         func(*C.char) C.int
	}{
		{"Name", o.Name, func(s *C.char) C.int { return C.go_nats_connection_options_set_name(out, s, rec(&e)) }},
		{"TLSServerName", o.TLSServerName, func(s *C.char) C.int {
			return C.go_nats_connection_options_set_tls_server_name(out, s, rec(&e))
		}},
		{"InboxPrefix", o.InboxPrefix, func(s *C.char) C.int {
			return C.go_nats_connection_options_set_inbox_prefix(out, s, rec(&e))
		}},
	}
	for _, t := range texts {
		if t.value == "" {
			continue
		}
		s, err := cString(t.name, t.value)
		if err != nil {
			return nil, err
		}
		rc := t.set(s)
		internal.Free(s)
		if err := check(rc, &e); err != nil {
			return nil, err
		}
	}
	return o.credentials(out)
}

// credentials sets the one credential form a CONNECT carries and returns
// the signer it needs, if any (Python's _options._credentials).
func (o *ConnectOptions) credentials(out *C.weida_nats_connection_options) (*Signer, error) {
	userPassword := o.User != "" || o.Password != ""
	forms := 0
	for _, given := range []bool{o.Token != "", userPassword, o.JWT != "", o.NKeySigner != nil} {
		if given {
			forms++
		}
	}
	if forms > 1 {
		return nil, configuration("a CONNECT carries one credential form: give Token, or User and Password, " +
			"or JWT, or NKeySigner - not several")
	}
	var e internal.Record
	switch {
	case o.Token != "":
		return nil, withStrings(&e, []string{"Token", o.Token}, func(s []*C.char) C.int {
			return C.go_nats_connection_options_set_credentials_token(out, s[0], rec(&e))
		})
	case userPassword:
		if o.User == "" || o.Password == "" {
			return nil, configuration("User and Password go together: CONNECT.user without CONNECT.pass " +
				"is a credential the server cannot check")
		}
		return nil, withStrings(&e, []string{"User", o.User, "Password", o.Password}, func(s []*C.char) C.int {
			return C.go_nats_connection_options_set_credentials_user_password(out, s[0], s[1], rec(&e))
		})
	case o.JWT != "":
		signed := o.Signer != nil
		if err := withStrings(&e, []string{"JWT", o.JWT}, func(s []*C.char) C.int {
			return C.go_nats_connection_options_set_credentials_jwt(out, s[0], flag(signed), rec(&e))
		}); err != nil {
			return nil, err
		}
		return o.Signer, nil
	case o.NKeySigner != nil:
		if err := check(C.go_nats_connection_options_set_credentials_nkey(out, rec(&e)), &e); err != nil {
			return nil, err
		}
		return o.NKeySigner, nil
	case o.Signer != nil:
		return nil, configuration("Signer signs the nonce for a JWT credential; give JWT as well, " +
			"or use NKeySigner for the NKey form")
	}
	return nil, nil
}

// withStrings calls set with the C strings of the (name, value) pairs
// named, ErrInval naming the one that holds a NUL.
func withStrings(e *internal.Record, named []string, set func([]*C.char) C.int) error {
	var cs []*C.char
	defer func() {
		for _, s := range cs {
			internal.Free(s)
		}
	}()
	for i := 0; i < len(named); i += 2 {
		s, err := cString(named[i], named[i+1])
		if err != nil {
			return err
		}
		cs = append(cs, s)
	}
	return check(set(cs), e)
}

// credentialsKind is which credential form the built options hold
// (weida_nats_connection_options_credentials_kind), for the tests.
func (o *ConnectOptions) credentialsKind() (int, *Signer, error) {
	opts, signer, err := o.build()
	if err != nil {
		return 0, nil, err
	}
	defer C.weida_nats_connection_options_drop(opts)
	return int(C.weida_nats_connection_options_credentials_kind(opts)), signer, nil
}

// The credential forms, for the tests.
const (
	credentialsNone         = C.WEIDA_NATS_CREDENTIALS_NONE
	credentialsToken        = C.WEIDA_NATS_CREDENTIALS_TOKEN
	credentialsUserPassword = C.WEIDA_NATS_CREDENTIALS_USER_PASSWORD
	credentialsJWT          = C.WEIDA_NATS_CREDENTIALS_JWT
	credentialsNKey         = C.WEIDA_NATS_CREDENTIALS_NKEY
)
