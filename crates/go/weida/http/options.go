package http

// #include "weida_http_go.h"
import "C"

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// ClientTLS is the client side of TLS for https: the trust anchors a
// server's chain must lead to (RootCAs, RootCAsPEM, RootCAFiles, read when
// the options are built), the client's own certificate and key for a server
// that asks for one, and InsecureSkipVerify, which accepts any certificate
// and exists for a test against a throwaway one. There is no server name:
// the name the certificate must carry is the host of each URL, and a
// ServerName is ErrInval. There is no default trust store: verifying with no
// anchor is refused where the options are built (ErrTLS), since it could
// only fail every handshake.
type ClientTLS = internal.TLSClient

// tlsFuncs are libweida_http's client TLS builder functions.
var tlsFuncs = internal.TLSClientFuncs{
	New: func(e *internal.Record) (unsafe.Pointer, int) {
		var out *C.weida_http_tls_client
		rc := C.go_http_tls_client_new(&out, rec(e))
		return unsafe.Pointer(out), int(rc)
	},
	AddAnchorsPEM: func(b unsafe.Pointer, pem []byte, e *internal.Record) int {
		return int(C.go_http_tls_client_add_anchors_pem((*C.weida_http_tls_client)(b), bytesIn(pem), C.size_t(len(pem)), rec(e)))
	},
	AddAnchorsPath: func(b unsafe.Pointer, path string, e *internal.Record) int {
		p := C.CString(path)
		defer C.free(unsafe.Pointer(p))
		return int(C.go_http_tls_client_add_anchors_path((*C.weida_http_tls_client)(b), p, rec(e)))
	},
	SetIdentityPEM: func(b unsafe.Pointer, chain, key []byte, e *internal.Record) int {
		return int(C.go_http_tls_client_set_identity_pem((*C.weida_http_tls_client)(b),
			bytesIn(chain), C.size_t(len(chain)), bytesIn(key), C.size_t(len(key)), rec(e)))
	},
	SetVerify: func(b unsafe.Pointer, verify bool, e *internal.Record) int {
		v := C.int(C.WEIDA_HTTP_TLS_VERIFY_NONE)
		if verify {
			v = C.WEIDA_HTTP_TLS_VERIFY_PEER
		}
		return int(C.go_http_tls_client_set_verify((*C.weida_http_tls_client)(b), v, rec(e)))
	},
	Drop: func(b unsafe.Pointer) { C.weida_http_tls_client_drop((*C.weida_http_tls_client)(b)) },
}

// ServerTLS is the server side of TLS, for BindTLS and BindQUIC: the
// certificate it presents and what it asks of a client's, tls.Config's
// names for both. The bind copies the terms and builds them; terms the
// library cannot use (no identity, PEM that is no certificate or key,
// client authentication with no client anchor) fail the bind with ErrTLS.
type ServerTLS struct {
	// Certificate is the server's certificate chain, leaf first, and its
	// key, which must be exportable (an *ecdsa.PrivateKey, an
	// *rsa.PrivateKey or an ed25519.PrivateKey; decision 0047).
	Certificate *tls.Certificate
	// CertificatePEM and KeyPEM are that identity as PEM instead; both or
	// neither, and not with Certificate.
	CertificatePEM []byte
	KeyPEM         []byte
	// ClientCAs are certificates a client's chain must lead to; an
	// *x509.CertPool is not taken, since it cannot be enumerated.
	ClientCAs []*x509.Certificate
	// ClientCAsPEM are more such certificates as PEM, and ClientCAFiles
	// name PEM files of more, read when the bind starts.
	ClientCAsPEM  []byte
	ClientCAFiles []string
	// ClientAuth is what the server asks of a client's certificate.
	ClientAuth ClientAuth
}

// build is the terms as a C handle the caller drops.
func (t *ServerTLS) build() (*C.weida_http_tls_server, error) {
	if t == nil {
		return nil, lib.Fail(internal.EINVAL, "the server TLS terms are nil")
	}
	switch {
	case t.Certificate != nil && (t.CertificatePEM != nil || t.KeyPEM != nil):
		return nil, lib.Fail(internal.EINVAL, "a TLS identity is either Certificate or CertificatePEM and KeyPEM")
	case (t.CertificatePEM == nil) != (t.KeyPEM == nil):
		return nil, lib.Fail(internal.EINVAL, "CertificatePEM and KeyPEM come together")
	}
	chain, key := t.CertificatePEM, t.KeyPEM
	if t.Certificate != nil {
		var err error
		if chain, key, err = internal.IdentityPEM(lib, *t.Certificate); err != nil {
			return nil, err
		}
		defer clear(key)
	}
	anchors := [][]byte{}
	if len(t.ClientCAs) > 0 {
		pem, err := internal.AnchorsPEM(lib, t.ClientCAs)
		if err != nil {
			return nil, err
		}
		anchors = append(anchors, pem)
	}
	if len(t.ClientCAsPEM) > 0 {
		anchors = append(anchors, t.ClientCAsPEM)
	}
	for _, path := range t.ClientCAFiles {
		pem, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("weida_http: a client anchor file: %w", err)
		}
		anchors = append(anchors, pem)
	}

	var out *C.weida_http_tls_server
	var e internal.Record
	if err := check(C.go_http_tls_server_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	steps := []func() C.int{}
	if chain != nil {
		steps = append(steps, func() C.int {
			return C.go_http_tls_server_set_identity_pem(out, bytesIn(chain), C.size_t(len(chain)), bytesIn(key), C.size_t(len(key)), rec(&e))
		})
	}
	for _, pem := range anchors {
		steps = append(steps, func() C.int {
			return C.go_http_tls_server_add_client_anchors_pem(out, bytesIn(pem), C.size_t(len(pem)), rec(&e))
		})
	}
	steps = append(steps, func() C.int {
		return C.go_http_tls_server_set_client_auth(out, C.int(t.ClientAuth), rec(&e))
	})
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			C.weida_http_tls_server_drop(out)
			return nil, err
		}
	}
	return out, nil
}

// Limits is what this side accepts from its peer: bounds that hold back a
// peer that sends too much, each the recipient's own; there is no way to
// switch one off. 0 is the library's default (DefaultMax*); the library
// refuses 0 for every bound, so 0 loses no value a caller could set.
type Limits struct {
	// MaxHeadBytes is the largest head, field section or trailer section,
	// in octets.
	MaxHeadBytes uint64
	// MaxFields is the largest number of fields in one section.
	MaxFields uint64
	// MaxChunkLine is the largest HTTP/1.1 chunk-size line.
	MaxChunkLine uint64
	// MaxFrameSize is the largest HTTP/2 frame payload, 16 384 to
	// 16 777 215 (checked when the options are validated).
	MaxFrameSize uint32
}

// build is the limits as a C handle the caller drops, nil (the library's
// defaults) when every bound is its default.
func (l Limits) build() (*C.weida_http_limits, error) {
	if l == (Limits{}) {
		return nil, nil
	}
	var out *C.weida_http_limits
	var e internal.Record
	if err := check(C.go_http_limits_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	steps := []func() C.int{}
	if l.MaxHeadBytes != 0 {
		steps = append(steps, func() C.int { return C.go_http_limits_set_max_head_bytes(out, C.uint64_t(l.MaxHeadBytes), rec(&e)) })
	}
	if l.MaxFields != 0 {
		steps = append(steps, func() C.int { return C.go_http_limits_set_max_fields(out, C.uint64_t(l.MaxFields), rec(&e)) })
	}
	if l.MaxChunkLine != 0 {
		steps = append(steps, func() C.int { return C.go_http_limits_set_max_chunk_line(out, C.uint64_t(l.MaxChunkLine), rec(&e)) })
	}
	if l.MaxFrameSize != 0 {
		steps = append(steps, func() C.int { return C.go_http_limits_set_max_frame_size(out, C.uint32_t(l.MaxFrameSize), rec(&e)) })
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			C.weida_http_limits_drop(out)
			return nil, err
		}
	}
	return out, nil
}

// zeroOr is the milliseconds of an option whose 0 is a value of its own: 0
// is the default (ok false), a negative duration asks for 0.
func zeroOr(name string, d time.Duration) (ms uint64, ok bool, err error) {
	switch {
	case d == 0:
		return 0, false, nil
	case d < 0:
		return 0, true, nil
	}
	ms, err = millis(name, d)
	return ms, true, err
}

// ClientOptions is how a client connects and what it accepts, the Python
// package's ClientOptions keywords as fields. The zero value of every field
// is the library's default: no TLS, ProtocolAuto, a 10 s connect timeout,
// a 90 s idle timeout, 4 idle connections per origin, 8 addresses, a 1 MiB
// stream window and a 4 MiB connection window. Where 0 is a value of its own
// (no idle connection kept), a negative value asks for it.
//
// The options are judged where they are built: Validate builds them and
// runs the library's validation, and NewClient does the same, so a refusal
// is ErrConfiguration naming the option (ErrTLS for TLS terms it cannot
// use, ErrInval for a value the Go side refuses).
type ClientOptions struct {
	// TLS is the TLS terms; without them an https URL is refused
	// (ErrConfiguration).
	TLS *ClientTLS
	// Protocol is which HTTP version to speak.
	Protocol Protocol
	// ConnectTimeout bounds the name lookup, the TCP connect and the TLS
	// or QUIC handshake together. There is no request timeout: the
	// caller's is the context.
	ConnectTimeout time.Duration
	// IdleTimeout is how long an idle HTTP/1.1 connection is kept for
	// reuse; a negative one keeps none (0).
	IdleTimeout time.Duration
	// MaxIdlePerOrigin is how many idle HTTP/1.1 connections are kept per
	// origin; a negative number keeps none (0).
	MaxIdlePerOrigin int
	// MaxResolvedAddresses is how many of a name's addresses are tried.
	MaxResolvedAddresses uint64
	// StreamWindow and ConnectionWindow are what one HTTP/2 stream and one
	// connection may send before they are read, 1 to 2^31 - 1.
	StreamWindow     uint32
	ConnectionWindow uint32
	// Limits bounds what a server sends.
	Limits Limits
}

// Validate builds the options as NewClient does and runs the library's
// validation (ClientOptions::validate): nil, or the refusal.
func (o *ClientOptions) Validate() error {
	if o == nil {
		o = &ClientOptions{}
	}
	p, err := o.build()
	if err != nil {
		return err
	}
	defer C.weida_http_client_options_drop(p)
	var e internal.Record
	return check(C.go_http_client_options_validate(p, rec(&e)), &e)
}

// build is the options as a C handle the caller drops; nil options are the
// defaults (NULL).
func (o *ClientOptions) build() (*C.weida_http_client_options, error) {
	if o == nil {
		return nil, nil
	}
	var out *C.weida_http_client_options
	var e internal.Record
	if err := check(C.go_http_client_options_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := o.configure(out); err != nil {
		C.weida_http_client_options_drop(out)
		return nil, err
	}
	return out, nil
}

func (o *ClientOptions) configure(out *C.weida_http_client_options) error {
	var e internal.Record
	connect, err := millis("ConnectTimeout", o.ConnectTimeout)
	if err != nil {
		return err
	}
	idle, setIdle, err := zeroOr("IdleTimeout", o.IdleTimeout)
	if err != nil {
		return err
	}
	steps := []func() C.int{
		func() C.int { return C.go_http_client_options_set_protocol(out, C.int(o.Protocol), rec(&e)) },
	}
	if o.ConnectTimeout != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_connect_timeout_ms(out, C.uint64_t(connect), rec(&e))
		})
	}
	if setIdle {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_idle_timeout_ms(out, C.uint64_t(idle), rec(&e))
		})
	}
	if o.MaxIdlePerOrigin != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_max_idle_per_origin(out, C.uint64_t(max(o.MaxIdlePerOrigin, 0)), rec(&e))
		})
	}
	if o.MaxResolvedAddresses != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_max_resolved_addresses(out, C.uint64_t(o.MaxResolvedAddresses), rec(&e))
		})
	}
	if o.StreamWindow != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_stream_window(out, C.uint32_t(o.StreamWindow), rec(&e))
		})
	}
	if o.ConnectionWindow != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_client_options_set_connection_window(out, C.uint32_t(o.ConnectionWindow), rec(&e))
		})
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			return err
		}
	}
	if o.TLS != nil {
		b, err := lib.BuildTLSClient(o.TLS, &tlsFuncs)
		if err != nil {
			return err
		}
		rc := C.go_http_client_options_set_tls(out, (*C.weida_http_tls_client)(b), rec(&e))
		tlsFuncs.Drop(b)
		if err := check(rc, &e); err != nil {
			return err
		}
	}
	limits, err := o.Limits.build()
	if err != nil {
		return err
	}
	if limits == nil {
		return nil
	}
	rc := C.go_http_client_options_set_limits(out, limits, rec(&e))
	C.weida_http_limits_drop(limits)
	return check(rc, &e)
}

// ServerOptions is how a server serves and what it accepts, the Python
// package's ServerOptions keywords as fields. The zero value of every field
// is the library's default: 1024 connections, an accept queue of 64, 100
// concurrent HTTP/2 streams, a 10 s header timeout, a 60 s idle timeout, a
// 5 s close timeout, a 1 MiB stream window and a 4 MiB connection window.
// Where 0 is a value of its own, a negative value asks for it. Validate and
// NewServer judge them as ClientOptions are judged.
type ServerOptions struct {
	// MaxConnections is how many connections are served at once; one
	// beyond waits in the listen backlog.
	MaxConnections uint64
	// AcceptQueue is how many exchanges wait for Accept; a full queue makes
	// connections wait.
	AcceptQueue uint64
	// MaxConcurrentStreams is how many HTTP/2 streams a client may open at
	// once.
	MaxConcurrentStreams uint32
	// HeaderTimeout is how long an HTTP/1.1 head, an HTTP/2 preface, or a
	// TLS or QUIC handshake may take; a negative one asks for 0.
	HeaderTimeout time.Duration
	// IdleTimeout is how long a connection may sit idle between requests;
	// a negative one asks for 0.
	IdleTimeout time.Duration
	// CloseTimeout is how long Shutdown waits for exchanges in flight; a
	// negative one waits for none (0).
	CloseTimeout time.Duration
	// StreamWindow and ConnectionWindow are what one HTTP/2 stream and one
	// connection may send before they are read, 1 to 2^31 - 1.
	StreamWindow     uint32
	ConnectionWindow uint32
	// Limits bounds what a client sends.
	Limits Limits
}

// Validate builds the options as NewServer does and runs the library's
// validation (ServerOptions::validate): nil, or the refusal.
func (o *ServerOptions) Validate() error {
	if o == nil {
		o = &ServerOptions{}
	}
	p, err := o.build()
	if err != nil {
		return err
	}
	defer C.weida_http_server_options_drop(p)
	var e internal.Record
	return check(C.go_http_server_options_validate(p, rec(&e)), &e)
}

// build is the options as a C handle the caller drops; nil options are the
// defaults (NULL).
func (o *ServerOptions) build() (*C.weida_http_server_options, error) {
	if o == nil {
		return nil, nil
	}
	var out *C.weida_http_server_options
	var e internal.Record
	if err := check(C.go_http_server_options_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := o.configure(out); err != nil {
		C.weida_http_server_options_drop(out)
		return nil, err
	}
	return out, nil
}

func (o *ServerOptions) configure(out *C.weida_http_server_options) error {
	var e internal.Record
	steps := []func() C.int{}
	if o.MaxConnections != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_server_options_set_max_connections(out, C.uint64_t(o.MaxConnections), rec(&e))
		})
	}
	if o.AcceptQueue != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_server_options_set_accept_queue(out, C.uint64_t(o.AcceptQueue), rec(&e))
		})
	}
	if o.MaxConcurrentStreams != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_server_options_set_max_concurrent_streams(out, C.uint32_t(o.MaxConcurrentStreams), rec(&e))
		})
	}
	for _, d := range []struct {
		name  string
		value time.Duration
		set   func(*C.weida_http_server_options, C.uint64_t, *C.weida_go_error) C.int
	}{
		{"HeaderTimeout", o.HeaderTimeout, func(o *C.weida_http_server_options, v C.uint64_t, e *C.weida_go_error) C.int {
			return C.go_http_server_options_set_header_timeout_ms(o, v, e)
		}},
		{"IdleTimeout", o.IdleTimeout, func(o *C.weida_http_server_options, v C.uint64_t, e *C.weida_go_error) C.int {
			return C.go_http_server_options_set_idle_timeout_ms(o, v, e)
		}},
		{"CloseTimeout", o.CloseTimeout, func(o *C.weida_http_server_options, v C.uint64_t, e *C.weida_go_error) C.int {
			return C.go_http_server_options_set_close_timeout_ms(o, v, e)
		}},
	} {
		ms, set, err := zeroOr(d.name, d.value)
		if err != nil {
			return err
		}
		if set {
			steps = append(steps, func() C.int { return d.set(out, C.uint64_t(ms), rec(&e)) })
		}
	}
	if o.StreamWindow != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_server_options_set_stream_window(out, C.uint32_t(o.StreamWindow), rec(&e))
		})
	}
	if o.ConnectionWindow != 0 {
		steps = append(steps, func() C.int {
			return C.go_http_server_options_set_connection_window(out, C.uint32_t(o.ConnectionWindow), rec(&e))
		})
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			return err
		}
	}
	limits, err := o.Limits.build()
	if err != nil {
		return err
	}
	if limits == nil {
		return nil
	}
	rc := C.go_http_server_options_set_limits(out, limits, rec(&e))
	C.weida_http_limits_drop(limits)
	return check(rc, &e)
}
