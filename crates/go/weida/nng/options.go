package nng

// #include "weida_nng_go.h"
import "C"

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"slices"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// SocketOptions is what a socket is opened with: the Python package's
// SocketOptions keywords as fields. The zero value of every field is the
// library's default; a pointer is used only where none and zero differ
// (RecvMaxSize 0 is unlimited, a depth of 0 a rendezvous, a timeout of 0
// does not wait). Durations are rounded to whole milliseconds; a negative
// duration or count is ErrInval naming the field.
//
// The options are judged where they are built: Validate builds them and
// runs the library's validate, and every socket does the same when it
// opens, for its protocol too, so an option the protocol does not have is
// refused by NNG's name for it (ErrNotSup naming NNG_OPT_SENDBUF for a
// SendDepth on REQ) before the socket exists. Resolved reads back what the
// library holds, its defaults included.
type SocketOptions struct {
	// RecvMaxSize (NNG_OPT_RECVMAXSZ) is the largest message a pipe
	// takes, in bytes; nil is DefaultRecvMaxSize (1 MiB, where NNG's is
	// unlimited), 0 is unlimited.
	RecvMaxSize *uint64
	// SendDepth and RecvDepth (NNG_OPT_SENDBUF, NNG_OPT_RECVBUF) are the
	// queue depths in messages, 0 to MaxQueueDepth; nil is the
	// protocol's own, 0 a rendezvous.
	SendDepth, RecvDepth *int
	// SendTimeout and RecvTimeout (NNG_OPT_SENDTIMEO, NNG_OPT_RECVTIMEO)
	// end a send or a receive with ErrTimedOut; nil waits forever, NNG's
	// default. A method's context bounds the caller's own wait beside
	// them.
	SendTimeout, RecvTimeout *time.Duration
	// ReconnectMin (NNG_OPT_RECONNMINT) is the first redial delay; nil is
	// 100 ms.
	ReconnectMin *time.Duration
	// ReconnectMax (NNG_OPT_RECONNMAXT) is the ceiling of the backoff; 0
	// is no backoff, the default.
	ReconnectMax time.Duration
	// MaxPipes, MaxAddresses, MaxPipesPerPeer and MaxTLSHandshakes are the
	// library's bounds NNG has no option for (docs/libraries/nng.md §9);
	// 0 is the library's default (1024, 8, 256, 64), which refuses 0.
	MaxPipes, MaxAddresses, MaxPipesPerPeer, MaxTLSHandshakes int
	// HandshakeTimeout bounds a connection's SP handshake; 0 is the
	// default, DefaultHandshakeTimeout.
	HandshakeTimeout time.Duration
	// MessageTimeout and IdleTimeout close a pipe whose message takes
	// longer, or that is idle longer; 0 is none, the default.
	MessageTimeout, IdleTimeout time.Duration
	// NoSubPreferNew turns NNG_OPT_SUB_PREFNEW off: a SUB whose queue is
	// full drops the new message rather than the oldest.
	NoSubPreferNew bool
	// ResendTime (NNG_OPT_REQ_RESENDTIME) is how long a REQ waits for a
	// reply before it sends the request again; 0 is DefaultResendTime.
	ResendTime time.Duration
	// MaxTTL (NNG_OPT_MAXTTL) is the hop limit, 1 to SpecMaxTTL; 0 is the
	// default, 8.
	MaxTTL int
	// SurveyTime (NNG_OPT_SURVEYOR_SURVEYTIME) is a survey's deadline; nil
	// is DefaultSurveyTime.
	SurveyTime *time.Duration
	// Subscribe are the prefixes a SUB socket subscribes to when it opens
	// (NNG_OPT_SUB_SUBSCRIBE), in order; the empty prefix admits
	// everything. Any other socket refuses them.
	Subscribe [][]byte
	// TLS is the terms of this socket's tls+tcp:// endpoints; without them
	// such an endpoint is refused.
	TLS *TLS
}

// Validate builds the options and runs the library's validate, as every
// socket does when it opens: nil, or the refusal naming what is wrong.
func (o *SocketOptions) Validate() error {
	opts, err := o.build()
	if err != nil {
		return err
	}
	defer C.weida_nng_socket_options_drop(opts)
	var e internal.Record
	return check(C.go_nng_socket_options_validate(opts, rec(&e)), &e)
}

// Resolved validates the options and returns them as the library holds
// them: every field the library's value, its defaults included, so no
// default is typed twice; a pointer is nil where the library holds none
// (SendDepth for the protocol's own, the timeouts that wait forever).
// Subscribe and TLS are the ones given (the key is write only).
func (o *SocketOptions) Resolved() (*SocketOptions, error) {
	opts, err := o.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_nng_socket_options_drop(opts)
	var e internal.Record
	if err := check(C.go_nng_socket_options_validate(opts, rec(&e)), &e); err != nil {
		return nil, err
	}
	r := readOptions(opts)
	if o != nil {
		r.Subscribe = cloneAll(o.Subscribe)
		r.TLS = o.TLS
	}
	return r, nil
}

// readOptions is every field the library holds.
func readOptions(opts *C.weida_nng_socket_options) *SocketOptions {
	r := &SocketOptions{}
	recvMax := uint64(C.weida_nng_socket_options_recv_max_size(opts))
	r.RecvMaxSize = &recvMax
	var out C.uint64_t
	if C.weida_nng_socket_options_send_depth(opts, &out) == 1 {
		depth := int(out)
		r.SendDepth = &depth
	}
	if C.weida_nng_socket_options_recv_depth(opts, &out) == 1 {
		depth := int(out)
		r.RecvDepth = &depth
	}
	if C.weida_nng_socket_options_send_timeout_us(opts, &out) == 1 {
		d := micros(out)
		r.SendTimeout = &d
	}
	if C.weida_nng_socket_options_recv_timeout_us(opts, &out) == 1 {
		d := micros(out)
		r.RecvTimeout = &d
	}
	reconnectMin := micros(C.weida_nng_socket_options_reconnect_min_us(opts))
	r.ReconnectMin = &reconnectMin
	r.ReconnectMax = micros(C.weida_nng_socket_options_reconnect_max_us(opts))
	r.MaxPipes = int(C.weida_nng_socket_options_max_pipes(opts))
	r.HandshakeTimeout = micros(C.weida_nng_socket_options_handshake_timeout_us(opts))
	r.MaxAddresses = int(C.weida_nng_socket_options_max_addresses(opts))
	r.MaxPipesPerPeer = int(C.weida_nng_socket_options_max_pipes_per_peer(opts))
	r.MaxTLSHandshakes = int(C.weida_nng_socket_options_max_tls_handshakes(opts))
	if C.weida_nng_socket_options_message_timeout_us(opts, &out) == 1 {
		r.MessageTimeout = micros(out)
	}
	if C.weida_nng_socket_options_idle_timeout_us(opts, &out) == 1 {
		r.IdleTimeout = micros(out)
	}
	r.NoSubPreferNew = C.weida_nng_socket_options_sub_prefer_new(opts) == 0
	r.ResendTime = micros(C.weida_nng_socket_options_resend_time_us(opts))
	r.MaxTTL = int(C.weida_nng_socket_options_max_ttl(opts))
	surveyTime := micros(C.weida_nng_socket_options_survey_time_us(opts))
	r.SurveyTime = &surveyTime
	return r
}

func cloneAll(prefixes [][]byte) [][]byte {
	if prefixes == nil {
		return nil
	}
	out := make([][]byte, len(prefixes))
	for i, p := range prefixes {
		out[i] = slices.Clone(p)
		if out[i] == nil {
			out[i] = []byte{}
		}
	}
	return out
}

func (o *SocketOptions) String() string {
	if o == nil {
		return "SocketOptions(defaults)"
	}
	return fmt.Sprintf("SocketOptions(max_pipes=%d, max_ttl=%d, subscribe=%d, tls=%v)", o.MaxPipes, o.MaxTTL, len(o.Subscribe), o.TLS != nil)
}

// build is the options as a C value for one call, the library's defaults
// for nil; drop it after.
func (o *SocketOptions) build() (*C.weida_nng_socket_options, error) {
	var opts *C.weida_nng_socket_options
	var e internal.Record
	if err := check(C.go_nng_socket_options_new(&opts, rec(&e)), &e); err != nil {
		return nil, err
	}
	if o == nil {
		return opts, nil
	}
	if err := o.configure(opts); err != nil {
		C.weida_nng_socket_options_drop(opts)
		return nil, err
	}
	return opts, nil
}

// configure runs a setter for each field given.
func (o *SocketOptions) configure(opts *C.weida_nng_socket_options) error {
	var e internal.Record
	set := func(rc C.int) error { return check(rc, &e) }
	if o.RecvMaxSize != nil {
		if err := set(C.go_nng_socket_options_set_recv_max_size(opts, C.uint64_t(*o.RecvMaxSize), rec(&e))); err != nil {
			return err
		}
	}
	for _, d := range []struct {
		name  string
		depth *int
		set   func(C.int64_t) C.int
	}{
		{"SendDepth", o.SendDepth, func(v C.int64_t) C.int { return C.go_nng_socket_options_set_send_depth(opts, v, rec(&e)) }},
		{"RecvDepth", o.RecvDepth, func(v C.int64_t) C.int { return C.go_nng_socket_options_set_recv_depth(opts, v, rec(&e)) }},
	} {
		if d.depth == nil {
			continue
		}
		if *d.depth < 0 {
			return inval(d.name + " is a number of messages, not negative")
		}
		if err := set(d.set(C.int64_t(*d.depth))); err != nil {
			return err
		}
	}
	for _, t := range []struct {
		name    string
		timeout *time.Duration
		set     func(C.int64_t) C.int
	}{
		{"SendTimeout", o.SendTimeout, func(v C.int64_t) C.int { return C.go_nng_socket_options_set_send_timeout_ms(opts, v, rec(&e)) }},
		{"RecvTimeout", o.RecvTimeout, func(v C.int64_t) C.int { return C.go_nng_socket_options_set_recv_timeout_ms(opts, v, rec(&e)) }},
	} {
		if t.timeout == nil {
			continue
		}
		ms, err := millis(t.name, *t.timeout)
		if err != nil {
			return err
		}
		if err := set(t.set(C.int64_t(ms))); err != nil {
			return err
		}
	}
	for _, d := range []struct {
		name  string
		value *time.Duration
		set   func(C.uint64_t) C.int
	}{
		{"ReconnectMin", o.ReconnectMin, func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_reconnect_min_ms(opts, v, rec(&e)) }},
		{"ReconnectMax", given(o.ReconnectMax), func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_reconnect_max_ms(opts, v, rec(&e)) }},
		{"HandshakeTimeout", given(o.HandshakeTimeout), func(v C.uint64_t) C.int {
			return C.go_nng_socket_options_set_handshake_timeout_ms(opts, v, rec(&e))
		}},
		{"ResendTime", given(o.ResendTime), func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_resend_time_ms(opts, v, rec(&e)) }},
		{"SurveyTime", o.SurveyTime, func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_survey_time_ms(opts, v, rec(&e)) }},
	} {
		if d.value == nil {
			continue
		}
		ms, err := millis(d.name, *d.value)
		if err != nil {
			return err
		}
		if err := set(d.set(C.uint64_t(ms))); err != nil {
			return err
		}
	}
	for _, n := range []struct {
		name  string
		value int
		set   func(C.uint64_t) C.int
	}{
		{"MaxPipes", o.MaxPipes, func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_max_pipes(opts, v, rec(&e)) }},
		{"MaxAddresses", o.MaxAddresses, func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_max_addresses(opts, v, rec(&e)) }},
		{"MaxPipesPerPeer", o.MaxPipesPerPeer, func(v C.uint64_t) C.int {
			return C.go_nng_socket_options_set_max_pipes_per_peer(opts, v, rec(&e))
		}},
		{"MaxTLSHandshakes", o.MaxTLSHandshakes, func(v C.uint64_t) C.int {
			return C.go_nng_socket_options_set_max_tls_handshakes(opts, v, rec(&e))
		}},
		{"MaxTTL", o.MaxTTL, func(v C.uint64_t) C.int { return C.go_nng_socket_options_set_max_ttl(opts, v, rec(&e)) }},
	} {
		switch {
		case n.value < 0:
			return inval(n.name + " is a count, not negative")
		case n.value > 0:
			if err := set(n.set(C.uint64_t(n.value))); err != nil {
				return err
			}
		}
	}
	for _, t := range []struct {
		name  string
		value time.Duration
		set   func(C.int64_t) C.int
	}{
		{"MessageTimeout", o.MessageTimeout, func(v C.int64_t) C.int {
			return C.go_nng_socket_options_set_message_timeout_ms(opts, v, rec(&e))
		}},
		{"IdleTimeout", o.IdleTimeout, func(v C.int64_t) C.int { return C.go_nng_socket_options_set_idle_timeout_ms(opts, v, rec(&e)) }},
	} {
		if t.value == 0 {
			continue
		}
		ms, err := millis(t.name, t.value)
		if err != nil {
			return err
		}
		if err := set(t.set(C.int64_t(ms))); err != nil {
			return err
		}
	}
	if o.NoSubPreferNew {
		if err := set(C.go_nng_socket_options_set_sub_prefer_new(opts, 0, rec(&e))); err != nil {
			return err
		}
	}
	if o.TLS != nil {
		terms, err := o.TLS.build()
		if err != nil {
			return err
		}
		rc := C.go_nng_socket_options_set_tls(opts, terms, rec(&e))
		C.weida_nng_tls_config_drop(terms)
		if err := set(rc); err != nil {
			return err
		}
	}
	return nil
}

// given is d, nil for 0: a duration whose zero value is the default.
func given(d time.Duration) *time.Duration {
	if d == 0 {
		return nil
	}
	return &d
}

// EndpointOptions is what one dialler or listener is configured with
// beyond its socket's options: the receive limit of that endpoint, "set
// before endpoint creation, ideally per listener" (NNG). nil options are
// the socket's.
type EndpointOptions struct {
	// RecvMaxSize is this endpoint's NNG_OPT_RECVMAXSZ in bytes; nil is the
	// socket's, 0 unlimited.
	RecvMaxSize *uint64
}

func (o *EndpointOptions) String() string {
	if o == nil || o.RecvMaxSize == nil {
		return "EndpointOptions(recv_max_size=socket's)"
	}
	return fmt.Sprintf("EndpointOptions(recv_max_size=%d)", *o.RecvMaxSize)
}

// build is the options as a C value for one call, NULL for nil; drop it
// after.
func (o *EndpointOptions) build() (*C.weida_nng_endpoint_options, error) {
	if o == nil {
		return nil, nil
	}
	var out *C.weida_nng_endpoint_options
	var e internal.Record
	var rc C.int
	if o.RecvMaxSize != nil {
		rc = C.go_nng_endpoint_options_with_recv_max_size(C.uint64_t(*o.RecvMaxSize), &out, rec(&e))
	} else {
		rc = C.go_nng_endpoint_options_new(&out, rec(&e))
	}
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	return out, nil
}

// AuthMode is how a TLS peer is authenticated. Its zero value is the
// library's default, AuthRequired: a dialler verifies the server, and a
// listener refuses a client without a certificate its CA validates.
type AuthMode int

// The three modes: AuthRequired refuses a peer with no certificate,
// AuthOptional verifies one when presented, AuthNone asks for none.
const (
	AuthRequired AuthMode = iota
	AuthOptional
	AuthNone
)

// authModes is the library's constant of each mode.
var authModes = map[AuthMode]C.int{
	AuthRequired: C.WEIDA_NNG_TLS_AUTH_MODE_REQUIRED,
	AuthOptional: C.WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL,
	AuthNone:     C.WEIDA_NNG_TLS_AUTH_MODE_NONE,
}

func (m AuthMode) String() string {
	switch m {
	case AuthRequired:
		return "required"
	case AuthOptional:
		return "optional"
	case AuthNone:
		return "none"
	}
	return fmt.Sprintf("AuthMode(%d)", int(m))
}

// TLS is the terms of tls+tcp:// for both roles, the library's one
// TlsConfig: a listener needs a certificate and its key, a dialler the
// authority it trusts, and ServerName is the name the server's
// certificate must carry. Which of them a socket needs is judged when it
// dials or listens (Validate says it for a role), because the same terms
// serve both. There is no default trust store.
//
// The authorities are CA, CAPEM and the files of CAFiles, joined in that
// order; a CA that holds no PEM certificate is refused where the terms are
// built (ErrInvalidValue). Files are read when the terms are built. The
// key is write only, as in the library: nothing reads it back, the
// library's copy is wiped when it is dropped, and the PEM this package
// makes of Certificate's key is wiped once the library copied it.
type TLS struct {
	// CA are certificates a peer's chain must lead to. An *x509.CertPool
	// is not taken: it cannot be enumerated (decision 0047).
	CA []*x509.Certificate
	// CAPEM are more such certificates, as PEM.
	CAPEM []byte
	// CAFiles name PEM files of more such certificates.
	CAFiles []string
	// Certificate is this side's chain and key, which a listener presents
	// and a dialler presents to a listener that asks; nil for none. The
	// key must be exportable (an *ecdsa.PrivateKey, an *rsa.PrivateKey or
	// an ed25519.PrivateKey).
	Certificate *tls.Certificate
	// CertificatePEM and KeyPEM are that identity as PEM instead, the
	// chain leaf first; not with Certificate.
	CertificatePEM []byte
	KeyPEM         []byte
	// ServerName is the name the server's certificate must carry; "" for
	// the dialled host.
	ServerName string
	// AuthMode is how the peer is authenticated; the zero value is
	// AuthRequired, which needs a CA even on a listener, so a listener
	// that asks no client for a certificate says AuthNone.
	AuthMode AuthMode
}

// Validate builds the terms and judges them for a role
// (weida_nng_tls_config_validate): ErrInvalidValue for a mode with no CA,
// a certificate without its key or the reverse, a listener with no
// certificate, PEM that does not parse.
func (t *TLS) Validate(listening bool) error {
	terms, err := t.build()
	if err != nil {
		return err
	}
	defer C.weida_nng_tls_config_drop(terms)
	var e internal.Record
	return check(C.go_nng_tls_config_validate(terms, flag(listening), rec(&e)), &e)
}

func (t *TLS) String() string {
	return fmt.Sprintf("TLS(server_name=%q, auth_mode=%s, ca=%v, cert=%v, key=%v)", t.ServerName, t.AuthMode,
		len(t.CA)+len(t.CAPEM)+len(t.CAFiles) > 0, t.Certificate != nil || t.CertificatePEM != nil,
		(t.Certificate != nil && t.Certificate.PrivateKey != nil) || t.KeyPEM != nil)
}

// anchors is the PEM of every authority, in order.
func (t *TLS) anchors() ([]byte, error) {
	var all []byte
	add := func(pem []byte) {
		all = append(all, pem...)
		if len(all) > 0 && all[len(all)-1] != '\n' {
			all = append(all, '\n')
		}
	}
	if len(t.CA) > 0 {
		pem, err := internal.AnchorsPEM(lib, t.CA)
		if err != nil {
			return nil, err
		}
		add(pem)
	}
	if t.CAPEM != nil {
		add(t.CAPEM)
	}
	for _, path := range t.CAFiles {
		pem, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("weida_nng: reading TLS.CAFiles: %w", err)
		}
		add(pem)
	}
	return all, nil
}

// build is the terms as a C value for one call; drop it after.
func (t *TLS) build() (*C.weida_nng_tls_config, error) {
	mode, ok := authModes[t.AuthMode]
	if !ok {
		return nil, inval(fmt.Sprintf("TLS.AuthMode is AuthRequired, AuthOptional or AuthNone, not %d", int(t.AuthMode)))
	}
	if t.Certificate != nil && (t.CertificatePEM != nil || t.KeyPEM != nil) {
		return nil, inval("a TLS identity is either Certificate or CertificatePEM and KeyPEM")
	}
	anchors, err := t.anchors()
	if err != nil {
		return nil, err
	}
	chain, key := t.CertificatePEM, t.KeyPEM
	if t.Certificate != nil {
		if chain, key, err = internal.IdentityPEM(lib, *t.Certificate); err != nil {
			return nil, err
		}
		defer clear(key)
	}
	var server *C.char
	if t.ServerName != "" {
		if server, err = cString("TLS.ServerName", t.ServerName); err != nil {
			return nil, err
		}
		defer internal.Free(server)
	}

	var terms *C.weida_nng_tls_config
	var e internal.Record
	if err := check(C.go_nng_tls_config_new(&terms, rec(&e)), &e); err != nil {
		return nil, err
	}
	steps := []func() C.int{func() C.int { return C.go_nng_tls_config_set_auth_mode(terms, mode, rec(&e)) }}
	if anchors != nil {
		steps = append(steps, func() C.int {
			return C.go_nng_tls_config_set_ca_pem(terms, bytesIn(anchors), C.size_t(len(anchors)), rec(&e))
		})
	}
	if chain != nil {
		steps = append(steps, func() C.int {
			return C.go_nng_tls_config_set_cert_pem(terms, bytesIn(chain), C.size_t(len(chain)), rec(&e))
		})
	}
	if key != nil {
		steps = append(steps, func() C.int { return C.go_nng_tls_config_set_key_pem(terms, bytesIn(key), C.size_t(len(key)), rec(&e)) })
	}
	if server != nil {
		steps = append(steps, func() C.int { return C.go_nng_tls_config_set_server_name(terms, server, rec(&e)) })
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			C.weida_nng_tls_config_drop(terms)
			return nil, err
		}
	}
	return terms, nil
}

// ContextConfig is what a Context is made with; the zero value of every
// field is the library's default.
type ContextConfig struct {
	// MaxSockets is how many sockets the context admits at once; 0 is
	// DefaultMaxSockets.
	MaxSockets int
	// WorkerThreads is the reactor's threads; 0 is the library's default.
	WorkerThreads int
	// CloseBudget is how long Shutdown waits for the open sockets; nil is
	// DefaultCloseBudget (finite, where nng_close waits for its own
	// drain), 0 does not wait.
	CloseBudget *time.Duration
}
