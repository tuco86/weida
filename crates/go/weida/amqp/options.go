package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"strings"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// TLS is the client TLS terms of the module (internal.TLSClient): trust
// anchors as certificates, PEM or files, a client identity, a server name,
// and InsecureSkipVerify. There is no default trust store: verifying with
// no anchor is ErrConfiguration where the connect builds the terms.
type TLS = internal.TLSClient

// tlsFuncs are libweida_amqp's client TLS builder functions.
var tlsFuncs = internal.TLSClientFuncs{
	New: func(e *internal.Record) (unsafe.Pointer, int) {
		var out *C.weida_amqp_tls_client
		rc := C.go_amqp_tls_client_new(&out, rec(e))
		return unsafe.Pointer(out), int(rc)
	},
	AddAnchorsPEM: func(b unsafe.Pointer, pem []byte, e *internal.Record) int {
		return int(C.go_amqp_tls_client_add_anchors_pem((*C.weida_amqp_tls_client)(b), bytesIn(pem), C.size_t(len(pem)), rec(e)))
	},
	AddAnchorsPath: func(b unsafe.Pointer, path string, e *internal.Record) int {
		p := C.CString(path)
		defer internal.Free(p)
		return int(C.go_amqp_tls_client_add_anchors_path((*C.weida_amqp_tls_client)(b), p, rec(e)))
	},
	SetIdentityPEM: func(b unsafe.Pointer, chain, key []byte, e *internal.Record) int {
		return int(C.go_amqp_tls_client_set_identity_pem((*C.weida_amqp_tls_client)(b),
			bytesIn(chain), C.size_t(len(chain)), bytesIn(key), C.size_t(len(key)), rec(e)))
	},
	SetServerName: func(b unsafe.Pointer, name string, e *internal.Record) int {
		p := C.CString(name)
		defer internal.Free(p)
		return int(C.go_amqp_tls_client_set_server_name((*C.weida_amqp_tls_client)(b), p, rec(e)))
	},
	SetVerify: func(b unsafe.Pointer, verify bool, e *internal.Record) int {
		v := C.int(C.WEIDA_AMQP_TLS_VERIFY_NONE)
		if verify {
			v = C.WEIDA_AMQP_TLS_VERIFY_PEER
		}
		return int(C.go_amqp_tls_client_set_verify((*C.weida_amqp_tls_client)(b), v, rec(e)))
	},
	Drop: func(b unsafe.Pointer) { C.weida_amqp_tls_client_drop((*C.weida_amqp_tls_client)(b)) },
}

// DefaultContainerID is the container id of ConnectOptions that name
// none: this package's, as the Python package's is "weida-amqp-py".
const DefaultContainerID = "weida-amqp-go"

// ConnectOptions are a connection's options, each field the Python
// package's keyword of connect; the zero value of every field is the
// library's default (where Go's zero value cannot say it, a negative
// value or a pointer does). Durations are rounded to whole milliseconds.
// The options are judged where they are built: Validate builds and
// validates them as a connect does, and every connect does before it
// opens a socket, so a refusal is an *Error naming the value
// (max-frame-size 511 says MIN-MAX-FRAME-SIZE).
type ConnectOptions struct {
	// ContainerID names this container; "" is DefaultContainerID. Stable
	// across reconnects.
	ContainerID string
	// Hostname is open's hostname (the virtual host), "" for none.
	Hostname string
	// MaxFrameSize is the largest frame this client accepts; 0 is
	// DefaultMaxFrameSize, below 512 is refused.
	MaxFrameSize uint32
	// ChannelMax is the highest channel number this client accepts, one
	// less than the sessions it may hold; nil is DefaultChannelMax.
	ChannelMax *uint16
	// IdleTimeOut is the local idle threshold (half of it goes on the
	// wire); 0 is DefaultIdleTimeOut, a negative one none (no idle
	// expiry, and nothing advertised).
	IdleTimeOut time.Duration
	// OfferedCapabilities and DesiredCapabilities are open's capability
	// symbols.
	OfferedCapabilities []string
	DesiredCapabilities []string

	// The SASL mechanism, at most one: AMQP chooses one and does not
	// negotiate. None of them is no SASL layer.
	SASLAnonymous bool
	SASLPlain     *SASLPlain
	SASLExternal  *SASLExternal

	// TLS turns TLS on with these terms; TLSMode says how it is reached
	// (TLSModeNone is TLSModeDirect with terms, amqps); TLSServerName
	// names the server in place of the host and of the terms' ServerName.
	TLS           *TLS
	TLSMode       TLSMode
	TLSServerName string

	// HandshakeTimeout is the deadline of every handshake step,
	// CloseBudget how long a close waits for the peer's, WriteTimeout how
	// long a peer that stopped reading is given; 0 is the library's
	// default, a negative one ErrInval.
	HandshakeTimeout time.Duration
	CloseBudget      time.Duration
	WriteTimeout     time.Duration
	// MaxResolvedAddresses is how many addresses of the host are tried; 0
	// is the default.
	MaxResolvedAddresses uint64

	// WorkerThreads sizes the reactor the package-level Connect makes for
	// the connection; 0 is one (a client's driver is a single task and
	// the work is I/O). Context.Connect uses its context's.
	WorkerThreads int
}

// SASLPlain is the PLAIN mechanism: the initial response is \0 username
// \0 password.
type SASLPlain struct {
	Username, Password string
}

// SASLExternal is the EXTERNAL mechanism: the identity is in the client's
// TLS certificate. AuthzID is an authorization identity, the initial
// response; "" sends none.
type SASLExternal struct {
	AuthzID string
}

// build is the options as a C handle the caller drops, validated.
func (o *ConnectOptions) build() (*C.weida_amqp_connection_options, error) {
	if o == nil {
		o = &ConnectOptions{}
	}
	var chosen []string
	if o.SASLAnonymous {
		chosen = append(chosen, "ANONYMOUS")
	}
	if o.SASLPlain != nil {
		chosen = append(chosen, "PLAIN")
	}
	if o.SASLExternal != nil {
		chosen = append(chosen, "EXTERNAL")
	}
	if len(chosen) > 1 {
		return nil, configuration("%s are different SASL mechanisms; AMQP chooses one and does not negotiate: SASLAnonymous, SASLPlain and SASLExternal are two different mechanisms",
			strings.Join(chosen, " and "))
	}
	if o.TLSMode != TLSModeNone {
		if _, ok := tlsModes.name(o.TLSMode); !ok {
			return nil, tlsModes.refuse(o.TLSMode.String())
		}
	}
	if o.WorkerThreads < 0 {
		return nil, inval("WorkerThreads is at least one")
	}
	id := o.ContainerID
	if id == "" {
		id = DefaultContainerID
	}
	cid, err := cString("ContainerID", id)
	if err != nil {
		return nil, err
	}
	defer internal.Free(cid)
	var out *C.weida_amqp_connection_options
	var e internal.Record
	if err := check(C.go_amqp_connection_options_new(cid, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := o.configure(out, &e); err != nil {
		C.weida_amqp_connection_options_drop(out)
		return nil, err
	}
	return out, nil
}

func (o *ConnectOptions) configure(out *C.weida_amqp_connection_options, e *internal.Record) error {
	if o.Hostname != "" {
		if err := withString("Hostname", o.Hostname, func(v *C.char) C.int {
			return C.go_amqp_connection_options_set_hostname(out, v, rec(e))
		}, e); err != nil {
			return err
		}
	}
	var steps []func() (C.int, error)
	if o.MaxFrameSize != 0 {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_connection_options_set_max_frame_size(out, C.uint32_t(o.MaxFrameSize), rec(e)), nil
		})
	}
	if o.ChannelMax != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_connection_options_set_channel_max(out, C.uint16_t(*o.ChannelMax), rec(e)), nil
		})
	}
	if o.IdleTimeOut != 0 {
		steps = append(steps, func() (C.int, error) {
			ms := int64(-1)
			if o.IdleTimeOut > 0 {
				ms, _ = millis("IdleTimeOut", o.IdleTimeOut)
				if ms == 0 {
					// Zero means unset on the wire, so it means none here.
					ms = -1
				}
			}
			return C.go_amqp_connection_options_set_idle_time_out_ms(out, C.int64_t(ms), rec(e)), nil
		})
	}
	durations := []struct {
		name string
		d    time.Duration
		set  func(C.uint64_t) C.int
	}{
		{"HandshakeTimeout", o.HandshakeTimeout, func(v C.uint64_t) C.int {
			return C.go_amqp_connection_options_set_handshake_timeout_ms(out, v, rec(e))
		}},
		{"CloseBudget", o.CloseBudget, func(v C.uint64_t) C.int { return C.go_amqp_connection_options_set_close_budget_ms(out, v, rec(e)) }},
		{"WriteTimeout", o.WriteTimeout, func(v C.uint64_t) C.int { return C.go_amqp_connection_options_set_write_timeout_ms(out, v, rec(e)) }},
	}
	for _, d := range durations {
		if d.d != 0 {
			steps = append(steps, func() (C.int, error) {
				ms, err := millis(d.name, d.d)
				if err != nil {
					return 0, err
				}
				return d.set(C.uint64_t(ms)), nil
			})
		}
	}
	if o.MaxResolvedAddresses != 0 {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_connection_options_set_max_resolved_addresses(out, C.uint64_t(o.MaxResolvedAddresses), rec(e)), nil
		})
	}
	if o.SASLAnonymous {
		steps = append(steps, func() (C.int, error) { return C.go_amqp_connection_options_set_sasl_anonymous(out, rec(e)), nil })
	}
	if err := run(steps, e); err != nil {
		return err
	}
	if err := addAll("OfferedCapabilities", o.OfferedCapabilities, func(v *C.char) C.int {
		return C.go_amqp_connection_options_add_offered_capability(out, v, rec(e))
	}, e); err != nil {
		return err
	}
	if err := addAll("DesiredCapabilities", o.DesiredCapabilities, func(v *C.char) C.int {
		return C.go_amqp_connection_options_add_desired_capability(out, v, rec(e))
	}, e); err != nil {
		return err
	}
	if p := o.SASLPlain; p != nil {
		user, err := cString("SASLPlain.Username", p.Username)
		if err != nil {
			return err
		}
		defer internal.Free(user)
		password, err := cString("SASLPlain.Password", p.Password)
		if err != nil {
			return err
		}
		defer internal.Free(password)
		if err := check(C.go_amqp_connection_options_set_sasl_plain(out, user, password, rec(e)), e); err != nil {
			return err
		}
	}
	if x := o.SASLExternal; x != nil {
		authzid, err := optCString("SASLExternal.AuthzID", x.AuthzID)
		if err != nil {
			return err
		}
		defer internal.Free(authzid)
		if err := check(C.go_amqp_connection_options_set_sasl_external(out, authzid, rec(e)), e); err != nil {
			return err
		}
	}
	mode := o.TLSMode
	if o.TLS != nil {
		b, err := lib.BuildTLSClient(o.TLS, &tlsFuncs)
		if err != nil {
			return err
		}
		rc := C.go_amqp_connection_options_set_tls(out, (*C.weida_amqp_tls_client)(b), rec(e))
		tlsFuncs.Drop(b)
		if err := check(rc, e); err != nil {
			return err
		}
		if mode == TLSModeNone {
			// amqps: TLS from the first octet, as on port 5671.
			mode = TLSModeDirect
		}
	}
	if mode != TLSModeNone {
		if err := check(C.go_amqp_connection_options_set_tls_mode(out, C.int(mode), rec(e)), e); err != nil {
			return err
		}
	}
	if o.TLSServerName != "" {
		if err := withString("TLSServerName", o.TLSServerName, func(v *C.char) C.int {
			return C.go_amqp_connection_options_set_tls_server_name(out, v, rec(e))
		}, e); err != nil {
			return err
		}
	}
	return check(C.go_amqp_connection_options_validate(out, rec(e)), e)
}

// Validate builds and validates the options as a connect does, before
// any socket, and reads every value back (the password never): the
// settings a connection with them would have.
func (o *ConnectOptions) Validate() (*ConnectionSettings, error) {
	p, err := o.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_connection_options_drop(p)
	return readSettings(p), nil
}

// ConnectionSettings are a connection's options read back: the ones it was
// made with (Connection.Options), or the ones a connect would use
// (ConnectOptions.Validate). The TLS terms were spent building them; the
// password is never handed back.
type ConnectionSettings struct {
	ContainerID  string
	Hostname     *string
	MaxFrameSize uint32
	ChannelMax   uint16
	// MaxSessions is ChannelMax + 1.
	MaxSessions uint32
	// IdleTimeOut is the local threshold, nil for none;
	// AdvertisedIdleTimeOut what goes in open's idle-time-out (half of it,
	// at least 1 ms), nil when nothing is advertised.
	IdleTimeOut           *time.Duration
	AdvertisedIdleTimeOut *time.Duration
	OfferedCapabilities   []string
	DesiredCapabilities   []string
	TLSMode               TLSMode
	HasTLS                bool
	TLSServerName         *string
	HandshakeTimeout      time.Duration
	CloseBudget           time.Duration
	WriteTimeout          time.Duration
	MaxResolvedAddresses  uint64
	// SASLMechanism is "ANONYMOUS", "PLAIN", "EXTERNAL", or "" for no SASL
	// layer; SASLUsername is PLAIN's user name and SASLAuthzID EXTERNAL's
	// authorization identity.
	SASLMechanism string
	SASLUsername  *string
	SASLAuthzID   *string
}

func readSettings(o *C.weida_amqp_connection_options) *ConnectionSettings {
	var n C.size_t
	id := C.weida_amqp_connection_options_container_id(o, &n)
	s := &ConnectionSettings{
		ContainerID:          str(id, n),
		MaxFrameSize:         uint32(C.weida_amqp_connection_options_max_frame_size(o)),
		ChannelMax:           uint16(C.weida_amqp_connection_options_channel_max(o)),
		MaxSessions:          uint32(C.weida_amqp_connection_options_max_sessions(o)),
		IdleTimeOut:          optMillis(C.weida_amqp_connection_options_idle_time_out_ms(o)),
		TLSMode:              TLSMode(C.weida_amqp_connection_options_tls_mode(o)),
		HasTLS:               C.weida_amqp_connection_options_has_tls(o) == 1,
		HandshakeTimeout:     fromMillis(uint64(C.weida_amqp_connection_options_handshake_timeout_ms(o))),
		CloseBudget:          fromMillis(uint64(C.weida_amqp_connection_options_close_budget_ms(o))),
		WriteTimeout:         fromMillis(uint64(C.weida_amqp_connection_options_write_timeout_ms(o))),
		MaxResolvedAddresses: uint64(C.weida_amqp_connection_options_max_resolved_addresses(o)),
		OfferedCapabilities: listed(C.weida_amqp_connection_options_offered_capability_count(o), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_connection_options_offered_capability_at(o, i, l)
		}),
		DesiredCapabilities: listed(C.weida_amqp_connection_options_desired_capability_count(o), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_connection_options_desired_capability_at(o, i, l)
		}),
	}
	hostname := C.weida_amqp_connection_options_hostname(o, &n)
	s.Hostname = optStr(hostname, n)
	server := C.weida_amqp_connection_options_tls_server_name(o, &n)
	s.TLSServerName = optStr(server, n)
	var advertised C.uint32_t
	var e internal.Record
	rc := C.go_amqp_connection_options_advertised_idle_time_out_ms(o, &advertised, rec(&e))
	if rc == 1 {
		d := fromMillis(uint32(advertised))
		s.AdvertisedIdleTimeOut = &d
	} else {
		check(rc, &e)
	}
	if mechanism := C.weida_amqp_connection_options_sasl_mechanism(o); mechanism != nil {
		s.SASLMechanism = C.GoString(mechanism)
	}
	username := C.weida_amqp_connection_options_sasl_username(o, &n)
	s.SASLUsername = optStr(username, n)
	authzid := C.weida_amqp_connection_options_sasl_authzid(o, &n)
	s.SASLAuthzID = optStr(authzid, n)
	return s
}

// SessionOptions are a session's options, the Python package's keywords of
// begin: nil fields leave the library's defaults (DefaultWindow,
// DefaultHandleMax), where 0 is a value of its own (no transfer frames,
// one link).
type SessionOptions struct {
	IncomingWindow      *uint32
	OutgoingWindow      *uint32
	HandleMax           *uint32
	OfferedCapabilities []string
	DesiredCapabilities []string
}

func (o *SessionOptions) isDefault() bool {
	return o == nil || (o.IncomingWindow == nil && o.OutgoingWindow == nil && o.HandleMax == nil &&
		len(o.OfferedCapabilities) == 0 && len(o.DesiredCapabilities) == 0)
}

// build is the options as a C handle the caller drops.
func (o *SessionOptions) build() (*C.weida_amqp_session_options, error) {
	if o == nil {
		o = &SessionOptions{}
	}
	var out *C.weida_amqp_session_options
	var e internal.Record
	if err := check(C.go_amqp_session_options_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	var steps []func() (C.int, error)
	if o.IncomingWindow != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_session_options_set_incoming_window(out, C.uint32_t(*o.IncomingWindow), rec(&e)), nil
		})
	}
	if o.OutgoingWindow != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_session_options_set_outgoing_window(out, C.uint32_t(*o.OutgoingWindow), rec(&e)), nil
		})
	}
	if o.HandleMax != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_session_options_set_handle_max(out, C.uint32_t(*o.HandleMax), rec(&e)), nil
		})
	}
	err := run(steps, &e)
	if err == nil {
		err = addAll("OfferedCapabilities", o.OfferedCapabilities, func(v *C.char) C.int {
			return C.go_amqp_session_options_add_offered_capability(out, v, rec(&e))
		}, &e)
	}
	if err == nil {
		err = addAll("DesiredCapabilities", o.DesiredCapabilities, func(v *C.char) C.int {
			return C.go_amqp_session_options_add_desired_capability(out, v, rec(&e))
		}, &e)
	}
	if err != nil {
		C.weida_amqp_session_options_drop(out)
		return nil, err
	}
	return out, nil
}

// Settings builds the options as a begin does and reads every value back.
func (o *SessionOptions) Settings() (*SessionSettings, error) {
	p, err := o.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_session_options_drop(p)
	return &SessionSettings{
		IncomingWindow: uint32(C.weida_amqp_session_options_incoming_window(p)),
		OutgoingWindow: uint32(C.weida_amqp_session_options_outgoing_window(p)),
		HandleMax:      uint32(C.weida_amqp_session_options_handle_max(p)),
		OfferedCapabilities: listed(C.weida_amqp_session_options_offered_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_session_options_offered_capability_at(p, i, l)
		}),
		DesiredCapabilities: listed(C.weida_amqp_session_options_desired_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_session_options_desired_capability_at(p, i, l)
		}),
	}, nil
}

// SessionSettings are session options read back.
type SessionSettings struct {
	IncomingWindow      uint32
	OutgoingWindow      uint32
	HandleMax           uint32
	OfferedCapabilities []string
	DesiredCapabilities []string
}

// AttachOptions are a link's options beyond its name, role and address,
// the Python package's keywords of attach and the further link options of
// the C ABI; the zero value of each leaves the library's default.
type AttachOptions struct {
	SndSettleMode SenderSettleMode
	RcvSettleMode ReceiverSettleMode
	// MaxMessageSize is the largest message this end accepts; 0 is
	// DefaultMaxMessageSize, a negative one none (no limit).
	MaxMessageSize int64
	// Dynamic asks the peer to create the node of this end's terminus and
	// report its address (Negotiated.RemoteSource or RemoteTarget).
	Dynamic bool
	// Source and Target are whole termini; the one of this end (a
	// sender's target, a receiver's source) takes the place of the
	// address and Dynamic, and the other end's replaces the library's
	// default.
	Source *Source
	Target *Target
	// InitialDeliveryCount is where a sender starts its delivery-count.
	InitialDeliveryCount uint32
	OfferedCapabilities  []string
	DesiredCapabilities  []string
}

// linkOptions are the C link options of an attach, validated.
//
// The role decides which terminus the address goes in: "the link is always
// considered to be between the source as described by the sender and the
// target as described by the receiver", so a sender names a target and a
// receiver a source. The terminus of the other end is the library's
// default unless one is given.
func linkOptions(name string, role Role, address string, o *AttachOptions) (*C.weida_amqp_link_options, error) {
	if err := role.check(); err != nil {
		return nil, err
	}
	if o == nil {
		o = &AttachOptions{}
	}
	sending := role == Sender
	ownGiven := (sending && o.Target != nil) || (!sending && o.Source != nil)
	if ownGiven && (address != "" || o.Dynamic) {
		return nil, inval("the address and Dynamic name the terminus of this end, which was given as a terminus too")
	}
	cname, err := cString("name", name)
	if err != nil {
		return nil, err
	}
	defer internal.Free(cname)
	var out *C.weida_amqp_link_options
	var e internal.Record
	if sending {
		target := o.Target
		if target == nil {
			target = &Target{Address: address, Dynamic: o.Dynamic}
			if o.Dynamic {
				target.Address = ""
			}
		}
		t, err := target.build()
		if err != nil {
			return nil, err
		}
		rc := C.go_amqp_link_options_sender(cname, t, &out, rec(&e))
		C.weida_amqp_target_drop(t)
		if err := check(rc, &e); err != nil {
			return nil, err
		}
	} else {
		source := o.Source
		if source == nil {
			source = &Source{Address: address, Dynamic: o.Dynamic}
			if o.Dynamic {
				source.Address = ""
			}
		}
		s, err := source.build()
		if err != nil {
			return nil, err
		}
		rc := C.go_amqp_link_options_receiver(cname, s, &out, rec(&e))
		C.weida_amqp_source_drop(s)
		if err := check(rc, &e); err != nil {
			return nil, err
		}
	}
	if err := o.configure(out, sending, &e); err != nil {
		C.weida_amqp_link_options_drop(out)
		return nil, err
	}
	return out, nil
}

func (o *AttachOptions) configure(out *C.weida_amqp_link_options, sending bool, e *internal.Record) error {
	var steps []func() (C.int, error)
	if sending && o.Source != nil {
		steps = append(steps, func() (C.int, error) {
			s, err := o.Source.build()
			if err != nil {
				return 0, err
			}
			defer C.weida_amqp_source_drop(s)
			return C.go_amqp_link_options_set_source(out, s, rec(e)), nil
		})
	}
	if !sending && o.Target != nil {
		steps = append(steps, func() (C.int, error) {
			t, err := o.Target.build()
			if err != nil {
				return 0, err
			}
			defer C.weida_amqp_target_drop(t)
			return C.go_amqp_link_options_set_target(out, t, rec(e)), nil
		})
	}
	if o.SndSettleMode != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := o.SndSettleMode.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_link_options_set_snd_settle_mode(out, v, rec(e)), nil
		})
	}
	if o.RcvSettleMode != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := o.RcvSettleMode.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_link_options_set_rcv_settle_mode(out, v, rec(e)), nil
		})
	}
	if o.MaxMessageSize != 0 {
		size := max(o.MaxMessageSize, -1)
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_link_options_set_max_message_size(out, C.int64_t(size), rec(e)), nil
		})
	}
	if o.InitialDeliveryCount != 0 {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_link_options_set_initial_delivery_count(out, C.uint32_t(o.InitialDeliveryCount), rec(e)), nil
		})
	}
	if err := run(steps, e); err != nil {
		return err
	}
	if err := addAll("OfferedCapabilities", o.OfferedCapabilities, func(v *C.char) C.int {
		return C.go_amqp_link_options_add_offered_capability(out, v, rec(e))
	}, e); err != nil {
		return err
	}
	if err := addAll("DesiredCapabilities", o.DesiredCapabilities, func(v *C.char) C.int {
		return C.go_amqp_link_options_add_desired_capability(out, v, rec(e))
	}, e); err != nil {
		return err
	}
	return check(C.go_amqp_link_options_validate(out, rec(e)), e)
}

// Validate builds and validates the options of an attach of the link name
// in role with address as Session.Attach does, and reads every value back.
func (o *AttachOptions) Validate(name string, role Role, address string) (*LinkSettings, error) {
	p, err := linkOptions(name, role, address, o)
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_link_options_drop(p)
	var n C.size_t
	linkName := C.weida_amqp_link_options_name(p, &n)
	s := &LinkSettings{
		Name:                 str(linkName, n),
		Role:                 Role(C.weida_amqp_link_options_role(p)),
		SndSettleMode:        senderSettleModeOf(C.weida_amqp_link_options_snd_settle_mode(p)),
		RcvSettleMode:        receiverSettleModeOf(C.weida_amqp_link_options_rcv_settle_mode(p)),
		MaxMessageSize:       int64(C.weida_amqp_link_options_max_message_size(p)),
		InitialDeliveryCount: uint32(C.weida_amqp_link_options_initial_delivery_count(p)),
		OfferedCapabilities: listed(C.weida_amqp_link_options_offered_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_link_options_offered_capability_at(p, i, l)
		}),
		DesiredCapabilities: listed(C.weida_amqp_link_options_desired_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_link_options_desired_capability_at(p, i, l)
		}),
	}
	var e internal.Record
	var source *C.weida_amqp_source
	rc := C.go_amqp_link_options_source(p, &source, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		if s.Source, err = takeSource(source); err != nil {
			return nil, err
		}
	}
	var target *C.weida_amqp_target
	rc = C.go_amqp_link_options_target(p, &target, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		if s.Target, err = takeTarget(target); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// LinkSettings are a link's options read back.
type LinkSettings struct {
	Name          string
	Role          Role
	Source        *Source
	Target        *Target
	SndSettleMode SenderSettleMode
	RcvSettleMode ReceiverSettleMode
	// MaxMessageSize is -1 for none (no limit).
	MaxMessageSize       int64
	InitialDeliveryCount uint32
	OfferedCapabilities  []string
	DesiredCapabilities  []string
}
