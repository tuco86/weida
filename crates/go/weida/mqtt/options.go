package mqtt

// #include "weida_mqtt_go.h"
import "C"

import (
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// TLS is the client side of TLS for a connection (mqtts): the trust
// anchors the server's chain must lead to (RootCAs, RootCAsPEM,
// RootCAFiles, read when the options are built), the client's own
// certificate and key for a server that asks for one, the name the
// server's certificate must carry (ServerName, the host of the address by
// default) and InsecureSkipVerify, which accepts any certificate and exists
// for a test against a throwaway one. There is no default trust store:
// verifying with no anchor is refused where the options are built, since it
// could only fail every handshake. The handshake completes before the
// CONNECT is written, so Client.IsEncrypted says what protected the User
// Name, the Password and the Authentication Data.
type TLS = internal.TLSClient

// tlsFuncs are libweida_mqtt's client TLS builder functions.
var tlsFuncs = internal.TLSClientFuncs{
	New: func(e *internal.Record) (unsafe.Pointer, int) {
		var out *C.weida_mqtt_tls_client
		rc := C.go_mqtt_tls_client_new(&out, rec(e))
		return unsafe.Pointer(out), int(rc)
	},
	AddAnchorsPEM: func(b unsafe.Pointer, pem []byte, e *internal.Record) int {
		return int(C.go_mqtt_tls_client_add_anchors_pem((*C.weida_mqtt_tls_client)(b), bytesIn(pem), C.size_t(len(pem)), rec(e)))
	},
	AddAnchorsPath: func(b unsafe.Pointer, path string, e *internal.Record) int {
		p := C.CString(path)
		defer C.free(unsafe.Pointer(p))
		return int(C.go_mqtt_tls_client_add_anchors_path((*C.weida_mqtt_tls_client)(b), p, rec(e)))
	},
	SetIdentityPEM: func(b unsafe.Pointer, chain, key []byte, e *internal.Record) int {
		return int(C.go_mqtt_tls_client_set_identity_pem((*C.weida_mqtt_tls_client)(b),
			bytesIn(chain), C.size_t(len(chain)), bytesIn(key), C.size_t(len(key)), rec(e)))
	},
	SetServerName: func(b unsafe.Pointer, name string, e *internal.Record) int {
		p := C.CString(name)
		defer C.free(unsafe.Pointer(p))
		return int(C.go_mqtt_tls_client_set_server_name((*C.weida_mqtt_tls_client)(b), p, rec(e)))
	},
	SetVerify: func(b unsafe.Pointer, verify bool, e *internal.Record) int {
		v := C.int(C.WEIDA_MQTT_TLS_VERIFY_NONE)
		if verify {
			v = C.WEIDA_MQTT_TLS_VERIFY_PEER
		}
		return int(C.go_mqtt_tls_client_set_verify((*C.weida_mqtt_tls_client)(b), v, rec(e)))
	},
	Drop: func(b unsafe.Pointer) { C.weida_mqtt_tls_client_drop((*C.weida_mqtt_tls_client)(b)) },
}

// The default keep-alive of the Python package.
const defaultKeepAlive = 60 * time.Second

// ConnectOptions is everything a CONNECT declares, the Python package's
// ConnectOptions keywords as fields. The zero value of every field is the
// protocol's and the Python package's default: where Go's zero value
// cannot say that default, the field is named for the other case
// (NoCleanStart, NoProblemInformation) or a negative value says it
// (KeepAlive). A limit of 0 is the library's default; every limit but the
// Topic Alias Maximum refuses 0 anyway.
//
// The options are judged where they are built: Validate builds and
// validates them as a connect does, and every connect does so before it
// starts, so a refusal names the option rather than the broker a byte.
type ConnectOptions struct {
	// ClientID is the Client Identifier; "" asks the server to assign one
	// ([MQTT-3.1.3-6]), read back as Client.ClientID.
	ClientID string
	// NoCleanStart sends Clean Start 0: the server resumes the session it
	// holds for ClientID. The default, Clean Start 1, starts a new one.
	NoCleanStart bool
	// KeepAlive is the Keep Alive interval, rounded to whole milliseconds;
	// 0 is 60 s, and a negative one turns the mechanism off (Keep Alive 0,
	// and with it the server's liveness detection).
	KeepAlive time.Duration
	// SessionExpiry is the Session Expiry Interval; 0 sends none, which the
	// server reads as 0: the session ends with the connection.
	SessionExpiry time.Duration
	// UserName is sent when not ""; Password when not nil (MQTT 5 permits
	// a password with no user name).
	UserName string
	Password []byte
	// Will is the Will message, nil for none.
	Will           *Will
	UserProperties []UserProperty
	// ReceiveMaximum is this client's own Receive Maximum: what the server
	// may have in flight toward it, a different number from the server's
	// own (Session.SendQuota). 0 is the library's default, 64.
	ReceiveMaximum uint16
	// MaximumPacketSize is the largest packet this client accepts; 0 is
	// the library's default, 1 MiB.
	MaximumPacketSize uint32
	// TopicAliasMaximum is the highest alias the server may use toward
	// this client; 0, the default, refuses aliases.
	TopicAliasMaximum uint16
	// MaxSubscriptionIDs bounds the Subscription Identifiers kept on one
	// delivery, IncomingQueue the deliveries held for the application
	// before the connection stops reading; 0 is the library's default, 32
	// and 1024.
	MaxSubscriptionIDs uint64
	IncomingQueue      uint64
	// ConnectTimeout bounds the whole connect (resolving, dialling, the TLS
	// handshake, the CONNECT, the AUTH rounds and the CONNACK);
	// PingTimeout the wait for a PINGRESP; WriteTimeout how long a write
	// may make no progress. 0 is the library's default (10 s, the Keep
	// Alive, the library's own).
	ConnectTimeout time.Duration
	PingTimeout    time.Duration
	WriteTimeout   time.Duration
	// RequestResponseInformation asks the server for Response
	// Information (Client.ResponseTopic).
	RequestResponseInformation bool
	// NoProblemInformation sends Request Problem Information 0: the server
	// leaves the Reason String and User Properties out of its failures.
	NoProblemInformation bool
	// AuthenticationMethod names the enhanced authentication mechanism
	// (4.12) when not "", whose rounds an Authenticator answers;
	// AuthenticationData is its initial data, sent when not nil, and only
	// with a method ([MQTT-3.1.2-33]).
	AuthenticationMethod string
	AuthenticationData   []byte
	// TLS is the TLS terms, nil for a plain TCP connection.
	TLS *TLS
	// The rest of the library's limits, which the Python package leaves
	// at their defaults: User Property pairs kept on one delivery (64), the
	// delivery queue's byte budget (8 MiB), the unacknowledged QoS 1 and 2
	// messages counted and in bytes (1024, 8 MiB), the bytes of the Topic
	// Alias tables (256 KiB), the addresses a resolver answer may
	// contribute (8). 0 is the library's default.
	MaxUserProperties  uint64
	IncomingQueueBytes uint64
	MaxInflight        uint64
	MaxInflightBytes   uint64
	MaxAliasBytes      uint64
	MaxAddresses       uint64
}

// Validate builds the options as a connect does and runs the library's
// checks: nil, or the refusal (ErrConfiguration, ErrInvalidTopic for a Will
// topic with a wildcard, ErrInval for a value no C type holds).
func (o *ConnectOptions) Validate() error {
	p, err := o.build()
	if err != nil {
		return err
	}
	defer C.weida_mqtt_connect_options_drop(p)
	var e internal.Record
	return check(C.go_mqtt_connect_options_validate(p, rec(&e)), &e)
}

// build is the options as a validated C handle; nil options are the
// defaults with an empty Client Identifier.
func (o *ConnectOptions) build() (*C.weida_mqtt_connect_options, error) {
	if o == nil {
		o = &ConnectOptions{}
	}
	id, err := cString("ClientID", o.ClientID)
	if err != nil {
		return nil, err
	}
	defer internal.Free(id)
	var out *C.weida_mqtt_connect_options
	var e internal.Record
	if err := check(C.go_mqtt_connect_options_new(id, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := o.configure(out); err != nil {
		C.weida_mqtt_connect_options_drop(out)
		return nil, err
	}
	return out, nil
}

func (o *ConnectOptions) configure(out *C.weida_mqtt_connect_options) error {
	var e internal.Record
	keepAlive := int64(0)
	switch {
	case o.KeepAlive == 0:
		keepAlive = defaultKeepAlive.Milliseconds()
	case o.KeepAlive > 0:
		keepAlive, _ = millis("KeepAlive", o.KeepAlive)
	}
	sessionExpiry, err := millis("SessionExpiry", o.SessionExpiry)
	if err != nil {
		return err
	}
	if o.SessionExpiry == 0 {
		sessionExpiry = -1
	}
	connectTimeout, err := millis("ConnectTimeout", o.ConnectTimeout)
	if err != nil {
		return err
	}
	pingTimeout, err := defaultMillis("PingTimeout", o.PingTimeout)
	if err != nil {
		return err
	}
	writeTimeout, err := defaultMillis("WriteTimeout", o.WriteTimeout)
	if err != nil {
		return err
	}
	steps := []func() C.int{
		func() C.int { return C.go_mqtt_connect_options_set_clean_start(out, flag(!o.NoCleanStart), rec(&e)) },
		func() C.int {
			return C.go_mqtt_connect_options_set_keep_alive_ms(out, C.uint64_t(keepAlive), rec(&e))
		},
		func() C.int {
			return C.go_mqtt_connect_options_set_session_expiry_ms(out, C.int64_t(sessionExpiry), rec(&e))
		},
		func() C.int {
			return C.go_mqtt_connect_options_set_request_response_information(out, flag(o.RequestResponseInformation), rec(&e))
		},
		func() C.int {
			return C.go_mqtt_connect_options_set_request_problem_information(out, flag(!o.NoProblemInformation), rec(&e))
		},
		func() C.int {
			return C.go_mqtt_connect_options_set_ping_timeout_ms(out, C.int64_t(pingTimeout), rec(&e))
		},
		func() C.int {
			return C.go_mqtt_connect_options_set_write_timeout_ms(out, C.int64_t(writeTimeout), rec(&e))
		},
	}
	if o.ConnectTimeout != 0 {
		steps = append(steps, func() C.int {
			return C.go_mqtt_connect_options_set_connect_timeout_ms(out, C.uint64_t(connectTimeout), rec(&e))
		})
	}
	if o.Password != nil {
		steps = append(steps, func() C.int {
			return C.go_mqtt_connect_options_set_password(out, bytesIn(o.Password), C.size_t(len(o.Password)), rec(&e))
		})
	}
	if o.AuthenticationData != nil {
		steps = append(steps, func() C.int {
			return C.go_mqtt_connect_options_set_authentication_data(out, bytesIn(o.AuthenticationData), C.size_t(len(o.AuthenticationData)), rec(&e))
		})
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			return err
		}
	}
	if err := withOptString("UserName", o.UserName, func(s *C.char) C.int {
		return C.go_mqtt_connect_options_set_user_name(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	if err := withOptString("AuthenticationMethod", o.AuthenticationMethod, func(s *C.char) C.int {
		return C.go_mqtt_connect_options_set_authentication_method(out, s, rec(&e))
	}, &e); err != nil {
		return err
	}
	for _, p := range o.UserProperties {
		if err := withPair(p, func(k, v *C.char) C.int {
			return C.go_mqtt_connect_options_add_user_property(out, k, v, rec(&e))
		}, &e); err != nil {
			return err
		}
	}
	if o.Will != nil {
		will, err := o.Will.build()
		if err != nil {
			return err
		}
		rc := C.go_mqtt_connect_options_set_will(out, will, rec(&e))
		C.weida_mqtt_will_drop(will)
		if err := check(rc, &e); err != nil {
			return err
		}
	}
	if o.TLS != nil {
		b, err := lib.BuildTLSClient(o.TLS, &tlsFuncs)
		if err != nil {
			return err
		}
		rc := C.go_mqtt_connect_options_set_tls(out, (*C.weida_mqtt_tls_client)(b), rec(&e))
		tlsFuncs.Drop(b)
		if err := check(rc, &e); err != nil {
			return err
		}
	}
	limits, err := o.limits()
	if err != nil {
		return err
	}
	rc := C.go_mqtt_connect_options_set_limits(out, limits, rec(&e))
	C.weida_mqtt_limits_drop(limits)
	return check(rc, &e)
}

// limits is the Limits of the options as a C handle the caller drops;
// nil options are the library's defaults.
func (o *ConnectOptions) limits() (*C.weida_mqtt_limits, error) {
	var out *C.weida_mqtt_limits
	var e internal.Record
	if err := check(C.go_mqtt_limits_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if o == nil {
		return out, nil
	}
	var steps []func() C.int
	if o.ReceiveMaximum != 0 {
		steps = append(steps, func() C.int {
			return C.go_mqtt_limits_set_receive_maximum(out, C.uint16_t(o.ReceiveMaximum), rec(&e))
		})
	}
	if o.MaximumPacketSize != 0 {
		steps = append(steps, func() C.int {
			return C.go_mqtt_limits_set_maximum_packet_size(out, C.uint32_t(o.MaximumPacketSize), rec(&e))
		})
	}
	if o.TopicAliasMaximum != 0 {
		steps = append(steps, func() C.int {
			return C.go_mqtt_limits_set_topic_alias_maximum(out, C.uint16_t(o.TopicAliasMaximum), rec(&e))
		})
	}
	counts := []struct {
		v   uint64
		set func(C.uint64_t) C.int
	}{
		{o.MaxSubscriptionIDs, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_subscription_identifiers(out, v, rec(&e)) }},
		{o.IncomingQueue, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_incoming_queue(out, v, rec(&e)) }},
		{o.MaxUserProperties, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_user_properties(out, v, rec(&e)) }},
		{o.IncomingQueueBytes, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_incoming_queue_bytes(out, v, rec(&e)) }},
		{o.MaxInflight, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_inflight(out, v, rec(&e)) }},
		{o.MaxInflightBytes, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_inflight_bytes(out, v, rec(&e)) }},
		{o.MaxAliasBytes, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_alias_bytes(out, v, rec(&e)) }},
		{o.MaxAddresses, func(v C.uint64_t) C.int { return C.go_mqtt_limits_set_max_addresses(out, v, rec(&e)) }},
	}
	for _, c := range counts {
		if c.v != 0 {
			steps = append(steps, func() C.int { return c.set(C.uint64_t(c.v)) })
		}
	}
	for _, step := range steps {
		if err := check(step(), &e); err != nil {
			C.weida_mqtt_limits_drop(out)
			return nil, err
		}
	}
	return out, nil
}

// defaultMillis is millis, -1 (the ABI's none: the library's default) for
// 0.
func defaultMillis(name string, d time.Duration) (int64, error) {
	if d == 0 {
		return -1, nil
	}
	return millis(name, d)
}
