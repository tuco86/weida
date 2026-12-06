package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"fmt"
	"slices"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Scope is where libzmq sets an option: zmq_setsockopt or zmq_ctx_set.
type Scope int

const (
	ScopeSocket  Scope = C.WEIDA_ZMQ_SCOPE_SOCKET
	ScopeContext Scope = C.WEIDA_ZMQ_SCOPE_CONTEXT
)

func (s Scope) String() string {
	if s == ScopeContext {
		return "context"
	}
	return "socket"
}

// Refusal is which of five reasons a refused option row is refused for.
type Refusal int

const (
	RefusalNoTransport    Refusal = C.WEIDA_ZMQ_REFUSAL_NO_TRANSPORT
	RefusalDraftOnly      Refusal = C.WEIDA_ZMQ_REFUSAL_DRAFT_ONLY
	RefusalZapInstead     Refusal = C.WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD
	RefusalRuntimeInstead Refusal = C.WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD
	RefusalAbsent         Refusal = C.WEIDA_ZMQ_REFUSAL_ABSENT
)

// String is the reason as the Python package's short tag: "no transport",
// "draft only", "deprecated in favour of ZAP", "replaced by a weida-runtime
// construct" or "absent".
func (r Refusal) String() string {
	switch r {
	case RefusalNoTransport:
		return "no transport"
	case RefusalDraftOnly:
		return "draft only"
	case RefusalZapInstead:
		return "deprecated in favour of ZAP"
	case RefusalRuntimeInstead:
		return "replaced by a weida-runtime construct"
	case RefusalAbsent:
		return "absent"
	}
	return fmt.Sprintf("Refusal(%d)", int(r))
}

// Option is one row of libzmq's option table and what this library does
// with it: honoured under a binding, or refused for one of five reasons.
// Nothing is silently ignored.
type Option struct {
	// Name is libzmq's own name, "ZMQ_SNDHWM" and the like.
	Name string
	// Scope is zmq_setsockopt's or zmq_ctx_set's.
	Scope Scope
	// Honoured reports whether the library implements the option.
	Honoured bool
	// Binding is what an honoured option is bound to here, in the library's
	// words; "" for a refused one.
	Binding string
	// Reason is why a refused option is refused; meaningless for an
	// honoured one.
	Reason Refusal
	// Refusal is the whole refusal in words, what setting the option
	// answers; "" for an honoured one.
	Refusal string
}

func (o Option) String() string {
	if o.Honoured {
		return fmt.Sprintf("zmq.Option(%s honoured: %s)", o.Name, o.Binding)
	}
	return fmt.Sprintf("zmq.Option(%s refused: %s)", o.Name, o.Refusal)
}

// optionTable is every row, in the library's order, read once.
var optionTable, optionByName = readOptions()

func readOptions() ([]Option, map[string]Option) {
	rows := internal.List(C.weida_zmq_option_count(), func(i C.size_t) Option {
		var n C.size_t
		name := C.weida_zmq_option_name(i, &n)
		row := Option{
			Name:     internal.String(name, n),
			Scope:    Scope(C.weida_zmq_option_scope(i)),
			Honoured: C.weida_zmq_option_honoured(i) == 1,
		}
		if row.Honoured {
			binding := C.weida_zmq_option_binding(i, &n)
			row.Binding = internal.String(binding, n)
		} else {
			row.Reason = Refusal(C.weida_zmq_option_refusal_kind(i))
			refusal := C.weida_zmq_option_refusal(i, &n)
			row.Refusal = internal.String(refusal, n)
		}
		return row
	})
	byName := make(map[string]Option, len(rows))
	for _, row := range rows {
		byName[row.Name] = row
	}
	return rows, byName
}

// Options is every row of the option table, in the library's order: every
// zmq_setsockopt and zmq_ctx_set option libzmq 4.3.5 accepts.
func Options() []Option { return slices.Clone(optionTable) }

// LookupOption is the row of libzmq's option name, false for a name the
// table does not have, which includes libzmq's read-only options (they are
// not set in libzmq either).
func LookupOption(name string) (Option, bool) {
	row, ok := optionByName[name]
	return row, ok
}

// SocketOptions is what a socket is made with: values by libzmq's option
// name, in Go's types, and by the name of a ceiling of the library's own:
//
//	zmq.SocketOptions{"ZMQ_RCVTIMEO": 250 * time.Millisecond, "ZMQ_ROUTING_ID": []byte("worker-3")}
//
// A row takes, by its kind: a count (ZMQ_SNDHWM, ZMQ_RCVHWM, ZMQ_MAXMSGSIZE,
// ZMQ_BACKLOG) any Go integer not below 0; a duration (ZMQ_SNDTIMEO,
// ZMQ_RCVTIMEO, ZMQ_RECONNECT_IVL, ZMQ_RECONNECT_IVL_MAX, ZMQ_HANDSHAKE_IVL,
// ZMQ_CONNECT_TIMEOUT, ZMQ_HEARTBEAT_*) a time.Duration not below 0, rounded
// to whole milliseconds, or nil for libzmq's sentinel ("none": -1 for the
// timeouts and the reconnect interval, 0 for the rest); a flag (ZMQ_IMMEDIATE,
// ZMQ_ROUTER_*, ZMQ_PROBE_ROUTER, ZMQ_REQ_*, ZMQ_XPUB_VERBOSE, _VERBOSER,
// _MANUAL, ZMQ_PLAIN_SERVER, ZMQ_CURVE_SERVER, ZMQ_ZAP_ENFORCE_DOMAIN) a bool;
// ZMQ_TCP_KEEPALIVE nil or -1 (the OS's), false or 0, true or 1;
// ZMQ_TCP_KEEPALIVE_IDLE and _INTVL whole seconds as a time.Duration, nil for
// the OS's; ZMQ_TCP_KEEPALIVE_CNT a count, nil for the OS's; octets
// (ZMQ_ROUTING_ID, ZMQ_IDENTITY, ZMQ_XPUB_WELCOME_MSG, ZMQ_CURVE_PUBLICKEY,
// _SECRETKEY, _SERVERKEY) a []byte, a string (a key's Z85), a RoutingID or a
// CurveKey; text (ZMQ_PLAIN_USERNAME, ZMQ_PLAIN_PASSWORD, ZMQ_ZAP_DOMAIN) a
// string; ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE a prefix ([]byte or string) or
// several ([][]byte), applied once the socket exists, every subscription
// before every cancellation, and refused for a socket type that does not
// subscribe.
//
// The library's own ceilings, which libzmq does not have, go by the name of
// their field: "max_message_frames", "max_subscriptions",
// "max_subscription_bytes", "max_peers", "max_resolved_addresses",
// "outgoing_max_bytes" and "incoming_max_bytes" (counts),
// "subscription_form" (a SubscriptionForm) and
// "router_bind_identity_to_user" (a bool).
//
// Every value is honoured or refused, never ignored, and refused where the
// socket is made (or by Validate) with ErrInvalidValue naming the reason: a
// refused row with the table's own words, a context option, a name neither
// libzmq nor the library has, a value the row cannot take, an option that
// means nothing for the socket type. The map is read, never kept: a socket
// takes a copy, and the same map may make more sockets.
type SocketOptions map[string]any

// SubscriptionForm is how a subscribing socket sends its subscriptions
// upstream ("subscription_form").
type SubscriptionForm int

const (
	// SubscriptionCommands: the ZMTP 3.x SUBSCRIBE and CANCEL commands, the
	// default.
	SubscriptionCommands SubscriptionForm = C.WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS
	// SubscriptionLegacyMessage: ZMTP 2.0's one-frame message, which a 3.0
	// peer reads.
	SubscriptionLegacyMessage SubscriptionForm = C.WEIDA_ZMQ_SUBSCRIPTION_FORM_LEGACY_MESSAGE
)

// Validate builds the options as making a socket does and runs the
// library's validation of them (weida_zmq_socket_options_validate), so a
// refusal is known before any socket exists; what depends on the socket type
// is judged where the socket is made.
func (o SocketOptions) Validate() error {
	built, _, err := o.build()
	if err != nil {
		return err
	}
	defer dropOptions(built)
	var e internal.Record
	return check(C.go_zmq_socket_options_validate(built, rec(&e)), &e)
}

// dropOptions releases built options; nil does nothing.
func dropOptions(o *C.weida_zmq_socket_options) { C.weida_zmq_socket_options_drop(o) }

// subscription is one ZMQ_SUBSCRIBE or ZMQ_UNSUBSCRIBE of the options.
type subscription struct {
	prefix []byte
	add    bool
}

// The library's own fields, set by their typed setters.
var libraryCounts = map[string]func(*C.weida_zmq_socket_options, C.uint64_t, *C.weida_go_error) C.int{
	"max_message_frames": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_max_message_frames(o, v, e)
	},
	"max_subscriptions": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_max_subscriptions(o, v, e)
	},
	"max_subscription_bytes": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_max_subscription_bytes(o, v, e)
	},
	"max_peers": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_max_peers(o, v, e)
	},
	"max_resolved_addresses": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_max_resolved_addresses(o, v, e)
	},
	"outgoing_max_bytes": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_outgoing_max_bytes(o, v, e)
	},
	"incoming_max_bytes": func(o *C.weida_zmq_socket_options, v C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_socket_options_set_incoming_max_bytes(o, v, e)
	},
}

// The honoured socket rows set as numbers, by how their value converts.
var (
	countRows = []string{"ZMQ_SNDHWM", "ZMQ_RCVHWM", "ZMQ_MAXMSGSIZE", "ZMQ_BACKLOG"}
	// Durations whose sentinel ("none") is -1 and 0.
	durationNegRows  = []string{"ZMQ_SNDTIMEO", "ZMQ_RCVTIMEO", "ZMQ_RECONNECT_IVL"}
	durationZeroRows = []string{"ZMQ_RECONNECT_IVL_MAX", "ZMQ_HANDSHAKE_IVL", "ZMQ_CONNECT_TIMEOUT",
		"ZMQ_HEARTBEAT_IVL", "ZMQ_HEARTBEAT_TIMEOUT", "ZMQ_HEARTBEAT_TTL"}
	flagRows = []string{"ZMQ_IMMEDIATE", "ZMQ_ROUTER_MANDATORY", "ZMQ_ROUTER_HANDOVER", "ZMQ_PROBE_ROUTER",
		"ZMQ_REQ_CORRELATE", "ZMQ_REQ_RELAXED", "ZMQ_XPUB_VERBOSE", "ZMQ_XPUB_VERBOSER", "ZMQ_XPUB_MANUAL",
		"ZMQ_PLAIN_SERVER", "ZMQ_CURVE_SERVER", "ZMQ_ZAP_ENFORCE_DOMAIN"}
	octetRows = []string{"ZMQ_ROUTING_ID", "ZMQ_IDENTITY", "ZMQ_XPUB_WELCOME_MSG",
		"ZMQ_CURVE_PUBLICKEY", "ZMQ_CURVE_SECRETKEY", "ZMQ_CURVE_SERVERKEY"}
	textRows = []string{"ZMQ_PLAIN_USERNAME", "ZMQ_PLAIN_PASSWORD", "ZMQ_ZAP_DOMAIN"}
)

// build makes the C options of o and collects its subscriptions, refusing
// what the library would not honour. The caller drops the options.
func (o SocketOptions) build() (*C.weida_zmq_socket_options, []subscription, error) {
	var out *C.weida_zmq_socket_options
	var e internal.Record
	if err := check(C.go_zmq_socket_options_new(&out, rec(&e)), &e); err != nil {
		return nil, nil, err
	}
	var subs []subscription
	// In order of name, so that the first refusal is always the same one.
	names := make([]string, 0, len(o))
	for name := range o {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		got, err := setSocketOption(out, name, o[name])
		if err != nil {
			C.weida_zmq_socket_options_drop(out)
			return nil, nil, err
		}
		subs = append(subs, got...)
	}
	// Every subscription before every cancellation of the same options.
	slices.SortStableFunc(subs, func(a, b subscription) int {
		switch {
		case a.add == b.add:
			return 0
		case a.add:
			return -1
		}
		return 1
	})
	return out, subs, nil
}

// setSocketOption sets one entry of SocketOptions on out, or returns the
// subscriptions it is.
func setSocketOption(out *C.weida_zmq_socket_options, name string, value any) ([]subscription, error) {
	var e internal.Record
	if set, ok := libraryCounts[name]; ok {
		n, err := count(name, value)
		if err != nil {
			return nil, err
		}
		return nil, check(set(out, C.uint64_t(n), rec(&e)), &e)
	}
	switch name {
	case "subscription_form":
		form, ok := value.(SubscriptionForm)
		if !ok {
			return nil, refused("%s takes a SubscriptionForm, not %T", name, value)
		}
		return nil, check(C.go_zmq_socket_options_set_subscription_form(out, C.int(form), rec(&e)), &e)
	case "router_bind_identity_to_user":
		b, ok := value.(bool)
		if !ok {
			return nil, refused("%s takes a bool, not %T", name, value)
		}
		return nil, check(C.go_zmq_socket_options_set_router_bind_identity_to_user(out, cBool(b), rec(&e)), &e)
	}
	row, err := verdict(name, ScopeSocket)
	if err != nil {
		return nil, err
	}
	switch {
	case row.Name == "ZMQ_SUBSCRIBE" || row.Name == "ZMQ_UNSUBSCRIBE":
		prefixes, err := prefixesOf(row.Name, value)
		if err != nil {
			return nil, err
		}
		subs := make([]subscription, len(prefixes))
		for i, p := range prefixes {
			subs[i] = subscription{p, row.Name == "ZMQ_SUBSCRIBE"}
		}
		return subs, nil
	case slices.Contains(octetRows, row.Name) || slices.Contains(textRows, row.Name):
		data, err := octetsOf(row.Name, value)
		if err != nil {
			return nil, err
		}
		return nil, setBytes(out, row.Name, data)
	}
	n, err := numberOf(row.Name, value)
	if err != nil {
		return nil, err
	}
	cname, err := cString("name", row.Name)
	if err != nil {
		return nil, err
	}
	defer internal.Free(cname)
	return nil, check(C.go_zmq_socket_options_set(out, cname, C.int64_t(n), rec(&e)), &e)
}

// verdict is the row of name for the scope, refusing a name the table does
// not have, a refused row (with the library's own words) and a row of the
// other scope (ZMQ_LINGER is the context's here: the close budget spans a
// context's shutdown, which is what it bounds).
func verdict(name string, scope Scope) (Option, error) {
	row, ok := optionByName[name]
	if !ok {
		return Option{}, refused("%s is not an option this library records; zmq.Options() is the whole table, "+
			"and libzmq's read-only options are not in it because they are not set", name)
	}
	if !row.Honoured {
		return Option{}, refusal(name)
	}
	home := row.Scope
	if row.Name == "ZMQ_LINGER" {
		home = ScopeContext
	}
	if home != scope {
		if home == ScopeContext {
			return Option{}, refused("%s is a context option here; set it in ContextOptions and pass that to NewContext", name)
		}
		return Option{}, refused("%s is a socket option; set it in SocketOptions and pass that to the socket's constructor", name)
	}
	return row, nil
}

// refusal is the library's own refusal of a refused row: what setting it
// answers, which names the option and the reason.
func refusal(name string) error {
	var o *C.weida_zmq_socket_options
	var e internal.Record
	if err := check(C.go_zmq_socket_options_new(&o, rec(&e)), &e); err != nil {
		return err
	}
	defer C.weida_zmq_socket_options_drop(o)
	cname, err := cString("name", name)
	if err != nil {
		return err
	}
	defer internal.Free(cname)
	if err := check(C.go_zmq_socket_options_set(o, cname, 1, rec(&e)), &e); err != nil {
		return err
	}
	return refused("%s is refused", name) // a refused row never succeeds
}

// numberOf is the value of a number row in libzmq's unit.
func numberOf(name string, value any) (int64, error) {
	switch {
	case slices.Contains(countRows, name):
		return count(name, value)
	case slices.Contains(durationNegRows, name):
		return duration(name, value, -1)
	case slices.Contains(durationZeroRows, name):
		return duration(name, value, 0)
	case slices.Contains(flagRows, name):
		b, ok := value.(bool)
		if !ok {
			return 0, refused("%s takes a bool, not %T", name, value)
		}
		return int64(cBool(b)), nil
	case name == "ZMQ_TCP_KEEPALIVE":
		switch v := value.(type) {
		case nil:
			return -1, nil
		case bool:
			return int64(cBool(v)), nil
		}
		if n, ok := integer(value); ok && n >= -1 && n <= 1 {
			return n, nil
		}
		return 0, refused("%s takes nil or -1, false or 0, true or 1", name)
	case name == "ZMQ_TCP_KEEPALIVE_IDLE" || name == "ZMQ_TCP_KEEPALIVE_INTVL":
		if value == nil {
			return -1, nil
		}
		d, ok := value.(time.Duration)
		if !ok || d < 0 || d%time.Second != 0 {
			return 0, refused("%s takes whole seconds as a time.Duration, or nil, not %v", name, value)
		}
		return int64(d / time.Second), nil
	case name == "ZMQ_TCP_KEEPALIVE_CNT":
		if value == nil {
			return -1, nil
		}
		return count(name, value)
	}
	return 0, refused("%s is honoured by this library but not through SocketOptions; "+
		"zmq.LookupOption(%q).Binding names where it lives", name, name)
}

// count is a count: any Go integer not below 0.
func count(name string, value any) (int64, error) {
	n, ok := integer(value)
	if !ok || n < 0 {
		return 0, refused("%s takes a non-negative whole number, not %v", name, value)
	}
	return n, nil
}

// integer is value as an int64 when it is a Go integer that fits.
func integer(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		return int64(v), uint64(v) <= 1<<63-1
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		return int64(v), v <= 1<<63-1
	}
	return 0, false
}

// duration is a time.Duration in whole milliseconds, nil the row's
// sentinel.
func duration(name string, value any, none int64) (int64, error) {
	if value == nil {
		return none, nil
	}
	d, ok := value.(time.Duration)
	if !ok || d < 0 {
		return 0, refused("%s takes a time.Duration not below 0, or nil, not %v", name, value)
	}
	return internal.Millis(lib, name, d)
}

// octetsOf is the value of an octet or text row.
func octetsOf(name string, value any) ([]byte, error) {
	if slices.Contains(textRows, name) {
		s, ok := value.(string)
		if !ok {
			return nil, refused("%s takes a string, not %T", name, value)
		}
		return []byte(s), nil
	}
	switch v := value.(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	case CurveKey:
		return v.octets[:], nil
	case RoutingID:
		return []byte(v.id), nil
	}
	return nil, refused("%s takes octets ([]byte, string, CurveKey or RoutingID), not %T", name, value)
}

// prefixesOf is the value of ZMQ_SUBSCRIBE or ZMQ_UNSUBSCRIBE.
func prefixesOf(name string, value any) ([][]byte, error) {
	switch v := value.(type) {
	case []byte:
		return [][]byte{v}, nil
	case string:
		return [][]byte{[]byte(v)}, nil
	case [][]byte:
		return v, nil
	}
	return nil, refused("%s takes a prefix ([]byte or string) or several ([][]byte), not %T", name, value)
}

func setBytes(out *C.weida_zmq_socket_options, name string, value []byte) error {
	cname, err := cString("name", name)
	if err != nil {
		return err
	}
	defer internal.Free(cname)
	// nil is none (NULL, 0); an empty value is a non-NULL pointer and 0.
	data, n := bytesArg(value)
	var e internal.Record
	return check(C.go_zmq_socket_options_set_bytes(out, cname, data, n, rec(&e)), &e)
}

func cBool(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// ContextOptions is what a context is made with: ZMQ_MAX_SOCKETS (a count;
// DefaultMaxSockets by default), ZMQ_LINGER (the close budget: how long a
// shutdown waits for the sockets still open, a time.Duration; finite here,
// DefaultCloseBudget by default, so nil, libzmq's "wait forever", is
// refused) and "worker_threads" (the reactor's threads, a count; one by
// default), which replaces the refused ZMQ_IO_THREADS. Every other name is
// refused, with the table's words for a refused row and the place it goes
// for a socket option.
type ContextOptions map[string]any

func (o ContextOptions) build() (*C.weida_zmq_context_config, error) {
	if len(o) == 0 {
		return nil, nil
	}
	var config *C.weida_zmq_context_config
	var e internal.Record
	if err := check(C.go_zmq_context_config_new(&config, rec(&e)), &e); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(o))
	for name := range o {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if err := setContextOption(config, name, o[name]); err != nil {
			C.weida_zmq_context_config_drop(config)
			return nil, err
		}
	}
	return config, nil
}

func setContextOption(config *C.weida_zmq_context_config, name string, value any) error {
	var e internal.Record
	if name == "worker_threads" {
		n, err := count(name, value)
		if err != nil {
			return err
		}
		return check(C.go_zmq_context_config_set_worker_threads(config, C.uint64_t(n), rec(&e)), &e)
	}
	row, err := verdict(name, ScopeContext)
	if err != nil {
		return err
	}
	switch row.Name {
	case "ZMQ_MAX_SOCKETS":
		n, err := count(name, value)
		if err != nil {
			return err
		}
		return check(C.go_zmq_context_config_set_max_sockets(config, C.uint64_t(n), rec(&e)), &e)
	case "ZMQ_LINGER":
		d, ok := value.(time.Duration)
		if value == nil {
			return refused("ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this library " +
				"deliberately changed, so nil is not a value it takes")
		}
		if !ok || d < 0 {
			return refused("ZMQ_LINGER takes a time.Duration not below 0, not %v", value)
		}
		ms, err := internal.Millis(lib, name, d)
		if err != nil {
			return err
		}
		return check(C.go_zmq_context_config_set_close_budget_ms(config, C.uint64_t(ms), rec(&e)), &e)
	}
	return refused("%s is honoured by this library but not through ContextOptions; "+
		"zmq.LookupOption(%q).Binding names where it lives", name, name)
}
