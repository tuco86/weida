package zmq

// The unit tier: the option table, every row honoured or refused and never
// ignored (the Python package's tests/unit/test_option_table.py). Sockets
// are made, none binds or connects.

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// honouredSocketValues is one value per honoured socket row, in the type
// that row takes: a row the walk below finds without one fails it, which
// keeps the conversion of SocketOptions in step with the library.
var honouredSocketValues = map[string]any{
	"ZMQ_SNDHWM":              500,
	"ZMQ_RCVHWM":              500,
	"ZMQ_MAXMSGSIZE":          4096,
	"ZMQ_SNDTIMEO":            250 * time.Millisecond,
	"ZMQ_RCVTIMEO":            250 * time.Millisecond,
	"ZMQ_RECONNECT_IVL":       100 * time.Millisecond,
	"ZMQ_RECONNECT_IVL_MAX":   time.Second,
	"ZMQ_HANDSHAKE_IVL":       5 * time.Second,
	"ZMQ_CONNECT_TIMEOUT":     2 * time.Second,
	"ZMQ_HEARTBEAT_IVL":       time.Second,
	"ZMQ_HEARTBEAT_TIMEOUT":   3 * time.Second,
	"ZMQ_HEARTBEAT_TTL":       4 * time.Second,
	"ZMQ_TCP_KEEPALIVE":       true,
	"ZMQ_TCP_KEEPALIVE_IDLE":  60 * time.Second,
	"ZMQ_TCP_KEEPALIVE_INTVL": 10 * time.Second,
	"ZMQ_TCP_KEEPALIVE_CNT":   5,
	"ZMQ_IMMEDIATE":           true,
	"ZMQ_BACKLOG":             42,
	"ZMQ_ROUTING_ID":          []byte("worker-3"),
	"ZMQ_IDENTITY":            []byte("worker-3"),
	"ZMQ_ROUTER_MANDATORY":    true,
	"ZMQ_ROUTER_HANDOVER":     true,
	"ZMQ_PROBE_ROUTER":        true,
	"ZMQ_REQ_CORRELATE":       true,
	"ZMQ_REQ_RELAXED":         false,
	"ZMQ_SUBSCRIBE":           []byte("topic"),
	"ZMQ_UNSUBSCRIBE":         []byte("topic"),
	"ZMQ_XPUB_VERBOSE":        true,
	"ZMQ_XPUB_VERBOSER":       true,
	"ZMQ_XPUB_MANUAL":         true,
	"ZMQ_XPUB_WELCOME_MSG":    []byte("hello"),
	"ZMQ_PLAIN_SERVER":        true,
	"ZMQ_PLAIN_USERNAME":      "admin",
	"ZMQ_PLAIN_PASSWORD":      "secret",
	"ZMQ_CURVE_SERVER":        true,
	"ZMQ_CURVE_PUBLICKEY":     []byte(strings.Repeat("0", 32)),
	"ZMQ_CURVE_SECRETKEY":     []byte(strings.Repeat("1", 32)),
	"ZMQ_CURVE_SERVERKEY":     []byte(strings.Repeat("2", 32)),
	"ZMQ_ZAP_DOMAIN":          "global",
	"ZMQ_ZAP_ENFORCE_DOMAIN":  true,
}

var honouredContextValues = map[string]any{
	"ZMQ_MAX_SOCKETS": 64,
	"ZMQ_LINGER":      500 * time.Millisecond,
}

var fiveReasons = []Refusal{RefusalNoTransport, RefusalDraftOnly, RefusalZapInstead, RefusalRuntimeInstead, RefusalAbsent}

// contextHome reports whether a row is set on the context here: the
// context's rows and ZMQ_LINGER, which libzmq sets on the socket.
func contextHome(row Option) bool { return row.Scope == ScopeContext || row.Name == "ZMQ_LINGER" }

func TestTheWholeTableIsReachable(t *testing.T) {
	rows := Options()
	if len(rows) != 98 {
		t.Errorf("%d rows, want 98", len(rows))
	}
	for _, row := range rows {
		if got, ok := LookupOption(row.Name); !ok || got != row {
			t.Errorf("LookupOption(%s) = %v, %v", row.Name, got, ok)
		}
		if row.Honoured && (row.Binding == "" || row.Refusal != "") {
			t.Errorf("honoured %v", row)
		}
		if !row.Honoured && (row.Refusal == "" || row.Binding != "" || row.Reason.String() == "") {
			t.Errorf("refused %v", row)
		}
	}
	if _, ok := LookupOption("ZMQ_NOT_AN_OPTION"); ok {
		t.Error("a name libzmq does not have is a row")
	}
	// A read-only libzmq option is not in the table: it is not set.
	if _, ok := LookupOption("ZMQ_LAST_ENDPOINT"); ok {
		t.Error("ZMQ_LAST_ENDPOINT is a row")
	}
}

func TestEveryRowIsHonouredOrRefusedAndNeverIgnored(t *testing.T) {
	// The walk of all 98 rows, each set where it lives.
	seen := map[Refusal]bool{}
	for _, row := range Options() {
		if row.Honoured {
			values := honouredSocketValues
			if contextHome(row) {
				values = honouredContextValues
			}
			value, ok := values[row.Name]
			if !ok {
				t.Errorf("%s is honoured but this test has no value for it", row.Name)
				continue
			}
			if err := set(row, value); err != nil {
				t.Errorf("%s = %v: %v", row.Name, value, err)
			}
			continue
		}
		err := set(row, 1)
		e := failed(t, err)
		if e.Kind != KindEINVAL || !strings.Contains(e.Message, row.Name) {
			t.Errorf("%s: %v, want EINVAL naming it", row.Name, err)
		}
		seen[row.Reason] = true
	}
	for _, reason := range fiveReasons {
		if !seen[reason] {
			t.Errorf("no row is refused as %v", reason)
		}
	}
}

// set sets one row where it lives: on a context, or on socket options, as
// building them does, field by field; what depends on another field is
// judged where a socket is made (Validate).
func set(row Option, value any) error {
	if !contextHome(row) {
		return built(SocketOptions{row.Name: value})
	}
	c, err := NewContext(ContextOptions{row.Name: value})
	if c != nil {
		c.Close()
	}
	return err
}

// built builds options as a socket's constructor does, setting each.
func built(o SocketOptions) error {
	options, _, err := o.build()
	dropOptions(options)
	return err
}

func TestOneRowOfEachRefusalReasonNamesItsReason(t *testing.T) {
	for name, reason := range map[string]string{
		"ZMQ_TOS":              "absent",
		"ZMQ_WSS_TRUST_SYSTEM": "no transport",
		"ZMQ_ROUTER_NOTIFY":    "draft only",
		"ZMQ_IPC_FILTER_UID":   "deprecated in favour of ZAP",
		"ZMQ_IO_THREADS":       "replaced by a weida-runtime construct",
	} {
		row, ok := LookupOption(name)
		if !ok || row.Reason.String() != reason {
			t.Errorf("%s: %v, want refused as %s", name, row, reason)
			continue
		}
		var err error
		if row.Scope == ScopeSocket {
			err = SocketOptions{name: 1}.Validate()
		} else {
			_, err = NewContext(ContextOptions{name: 1})
		}
		if e := failed(t, err); e.Kind != KindEINVAL || e.Errno != "EINVAL" || !strings.Contains(e.Message, name) {
			t.Errorf("%s: %#v", name, e)
		}
	}
}

func TestTheTwoDeliberateDefaultChangesAreReadableAsSuch(t *testing.T) {
	// ZMQ_LINGER: libzmq's default is -1, infinite; here it is finite, and
	// the row says so in the binding it names.
	linger, _ := LookupOption("ZMQ_LINGER")
	if !linger.Honoured || !strings.Contains(linger.Binding, "finite") || !strings.Contains(linger.Binding, "close_budget") {
		t.Errorf("%v", linger)
	}
	if DefaultCloseBudget != time.Second || newContext(t, nil).CloseBudget() != DefaultCloseBudget {
		t.Errorf("the close budget is not one second by default")
	}
	// ZMQ_MAXMSGSIZE: libzmq's default is -1, no limit; here it is a number.
	maxmsgsize, _ := LookupOption("ZMQ_MAXMSGSIZE")
	if !maxmsgsize.Honoured || !strings.Contains(maxmsgsize.Binding, "bounded by default") || DefaultMaxMessageSize != 1<<20 {
		t.Errorf("%v", maxmsgsize)
	}
	// Neither is a silence: both are set through the table.
	if err := (SocketOptions{"ZMQ_MAXMSGSIZE": 8 << 20}).Validate(); err != nil {
		t.Error(err)
	}
	if c := newContext(t, ContextOptions{"ZMQ_LINGER": 30 * time.Second}); c.CloseBudget() != 30*time.Second {
		t.Errorf("a close budget of 30 s reads back as %v", c.CloseBudget())
	}
	// libzmq's "wait forever" is the value this library refuses to have.
	if _, err := NewContext(ContextOptions{"ZMQ_LINGER": nil}); !errors.Is(err, ErrInvalidValue) ||
		!strings.Contains(err.Error(), "finite") {
		t.Errorf("ZMQ_LINGER nil: %v", err)
	}
}

func TestAnOptionOfTheOtherScopeSaysWhereItLives(t *testing.T) {
	if err := (SocketOptions{"ZMQ_MAX_SOCKETS": 10}).Validate(); !strings.Contains(err.Error(), "ContextOptions") {
		t.Errorf("a context option on a socket: %v", err)
	}
	if _, err := NewContext(ContextOptions{"ZMQ_SNDHWM": 10}); !strings.Contains(err.Error(), "SocketOptions") {
		t.Errorf("a socket option on a context: %v", err)
	}
}

func TestAValueTheOptionCannotTakeIsRefusedWhereItIsGiven(t *testing.T) {
	for name, value := range map[string]any{
		"ZMQ_SNDHWM":             "many",
		"ZMQ_RCVHWM":             -1,
		"ZMQ_IMMEDIATE":          "yes",
		"ZMQ_RCVTIMEO":           -time.Second,
		"ZMQ_SNDTIMEO":           250, // a duration is a time.Duration, not a number of some unit
		"ZMQ_ROUTING_ID":         []byte{},
		"ZMQ_CURVE_PUBLICKEY":    []byte("too short"),
		"ZMQ_PLAIN_USERNAME":     []byte("admin"),
		"ZMQ_TCP_KEEPALIVE_IDLE": 1500 * time.Millisecond,
		"ZMQ_SUBSCRIBE":          42,
		"ZMQ_NOT_AN_OPTION":      1,
		"max_peers":              -1,
		"subscription_form":      "commands",
	} {
		err := (SocketOptions{name: value}).Validate()
		if e := failed(t, err); e.Kind != KindEINVAL {
			t.Errorf("%s = %v: %v", name, value, err)
		}
	}
	// The library's own ceilings are set by their field's name.
	if err := built(SocketOptions{"max_peers": 3, "max_message_frames": 8, "subscription_form": SubscriptionLegacyMessage,
		"router_bind_identity_to_user": true, "incoming_max_bytes": uint64(1 << 20)}); err != nil {
		t.Error(err)
	}
	// Validate judges the fields together, as making a socket does: the
	// binding of an identity to a user id needs a ZAP handler to ask.
	if err := (SocketOptions{"router_bind_identity_to_user": true}).Validate(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("router_bind_identity_to_user without a handler: %v", err)
	}
}

func TestTheContextOptionsAreTheContexts(t *testing.T) {
	c := newContext(t, ContextOptions{"ZMQ_MAX_SOCKETS": 7, "worker_threads": 2, "ZMQ_LINGER": 500 * time.Millisecond})
	if c.MaxSockets() != 7 || c.WorkerThreads() != 2 || c.CloseBudget() != 500*time.Millisecond {
		t.Errorf("%v: %d workers, budget %v", c, c.WorkerThreads(), c.CloseBudget())
	}
	if _, err := NewContext(ContextOptions{"ZMQ_IO_THREADS": 2}); !strings.Contains(err.Error(), "ZMQ_IO_THREADS") {
		t.Errorf("ZMQ_IO_THREADS: %v", err)
	}
}

func TestAKeepaliveTuningOptionWithoutTheKeepaliveIsRefusedAtConstruction(t *testing.T) {
	// libzmq ignores _IDLE, _INTVL and _CNT unless ZMQ_TCP_KEEPALIVE is 1;
	// this library refuses the combination where the socket is made.
	c := newContext(t, nil)
	options := SocketOptions{"ZMQ_TCP_KEEPALIVE_IDLE": 60 * time.Second}
	if _, err := NewPullSocket(c, options); !errors.Is(err, ErrInvalidValue) || !strings.Contains(err.Error(), "ZMQ_TCP_KEEPALIVE") {
		t.Errorf("_IDLE without the keepalive: %v", err)
	}
	options["ZMQ_TCP_KEEPALIVE"] = true
	keep(t, must(NewPullSocket(c, options))(t))
	// The sentinels are libzmq's: nil and -1 leave it to the OS, 0 is off.
	for _, value := range []any{nil, -1, 0, false, 1, true} {
		if err := (SocketOptions{"ZMQ_TCP_KEEPALIVE": value}).Validate(); err != nil {
			t.Errorf("ZMQ_TCP_KEEPALIVE = %v: %v", value, err)
		}
	}
	if err := (SocketOptions{"ZMQ_TCP_KEEPALIVE": 2}).Validate(); !errors.Is(err, ErrInvalidValue) {
		t.Errorf("ZMQ_TCP_KEEPALIVE = 2: %v", err)
	}
}

func TestASubscriptionOptionIsRefusedForASocketThatDoesNotSubscribe(t *testing.T) {
	c := newContext(t, nil)
	if _, err := NewPushSocket(c, SocketOptions{"ZMQ_SUBSCRIBE": []byte("weather.")}); !errors.Is(err, ErrInvalidValue) ||
		!strings.Contains(err.Error(), "ZMQ_SUBSCRIBE") {
		t.Errorf("ZMQ_SUBSCRIBE on a PUSH: %v", err)
	}
	sub := keep(t, must(NewSubSocket(c, SocketOptions{"ZMQ_SUBSCRIBE": [][]byte{[]byte("a"), []byte("b")}, "ZMQ_UNSUBSCRIBE": "a"}))(t))
	held := must(sub.Subscriptions(t.Context()))(t)
	if len(held) != 1 || string(held[0]) != "b" {
		t.Errorf("subscribed to a and b, cancelled a: %q", held)
	}
}
