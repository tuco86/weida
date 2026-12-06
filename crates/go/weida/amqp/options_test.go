package amqp

// The unit tier: what a connect, a begin and an attach refuse where they
// are configured, before any socket is opened, and every option read back
// (the Python package's tests/unit/test_options.py, test_convert.py and
// test_surfaces.py, and BEAM's additions). No socket.

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida"
)

func refused(t *testing.T, o *ConnectOptions) string {
	t.Helper()
	_, err := o.Validate()
	if !errors.Is(err, ErrConfiguration) {
		t.Fatalf("%v, want ErrConfiguration", err)
	}
	return err.Error()
}

func TestAFrameSizeBelowTheMinimumNamesIt(t *testing.T) {
	// 511 is below the 512 both peers MUST accept.
	if msg := refused(t, &ConnectOptions{MaxFrameSize: 511}); !strings.Contains(msg, "MIN-MAX-FRAME-SIZE") {
		t.Error(msg)
	}
}

func TestTwoSASLMechanismsAreRefused(t *testing.T) {
	for _, o := range []*ConnectOptions{
		{SASLAnonymous: true, SASLPlain: &SASLPlain{"x", "y"}},
		{SASLAnonymous: true, SASLExternal: &SASLExternal{}},
		{SASLExternal: &SASLExternal{"a"}, SASLPlain: &SASLPlain{"x", "y"}},
	} {
		if msg := refused(t, o); !strings.Contains(msg, "two different mechanisms") {
			t.Error(msg)
		}
	}
}

func TestADurationTheClockCannotExpressIsRefusedNamingIt(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"HandshakeTimeout": {HandshakeTimeout: -time.Second},
		"CloseBudget":      {CloseBudget: -time.Second},
		"WriteTimeout":     {WriteTimeout: -1},
	} {
		if _, err := o.Validate(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := (&ConnectOptions{HandshakeTimeout: MaxTimeout + time.Second}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("beyond the longest timeout: %v", err)
	}
	if _, err := EncodeMessage(&Message{Body: Data([]byte{}), TTL: ptr(-time.Second)}); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "TTL") {
		t.Errorf("TTL: %v", err)
	}
}

func TestMillisecondsRoundNotTruncate(t *testing.T) {
	s := must((&ConnectOptions{CloseBudget: 1600 * time.Microsecond, WriteTimeout: 1400 * time.Microsecond}).Validate())(t)
	if s.CloseBudget != 2*time.Millisecond || s.WriteTimeout != time.Millisecond {
		t.Errorf("%v %v", s.CloseBudget, s.WriteTimeout)
	}
}

func TestAStringWithANulIsRefusedNamingIt(t *testing.T) {
	for name, err := range map[string]error{
		"ContainerID": func() error { _, err := (&ConnectOptions{ContainerID: "a\x00b"}).Validate(); return err }(),
		"OfferedCapabilities": func() error {
			_, err := (&ConnectOptions{OfferedCapabilities: []string{"a\x00"}}).Validate()
			return err
		}(),
		"Subject": func() error { _, err := EncodeMessage(&Message{Body: Data([]byte{}), Subject: "a\x00b"}); return err }(),
		"name":    func() error { _, err := (*AttachOptions)(nil).Validate("a\x00", Sender, "q"); return err }(),
	} {
		if !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestEmptyBytesAreNotNone(t *testing.T) {
	// R7: none is NULL, empty a pointer with length 0.
	none := sectionsOf(t, &Message{Body: Data([]byte{})}).Properties
	empty := sectionsOf(t, &Message{Body: Data([]byte{}), UserID: []byte{}}).Properties
	if none != nil || empty == nil || empty.UserID == nil || len(empty.UserID) != 0 {
		t.Errorf("none %+v, empty %+v", none, empty)
	}
}

func TestATLSModeOutsideTheSetNamesTheSet(t *testing.T) {
	if msg := refused(t, &ConnectOptions{TLS: &TLS{InsecureSkipVerify: true}, TLSMode: 7}); !strings.Contains(msg, "layered, direct") {
		t.Error(msg)
	}
	if _, err := ParseTLSMode("starttls"); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "layered") {
		t.Error(err)
	}
	if m := must(ParseTLSMode("layered"))(t); m != TLSModeLayered || m.String() != "layered" {
		t.Error(m)
	}
}

func TestTheDefaultsAreTheLibrarys(t *testing.T) {
	if DefaultMaxFrameSize != 131072 || DefaultIdleTimeOut != 60*time.Second || Port != 5672 || SecurePort != 5671 {
		t.Error("the constants")
	}
	s := must((*ConnectOptions)(nil).Validate())(t)
	want := &ConnectionSettings{
		ContainerID: DefaultContainerID, MaxFrameSize: DefaultMaxFrameSize, ChannelMax: DefaultChannelMax,
		MaxSessions: DefaultChannelMax + 1, IdleTimeOut: ptr(DefaultIdleTimeOut), AdvertisedIdleTimeOut: ptr(DefaultIdleTimeOut / 2),
		OfferedCapabilities: []string{}, DesiredCapabilities: []string{}, TLSMode: TLSModeNone,
		HandshakeTimeout: DefaultHandshakeTimeout, CloseBudget: DefaultCloseBudget, WriteTimeout: DefaultWriteTimeout,
		MaxResolvedAddresses: DefaultMaxResolvedAddresses,
	}
	if !reflect.DeepEqual(s, want) {
		t.Errorf("%+v\nwant %+v", s, want)
	}
	if DefaultContainerID != "weida-amqp-go" {
		t.Error("the default container id is this package's")
	}
	if UnmappedChannelCondition() != "amqp:not-allowed" {
		t.Error(UnmappedChannelCondition())
	}
}

func TestTheOptionsReadBackThePasswordNever(t *testing.T) {
	s := must((&ConnectOptions{
		ContainerID: "app", Hostname: "broker.example", MaxFrameSize: 4096, ChannelMax: ptr(uint16(7)),
		IdleTimeOut: 30 * time.Second, OfferedCapabilities: []string{"a"}, DesiredCapabilities: []string{"b", "c"},
		HandshakeTimeout: 5 * time.Second, CloseBudget: 2 * time.Second, WriteTimeout: 3 * time.Second,
		MaxResolvedAddresses: 2, SASLPlain: &SASLPlain{"guest", "s3cret"}, TLSServerName: "broker.example",
		TLS: &TLS{InsecureSkipVerify: true}, TLSMode: TLSModeLayered,
	}).Validate())(t)
	want := &ConnectionSettings{
		ContainerID: "app", Hostname: ptr("broker.example"), MaxFrameSize: 4096, ChannelMax: 7, MaxSessions: 8,
		IdleTimeOut: ptr(30 * time.Second), AdvertisedIdleTimeOut: ptr(15 * time.Second),
		OfferedCapabilities: []string{"a"}, DesiredCapabilities: []string{"b", "c"}, TLSMode: TLSModeLayered, HasTLS: true,
		TLSServerName: ptr("broker.example"), HandshakeTimeout: 5 * time.Second, CloseBudget: 2 * time.Second,
		WriteTimeout: 3 * time.Second, MaxResolvedAddresses: 2, SASLMechanism: "PLAIN", SASLUsername: ptr("guest"),
	}
	if !reflect.DeepEqual(s, want) {
		t.Errorf("%+v\nwant %+v", s, want)
	}
	for _, c := range []struct {
		o         *ConnectOptions
		mechanism string
		authzid   *string
	}{
		{&ConnectOptions{SASLAnonymous: true}, "ANONYMOUS", nil},
		{&ConnectOptions{SASLExternal: &SASLExternal{"alice"}}, "EXTERNAL", ptr("alice")},
	} {
		s := must(c.o.Validate())(t)
		if s.SASLMechanism != c.mechanism || !reflect.DeepEqual(s.SASLAuthzID, c.authzid) || s.SASLUsername != nil {
			t.Errorf("%s: %+v", c.mechanism, s)
		}
	}
}

func TestANegativeIdleTimeOutIsNoneAndAdvertisesNothing(t *testing.T) {
	s := must((&ConnectOptions{IdleTimeOut: -1}).Validate())(t)
	if s.IdleTimeOut != nil || s.AdvertisedIdleTimeOut != nil {
		t.Errorf("%+v", s)
	}
}

func TestTheSessionOptionsReadBackTheDefaultsTheLibrarys(t *testing.T) {
	defaults := must((*SessionOptions)(nil).Settings())(t)
	if !reflect.DeepEqual(defaults, &SessionSettings{DefaultWindow, DefaultWindow, DefaultHandleMax, []string{}, []string{}}) {
		t.Errorf("%+v", defaults)
	}
	set := must((&SessionOptions{IncomingWindow: ptr(uint32(0)), OutgoingWindow: ptr(uint32(9)), HandleMax: ptr(uint32(0)),
		OfferedCapabilities: []string{"o"}, DesiredCapabilities: []string{"d"}}).Settings())(t)
	if !reflect.DeepEqual(set, &SessionSettings{0, 9, 0, []string{"o"}, []string{"d"}}) {
		t.Errorf("zero is a value of its own: %+v", set)
	}
}

func TestTheLinkDefaultsAreValidForBothRoles(t *testing.T) {
	sender := must((*AttachOptions)(nil).Validate("orders", Sender, "/queues/orders"))(t)
	if sender.Name != "orders" || sender.Role != Sender || sender.Target == nil || sender.Target.Address != "/queues/orders" ||
		sender.SndSettleMode != Mixed || sender.RcvSettleMode != First || sender.MaxMessageSize != DefaultMaxMessageSize || sender.Source == nil {
		t.Errorf("%+v", sender)
	}
	receiver := must((*AttachOptions)(nil).Validate("invoices", Receiver, "/queues/invoices"))(t)
	if receiver.Role != Receiver || receiver.Source == nil || receiver.Source.Address != "/queues/invoices" {
		t.Errorf("%+v", receiver)
	}
}

func TestARoleOutsideTheSetIsRefused(t *testing.T) {
	if _, err := (*AttachOptions)(nil).Validate("orders", Role(5), "q"); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "sender, receiver") {
		t.Errorf("%v", err)
	}
	if _, err := ParseRole("both"); !errors.Is(err, ErrConfiguration) {
		t.Error(err)
	}
	if r := must(ParseRole("receiver"))(t); r != Receiver || r.String() != "receiver" {
		t.Error(r)
	}
}

func TestASettleModeOutsideTheSetIsRefusedWithTheNames(t *testing.T) {
	if _, err := (&AttachOptions{SndSettleMode: 9}).Validate("o", Sender, "q"); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "unsettled, settled, mixed") {
		t.Errorf("%v", err)
	}
	if _, err := (&AttachOptions{RcvSettleMode: 9}).Validate("o", Sender, "q"); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "first, second") {
		t.Errorf("%v", err)
	}
	if _, err := ParseSenderSettleMode("sometimes"); !errors.Is(err, ErrConfiguration) {
		t.Error(err)
	}
	if _, err := ParseReceiverSettleMode("third"); !errors.Is(err, ErrConfiguration) {
		t.Error(err)
	}
}

func TestEverySettleModeIsAccepted(t *testing.T) {
	for _, name := range []string{"unsettled", "settled", "mixed"} {
		mode := must(ParseSenderSettleMode(name))(t)
		if s := must((&AttachOptions{SndSettleMode: mode}).Validate("o", Sender, "q"))(t); s.SndSettleMode != mode || mode.String() != name {
			t.Errorf("%s: %v", name, s.SndSettleMode)
		}
	}
	for _, name := range []string{"first", "second"} {
		mode := must(ParseReceiverSettleMode(name))(t)
		if s := must((&AttachOptions{RcvSettleMode: mode}).Validate("o", Receiver, "q"))(t); s.RcvSettleMode != mode || mode.String() != name {
			t.Errorf("%s: %v", name, s.RcvSettleMode)
		}
	}
}

func TestTheTerminusOfThisEndIsNotNamedTwice(t *testing.T) {
	for what, err := range map[string]error{
		"address and target": func() error {
			_, err := (&AttachOptions{Target: &Target{Address: "x"}}).Validate("o", Sender, "q")
			return err
		}(),
		"dynamic and source": func() error {
			_, err := (&AttachOptions{Dynamic: true, Source: &Source{Address: "x"}}).Validate("o", Receiver, "")
			return err
		}(),
	} {
		if !errors.Is(err, ErrInval) {
			t.Errorf("%s: %v", what, err)
		}
	}
}

func TestAWholeTerminusAndTheOtherEnds(t *testing.T) {
	s := must((&AttachOptions{Target: &Target{Address: "q", Durable: DurableConfiguration}, Source: &Source{Address: "other"}}).Validate("o", Sender, ""))(t)
	if s.Target.Address != "q" || s.Target.Durable != DurableConfiguration || s.Source.Address != "other" {
		t.Errorf("%+v %+v", s.Target, s.Source)
	}
	r := must((&AttachOptions{Source: &Source{Dynamic: true}, Target: &Target{Address: "back"}}).Validate("o", Receiver, ""))(t)
	if !r.Source.Dynamic || r.Source.Address != "" || r.Target.Address != "back" {
		t.Errorf("%+v %+v", r.Source, r.Target)
	}
}

func TestTheAddressGoesInTheTerminusOfTheRole(t *testing.T) {
	sender := must((*AttachOptions)(nil).Validate("o", Sender, "q"))(t)
	receiver := must((*AttachOptions)(nil).Validate("o", Receiver, "q"))(t)
	if sender.Target.Address != "q" || sender.Source.Address != "" || receiver.Source.Address != "q" || receiver.Target.Address != "" {
		t.Errorf("sender %+v %+v, receiver %+v %+v", sender.Source, sender.Target, receiver.Source, receiver.Target)
	}
	dynamic := must((&AttachOptions{Dynamic: true}).Validate("o", Receiver, ""))(t)
	if !dynamic.Source.Dynamic || dynamic.Source.Address != "" {
		t.Errorf("%+v", dynamic.Source)
	}
}

func TestTheFurtherOptionsOfAnAttachAreReadBackAsWritten(t *testing.T) {
	s := must((&AttachOptions{MaxMessageSize: -5, InitialDeliveryCount: 9, OfferedCapabilities: []string{"o"}, DesiredCapabilities: []string{"d"}}).Validate("o", Sender, "q"))(t)
	if s.MaxMessageSize != -1 || s.InitialDeliveryCount != 9 || !slices.Equal(s.OfferedCapabilities, []string{"o"}) || !slices.Equal(s.DesiredCapabilities, []string{"d"}) {
		t.Errorf("%+v", s)
	}
	if s := must((&AttachOptions{MaxMessageSize: 1024}).Validate("o", Sender, "q"))(t); s.MaxMessageSize != 1024 {
		t.Errorf("%+v", s)
	}
}

func TestAContextOwnsAReactorAndTheWorkerThreadsAreAtLeastOne(t *testing.T) {
	c := must(NewContext(0))(t)
	if err := c.Close(); err != nil || c.Close() != nil {
		t.Error("Close twice")
	}
	if _, err := NewContext(-1); !errors.Is(err, ErrInval) {
		t.Error(err)
	}
	if _, err := Connect(context.Background(), "127.0.0.1", 1, &ConnectOptions{WorkerThreads: -1}); !errors.Is(err, ErrInval) {
		t.Error(err)
	}
}

func TestAClosedContextRefusesAConnectWithClosed(t *testing.T) {
	c := must(NewContext(1))(t)
	c.Close()
	if _, err := c.Connect(context.Background(), "127.0.0.1", 1, nil); !errors.Is(err, ErrClosed) || !errors.Is(err, KindHandleClosed) {
		t.Error(err)
	}
}

func TestAConnectRefusesWhatItCannotSendBeforeItStarts(t *testing.T) {
	// Refused before any socket is opened, so the port is never dialled.
	for _, o := range []*ConnectOptions{
		{MaxFrameSize: 511},
		{SASLAnonymous: true, SASLPlain: &SASLPlain{"x", "y"}},
	} {
		if _, err := Connect(context.Background(), "127.0.0.1", 9, o); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%+v: %v", o, err)
		}
	}
	if _, err := Connect(context.Background(), "127.0.0.1\x00", 9, nil); !errors.Is(err, ErrInval) {
		t.Error(err)
	}
}

func TestTheLibraryIsTheVersionWeidaReports(t *testing.T) {
	if Version() != weida.Version() || Version() == "" {
		t.Errorf("%q, weida %q", Version(), weida.Version())
	}
}
