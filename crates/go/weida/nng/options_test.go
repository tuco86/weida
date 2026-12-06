package nng

// The unit tier: options, honoured or refused where they are written (the
// Python package's tests/unit/test_options.py and test_convert.py). The
// claim is that the refusal happens at configuration time, which is the
// only moment it is useful: a depth past the ceiling, a hop limit past the
// specification's, a negative duration, each fails where the options are
// validated, not at the first send. What a socket type refuses when it
// opens is in refusals_test.go.

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTheOptionTableAnswersForEveryNameItCarries(t *testing.T) {
	rows := Options()
	if len(rows) < 50 {
		t.Fatalf("%d rows", len(rows))
	}
	scopes := map[Scope]bool{ScopeSocket: true, ScopeDialer: true, ScopeListener: true, ScopePipe: true, ScopeTransport: true}
	for _, row := range rows {
		if !strings.HasPrefix(row.Name, "NNG_OPT_") || row.Note == "" || !scopes[row.Scope] {
			t.Errorf("%+v", row)
		}
		if row.Honoured && (row.Refusal != "" || row.HonouredBy == "") {
			t.Errorf("an honoured row with a refusal or nothing that honours it: %+v", row)
		}
		if !row.Honoured && (row.Refusal == "" || row.HonouredBy != "") {
			t.Errorf("a refused row without a reason: %+v", row)
		}
	}
}

func TestTheTableIsTheLibrarysFiftyRowsHonouredAndRefused(t *testing.T) {
	honoured := 0
	for _, row := range Options() {
		if row.Honoured {
			honoured++
		}
	}
	if total := len(Options()); total != 50 || honoured != 34 {
		t.Errorf("%d rows, %d honoured, want 50 and 34", total, honoured)
	}
}

func TestANameNNGDoesNotHaveIsNotInTheTable(t *testing.T) {
	if row, ok := OptionNamed("NNG_OPT_RECVMAXSZ"); !ok || !row.Honoured || row.Name != "NNG_OPT_RECVMAXSZ" {
		t.Errorf("NNG_OPT_RECVMAXSZ: %+v %v", row, ok)
	}
	if row, ok := OptionNamed("NNG_OPT_INVENTED"); ok {
		t.Errorf("NNG_OPT_INVENTED: %+v", row)
	}
	if err := RequireHonoured("NNG_OPT_RECVMAXSZ"); err != nil {
		t.Errorf("RequireHonoured(NNG_OPT_RECVMAXSZ): %v", err)
	}
	failed(t, RequireHonoured("NNG_OPT_INVENTED"), KindEINVAL)
}

func TestARefusedOptionSaysWhy(t *testing.T) {
	zerotier, _ := OptionNamed("NNG_OPT_ZT_HOME")
	if zerotier.Honoured || !strings.Contains(zerotier.Refusal, "experimental") {
		t.Errorf("%+v", zerotier)
	}
	websocket, _ := OptionNamed("NNG_OPT_WS_PROTOCOL")
	if websocket.Honoured || !strings.Contains(websocket.Refusal, "transport") {
		t.Errorf("%+v", websocket)
	}
	e := failed(t, RequireHonoured("NNG_OPT_ZT_HOME"), KindENOTSUP)
	if !strings.Contains(e.Message, "experimental") {
		t.Errorf("%+v", e)
	}
}

func TestAnImpossibleConfigurationIsRefusedAtConfigurationTime(t *testing.T) {
	// The bounds whose 0 the library refuses (MaxPipes, HandshakeTimeout,
	// MaxAddresses, MaxPipesPerPeer, MaxTLSHandshakes, MessageTimeout,
	// IdleTimeout, MaxTTL, ResendTime) take 0 as the default here, so the
	// impossible values a Go caller can write are these.
	for _, o := range []*SocketOptions{
		{MaxTTL: 256},
		{SendDepth: ref(MaxQueueDepth + 1)},
		{RecvDepth: ref(MaxQueueDepth + 1)},
		{ReconnectMin: ref(2 * time.Second), ReconnectMax: time.Second},
	} {
		e := failed(t, o.Validate(), KindEINVAL)
		if e.Code != CodeInvalidValue || e.Message == "" {
			t.Errorf("%+v", e)
		}
		if _, err := o.Resolved(); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("Resolved: %v", err)
		}
	}
}

func TestANegativeValueIsRefusedNamingIt(t *testing.T) {
	for name, o := range map[string]*SocketOptions{
		"RecvTimeout":  {RecvTimeout: ref(-time.Second)},
		"SendTimeout":  {SendTimeout: ref(-time.Second)},
		"ReconnectMin": {ReconnectMin: ref(-time.Second)},
		"SurveyTime":   {SurveyTime: ref(-time.Second)},
		"IdleTimeout":  {IdleTimeout: -time.Second},
		"SendDepth":    {SendDepth: ref(-1)},
		"MaxPipes":     {MaxPipes: -1},
		"MaxTTL":       {MaxTTL: -1},
	} {
		e := failed(t, o.Validate(), KindInvalidArgument)
		if !strings.Contains(e.Message, name) {
			t.Errorf("%s: %q does not name it", name, e.Message)
		}
	}
}

func TestTheConnectionBoundsDefaultToTheLibrarysOwnAndAreSettable(t *testing.T) {
	defaults := must((*SocketOptions)(nil).Resolved())(t)
	if defaults.MaxPipesPerPeer != 256 || defaults.MessageTimeout != 0 || defaults.IdleTimeout != 0 {
		t.Errorf("%+v", defaults)
	}
	tuned := must((&SocketOptions{
		MaxPipesPerPeer:  8,
		MaxTLSHandshakes: 4,
		MessageTimeout:   2500 * time.Millisecond,
		IdleTimeout:      30 * time.Second,
	}).Resolved())(t)
	if tuned.MaxPipesPerPeer != 8 || tuned.MaxTLSHandshakes != 4 || tuned.MessageTimeout != 2500*time.Millisecond || tuned.IdleTimeout != 30*time.Second {
		t.Errorf("%+v", tuned)
	}
}

func TestTheDefaultsAreTheLibrarysOwnNumbers(t *testing.T) {
	d := must((&SocketOptions{}).Resolved())(t)
	switch {
	case *d.RecvMaxSize != DefaultRecvMaxSize, d.MaxPipes != DefaultMaxPipes, *d.SurveyTime != DefaultSurveyTime,
		d.ResendTime != DefaultResendTime, d.HandshakeTimeout != DefaultHandshakeTimeout, d.NoSubPreferNew:
		t.Errorf("%+v", d)
	case d.SendTimeout != nil || d.RecvTimeout != nil:
		t.Errorf("NNG's default is to wait forever: %v %v", d.SendTimeout, d.RecvTimeout)
	case d.SendDepth != nil || d.RecvDepth != nil:
		t.Errorf("the depths are the protocol's own: %v %v", d.SendDepth, d.RecvDepth)
	case *d.ReconnectMin != 100*time.Millisecond || d.ReconnectMax != 0 || d.MaxTTL != 8:
		t.Errorf("%+v", d)
	}
	if NNGMaxTTL != 15 || SpecMaxTTL != 255 || MaxAddrLen != 128 || PipeQueueCapacity != 1024 {
		t.Error("the library's numbers")
	}
}

func TestEveryOptionIsReadBackAsWritten(t *testing.T) {
	// The library's values, so every field is readable: the PyO3 binding
	// had no getter for six of them.
	tls := &TLS{AuthMode: AuthNone}
	o := &SocketOptions{
		RecvMaxSize:      ref(uint64(4096)),
		SendDepth:        ref(16),
		RecvDepth:        ref(32),
		SendTimeout:      ref(1500 * time.Millisecond),
		RecvTimeout:      ref(2500 * time.Millisecond),
		ReconnectMin:     ref(250 * time.Millisecond),
		ReconnectMax:     4 * time.Second,
		MaxPipes:         64,
		HandshakeTimeout: 3 * time.Second,
		MaxAddresses:     4,
		MaxPipesPerPeer:  8,
		MaxTLSHandshakes: 2,
		MessageTimeout:   5 * time.Second,
		IdleTimeout:      time.Minute,
		NoSubPreferNew:   true,
		ResendTime:       7 * time.Second,
		MaxTTL:           4,
		SurveyTime:       ref(500 * time.Millisecond),
		Subscribe:        [][]byte{[]byte("a"), []byte("b")},
		TLS:              tls,
	}
	r := must(o.Resolved())(t)
	if *r.RecvMaxSize != 4096 || *r.SendDepth != 16 || *r.RecvDepth != 32 || *r.SendTimeout != 1500*time.Millisecond ||
		*r.RecvTimeout != 2500*time.Millisecond || *r.ReconnectMin != 250*time.Millisecond || r.ReconnectMax != 4*time.Second ||
		r.MaxPipes != 64 || r.HandshakeTimeout != 3*time.Second || r.MaxAddresses != 4 || r.MaxPipesPerPeer != 8 ||
		r.MaxTLSHandshakes != 2 || r.MessageTimeout != 5*time.Second || r.IdleTimeout != time.Minute || !r.NoSubPreferNew ||
		r.ResendTime != 7*time.Second || r.MaxTTL != 4 || *r.SurveyTime != 500*time.Millisecond {
		t.Errorf("%+v", r)
	}
	if !slices.EqualFunc(r.Subscribe, o.Subscribe, func(a, b []byte) bool { return string(a) == string(b) }) || r.TLS != tls {
		t.Errorf("the subscriptions %q and the TLS %v", r.Subscribe, r.TLS)
	}
}

func TestZeroIsAValueWhereNoneAndZeroDiffer(t *testing.T) {
	// RecvMaxSize 0 is unlimited, a depth of 0 a rendezvous, a timeout of 0
	// does not wait: each is a pointer, nil the default.
	r := must((&SocketOptions{RecvMaxSize: ref(uint64(0)), SendDepth: ref(0), RecvTimeout: ref(time.Duration(0))}).Resolved())(t)
	if *r.RecvMaxSize != 0 || r.SendDepth == nil || *r.SendDepth != 0 || r.RecvTimeout == nil || *r.RecvTimeout != 0 {
		t.Errorf("%+v", r)
	}
}

func TestMillisecondsRoundNotTruncate(t *testing.T) {
	for given, want := range map[time.Duration]time.Duration{
		400 * time.Microsecond:  0,
		600 * time.Microsecond:  time.Millisecond,
		1500 * time.Millisecond: 1500 * time.Millisecond,
	} {
		r := must((&SocketOptions{RecvTimeout: &given}).Resolved())(t)
		if *r.RecvTimeout != want {
			t.Errorf("%v reads back as %v, want %v", given, *r.RecvTimeout, want)
		}
	}
}

func TestANegativeCloseBudgetIsRefusedNotAPanic(t *testing.T) {
	_, err := NewContext(&ContextConfig{CloseBudget: ref(-time.Second)})
	failed(t, err, KindInvalidArgument)
}

func TestAContextOfNoWorkerThreadsIsRefusedByTheLibrary(t *testing.T) {
	_, err := NewOwnedContext(0)
	e := failed(t, err, KindEINVAL)
	if e.Code != CodeInvalidValue || e.Condition != "NNG_EINVAL" {
		t.Errorf("%+v", e)
	}
}
