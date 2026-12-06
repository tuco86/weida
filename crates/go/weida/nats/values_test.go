package nats

// The unit tier: the values that cross, the subject helpers the library
// answers, durations, and the signer's queue (the Python package's
// tests/unit/test_values.py and test_convert.py). No socket.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestAHeaderBlockIsBuiltFromTheEntriesAndANulIsRefused(t *testing.T) {
	block, err := buildHeaders([]Header{{"Link", "a"}, {"Link", "b"}}, NoResponders, "No Responders")
	if err != nil {
		t.Fatal(err)
	}
	dropHeaders(block)
	for name, headers := range map[string][]Header{
		"Header.Name":  {{"a\x00b", "x"}},
		"Header.Value": {{"a", "x\x00"}},
	} {
		if _, err := buildHeaders(headers, 0, ""); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v, want ErrInval naming it", name, err)
		}
	}
	// The status line has three digits: above 999 the library refuses it,
	// whether or not a u16 holds it.
	for _, status := range []int{1000, 70000} {
		if _, err := buildHeaders(nil, status, ""); !errors.Is(err, ErrInval) {
			t.Errorf("status %d: %v, want ErrInval", status, err)
		}
	}
	block, err = buildHeaders(nil, 999, "")
	if err != nil {
		t.Fatalf("status 999: %v", err)
	}
	dropHeaders(block)
}

func TestAHeaderIsFoundByItsNameTheFirstOfARepeatedOneWinning(t *testing.T) {
	m := &Message{Headers: []Header{{"Trace-Id", "abc"}, {"Link", "a"}, {"Link", "b"}}}
	if v, ok := m.Header("Link", false); !ok || v != "a" {
		t.Errorf("Link: %q %v", v, ok)
	}
	if _, ok := m.Header("trace-id", false); ok {
		t.Error("the case of a name is significant")
	}
	if v, ok := m.Header("TRACE-ID", true); !ok || v != "abc" {
		t.Errorf("ignoring case: %q %v", v, ok)
	}
	if _, ok := m.Header("Missing", true); ok {
		t.Error("a name the block does not hold")
	}
}

func TestARefusalKindThePackageDoesNotKnowIsUnknown(t *testing.T) {
	for v, want := range map[int]RefusalKind{
		0: RefusalPermissionViolation, 1: RefusalInvalidSubject, 2: RefusalSubscriptionLimit, -1: RefusalUnknown, 99: RefusalUnknown,
	} {
		if got := refusalKind(v); got != want {
			t.Errorf("%d: %s, want %s", v, got, want)
		}
	}
	if RefusalPermissionViolation.String() != "PERMISSION_VIOLATION" || RefusalUnknown.String() != "UNKNOWN" {
		t.Errorf("the names are not Python's: %s, %s", RefusalPermissionViolation, RefusalUnknown)
	}
}

func TestAStateIsOneOfThree(t *testing.T) {
	failed := State{Kind: StateFailed, Why: "-ERR 'Authorization Violation'"}
	if failed.IsUsable() || failed.String() != "failed: -ERR 'Authorization Violation'" {
		t.Errorf("%v", failed)
	}
	if !(State{Kind: StateConnected}).IsUsable() || (State{Kind: StateClosed}).IsUsable() {
		t.Error("only a connected connection is usable")
	}
	if StateConnected.String() != "connected" || StateClosed.String() != "closed" || StateFailed.String() != "failed" {
		t.Error("the names are not Python's")
	}
}

func TestMatchesFollowsTheServersRule(t *testing.T) {
	for _, c := range []struct {
		pattern, subject string
		want             bool
	}{
		{"orders.*", "orders.created", true},
		{"orders.*", "orders.eu.created", false},
		{"orders.>", "orders.eu.created", true},
		{"orders.>", "orders", false},
		{"orders.created", "orders.created", true},
		{"orders.created", "orders.cancelled", false},
	} {
		if got, err := Matches(c.pattern, c.subject); got != c.want || err != nil {
			t.Errorf("%s and %s: %v, %v", c.pattern, c.subject, got, err)
		}
	}
	if _, err := Matches("a\x00", "a"); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "pattern") {
		t.Errorf("a NUL: %v, want ErrInval naming the pattern", err)
	}
}

func TestAPublishSubjectHasNoWildcardAndNoEmptyToken(t *testing.T) {
	if err := CheckPublishSubject("orders.created"); err != nil {
		t.Error(err)
	}
	for _, bad := range []string{"", "a..b", "orders.*", "orders.>.created", "a b"} {
		if err := CheckPublishSubject(bad); !errors.Is(err, ErrInvalidSubject) {
			t.Errorf("%q: %v, want ErrInvalidSubject", bad, err)
		}
	}
}

func TestASubscribeSubjectMayHaveWildcardsInTheirPlace(t *testing.T) {
	for _, good := range []string{"orders.*", "orders.>", "*.created"} {
		if err := CheckSubscribeSubject(good); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
	var failure *Error
	if err := CheckSubscribeSubject("orders.>.created"); !errors.As(err, &failure) || failure.Kind != KindInvalidSubject || failure.Condition == "" {
		t.Errorf("a > that is not last: %v, want InvalidSubject naming the rule", err)
	}
}

func TestAQueueGroupIsAName(t *testing.T) {
	if err := CheckQueueGroup("builders"); err != nil {
		t.Error(err)
	}
	for _, bad := range []string{"", "two words", "tab\there"} {
		if err := CheckQueueGroup(bad); !errors.Is(err, ErrInvalidSubject) {
			t.Errorf("%q: %v, want ErrInvalidSubject", bad, err)
		}
	}
}

func TestTheModuleConstantsAreTheLibrarys(t *testing.T) {
	if NoResponders != 503 || DefaultPort != 4222 || InboxPrefix != "_INBOX." {
		t.Errorf("%d, %d, %q", NoResponders, DefaultPort, InboxPrefix)
	}
	if SubjectSeparator != '.' || SubjectMatchOne != '*' || SubjectMatchMany != '>' {
		t.Error("the subject grammar's bytes")
	}
	if DefaultPingInterval != 2*time.Minute || DefaultHandshakeTimeout != 15*time.Second || MaxRefusalQueue != 65536 {
		t.Errorf("%v, %v, %d", DefaultPingInterval, DefaultHandshakeTimeout, MaxRefusalQueue)
	}
}

func TestADurationIsWholeMillisecondsRoundedAndANegativeOneIsRefused(t *testing.T) {
	for d, want := range map[time.Duration]uint64{
		400 * time.Microsecond: 0, 600 * time.Microsecond: 1, 1500 * time.Millisecond: 1500, time.Hour: 3_600_000,
	} {
		if got, err := millis("window", d); got != want || err != nil {
			t.Errorf("%v: %d, %v", d, got, err)
		}
	}
	if _, err := millis("window", -time.Millisecond); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "window") {
		t.Errorf("%v, want ErrConfiguration naming the window", err)
	}
}

func TestASignerHasNothingWaitingAndABound(t *testing.T) {
	s := must(NewSigner())(t)
	defer s.Close()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	// The loop takes once and does not wait: nothing is there.
	var got []error
	for r, err := range s.Requests(ended) {
		if r != nil {
			t.Errorf("a request nobody asked: %v", r)
		}
		got = append(got, err)
	}
	if len(got) != 1 || !errors.Is(got[0], context.Canceled) {
		t.Errorf("the loop yielded %v", got)
	}
	// The loop that went away closed the queue, as when it serves a
	// connect.
	if err := s.SetBound(time.Second); !errors.Is(err, ErrClosed) {
		t.Errorf("the bound of a queue whose loop went away: %v, want ErrClosed", err)
	}
	other := must(NewSigner())(t)
	defer other.Close()
	if err := other.SetBound(50 * time.Millisecond); err != nil {
		t.Error(err)
	}
	if err := other.SetBound(-time.Second); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a negative bound: %v, want ErrConfiguration", err)
	}
}
