package mqtt

// The unit tier: the values, the matcher and the refusals, every one a
// rule of MQTT 5.0 enforced before a byte is sent (the Python package's
// tests/unit/test_values.py and test_convert.py). No socket.

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func duration(d time.Duration) *time.Duration { return &d }

func TestAMessageCarriesWhatAPublisherSets(t *testing.T) {
	m := &Message{
		Topic:             "room/12/temperature",
		Payload:           []byte("21.5"),
		QoS:               ExactlyOnce,
		Retain:            true,
		ContentType:       "text/plain",
		ResponseTopic:     "room/12/ack",
		CorrelationData:   []byte("req-7"),
		MessageExpiry:     duration(time.Minute),
		PayloadFormatUTF8: true,
		UserProperties:    []UserProperty{{"unit", "celsius"}, {"unit", "C"}},
	}
	built := must(m.build())(t)
	dropMessage(built)
	if got := m.String(); got != `Message(topic="room/12/temperature", 4 bytes, qos=2, retain=true)` {
		t.Errorf("String: %s", got)
	}
}

func TestTheDeleteIsRetainOneAndAnEmptyPayload(t *testing.T) {
	// [MQTT-3.3.1-6]: it removes the retained message, is delivered to
	// current subscribers as a normal message, and is itself not stored.
	d := DeleteRetained("room/12/temperature", AtLeastOnce)
	if !d.Retain || d.Payload == nil || len(d.Payload) != 0 || d.QoS != AtLeastOnce {
		t.Errorf("%+v", d)
	}
	dropMessage(must(d.build())(t))
}

func TestAQoSOutsideZeroOneAndTwoIsRefused(t *testing.T) {
	for _, qos := range []QoS{3, 4, 255, -1} {
		if _, err := (&Message{Topic: "a/b", QoS: qos}).build(); !errors.Is(err, ErrInval) {
			t.Errorf("QoS %d: %v, want ErrInval", qos, err)
		}
	}
	if _, err := (Subscription{Filter: "a/b", QoS: 3}).build(); !errors.Is(err, ErrInval) {
		t.Errorf("a subscription at QoS 3: %v, want ErrInval", err)
	}
}

func TestANilMessageIsRefused(t *testing.T) {
	if _, err := (*Message)(nil).build(); !errors.Is(err, ErrInval) {
		t.Errorf("%v, want ErrInval", err)
	}
}

func TestASubscriptionCarriesTheFourOptionsOf3831(t *testing.T) {
	s := Subscription{Filter: "room/+/temperature", QoS: ExactlyOnce, NoLocal: true, RetainAsPublished: true, RetainHandling: DoNotSend}
	dropSubscription(must(s.build())(t))
	if shared, err := s.Shared(); shared || err != nil {
		t.Errorf("Shared: %v %v", shared, err)
	}
}

func TestRetainHandlingThreeIsAProtocolErrorAndNotAValue(t *testing.T) {
	// "It is a Protocol Error to send a Retain Handling of 3" (3.8.3.1), so
	// it is refused here rather than on the wire.
	_, err := (Subscription{Filter: "a/+", QoS: 1, RetainHandling: 3}).build()
	if !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "3") {
		t.Errorf("%v, want ErrInval naming 3", err)
	}
}

func TestASharePrefixMakesASubscriptionShared(t *testing.T) {
	if shared, err := (Subscription{Filter: SharePrefix + "group/room/+", QoS: 1}).Shared(); !shared || err != nil {
		t.Errorf("a $share/ filter: %v %v", shared, err)
	}
	s, ok, err := SplitShared(SharePrefix + "group/room/+")
	if !ok || err != nil || s != (Shared{Name: "group", Filter: "room/+"}) {
		t.Errorf("SplitShared: %+v %v %v", s, ok, err)
	}
	if _, ok, err := SplitShared("room/+"); ok || err != nil {
		t.Errorf("SplitShared of a plain filter: %v %v", ok, err)
	}
	if _, _, err := SplitShared(SharePrefix + "g"); !errors.Is(err, ErrInvalidTopic) {
		t.Errorf("SplitShared of a malformed one: %v, want ErrInvalidTopic", err)
	}
}

func TestTheSpecificationsOwnWorkedExamplesMatch(t *testing.T) {
	// `#` matches the parent level as well as everything below it; an empty
	// level is a level; `/finance` matches `+/+` and `/+` but not `+`.
	matches(t, true, "sport/tennis/player1/#", "sport/tennis/player1")
	matches(t, true, "sport/tennis/player1/#", "sport/tennis/player1/ranking")
	matches(t, true, "sport/#", "sport")
	matches(t, true, "sport/+", "sport/")
	matches(t, false, "sport/+", "sport")
	matches(t, false, "sport/tennis/+", "sport/tennis/player1/ranking")
	matches(t, true, "+/+", "/finance")
	matches(t, true, "/+", "/finance")
	matches(t, false, "+", "/finance")
}

func TestALeadingWildcardNeverMatchesADollarTopic(t *testing.T) {
	// [MQTT-4.7.2-1], about the filter's first character.
	matches(t, false, "#", "$SYS/broker/uptime")
	matches(t, false, "+/broker/uptime", "$SYS/broker/uptime")
	matches(t, true, "$SYS/#", "$SYS/broker/uptime")
	matches(t, true, "$SYS/+/uptime", "$SYS/broker/uptime")
	matches(t, true, "#", "SYS/broker/uptime")
}

func TestASharedFilterMatchesOnItsFilterAlone(t *testing.T) {
	// "Neither $share nor the ShareName is considered when matching."
	matches(t, true, "$share/g/sport/+", "sport/tennis")
	matches(t, false, "$share/g/sport/+", "other/tennis")
}

func TestTheGrammarOf471(t *testing.T) {
	for _, legal := range []string{"sport", "sport/tennis/#", "sport/+/player1", "+", "#", "/", "$SYS/#"} {
		if err := CheckTopicFilter(legal); err != nil {
			t.Errorf("%q: %v", legal, err)
		}
	}
	for _, illegal := range []string{"sport/tennis#", "sport/#/ranking", "sp+rt", "", "$share/g"} {
		if err := CheckTopicFilter(illegal); !errors.Is(err, ErrInvalidTopic) {
			t.Errorf("%q: %v, want ErrInvalidTopic", illegal, err)
		}
	}
}

func TestATopicNameIsNotAPattern(t *testing.T) {
	for _, legal := range []string{"room/12/temperature", "$SYS/broker/uptime"} {
		if err := CheckTopicName(legal, false); err != nil {
			t.Errorf("%q: %v", legal, err)
		}
	}
	for _, illegal := range []string{"room/+", "room/#", ""} {
		if err := CheckTopicName(illegal, false); !errors.Is(err, ErrInvalidTopic) {
			t.Errorf("%q: %v, want ErrInvalidTopic", illegal, err)
		}
	}
	// A zero-length name is legal with an established Topic Alias.
	if err := CheckTopicName("", true); err != nil {
		t.Errorf("an empty name admitted: %v", err)
	}
}

func TestANulByteIsRefusedNotTruncated(t *testing.T) {
	if _, err := Matches("a\x00b", "a"); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "filter") {
		t.Errorf("Matches: %v, want ErrInval naming the filter", err)
	}
	if _, err := (&Message{Topic: "a\x00b"}).build(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "Topic") {
		t.Errorf("a message: %v, want ErrInval naming the topic", err)
	}
	m := &Message{Topic: "a", UserProperties: []UserProperty{{"k", "v\x00"}}}
	if _, err := m.build(); !errors.Is(err, ErrInval) {
		t.Errorf("a user property: %v, want ErrInval", err)
	}
}

func TestACompletionIsOneOfFourKindsAndSaysWhetherItWasAccepted(t *testing.T) {
	for _, c := range []struct {
		completion        Completion
		text              string
		accepted, isError bool
	}{
		{Completion{Sent, -1}, "Completion(sent)", true, false},
		{Completion{Acknowledged, 0x10}, "Completion(acknowledged, 0x10)", true, false},
		{Completion{Complete, 0x00}, "Completion(complete, 0x00)", true, false},
		{Completion{Refused, 0x87}, "Completion(refused, 0x87)", false, true},
	} {
		if c.completion.String() != c.text || c.completion.Accepted() != c.accepted || c.completion.IsError() != c.isError {
			t.Errorf("%v: accepted %v, error %v", c.completion, c.completion.Accepted(), c.completion.IsError())
		}
	}
}

func TestEmptyBytesAreNotNone(t *testing.T) {
	// R7: optional bytes are NULL for none and a non-NULL pointer with
	// length 0 for an empty value.
	if bytesIn(nil) != nil || bytesIn([]byte{}) == nil {
		t.Error("nil and empty bytes cross as the same pointer")
	}
}

func TestMillisecondsRoundNotTruncate(t *testing.T) {
	for d, want := range map[time.Duration]int64{
		400 * time.Microsecond: 0, 600 * time.Microsecond: 1, 1500 * time.Millisecond: 1500,
		math.MaxInt64: math.MaxInt64 / int64(time.Millisecond),
	} {
		if got := must(millis("x", d))(t); got != want {
			t.Errorf("%v: %d ms, want %d", d, got, want)
		}
	}
}

func TestNoneIsTheABIsNone(t *testing.T) {
	if got := must(optionalMillis("x", nil))(t); got != -1 {
		t.Errorf("nil: %d", got)
	}
	if got := must(optionalMillis("x", duration(0)))(t); got != 0 {
		t.Errorf("0: %d", got)
	}
}

func TestANegativeDurationIsRefusedNamingIt(t *testing.T) {
	_, err := (&Message{Topic: "t", MessageExpiry: duration(-time.Second)}).build()
	if !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "MessageExpiry") {
		t.Errorf("a negative message expiry: %v", err)
	}
	will := &Will{Topic: "status/c", Delay: -time.Second}
	if err := (&ConnectOptions{ClientID: "c", Will: will}).Validate(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "Delay") {
		t.Errorf("a negative will delay: %v", err)
	}
}

func matches(t *testing.T, want bool, filter, topic string) {
	t.Helper()
	got, err := Matches(filter, topic)
	if err != nil || got != want {
		t.Errorf("Matches(%q, %q) = %v %v, want %v", filter, topic, got, err, want)
	}
}
