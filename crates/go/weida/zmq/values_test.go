package zmq

// The unit tier: the values that cross (the Python package's
// tests/unit/test_values.py and test_convert.py, the JavaScript and JVM
// packages' ZAP values). No socket.

import (
	"errors"
	"strings"
	"testing"
)

func TestAMessageCrossesACHandleWhole(t *testing.T) {
	for _, m := range []Multipart{
		frames("one"),
		frames("one", "", "three"),
		frames(""),
		{[]byte(strings.Repeat("\x00\xff", 1000)), []byte("x")},
	} {
		built := must(buildMessage(m))(t)
		got := takeMessage(built)
		if !got.Equal(m) {
			t.Errorf("%v came back as %v", m, got)
		}
		for i, f := range got {
			if f == nil {
				t.Errorf("frame %d of %v came back nil, not empty", i, m)
			}
		}
	}
}

func TestAMessageOfNoFramesDoesNotExist(t *testing.T) {
	for _, m := range []Multipart{nil, {}} {
		if _, err := buildMessage(m); !errors.Is(err, ErrInvalidValue) || failed(t, err).Errno != "EINVAL" {
			t.Errorf("a message of no frames: %v", err)
		}
	}
	// The smallest message is one empty frame, the envelope delimiter.
	if m := takeMessage(must(buildMessage(frames("")))(t)); len(m) != 1 || len(m[0]) != 0 {
		t.Errorf("one empty frame came back as %v", m)
	}
}

func TestAMultipartIsASequenceOfFrames(t *testing.T) {
	m := frames("one", "", "three")
	if len(m) != 3 || string(m[2]) != "three" || !m.Equal(frames("one", "", "three")) || m.Equal(frames("one")) {
		t.Errorf("%v", m)
	}
	if got := m.String(); got != "zmq.Multipart(3 frame(s), bytes: [3, 0, 5])" {
		t.Errorf("String() = %q", got)
	}
}

func TestTheReportsSayWhatTheySay(t *testing.T) {
	if Queued.String() != "queued" || Dropped.String() != "dropped" || Queued == Dropped {
		t.Errorf("Sent: %v %v", Queued, Dropped)
	}
	if EventConnected.String() != "CONNECTED" || EventHandshakeFailedAuth.String() != "HANDSHAKE_FAILED_AUTH" {
		t.Errorf("event names: %v %v", EventConnected, EventHandshakeFailedAuth)
	}
	ev := MonitorEvent{ID: EventAccepted, Endpoint: "tcp://127.0.0.1:5555"}
	if ev.Name() != "ACCEPTED" || ev.String() != "zmq.MonitorEvent(ACCEPTED tcp://127.0.0.1:5555)" {
		t.Errorf("%v", ev)
	}
	if SocketDealer.String() != "DEALER" || SocketXSub.String() != "XSUB" {
		t.Errorf("socket types: %v %v", SocketDealer, SocketXSub)
	}
}

func TestTheControlWordsAreLibzmqs(t *testing.T) {
	for _, c := range []struct {
		m    Multipart
		want string
	}{{ControlPause, "PAUSE"}, {ControlResume, "RESUME"}, {ControlTerminate, "TERMINATE"}, {ControlStatistics, "STATISTICS"}} {
		if len(c.m) != 1 || string(c.m[0]) != c.want {
			t.Errorf("%v, want one frame %q", c.m, c.want)
		}
	}
}

func TestWhatIsNoStatisticsReplyOrMonitorEventIsRefused(t *testing.T) {
	if _, err := DecodeProxyStatistics(frames("not", "eight")); err == nil {
		t.Error("two frames read as statistics")
	}
	if _, err := DecodeMonitorEvent(frames("x")); err == nil {
		t.Error("one frame read as a monitor event")
	}
	eight := make(Multipart, 8)
	for i := range eight {
		eight[i] = []byte{byte(i + 1), 0, 0, 0, 0, 0, 0, 0}
	}
	s := must(DecodeProxyStatistics(eight))(t)
	if s.FrontendMessagesIn != 1 || s.BackendBytesOut != 8 || s.Refused != 0 {
		t.Errorf("%+v", s)
	}
}

func TestZapRepliesReadBackAsTheyWereWritten(t *testing.T) {
	id := []byte("request-7")
	allowed := must(ZapAllowed(id, "admin", []byte("meta")))(t)
	reply := must(DecodeZapReply(allowed))(t)
	if !reply.Allowed() || reply.Status != ZapAllowedStatus || string(reply.RequestID) != "request-7" ||
		reply.UserID == nil || *reply.UserID != "admin" || string(reply.Metadata) != "meta" {
		t.Errorf("a 200 read back as %+v", reply)
	}
	for _, status := range []ZapStatus{ZapTemporaryError, ZapAuthenticationFailure, ZapInternalError} {
		refusal := must(ZapRefused(id, status, "no"))(t)
		reply := must(DecodeZapReply(refusal))(t)
		if reply.Allowed() || reply.Status != status || reply.Text != "no" {
			t.Errorf("a %v read back as %+v", status, reply)
		}
	}
	if ZapAuthenticationFailure.String() != "400" {
		t.Errorf("400 is %q on the wire", ZapAuthenticationFailure.String())
	}
	if _, err := ZapRefused(id, ZapStatus(201), "no"); !errors.Is(err, ErrInval) {
		t.Errorf("a status that is none of the four: %v", err)
	}
	if _, err := DecodeZapRequest(frames("not", "a", "request")); !errors.Is(err, ErrNoCompatProto) {
		t.Errorf("a message that is no ZAP request: %v", err)
	}
	if _, err := DecodeZapReply(frames("x")); !errors.Is(err, ErrNoCompatProto) {
		t.Errorf("a message that is no ZAP reply: %v", err)
	}
}

func TestAStringWithANulIsRefusedNotTruncated(t *testing.T) {
	socket := keep(t, must(NewPairSocket(newContext(t, nil), nil))(t))
	if err := socket.Connect(t.Context(), "inproc://a\x00b"); !errors.Is(err, ErrInval) ||
		!strings.Contains(err.Error(), "endpoint") {
		t.Errorf("an endpoint with a NUL: %v", err)
	}
	if _, err := ZapAllowed(nil, "ad\x00min", nil); !errors.Is(err, ErrInval) {
		t.Errorf("a user id with a NUL: %v", err)
	}
}
