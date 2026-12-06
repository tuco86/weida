//go:build integration

package amqp

// The integration tier, as it reads a file: the codes and enumerations
// held to the header, the check the Python package makes at import (a
// status constant the library adds that has no kind here fails it, rather
// than arriving as the base).

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

func constants(t *testing.T, prefix string) map[string]int64 {
	t.Helper()
	header := string(must(os.ReadFile("../include/weida_amqp.h"))(t))
	found := map[string]int64{}
	for _, c := range regexp.MustCompile(`(?m)^#define WEIDA_AMQP_`+prefix+`(\w+) (\d+)$`).FindAllStringSubmatch(header, -1) {
		found[c[1]] = must(strconv.ParseInt(c[2], 10, 64))(t)
	}
	if len(found) == 0 {
		t.Fatalf("no WEIDA_AMQP_%s* constant", prefix)
	}
	return found
}

func TestEveryStatusConstantOfTheHeaderHasAKind(t *testing.T) {
	statuses := 0
	for name, value := range constants(t, "E") {
		if len(name) > len("XPIRY_") && name[:len("XPIRY_")] == "XPIRY_" {
			continue
		}
		statuses++
		if k := kindOf(Code(value), ""); k == KindAmqpError {
			t.Errorf("WEIDA_AMQP_E%s = %d has no kind", name, value)
		}
	}
	if statuses != 17+5 {
		t.Errorf("%d status constants", statuses)
	}
}

func TestEveryEnumerationIsTheHeadersConstants(t *testing.T) {
	for prefix, names := range map[string]map[string]string{
		"ROLE_":              {"SENDER": Sender.String(), "RECEIVER": Receiver.String()},
		"TLS_MODE_":          {"NONE": TLSModeNone.String(), "LAYERED": TLSModeLayered.String(), "DIRECT": TLSModeDirect.String()},
		"OUTCOME_":           {"ACCEPTED": Accepted.String(), "REJECTED": Rejected.String(), "RELEASED": Released.String(), "MODIFIED": Modified.String()},
		"CONNECTION_STATE_":  {"OPEN": "open", "CLOSING": "closing", "CLOSED": "closed", "FAILED": "failed"},
		"SESSION_STATE_":     {"BEGINNING": "beginning", "BEGUN": "begun", "ENDING": "ending", "DISCARDING": "discarding", "ENDED": "ended"},
		"LINK_STATE_":        {"ATTACHING": "attaching", "ATTACHED": "attached", "DETACHING": "detaching", "DETACHED": "detached"},
		"LINK_EVENT_":        {"DELIVERY": "delivery", "OUTCOME": "outcome", "FLOW": "flow", "DETACHED": "detached"},
		"BODY_":              {"EMPTY": "empty", "DATA": "data", "SEQUENCE": "sequence", "VALUE": "value"},
		"SND_SETTLE_MODE_":   {"UNSETTLED": "unsettled", "SETTLED": "settled", "MIXED": "mixed"},
		"RCV_SETTLE_MODE_":   {"FIRST": "first", "SECOND": "second"},
		"DURABILITY_":        {"NONE": "none", "CONFIGURATION": "configuration", "UNSETTLED_STATE": "unsettled-state"},
		"EXPIRY_POLICY_":     {"LINK_DETACH": "link-detach", "SESSION_END": "session-end", "CONNECTION_CLOSE": "connection-close", "NEVER": "never"},
		"DISTRIBUTION_MODE_": {"MOVE": "move", "COPY": "copy"},
		"SESSION_EVENT_":     {"ENDED": EventEnded.String()},
		"SASL_CODE_":         {"OK": "", "AUTH": "", "SYS": "", "SYS_PERM": "", "SYS_TEMP": ""},
	} {
		found := constants(t, prefix)
		if len(found) != len(names) {
			t.Errorf("%d WEIDA_AMQP_%s* constants, %d here", len(found), prefix, len(names))
		}
		for name, value := range found {
			want, ok := names[name]
			if !ok {
				t.Errorf("WEIDA_AMQP_%s%s is new", prefix, name)
				continue
			}
			var got string
			switch prefix {
			case "ROLE_":
				got = Role(value).String()
			case "TLS_MODE_":
				got = TLSMode(value).String()
			case "OUTCOME_":
				got = OutcomeKind(value).String()
			case "CONNECTION_STATE_":
				got = ConnectionStateKind(value).String()
			case "SESSION_STATE_":
				got = SessionStateKind(value).String()
			case "LINK_STATE_":
				got = LinkStateKind(value).String()
			case "LINK_EVENT_":
				got = LinkEventKind(value).String()
			case "BODY_":
				got = BodyKind(value).String()
			case "SND_SETTLE_MODE_":
				got = senderSettleModeOf(int(value)).String()
			case "RCV_SETTLE_MODE_":
				got = receiverSettleModeOf(int(value)).String()
			case "DURABILITY_":
				got = durabilityOf(int(value)).String()
			case "EXPIRY_POLICY_":
				got = expiryPolicyOf(int(value)).String()
			case "DISTRIBUTION_MODE_":
				got = distributionModeOf(int(value)).String()
			case "SESSION_EVENT_":
				got = SessionEventKind(value).String()
			}
			if got != want {
				t.Errorf("WEIDA_AMQP_%s%s = %d reads %q, want %q", prefix, name, value, got, want)
			}
		}
	}
}
