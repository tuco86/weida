//go:build integration

package nats

// The integration tier, as it reads a file: the package's tables held to
// the header, the check the Python package makes at import (a code the
// library adds that has no kind here fails it rather than arriving as the
// base, and so does a refusal kind or a setter with no option).

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func header(t *testing.T) string {
	return string(must(os.ReadFile("../include/weida_nats.h"))(t))
}

// camel is the CamelCase of a constant's name: NO_RESPONDERS is
// NoResponders.
func camel(name string) string {
	var b strings.Builder
	for _, word := range strings.Split(name, "_") {
		b.WriteString(word[:1] + strings.ToLower(word[1:]))
	}
	return b.String()
}

func TestEveryLibraryCodeIsTheKindOfItsName(t *testing.T) {
	constants := regexp.MustCompile(`(?m)^#define WEIDA_NATS_E(\w+) (\d+)$`).FindAllStringSubmatch(header(t), -1)
	library := 0
	for _, c := range constants {
		value := must(strconv.Atoi(c[2]))(t)
		if value >= int(CodeAgain) {
			continue
		}
		library++
		if got := kindOf(Code(value)); string(got) != camel(c[1]) {
			t.Errorf("WEIDA_NATS_E%s = %d: the kind %s", c[1], value, got)
		}
	}
	if library != 25 {
		t.Errorf("%d library codes in the header, the package knows 25", library)
	}
}

func TestEveryRefusalKindOfTheHeaderHasAMember(t *testing.T) {
	constants := regexp.MustCompile(`(?m)^#define WEIDA_NATS_REFUSAL_(\w+) (-?\d+)$`).FindAllStringSubmatch(header(t), -1)
	if len(constants) != 4 {
		t.Errorf("%d refusal kinds in the header, the package knows 4", len(constants))
	}
	for _, c := range constants {
		value := must(strconv.Atoi(c[2]))(t)
		if got := refusalKind(value); got.String() != c[1] || int(got) != value {
			t.Errorf("WEIDA_NATS_REFUSAL_%s = %d: the member %s (%d)", c[1], value, got, int(got))
		}
	}
}

func TestEveryStateOfTheHeaderIsAKind(t *testing.T) {
	constants := regexp.MustCompile(`(?m)^#define WEIDA_NATS_STATE_(\w+) (\d+)$`).FindAllStringSubmatch(header(t), -1)
	if len(constants) != 3 {
		t.Errorf("%d states in the header, the package knows 3", len(constants))
	}
	for _, c := range constants {
		value := must(strconv.Atoi(c[2]))(t)
		if got := StateKind(value).String(); got != strings.ToLower(c[1]) {
			t.Errorf("WEIDA_NATS_STATE_%s = %d: %s", c[1], value, got)
		}
	}
}

func TestEveryCSetterHasAnOptionOrIsACredential(t *testing.T) {
	// The setters and the options cannot drift apart unnoticed: each
	// setter but the credential forms is the keyword of a field, with _ms
	// for a duration (Python's _options._SETTERS).
	setters := regexp.MustCompile(`weida_nats_connection_options_set_(\w+)\(`).FindAllStringSubmatch(header(t), -1)
	mapped := map[string]bool{}
	for _, keyword := range keywords {
		switch keyword {
		case "ping_interval", "handshake_timeout", "write_timeout":
			keyword += "_ms"
		case "token", "user", "password", "jwt", "signer", "nkey_signer":
			continue
		}
		mapped[keyword] = true
	}
	seen := map[string]bool{}
	for _, s := range setters {
		name := s[1]
		if strings.HasPrefix(name, "credentials_") {
			continue
		}
		if !mapped[name] {
			t.Errorf("weida_nats_connection_options_set_%s has no option", name)
		}
		seen[name] = true
	}
	if len(seen) != len(mapped) {
		t.Errorf("%d setters, %d options", len(seen), len(mapped))
	}
}
