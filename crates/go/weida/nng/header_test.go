//go:build integration

package nng

// The integration tier, as it reads a file: the tables of this package
// held to the header, the check the Python package makes at import (a
// status code the library adds that has no kind here fails it, rather than
// arriving as the base) and the constants whose Go values are this
// package's own (AuthMode).

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

func header(t *testing.T) string {
	return string(must(os.ReadFile("../include/weida_nng.h"))(t))
}

func defines(t *testing.T, prefix string) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, m := range regexp.MustCompile(`(?m)^#define `+prefix+`(\w+) (\d+)$`).FindAllStringSubmatch(header(t), -1) {
		out[m[1]] = must(strconv.Atoi(m[2]))(t)
	}
	return out
}

func TestEveryStatusCodeOfTheHeaderHasAKind(t *testing.T) {
	codes := defines(t, "WEIDA_NNG_E")
	if len(codes) != 28 {
		t.Errorf("%d WEIDA_NNG_E* constants, %d codes here", len(codes), len(kinds))
	}
	for name, value := range codes {
		if k := Code(value).Kind(); k == KindNngError {
			t.Errorf("WEIDA_NNG_E%s = %d has no kind in this package", name, value)
		}
		if _, ok := sentinels[Code(value)]; !ok {
			t.Errorf("WEIDA_NNG_E%s = %d has no sentinel", name, value)
		}
	}
}

func TestTheAuthModesAreTheLibrarysConstants(t *testing.T) {
	modes := defines(t, "WEIDA_NNG_TLS_AUTH_MODE_")
	for name, mode := range map[string]AuthMode{"NONE": AuthNone, "OPTIONAL": AuthOptional, "REQUIRED": AuthRequired} {
		if int(authModes[mode]) != modes[name] {
			t.Errorf("%s is %d, the header's %d", mode, authModes[mode], modes[name])
		}
	}
	if len(modes) != len(authModes) {
		t.Errorf("%d modes in the header, %d here", len(modes), len(authModes))
	}
}

func TestEveryProtocolOfTheHeaderHasAName(t *testing.T) {
	protocols := defines(t, "WEIDA_NNG_PROTOCOL_")
	if len(protocols) != len(protocolNames) {
		t.Errorf("%d protocols in the header, %d named here", len(protocols), len(protocolNames))
	}
	for name, value := range protocols {
		if _, ok := protocolNames[Protocol(value)]; !ok {
			t.Errorf("WEIDA_NNG_PROTOCOL_%s has no name", name)
		}
	}
}
