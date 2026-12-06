//go:build integration

package zmq

// The integration tier, as it reads a file: the tables of this package held
// to the header, the check the Python package makes at import (a code, an
// event or a socket type the library adds that has no name here fails it,
// rather than arriving as the base).

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func header(t *testing.T, pattern string) map[string]int {
	t.Helper()
	text := string(must(os.ReadFile("../include/weida_zmq.h"))(t))
	constants := map[string]int{}
	for _, m := range regexp.MustCompile(`(?m)^#define WEIDA_ZMQ_`+pattern+` (\d+)$`).FindAllStringSubmatch(text, -1) {
		constants[m[1]] = must(strconv.Atoi(m[2]))(t)
	}
	if len(constants) == 0 {
		t.Fatalf("no WEIDA_ZMQ_%s in the header", pattern)
	}
	return constants
}

func TestEveryCodeOfTheHeaderIsTheKindOfItsName(t *testing.T) {
	renamed := map[string]Kind{"EINVALID_VALUE": KindEINVAL, "EINTERRUPTED": KindEINTR,
		"EINVAL": KindInvalidArgument, "EINTR": KindInterrupted, "ECLOSED": KindClosed, "EPANIC": KindPanic}
	codes := header(t, `(E[A-Z_]+)`)
	for name, value := range codes {
		if strings.HasPrefix(name, "EVENT") {
			continue
		}
		want, ok := renamed[name]
		if !ok {
			want = Kind(name)
		}
		if got := kindOf(Code(value)); got != want {
			t.Errorf("WEIDA_ZMQ_%s = %d is the kind %s, want %s", name, value, got, want)
		}
	}
	if len(codes)-len(header(t, `(EVENTS?_[A-Z_]+)`)) != len(kinds) {
		t.Errorf("the header has %d codes, the package %d", len(codes)-len(header(t, `(EVENTS?_[A-Z_]+)`)), len(kinds))
	}
}

func TestEveryEventAndSocketTypeOfTheHeaderHasItsName(t *testing.T) {
	for name, value := range header(t, `EVENT_([A-Z_]+)`) {
		if got := Event(value).String(); got != name {
			t.Errorf("WEIDA_ZMQ_EVENT_%s = %d is named %s", name, value, got)
		}
	}
	for name, value := range header(t, `SOCKET_TYPE_([A-Z]+)`) {
		if got := SocketType(value).String(); got != name {
			t.Errorf("WEIDA_ZMQ_SOCKET_TYPE_%s = %d is named %s", name, value, got)
		}
	}
}
