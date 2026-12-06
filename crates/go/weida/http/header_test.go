//go:build integration

package http

// The integration tier, as it reads a file: every error constant of the
// header has a kind, the check the Python package makes at import (a code
// the library adds that has no kind here fails it, rather than arriving as
// the base), and the codes are 1 to 14 and the ABI's five.

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

func TestEveryErrorConstantOfTheHeaderHasAKind(t *testing.T) {
	header := string(must(os.ReadFile("../include/weida_http.h"))(t))
	constants := regexp.MustCompile(`(?m)^#define WEIDA_HTTP_(E\w+) (\d+)$`).FindAllStringSubmatch(header, -1)
	if len(constants) != len(kinds) {
		t.Errorf("%d WEIDA_HTTP_E* constants, %d kinds", len(constants), len(kinds))
	}
	library := 0
	for _, c := range constants {
		code := Code(must(strconv.Atoi(c[2]))(t))
		if kindOf(code) == KindHttpError {
			t.Errorf("WEIDA_HTTP_%s = %d has no kind", c[1], code)
		}
		if sentinels[code] == nil {
			t.Errorf("WEIDA_HTTP_%s = %d has no sentinel", c[1], code)
		}
		if code < 100 {
			library++
			if code < 1 || code > 14 {
				t.Errorf("WEIDA_HTTP_%s = %d is past the 14 variants", c[1], code)
			}
		}
	}
	if library != 14 {
		t.Errorf("%d library codes", library)
	}
}
