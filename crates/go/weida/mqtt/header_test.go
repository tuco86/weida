//go:build integration

package mqtt

// The integration tier, as it reads a file: the tables of the kinds held
// to the header, the check the Python package makes at import (a reason
// code the library adds that has no kind here fails it, rather than
// arriving as the base).

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestEveryConnectAndDisconnectConstantIsTheKindOfItsNameAndByte(t *testing.T) {
	header := string(must(os.ReadFile("../include/weida_mqtt.h"))(t))
	for prefix, table := range map[string]map[int]Kind{"CONNECT": connectKinds, "DISCONNECT": disconnectKinds} {
		constants := regexp.MustCompile(`(?m)^#define WEIDA_MQTT_`+prefix+`_(\w+) (\d+)$`).FindAllStringSubmatch(header, -1)
		if len(constants) == 0 || len(constants) != len(table) {
			t.Errorf("%d WEIDA_MQTT_%s_* constants, %d kinds", len(constants), prefix, len(table))
		}
		for _, c := range constants {
			var name strings.Builder
			for _, word := range strings.Split(c[1], "_") {
				name.WriteString(word[:1] + strings.ToLower(word[1:]))
			}
			value := must(strconv.Atoi(c[2]))(t)
			kind := Kind(name.String())
			b, ok := kind.ReasonCode()
			if table[value] != kind || !ok || int(b) != value {
				t.Errorf("WEIDA_MQTT_%s_%s = 0x%02X: the table says %s, the kind %s has 0x%02X %v", prefix, c[1], value, table[value], kind, b, ok)
			}
		}
	}
}
