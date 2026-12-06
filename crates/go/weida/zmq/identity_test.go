package zmq

// The unit tier: the three ZeroMQ identities as three types that convert to
// nothing else (the Python package's tests/unit/test_identity.py).

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestCurveKeysAreTakenAs32BytesOr40CharactersOfZ85(t *testing.T) {
	public, secret := must2(CurveKeypair())(t)
	if len(public.Bytes()) != 32 || len(public.Z85()) != 40 {
		t.Errorf("%d octets, %d characters", len(public.Bytes()), len(public.Z85()))
	}
	// Both forms name the same key.
	for _, k := range []CurveKey{must(NewCurveKey(public.Bytes()))(t), must(ParseCurveKey(public.Z85()))(t)} {
		if !k.Equal(public) || k != public {
			t.Error("one form names another key")
		}
	}
	// X25519 derives the public key from the secret one, which is why a
	// CURVE server need not be told its own.
	if derived := must(secret.PublicKey())(t); !derived.Equal(public) || public.Equal(secret) {
		t.Error("the secret key does not derive its public key")
	}
	for _, wrong := range [][]byte{nil, []byte("too short"), bytes.Repeat([]byte("x"), 31), bytes.Repeat([]byte("Z"), 39)} {
		if _, err := NewCurveKey(wrong); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%q: %v", wrong, err)
		}
	}
}

func TestACurveKeyNeverShowsItsOctetsUnderAnyVerb(t *testing.T) {
	// CurveKey is one type for the public and the secret half, so none of
	// them may print: a log line or a test failure holding the secret half
	// would be the secret on a disk.
	public, secret := must2(CurveKeypair())(t)
	for _, key := range []CurveKey{public, secret} {
		for _, text := range []string{
			key.String(), fmt.Sprint(key), fmt.Sprintf("%v %+v %#v %s %x %X %d %q", key, key, key, key, key, key, key, key),
			fmt.Sprint([]CurveKey{key}), fmt.Sprintf("%v", map[string]CurveKey{"k": key}), fmt.Sprintf("%+v", struct{ K CurveKey }{key}),
		} {
			if strings.Contains(text, key.Z85()) || strings.Contains(strings.ToLower(text), hex.EncodeToString(key.Bytes())) ||
				strings.Contains(text, key.Z85()[:8]) || !strings.Contains(text, "CurveKey") {
				t.Errorf("%q shows the key or does not say what it is", text)
			}
		}
	}
}

func TestCurveKeysCompareByEveryOctetAndWorkAsMapKeys(t *testing.T) {
	octets := make([]byte, 32)
	for i := range octets {
		octets[i] = byte(i)
	}
	key := must(NewCurveKey(octets))(t)
	for position := range 32 {
		other := bytes.Clone(octets)
		other[position] ^= 1
		if key.Equal(must(NewCurveKey(other))(t)) {
			t.Errorf("a key differing in octet %d is equal", position)
		}
	}
	// A ZAP handler's allow list is a set of keys.
	twin := must(ParseCurveKey(key.Z85()))(t)
	if allowed := map[CurveKey]string{key: "k"}; allowed[twin] != "k" {
		t.Error("an equal key is another map key")
	}
}

func TestTheThreeIdentitiesConvertToNothingElse(t *testing.T) {
	id := must(NewRoutingID([]byte("worker-3")))(t)
	if string(id.Bytes()) != "worker-3" || id != must(NewRoutingID([]byte("worker-3")))(t) {
		t.Errorf("%v", id)
	}
	// A routing id is octets a peer asserts about itself, checked by the
	// library's rule.
	for _, wrong := range [][]byte{nil, {}, []byte("\x00leading-zero"), bytes.Repeat([]byte("x"), 256)} {
		if _, err := NewRoutingID(wrong); !errors.Is(err, ErrInvalidValue) {
			t.Errorf("%q: %v", wrong, err)
		}
	}
	// The three are distinct types: a CurveKey, a RoutingID and a ZapUserID
	// of the same octets are not one another (none converts, which the
	// compiler holds), and none of them is any of the others as a value.
	var values []any = []any{must(NewCurveKey(bytes.Repeat([]byte("k"), 32)))(t), id, ZapUserID("worker-3")}
	for i, a := range values {
		for j, b := range values {
			if i != j && a == b {
				t.Errorf("%T equals %T", a, b)
			}
		}
	}
}
