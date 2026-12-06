package http

// The unit tier: fields, methods, statuses, versions and URLs (the Python
// package's tests/unit/test_values.py). No socket.

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestNamesAreCaseInsensitiveAndKeptLowercased(t *testing.T) {
	var f Fields
	must(0, f.Add("Content-Type", "text/plain"))(t)
	if v, ok := f.Get("CONTENT-type"); !ok || v != "text/plain" || !f.Has("content-TYPE") {
		t.Errorf("Get: %q %v", v, ok)
	}
	if got := f.List(); !slices.Equal(got, []Field{{Name: "content-type", Value: "text/plain"}}) {
		t.Errorf("List: %v", got)
	}
}

func TestANameMayRepeatAndOrderIsKept(t *testing.T) {
	f := must(NewFields("set-cookie", "a=1", "accept", "*/*", "Set-Cookie", "b=2"))(t)
	if v, _ := f.Get("set-cookie"); v != "a=1" {
		t.Errorf("Get is the first value, not %q", v)
	}
	if got := f.Values("SET-COOKIE"); !slices.Equal(got, []string{"a=1", "b=2"}) {
		t.Errorf("Values: %v", got)
	}
	var names []string
	for name := range f.All() {
		names = append(names, name)
	}
	if !slices.Equal(names, []string{"set-cookie", "accept", "set-cookie"}) || f.Len() != 3 {
		t.Errorf("names %v, %d fields", names, f.Len())
	}
}

func TestAMissingName(t *testing.T) {
	f := must(NewFields("a", "1"))(t)
	if v, ok := f.Get("b"); ok || v != "" || f.Values("b") != nil || f.Has("b") {
		t.Errorf("a missing name: %q %v %v", v, ok, f.Values("b"))
	}
	var none *Fields
	if _, ok := none.Get("a"); ok || none.Len() != 0 || none.Values("a") != nil || none.List() != nil {
		t.Error("nil fields hold something")
	}
	for range none.All() {
		t.Error("nil fields yield a field")
	}
}

func TestSetReplacesEveryValueOfTheName(t *testing.T) {
	f := must(NewFields("a", "1", "b", "x", "A", "2"))(t)
	must(0, f.Set("a", "3"))(t)
	if got := f.Values("a"); !slices.Equal(got, []string{"3"}) {
		t.Errorf("Values: %v", got)
	}
	if v, _ := f.Get("b"); v != "x" {
		t.Errorf("b: %q", v)
	}
}

func TestRemoveSaysWhetherThereWasOne(t *testing.T) {
	f := must(NewFields("a", "1"))(t)
	if !f.Remove("A") || f.Remove("a") || f.Len() != 0 {
		t.Error("Remove")
	}
}

func TestPairsAndACloneConvert(t *testing.T) {
	if _, err := NewFields("a"); !errors.Is(err, ErrInval) {
		t.Errorf("an odd count: %v, want ErrInval", err)
	}
	original := must(NewFields("a", "1"))(t)
	clone := original.Clone()
	must(0, clone.Add("b", "2"))(t)
	if original.Len() != 1 || !original.Equal(must(NewFields("A", "1"))(t)) {
		t.Error("a clone is not independent")
	}
	if original.Equal(must(NewFields("a", "2"))(t)) || !(*Fields)(nil).Equal(&Fields{}) {
		t.Error("Equal")
	}
}

func TestValuesAreOctets(t *testing.T) {
	// A Go string holds any octets: ISO-8859-1 é and bytes that are no
	// UTF-8 go and come back as they are.
	var f Fields
	must(0, f.Add("x", "caf\xe9"))(t)
	must(0, f.Add("y", "\xff\xfe"))(t)
	if v, _ := f.Get("x"); v != "caf\xe9" {
		t.Errorf("x: %q", v)
	}
	if v, _ := f.Get("y"); v != "\xff\xfe" {
		t.Errorf("y: %q", v)
	}
}

func TestTheLibraryJudgesWhatTheWireCannotCarry(t *testing.T) {
	var f Fields
	for _, field := range [][2]string{{"bad name", "x"}, {"", "x"}, {"a", "line\r\nbreak"}, {"a", " padded "}, {"a", "nul\x00"}} {
		if err := f.Add(field[0], field[1]); !errors.Is(err, ErrEncode) || !errors.Is(err, KindEncodeError) {
			t.Errorf("%q: %v, want ErrEncode", field, err)
		}
	}
	if f.Len() != 0 {
		t.Error("a refused field is added")
	}
	if err := f.Set("bad name", "x"); !errors.Is(err, ErrEncode) {
		t.Errorf("Set: %v", err)
	}
	if _, err := NewFields("bad name", "x"); !errors.Is(err, ErrEncode) {
		t.Errorf("NewFields: %v", err)
	}
	if err := f.Add("a\x00b", "x"); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "name") {
		t.Errorf("a NUL in a name: %v, want ErrInval naming it", err)
	}
}

func TestASensitiveValueNeverPrints(t *testing.T) {
	var f Fields
	must(0, f.AddSensitive("authorization", "Bearer secret"))(t)
	must(0, f.Add("accept", "*/*"))(t)
	if s := f.String(); strings.Contains(s, "secret") || !strings.Contains(s, "<redacted>") || !strings.Contains(s, "*/*") {
		t.Errorf("String: %s", s)
	}
	if v, _ := f.Get("authorization"); v != "Bearer secret" {
		t.Error("the value is not there to send")
	}
	if !f.List()[0].Sensitive || f.List()[1].Sensitive {
		t.Error("the flag is not kept")
	}
}

func TestTheNineMethodsAreTokens(t *testing.T) {
	for _, m := range []string{MethodGet, MethodHead, MethodPost, MethodPut, MethodDelete, MethodOptions, MethodPatch, MethodTrace, MethodConnect} {
		if err := CheckMethod(m); err != nil || strings.ToUpper(m) != m {
			t.Errorf("%s: %v", m, err)
		}
	}
	for _, m := range []string{"PROPFIND", "get", "M-SEARCH"} {
		if err := CheckMethod(m); err != nil {
			t.Errorf("%s: %v", m, err)
		}
	}
}

func TestANonTokenIsRefusedAsTheLibraryRefusesIt(t *testing.T) {
	for _, bad := range []string{"", "GE T", "GET\r\n", "G(T", "caf\xe9"} {
		if err := CheckMethod(bad); !errors.Is(err, ErrEncode) {
			t.Errorf("%q: %v, want ErrEncode", bad, err)
		}
	}
}

func TestTheSixStatusesAreTheLibrarys(t *testing.T) {
	got := []Status{StatusOK, StatusNoContent, StatusBadRequest, StatusNotFound, StatusInternalServerError, StatusNotImplemented}
	if !slices.Equal(got, []Status{200, 204, 400, 404, 500, 501}) {
		t.Errorf("%v", got)
	}
}

func TestAStatusIsClassifiedByItsHundreds(t *testing.T) {
	for _, c := range []struct {
		code                               Status
		informational, success, redirected bool
	}{
		{100, true, false, false}, {199, true, false, false}, {200, false, true, false}, {299, false, true, false},
		{301, false, false, true}, {404, false, false, false}, {999, false, false, false},
		// Outside 100 to 999 the library refuses to classify.
		{99, false, false, false}, {1000, false, false, false}, {-1, false, false, false},
	} {
		if c.code.IsInformational() != c.informational || c.code.IsSuccess() != c.success || c.code.IsRedirection() != c.redirected {
			t.Errorf("%d: %v %v %v", c.code, c.code.IsInformational(), c.code.IsSuccess(), c.code.IsRedirection())
		}
	}
}

func TestAStatusOutsideThreeDigitsIsRefused(t *testing.T) {
	for _, code := range []int{0, 99, 1000, -1} {
		if _, err := NewStatus(code); !errors.Is(err, ErrProtocol) {
			t.Errorf("%d: %v, want ErrProtocol", code, err)
		}
	}
	if s, err := NewStatus(204); s != StatusNoContent || err != nil {
		t.Errorf("204: %v %v", s, err)
	}
}

func TestAVersionIsSpelledAsProtoSpellsIt(t *testing.T) {
	for v, s := range map[HTTPVersion]string{HTTP11: "HTTP/1.1", HTTP2: "HTTP/2", HTTP3: "HTTP/3", 7: "HTTPVersion(7)"} {
		if v.String() != s {
			t.Errorf("%d: %s", int(v), v)
		}
	}
}

func TestTheEnumerationsAreTheLibrarysConstants(t *testing.T) {
	if !slices.Equal([]Protocol{ProtocolAuto, ProtocolHTTP1, ProtocolHTTP2, ProtocolHTTP3}, []Protocol{0, 1, 2, 3}) {
		t.Error("Protocol")
	}
	if !slices.Equal([]ClientAuth{ClientAuthNone, ClientAuthOptional, ClientAuthRequired}, []ClientAuth{0, 1, 2}) {
		t.Error("ClientAuth")
	}
	if schemeOf(0) != "http" || schemeOf(1) != "https" {
		t.Error("the schemes")
	}
}

func TestTheDefaultLimitsAreTheRustLibrarys(t *testing.T) {
	// Limits::DEFAULT, asserted equal in the C crate.
	if DefaultMaxHeadBytes != 64*1024 || DefaultMaxFields != 128 || DefaultMaxChunkLine != 1024 || DefaultMaxFrameSize != 16384 {
		t.Error("the defaults")
	}
}

func TestAURLReadsBackItsPartsWithTheSchemesDefaultPort(t *testing.T) {
	u := must(ParseURL("http://example.test/a/b?c=d#frag"))(t)
	if u != (URL{Scheme: "http", Host: "example.test", Port: 80, PathAndQuery: "/a/b?c=d", Authority: "example.test"}) {
		t.Errorf("%+v (a fragment is dropped)", u)
	}
	if must(ParseURL("https://example.test"))(t).Port != 443 || must(ParseURL("https://example.test"))(t).PathAndQuery != "/" {
		t.Error("https")
	}
}

func TestAPortThatIsNotTheDefaultIsInTheAuthority(t *testing.T) {
	u := must(ParseURL("http://127.0.0.1:8080/x"))(t)
	if u.Port != 8080 || u.Authority != "127.0.0.1:8080" || u.String() != "http://127.0.0.1:8080/x" {
		t.Errorf("%+v %s", u, u)
	}
}

func TestAnIPv6HostIsWithoutBracketsAndInBracketsInTheAuthority(t *testing.T) {
	u := must(ParseURL("https://[::1]:8443/"))(t)
	if u.Host != "::1" || u.Authority != "[::1]:8443" {
		t.Errorf("%+v", u)
	}
}

func TestAURLTheClientCannotRequestIsRefusedNamingTheRule(t *testing.T) {
	for _, bad := range []string{"ftp://example.test/", "http://user:pw@example.test/", "example.test", "http://exa mple.test/", ""} {
		_, err := ParseURL(bad)
		var failure *Error
		if !errors.As(err, &failure) || failure.Kind != KindInvalidUrl || failure.Message == "" {
			t.Errorf("%q: %v, want InvalidUrl with its text", bad, err)
		}
	}
	if _, err := ParseURL("http://a\x00b/"); !errors.Is(err, ErrInval) {
		t.Errorf("a NUL: %v, want ErrInval", err)
	}
}

func TestAURLIsAComparableValue(t *testing.T) {
	a, b := must(ParseURL("http://example.test/"))(t), must(ParseURL("http://example.test/"))(t)
	if a != b || a.String() != "http://example.test/" {
		t.Errorf("%v %v", a, b)
	}
}
