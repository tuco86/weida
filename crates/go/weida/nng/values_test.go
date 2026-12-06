package nng

// The unit tier: the values a caller builds and reads, the TLS terms,
// messages, broadcasts and the protocol names (the Python package's
// tests/unit/test_values.py). The certificates are made in memory.

import (
	"crypto/x509"
	"slices"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func TestTLSDefaultsToRequiredAuthenticationAndNothingElse(t *testing.T) {
	var terms TLS
	if terms.AuthMode != AuthRequired || terms.AuthMode.String() != "required" {
		t.Errorf("the zero value's mode is %s", terms.AuthMode)
	}
	// Required needs an authority, even on a listener.
	e := failed(t, terms.Validate(true), KindEINVAL)
	if !strings.Contains(e.Message, "CA") {
		t.Errorf("%+v", e)
	}
}

func TestAModeOutsideTheThreeIsRefused(t *testing.T) {
	failed(t, (&TLS{AuthMode: 7}).Validate(false), KindInvalidArgument)
}

func TestACAThatHoldsNoPEMCertificateIsRefusedWhereItIsBuilt(t *testing.T) {
	failed(t, (&TLS{CAPEM: []byte("this is not a certificate")}).Validate(false), KindEINVAL)
	failed(t, (&SocketOptions{TLS: &TLS{CAPEM: []byte("this is not a certificate")}}).Validate(), KindEINVAL)
}

func TestACAAsPEMACertificateOrSeveralIsAccepted(t *testing.T) {
	authority := testkit.NewAuthority(t, "weida nng unit test")
	other := testkit.NewAuthority(t, "weida nng other")
	for _, terms := range []*TLS{
		{CAPEM: authority.PEM},
		{CA: []*x509.Certificate{authority.Cert}},
		{CA: []*x509.Certificate{authority.Cert, other.Cert}, CAPEM: other.PEM},
	} {
		if err := terms.Validate(false); err != nil {
			t.Errorf("%v: %v", terms, err)
		}
	}
	failed(t, (&TLS{CA: []*x509.Certificate{nil}}).Validate(false), KindInvalidArgument)
}

func TestTheIdentityIsOneOrTheOther(t *testing.T) {
	authority := testkit.NewAuthority(t, "weida nng unit test")
	cert := authority.Issue(t, "server", true)
	chain, key := testkit.IdentityPEM(t, cert)
	listening := []*TLS{
		{Certificate: &cert, AuthMode: AuthNone},
		{CertificatePEM: chain, KeyPEM: key, AuthMode: AuthNone},
		{Certificate: &cert, CAPEM: authority.PEM},
	}
	for _, terms := range listening {
		if err := terms.Validate(true); err != nil {
			t.Errorf("%v: %v", terms, err)
		}
	}
	failed(t, (&TLS{Certificate: &cert, CertificatePEM: chain, KeyPEM: key}).Validate(true), KindInvalidArgument)
	// A listener needs a certificate; a certificate needs its key.
	failed(t, (&TLS{AuthMode: AuthNone}).Validate(true), KindEINVAL)
	failed(t, (&TLS{CertificatePEM: chain, AuthMode: AuthNone}).Validate(true), KindEINVAL)
}

func TestTheKeyIsWriteOnly(t *testing.T) {
	authority := testkit.NewAuthority(t, "weida nng unit test")
	chain, key := testkit.IdentityPEM(t, authority.Issue(t, "server", true))
	terms := &TLS{CertificatePEM: chain, KeyPEM: key, ServerName: "localhost"}
	if s := terms.String(); strings.Contains(s, "BEGIN") || !strings.Contains(s, "key=true") {
		t.Errorf("%q", s)
	}
}

func TestTheServerNameIsAStringWithoutANUL(t *testing.T) {
	failed(t, (&TLS{ServerName: "local\x00host", AuthMode: AuthNone}).Validate(false), KindInvalidArgument)
}

func TestOptionsCarryTheTLSTheyWereGiven(t *testing.T) {
	authority := testkit.NewAuthority(t, "weida nng unit test")
	terms := &TLS{CAPEM: authority.PEM, ServerName: "localhost"}
	if r := must((&SocketOptions{TLS: terms}).Resolved())(t); r.TLS != terms {
		t.Errorf("%v", r.TLS)
	}
}

func TestAMessageIsAHeaderAndABody(t *testing.T) {
	m := Message{Header: []byte{0, 0, 0, 1}, Body: []byte("body")}
	if !m.Equal(Message{Header: []byte{0, 0, 0, 1}, Body: []byte("body")}) || m.Equal(Message{Body: []byte("body")}) {
		t.Error("messages do not compare by value")
	}
	if !(Message{}).Equal(Message{Header: []byte{}, Body: []byte{}}) {
		t.Error("an empty header is none")
	}
	if s := m.String(); !strings.Contains(s, "header=4 bytes") {
		t.Errorf("%q", s)
	}
}

func TestAMessageRoundTripsThroughTheLibrary(t *testing.T) {
	for _, m := range []Message{{Header: []byte{0, 0, 0, 7}, Body: []byte("body")}, {}} {
		c := must(m.build())(t)
		if got := takeMessage(c); !got.Equal(m) || got.Header == nil || got.Body == nil {
			t.Errorf("%v came back as %v", m, got)
		}
	}
}

func TestABroadcastCountsBothNumbers(t *testing.T) {
	b := Broadcast{Queued: 2, Dropped: 1}
	if b != (Broadcast{2, 1}) || !strings.Contains(b.String(), "queued=2") {
		t.Errorf("%v", b)
	}
}

func TestTheProtocolNamesAreTheElevenTheLibraryHas(t *testing.T) {
	var names []string
	for _, p := range Protocols() {
		names = append(names, p.String())
		if q, ok := ProtocolNamed(p.String()); !ok || q != p {
			t.Errorf("%s does not name %#x", p, int(p))
		}
	}
	slices.Sort(names)
	want := []string{"bus", "pair0", "pair1", "pub", "pull", "push", "rep", "req", "respondent", "sub", "surveyor"}
	if !slices.Equal(names, want) {
		t.Errorf("the library's protocols are %v", names)
	}
	if _, ok := ProtocolNamed("pair"); ok {
		t.Error("NNG's pair is this package's pair0")
	}
}

func TestTheProtocolConstantsAreTheWireValues(t *testing.T) {
	if ProtocolReq != 0x30 || ProtocolRep != 0x31 || ProtocolPair1 != 0x11 || ProtocolBus != 0x70 {
		t.Error("the wire values")
	}
}

func TestEmptyBytesAreNotNone(t *testing.T) {
	// R7: optional bytes are NULL with length 0 for none and a non-NULL
	// pointer with length 0 for an empty value.
	if bytesIn(nil) != nil || bytesIn([]byte{}) == nil {
		t.Error("none and empty are one")
	}
}
