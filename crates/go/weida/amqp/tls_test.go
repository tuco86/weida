//go:build integration

package amqp

// The integration tier: TLS (amqps) against a scripted peer that speaks
// TLS with crypto/tls and throwaway certificates made here, and the SASL
// mechanism that goes with it: what is trusted, what is refused, and what
// the client says about itself (the Python package's
// tests/integration/test_tls.py). TLS reaches the connection in the two
// ways of Part 5 section 5.2: direct (a TLS listener, what amqps means)
// and layered (the TLS protocol header in the clear, then TLS on the same
// socket, then the AMQP header again inside it).

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// material is the certificates every TLS test uses.
type material struct {
	ca, other *testkit.Authority
	server    tls.Certificate
	client    tls.Certificate
	caFile    string
}

func tlsMaterial(t *testing.T) *material {
	t.Helper()
	ca := testkit.NewAuthority(t, "weida-amqp-test-ca")
	m := &material{
		ca:     ca,
		other:  testkit.NewAuthority(t, "weida-amqp-test-other"),
		server: ca.Issue(t, "weida-amqp-test-server", true),
		client: ca.Issue(t, "weida-amqp-test-client", false),
		caFile: filepath.Join(t.TempDir(), "ca.pem"),
	}
	if err := os.WriteFile(m.caFile, ca.PEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return m
}

// tlsPeer starts a TLS peer in mode that serves a session; requireClient
// makes it ask for a client certificate of the authority, and mechanism,
// when not "", makes it offer that SASL mechanism, whose init it hands to
// the test.
func tlsPeer(t *testing.T, m *material, mode tlsMode, requireClient bool, mechanism string) (*peer, <-chan saslInit) {
	t.Helper()
	config := &tls.Config{Certificates: []tls.Certificate{m.server}}
	if requireClient {
		pool := x509.NewCertPool()
		pool.AddCert(m.ca.Cert)
		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = pool
	}
	seen := make(chan saslInit, 4)
	p := startTLSPeer(t, mode, config, func(c *pconn) {
		if mechanism != "" {
			mech, response := c.sasl(mechanism)
			seen <- saslInit{mech, response}
		}
		c.handshake()
		c.answerBegin(400)
		c.expectClose()
	})
	return p, seen
}

// connectTLS connects to the peer with terms and options and runs a
// session over it to its close.
func connectTLS(t *testing.T, p *peer, options *ConnectOptions) error {
	t.Helper()
	options.ContainerID = "tls"
	conn, err := Connect(t.Context(), "127.0.0.1", p.port, options)
	if err != nil {
		return err
	}
	defer conn.Close()
	session, err := conn.Begin(t.Context(), nil)
	if err != nil {
		return err
	}
	defer session.Close()
	return conn.Shutdown(t.Context())
}

func TestAServerTheClientTrustsIsAnEncryptedConnection(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
	handshakes, failures := p.seen()
	if len(handshakes) != 1 || handshakes[0].Version < tls.VersionTLS12 || len(failures) != 0 {
		t.Errorf("%v %v", handshakes, failures)
	}
}

func TestLayeredTLSIsNegotiatedInBand(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, layered, false, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}, TLSMode: TLSModeLayered}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
	if handshakes, _ := p.seen(); len(handshakes) != 1 {
		t.Errorf("%v", handshakes)
	}
}

func TestAnAuthorityIsPEMAFileCertificatesOrAList(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	for what, terms := range map[string]*TLS{
		"PEM":          {RootCAsPEM: m.ca.PEM},
		"a file":       {RootCAFiles: []string{m.caFile}},
		"certificates": {RootCAs: []*x509.Certificate{m.other.Cert, m.ca.Cert}},
		"a list":       {RootCAsPEM: m.other.PEM, RootCAFiles: []string{m.caFile}},
	} {
		terms.ServerName = "localhost"
		if err := connectTLS(t, p, &ConnectOptions{TLS: terms}); err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
	p.ok(t)
	if handshakes, _ := p.seen(); len(handshakes) != 4 {
		t.Errorf("%d handshakes", len(handshakes))
	}
}

func TestTheHostOfTheConnectionIsTheDefaultServerName(t *testing.T) {
	// The certificate names 127.0.0.1, the host of the connection.
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{RootCAsPEM: m.ca.PEM}}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
}

func refusedTLS(t *testing.T, p *peer, terms *TLS, want string) {
	t.Helper()
	err := connectTLS(t, p, &ConnectOptions{TLS: terms})
	var refused *Error
	if !errors.As(err, &refused) || refused.Kind != KindTls || !strings.Contains(refused.Message, want) {
		t.Errorf("%v, want Tls saying %q", err, want)
	}
}

func TestAServerOfAnotherAuthorityIsNotTrusted(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	refusedTLS(t, p, &TLS{RootCAsPEM: m.other.PEM, ServerName: "localhost"}, "UnknownIssuer")
	p.ok(t)
}

func TestACertificateForAnotherNameIsNotAccepted(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	refusedTLS(t, p, &TLS{RootCAsPEM: m.ca.PEM, ServerName: "other.example"}, "not valid for name")
	p.ok(t)
}

func TestTheServerNameCanBeSetOnTheConnectionInstead(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{RootCAsPEM: m.ca.PEM}, TLSServerName: "localhost"}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
}

func TestNotVerifyingAcceptsAnyCertificate(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, false, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{InsecureSkipVerify: true}}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
}

func TestVerifyingWithNoAuthorityIsRefusedBeforeASocketIsOpened(t *testing.T) {
	_, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{TLS: &TLS{}})
	if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "trust anchor") {
		t.Errorf("%v", err)
	}
	// Text that holds no certificate adds no anchor.
	if _, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{TLS: &TLS{RootCAsPEM: []byte("not a certificate")}}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v", err)
	}
}

func TestAMissingAuthorityFileIsRefused(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-ca.pem")
	if _, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{TLS: &TLS{RootCAFiles: []string{missing}}}); err == nil {
		t.Error("a missing file was taken")
	}
}

func TestAPrivateKeyThatIsNotAKeyIsRefused(t *testing.T) {
	m := tlsMaterial(t)
	chain, _ := testkit.IdentityPEM(t, m.client)
	terms := &TLS{RootCAsPEM: m.ca.PEM, CertificatePEM: chain, KeyPEM: []byte("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")}
	if _, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{TLS: terms}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v", err)
	}
}

func TestAModeWithoutTermsIsRefused(t *testing.T) {
	if _, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{TLSMode: TLSModeDirect}); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "TLS") {
		t.Errorf("%v", err)
	}
}

func TestAClientIdentityIsPresentedAndExternalAuthenticatesWithIt(t *testing.T) {
	m := tlsMaterial(t)
	p, seen := tlsPeer(t, m, direct, true, "EXTERNAL")
	if err := connectTLS(t, p, &ConnectOptions{
		TLS:          &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost", Certificate: &m.client},
		SASLExternal: &SASLExternal{},
	}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
	handshakes, _ := p.seen()
	if len(handshakes) != 1 || len(handshakes[0].PeerCertificates) == 0 || handshakes[0].PeerCertificates[0].Subject.CommonName != "weida-amqp-test-client" {
		t.Fatalf("%v", handshakes)
	}
	// EXTERNAL says "the identity is in the certificate", so it sends none.
	if init := <-seen; init.mechanism != "EXTERNAL" || len(init.response) != 0 {
		t.Errorf("%+v", init)
	}
}

func TestAnExternalAuthorizationIdentityIsTheInitialResponse(t *testing.T) {
	m := tlsMaterial(t)
	p, seen := tlsPeer(t, m, direct, true, "EXTERNAL")
	chain, key := testkit.IdentityPEM(t, m.client)
	if err := connectTLS(t, p, &ConnectOptions{
		TLS:          &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost", CertificatePEM: chain, KeyPEM: key},
		SASLExternal: &SASLExternal{AuthzID: "alice"},
	}); err != nil {
		t.Fatal(err)
	}
	p.ok(t)
	if init := <-seen; init.mechanism != "EXTERNAL" || string(init.response) != "alice" {
		t.Errorf("%+v", init)
	}
}

func TestWithoutTheIdentityAServerThatAsksForOneRefuses(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, direct, true, "")
	if err := connectTLS(t, p, &ConnectOptions{TLS: &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}}); err == nil {
		t.Error("connected without the identity the server asked for")
	}
	p.ok(t)
	if _, failures := p.seen(); len(failures) == 0 {
		t.Error("the server saw no refused handshake")
	}
}
