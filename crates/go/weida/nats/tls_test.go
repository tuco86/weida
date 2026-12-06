//go:build integration

package nats

// The integration tier: TLS against the scripted server speaking TLS with
// crypto/tls and throwaway certificates made here (the Python package's
// tests/integration/test_tls.py): its INFO says tls_required, it upgrades
// the connection in place when the client starts the handshake, and then
// routes as ever. No nats-server is involved, because the claim is the
// handshake: what is trusted, what is refused, and what the client says
// about it.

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
	ca := testkit.NewAuthority(t, "weida-nats-test-ca")
	m := &material{
		ca:     ca,
		other:  testkit.NewAuthority(t, "weida-nats-test-other"),
		server: ca.Issue(t, "weida-nats-test-server", true),
		client: ca.Issue(t, "weida-nats-test-client", false),
		caFile: filepath.Join(t.TempDir(), "ca.pem"),
	}
	if err := os.WriteFile(m.caFile, ca.PEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return m
}

// tlsServer starts a scripted server that speaks TLS after its INFO;
// requireClient makes it ask for a client certificate of the authority.
func tlsServer(t *testing.T, m *material, requireClient bool) *server {
	t.Helper()
	config := &tls.Config{Certificates: []tls.Certificate{m.server}}
	if requireClient {
		pool := x509.NewCertPool()
		pool.AddCert(m.ca.Cert)
		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = pool
	}
	info := fullInfo()
	info["server_id"], info["server_name"], info["tls_required"] = "TLS", "tls-peer", true
	return startServer(t, info, config)
}

func (s *server) handshake(i int) tls.ConnectionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handshakes[i]
}

func connectTLS(t *testing.T, s *server, terms *TLS, options *ConnectOptions) (*Connection, error) {
	t.Helper()
	if options == nil {
		options = &ConnectOptions{}
	}
	options.TLS = terms
	return dial(t, s, options)
}

func TestAServerTheClientTrustsIsAnEncryptedConnection(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	c := must(connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}, nil))(t)
	if !must(c.State())(t).IsUsable() || !must(c.Info())(t).TLSRequired {
		t.Error("not a usable TLS connection")
	}
	if v := s.handshake(0).Version; v != tls.VersionTLS12 && v != tls.VersionTLS13 {
		t.Errorf("TLS version %x", v)
	}
	shutdown(t, c)
}

func TestTrafficCrossesTheEncryptedConnection(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	c := must(connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}, nil))(t)
	orders := subscribed(t, c, "orders.created")
	must(0, c.Publish(t.Context(), "orders.created", []byte("sealed")))(t)
	must(0, c.Flush(t.Context()))(t)
	if msg := next(t, orders); string(msg.Payload) != "sealed" {
		t.Errorf("%s", msg.Payload)
	}
	if protocol := s.connectLine()["protocol"]; protocol != float64(1) {
		t.Errorf("CONNECT protocol %v", protocol)
	}
	shutdown(t, c)
}

func TestAnAuthorityIsAFileACertificateOrAList(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	for name, terms := range map[string]*TLS{
		"a file":                  {RootCAFiles: []string{m.caFile}, ServerName: "localhost"},
		"an x509.Certificate":     {RootCAs: []*x509.Certificate{m.ca.Cert}, ServerName: "localhost"},
		"another and the one PEM": {RootCAsPEM: append(append([]byte{}, m.other.PEM...), m.ca.PEM...), ServerName: "localhost"},
		"PEM and a file":          {RootCAsPEM: m.other.PEM, RootCAFiles: []string{m.caFile}, ServerName: "localhost"},
	} {
		c, err := connectTLS(t, s, terms, nil)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !must(c.State())(t).IsUsable() {
			t.Errorf("%s: not usable", name)
		}
		shutdown(t, c)
	}
}

func TestTheHostOfTheAddressIsTheDefaultServerName(t *testing.T) {
	// The certificate names 127.0.0.1, the host that was dialled.
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	shutdown(t, must(connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM}, nil))(t))
}

func TestTheOptionsServerNameIsTheNameWhenTheTermsHaveNone(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	shutdown(t, must(connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM}, &ConnectOptions{TLSServerName: "localhost"}))(t))
	// And it is the one checked: another name is refused.
	if _, err := connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM}, &ConnectOptions{TLSServerName: "other.example"}); err == nil {
		t.Error("a name the certificate does not carry was accepted")
	}
}

func TestAMissingAuthorityFileIsRefused(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	missing := filepath.Join(t.TempDir(), "no-such-ca.pem")
	if err := (&ConnectOptions{TLS: &TLS{RootCAFiles: []string{missing}}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("Validate: %v, want ErrConfiguration", err)
	}
	if _, err := connectTLS(t, s, &TLS{RootCAFiles: []string{missing}}, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("the connect: %v, want ErrConfiguration", err)
	}
}

func TestVerifyingWithNoAuthorityIsAConfigurationError(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	if _, err := connectTLS(t, s, &TLS{}, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestAServerOfAnotherAuthorityIsNotTrusted(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	_, err := connectTLS(t, s, &TLS{RootCAsPEM: m.other.PEM, ServerName: "localhost"}, nil)
	var failure *Error
	if !errors.As(err, &failure) || !strings.Contains(failure.Message, "UnknownIssuer") {
		t.Errorf("%v, want a refusal naming UnknownIssuer", err)
	}
}

func TestACertificateForAnotherNameIsNotAccepted(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	_, err := connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM, ServerName: "other.example"}, nil)
	var failure *Error
	if !errors.As(err, &failure) || !strings.Contains(failure.Message, "not valid for name") {
		t.Errorf("%v, want a refusal naming the name", err)
	}
}

func TestNotVerifyingAcceptsAnyCertificate(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	shutdown(t, must(connectTLS(t, s, &TLS{InsecureSkipVerify: true}, nil))(t))
}

func TestAClientIdentityIsPresentedWhenTheServerAsksForOne(t *testing.T) {
	m := tlsMaterial(t)
	chain, key := testkit.IdentityPEM(t, m.client)
	for name, terms := range map[string]*TLS{
		"as PEM":            {RootCAsPEM: m.ca.PEM, ServerName: "localhost", CertificatePEM: chain, KeyPEM: key},
		"a tls.Certificate": {RootCAsPEM: m.ca.PEM, ServerName: "localhost", Certificate: &m.client},
	} {
		s := tlsServer(t, m, true)
		c, err := connectTLS(t, s, terms, nil)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if peers := s.handshake(0).PeerCertificates; len(peers) == 0 || peers[0].Subject.CommonName != "weida-nats-test-client" {
			t.Errorf("%s: the server saw %v", name, peers)
		}
		shutdown(t, c)
	}
}

func TestWithoutTheIdentityAServerThatAsksForOneRefuses(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, true)
	if _, err := connectTLS(t, s, &TLS{RootCAsPEM: m.ca.PEM, ServerName: "localhost"}, nil); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a refused connect", err)
	}
}

func TestAPrivateKeyThatIsNotAKeyIsRefused(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	chain, _ := testkit.IdentityPEM(t, m.client)
	terms := &TLS{
		RootCAsPEM:     m.ca.PEM,
		CertificatePEM: chain,
		KeyPEM:         []byte("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
		ServerName:     "localhost",
	}
	if _, err := connectTLS(t, s, terms, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestAServerThatDemandsTLSIsANamedFailureForAClientThatGaveNone(t *testing.T) {
	m := tlsMaterial(t)
	s := tlsServer(t, m, false)
	if _, err := dial(t, s, nil); !errors.Is(err, ErrTLSRequired) || !errors.Is(err, KindTlsRequired) {
		t.Errorf("%v, want TlsRequired", err)
	}
}
