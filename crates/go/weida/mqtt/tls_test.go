//go:build integration

package mqtt

// The integration tier: TLS (mqtts) against a scripted peer that speaks
// TLS with crypto/tls and throwaway certificates made here: what is
// trusted, what is refused, and what the client says about it (the Python
// package's tests/integration/test_tls.py). The peer answers a CONNECT
// with a CONNACK and reads until the client goes; the claim is the
// handshake.

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// authority is a throwaway certificate authority.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newAuthority(t *testing.T, name string) *authority {
	t.Helper()
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der := must(x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key))(t)
	return &authority{
		cert: must(x509.ParseCertificate(der))(t),
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// issue is a certificate of the authority's for the subject, a server's
// for localhost and 127.0.0.1 or a client's.
func (a *authority) issue(t *testing.T, name string, server bool) tls.Certificate {
	t.Helper()
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		template.DNSNames = []string{"localhost"}
		template.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	der := must(x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key))(t)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: must(x509.ParseCertificate(der))(t)}
}

// material is the certificates every TLS test uses.
type material struct {
	ca, other *authority
	server    tls.Certificate
	client    tls.Certificate
	caFile    string
}

func tlsMaterial(t *testing.T) *material {
	t.Helper()
	ca := newAuthority(t, "weida-mqtt-test-ca")
	m := &material{
		ca:     ca,
		other:  newAuthority(t, "weida-mqtt-test-other"),
		server: ca.issue(t, "weida-mqtt-test-server", true),
		client: ca.issue(t, "weida-mqtt-test-client", false),
		caFile: filepath.Join(t.TempDir(), "ca.pem"),
	}
	if err := os.WriteFile(m.caFile, ca.pem, 0o600); err != nil {
		t.Fatal(err)
	}
	return m
}

// handshake is what the TLS peer saw of a client.
type handshake struct {
	version uint16
	chain   []*x509.Certificate
}

// tlsPeer starts a TLS peer; requireClient makes it ask for a client
// certificate of the authority.
func tlsPeer(t *testing.T, m *material, requireClient bool) (*peer, <-chan handshake) {
	t.Helper()
	config := &tls.Config{Certificates: []tls.Certificate{m.server}}
	if requireClient {
		pool := x509.NewCertPool()
		pool.AddCert(m.ca.cert)
		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = pool
	}
	seen := make(chan handshake, 8)
	p := startPeer(t, config, func(l *link) {
		l.must(pCONNECT)
		state := l.conn.(*tls.Conn).ConnectionState()
		seen <- handshake{state.Version, state.PeerCertificates}
		l.send(connack(false, 0, props()))
		l.drain()
	})
	return p, seen
}

// connectTLS connects with terms; the test's end closes what it made.
func connectTLS(t *testing.T, address string, terms *TLS, id string) (*Client, error) {
	t.Helper()
	c := newContext(t, 1)
	client, events, err := c.Connect(t.Context(), address, &ConnectOptions{ClientID: id, TLS: terms, ConnectTimeout: 5 * time.Second}, nil)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() {
		client.Close()
		events.Close()
	})
	return client, nil
}

func TestAServerTheClientTrustsIsAnEncryptedConnection(t *testing.T) {
	m := tlsMaterial(t)
	p, seen := tlsPeer(t, m, false)
	client := must(connectTLS(t, p.address, &TLS{RootCAsPEM: m.ca.pem, ServerName: "localhost"}, "tls-1"))(t)
	if !client.IsEncrypted() {
		t.Error("a TLS connection says it is not encrypted")
	}
	if h := <-seen; h.version != tls.VersionTLS12 && h.version != tls.VersionTLS13 {
		t.Errorf("TLS version %x", h.version)
	}
	disconnect(t, client)
	client.Close()
	p.ok(t)
}

func TestAnAuthorityIsAFileACertificateOrAList(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, false)
	for name, terms := range map[string]*TLS{
		"a file":                  {RootCAFiles: []string{m.caFile}, ServerName: "localhost"},
		"an x509.Certificate":     {RootCAs: []*x509.Certificate{m.ca.cert}, ServerName: "localhost"},
		"another and the one PEM": {RootCAsPEM: append(append([]byte{}, m.other.pem...), m.ca.pem...), ServerName: "localhost"},
		"PEM and a file":          {RootCAsPEM: m.other.pem, RootCAFiles: []string{m.caFile}, ServerName: "localhost"},
	} {
		client, err := connectTLS(t, p.address, terms, "tls-anchors")
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !client.IsEncrypted() {
			t.Errorf("%s: not encrypted", name)
		}
		disconnect(t, client)
	}
}

func TestTheHostOfTheAddressIsTheDefaultServerName(t *testing.T) {
	// The certificate names 127.0.0.1, the host of the address.
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, false)
	client := must(connectTLS(t, p.address, &TLS{RootCAsPEM: m.ca.pem}, "tls-host"))(t)
	if !client.IsEncrypted() {
		t.Error("not encrypted")
	}
	disconnect(t, client)
}

func TestAMissingAuthorityFileIsRefusedWhereTheOptionsAreBuilt(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-ca.pem")
	if err := (&ConnectOptions{TLS: &TLS{RootCAFiles: []string{missing}}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestAServerOfAnotherAuthorityIsNotTrusted(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, false)
	_, err := connectTLS(t, p.address, &TLS{RootCAsPEM: m.other.pem, ServerName: "localhost"}, "tls-other")
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindIo || !strings.Contains(failure.Message, "UnknownIssuer") {
		t.Errorf("%v, want Io naming UnknownIssuer", err)
	}
}

func TestACertificateForAnotherNameIsNotAccepted(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, false)
	_, err := connectTLS(t, p.address, &TLS{RootCAsPEM: m.ca.pem, ServerName: "other.example"}, "tls-name")
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindIo || !strings.Contains(failure.Message, "not valid for name") {
		t.Errorf("%v, want Io naming the name", err)
	}
}

func TestNotVerifyingAcceptsAnyCertificate(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, false)
	client := must(connectTLS(t, p.address, &TLS{InsecureSkipVerify: true}, "tls-any"))(t)
	if !client.IsEncrypted() {
		t.Error("not encrypted")
	}
	disconnect(t, client)
}

func TestAClientIdentityIsPresentedWhenTheServerAsksForOne(t *testing.T) {
	m := tlsMaterial(t)
	key := must(x509.MarshalPKCS8PrivateKey(m.client.PrivateKey))(t)
	for name, terms := range map[string]*TLS{
		"as PEM":            {RootCAsPEM: m.ca.pem, ServerName: "localhost", CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: m.client.Certificate[0]}), KeyPEM: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})},
		"a tls.Certificate": {RootCAsPEM: m.ca.pem, ServerName: "localhost", Certificate: &m.client},
	} {
		p, seen := tlsPeer(t, m, true)
		client, err := connectTLS(t, p.address, terms, "tls-identity")
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if h := <-seen; len(h.chain) == 0 || h.chain[0].Subject.CommonName != "weida-mqtt-test-client" {
			t.Errorf("%s: the server saw %v", name, h.chain)
		}
		disconnect(t, client)
	}
}

func TestWithoutTheIdentityAServerThatAsksForOneRefuses(t *testing.T) {
	m := tlsMaterial(t)
	p, _ := tlsPeer(t, m, true)
	if _, err := connectTLS(t, p.address, &TLS{RootCAsPEM: m.ca.pem, ServerName: "localhost"}, "tls-no-identity"); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a refused connect", err)
	}
}

func TestAPrivateKeyThatIsNotAKeyIsRefused(t *testing.T) {
	m := tlsMaterial(t)
	terms := &TLS{
		RootCAsPEM:     m.ca.pem,
		CertificatePEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: m.client.Certificate[0]}),
		KeyPEM:         []byte("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"),
	}
	if err := (&ConnectOptions{TLS: terms}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}
