package testkit

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// Authority is a throwaway certificate authority for a test's TLS peers
// (a crypto/tls listener standing in for a broker or a server): made in
// memory, so a package's TLS tests need no openssl command line.
type Authority struct {
	Cert *x509.Certificate
	Key  *ecdsa.PrivateKey
	// PEM is Cert as PEM, a trust anchor for the client under test.
	PEM []byte
}

var serial atomic.Int64

// NewAuthority makes an authority named name, valid for a day either side
// of now.
func NewAuthority(t *testing.T, name string) *Authority {
	t.Helper()
	key := Must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial.Add(1)),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-24 * time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der := Must(x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key))(t)
	return &Authority{
		Cert: Must(x509.ParseCertificate(der))(t),
		Key:  key,
		PEM:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// Issue is a certificate of the authority's named name: a server's, for
// localhost and 127.0.0.1, or a client's. Its Leaf is set.
func (a *Authority) Issue(t *testing.T, name string, server bool) tls.Certificate {
	t.Helper()
	key := Must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial.Add(1)),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-24 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		template.DNSNames = []string{"localhost"}
		template.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	der := Must(x509.CreateCertificate(rand.Reader, template, a.Cert, &key.PublicKey, a.Key))(t)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: Must(x509.ParseCertificate(der))(t)}
}

// IdentityPEM is a certificate Issue made as PEM: its chain and its key
// (PKCS#8), for a client under test that takes its identity as PEM.
func IdentityPEM(t *testing.T, cert tls.Certificate) (chain, key []byte) {
	t.Helper()
	for _, der := range cert.Certificate {
		chain = append(chain, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	pkcs8 := Must(x509.MarshalPKCS8PrivateKey(cert.PrivateKey))(t)
	return chain, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
}
