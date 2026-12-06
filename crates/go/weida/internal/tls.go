package internal

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"strings"
	"unsafe"
)

// AnchorsPEM is certs as PEM certificates, for a library that takes trust
// anchors as PEM (decision 0047: an *x509.CertPool cannot be enumerated, so
// the Go types are certificates). No certificate, or a nil one, is the
// library's EINVAL.
func AnchorsPEM(l *Library, certs []*x509.Certificate) ([]byte, error) {
	if len(certs) == 0 {
		return nil, l.Inval()
	}
	var all []byte
	for _, c := range certs {
		if c == nil {
			return nil, l.Inval()
		}
		all = append(all, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})...)
	}
	return all, nil
}

// IdentityPEM is a tls.Certificate as PEM: its chain, leaf first, and its
// private key as PKCS#8, which must be an *ecdsa.PrivateKey, an
// *rsa.PrivateKey or an ed25519.PrivateKey. Any other key, such as a
// crypto.Signer that keeps the key in a device, is the library's EINVAL
// naming case 2 of decision 0047: the libraries take the key's bytes. The
// key's PEM holds the key: the caller wipes it with clear once the library
// copied it.
func IdentityPEM(l *Library, cert tls.Certificate) (chain, key []byte, err error) {
	if len(cert.Certificate) == 0 {
		return nil, nil, fmt.Errorf("%s: the tls.Certificate holds no certificate: %w", l.Name, l.Inval())
	}
	var pkcs8 []byte
	switch k := cert.PrivateKey.(type) {
	case *ecdsa.PrivateKey, *rsa.PrivateKey, ed25519.PrivateKey:
		pkcs8, err = x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: the private key does not encode: %w", l.Name, err)
		}
	default:
		return nil, nil, fmt.Errorf("%s: the private key is a %T, not an exportable *ecdsa.PrivateKey, *rsa.PrivateKey or ed25519.PrivateKey: a key that never leaves its store needs a signer handle, which weida does not have yet (docs/decisions/0047, case 2): %w", l.Name, cert.PrivateKey, l.Inval())
	}
	defer clear(pkcs8)
	for _, der := range cert.Certificate {
		chain = append(chain, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	return chain, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), nil
}

// TLSClient is the client TLS terms of the protocol libraries with the
// core's client TLS builder (mqtt, amqp, nats, http: `<p>_tls_client_*`).
// A protocol package exposes it under its own name (`type TLS =
// internal.TLSClient`) and builds it with BuildTLSClient. The library
// judges the material (PEM that holds no certificate, a key that is no
// key, verifying with no anchor) when the terms are built.
type TLSClient struct {
	// RootCAs are certificates the server's chain must lead to. An
	// *x509.CertPool is not taken: it cannot be enumerated (decision
	// 0047).
	RootCAs []*x509.Certificate
	// RootCAsPEM are more such certificates, as PEM.
	RootCAsPEM []byte
	// RootCAFiles name PEM files of more such certificates, which the
	// library reads when the terms are built.
	RootCAFiles []string
	// Certificate is the client's own certificate chain and key, which it
	// presents to a server that asks for one; nil for none. The key must
	// be exportable (IdentityPEM).
	Certificate *tls.Certificate
	// CertificatePEM and KeyPEM are that identity as PEM instead, the chain
	// leaf first; both or neither, and not with Certificate.
	CertificatePEM []byte
	KeyPEM         []byte
	// ServerName is the name the server's certificate must carry, in place
	// of the dialled host; "" for the host. A library whose terms have no
	// server name (http) refuses it with EINVAL.
	ServerName string
	// InsecureSkipVerify accepts any certificate the server presents:
	// signatures are still checked, nothing is authenticated.
	InsecureSkipVerify bool
}

// TLSClientFuncs are a library's `<p>_tls_client_*` functions, each through
// its go_ wrapper. b is the builder New made.
type TLSClientFuncs struct {
	New            func(e *Record) (b unsafe.Pointer, rc int)
	AddAnchorsPEM  func(b unsafe.Pointer, pem []byte, e *Record) int
	AddAnchorsPath func(b unsafe.Pointer, path string, e *Record) int
	SetIdentityPEM func(b unsafe.Pointer, chain, key []byte, e *Record) int
	// SetServerName is nil for a library whose terms have none (http).
	SetServerName func(b unsafe.Pointer, name string, e *Record) int
	SetVerify     func(b unsafe.Pointer, verify bool, e *Record) int
	Drop          func(b unsafe.Pointer)
}

// BuildTLSClient builds t with the library's functions f and returns the
// builder, which the caller hands to the call that copies it (a connect
// option's set_tls) and then drops with f.Drop. Strings are checked here,
// so f's functions take them as Go strings without a NUL in them.
func (l *Library) BuildTLSClient(t *TLSClient, f *TLSClientFuncs) (unsafe.Pointer, error) {
	switch {
	case t.Certificate != nil && (t.CertificatePEM != nil || t.KeyPEM != nil):
		return nil, fmt.Errorf("%s: a TLS identity is either Certificate or CertificatePEM and KeyPEM: %w", l.Name, l.Inval())
	case (t.CertificatePEM == nil) != (t.KeyPEM == nil):
		return nil, fmt.Errorf("%s: CertificatePEM and KeyPEM come together: %w", l.Name, l.Inval())
	case t.ServerName != "" && f.SetServerName == nil:
		return nil, fmt.Errorf("%s: these TLS terms have no server name: %w", l.Name, l.Inval())
	case strings.IndexByte(t.ServerName, 0) >= 0:
		return nil, l.Inval()
	}
	for _, path := range t.RootCAFiles {
		if strings.IndexByte(path, 0) >= 0 {
			return nil, l.Inval()
		}
	}
	chain, key := t.CertificatePEM, t.KeyPEM
	if t.Certificate != nil {
		var err error
		chain, key, err = IdentityPEM(l, *t.Certificate)
		if err != nil {
			return nil, err
		}
		defer clear(key)
	}
	var anchors []byte
	if len(t.RootCAs) > 0 {
		var err error
		if anchors, err = AnchorsPEM(l, t.RootCAs); err != nil {
			return nil, err
		}
	}

	var e Record
	b, rc := f.New(&e)
	if err := l.Check(rc, &e); err != nil {
		return nil, err
	}
	steps := []func() int{}
	for _, pemBytes := range [][]byte{anchors, t.RootCAsPEM} {
		if len(pemBytes) > 0 {
			steps = append(steps, func() int { return f.AddAnchorsPEM(b, pemBytes, &e) })
		}
	}
	for _, path := range t.RootCAFiles {
		steps = append(steps, func() int { return f.AddAnchorsPath(b, path, &e) })
	}
	if chain != nil {
		steps = append(steps, func() int { return f.SetIdentityPEM(b, chain, key, &e) })
	}
	if t.ServerName != "" {
		steps = append(steps, func() int { return f.SetServerName(b, t.ServerName, &e) })
	}
	steps = append(steps, func() int { return f.SetVerify(b, !t.InsecureSkipVerify, &e) })
	for _, step := range steps {
		if err := l.Check(step(), &e); err != nil {
			f.Drop(b)
			return nil, err
		}
	}
	return b, nil
}
