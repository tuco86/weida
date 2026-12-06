//go:build integration

package nng

// The integration tier: tls+tcp:// between two sockets of this package
// (the Python package's tests/integration/test_tls.py), with certificates
// made in memory by testkit.NewAuthority: what is trusted, what is
// refused, and what the pipe says about its peer. The library has both
// sides of TLS, so no scripted peer is needed.

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// certificates is an authority, a server certificate of it for localhost
// and 127.0.0.1, a client certificate of it, and another authority.
type certificates struct {
	authority, other *testkit.Authority
	server, client   tls.Certificate
}

func makeCertificates(t *testing.T) *certificates {
	authority := testkit.NewAuthority(t, "weida nng test authority")
	return &certificates{
		authority: authority,
		other:     testkit.NewAuthority(t, "weida nng other authority"),
		server:    authority.Issue(t, "weida-nng-test-server", true),
		client:    authority.Issue(t, "weida-nng-test-client", false),
	}
}

// serverTLS is a listener that asks for no client certificate: the zero
// AuthMode, AuthRequired, needs an authority to validate clients against.
func (c *certificates) serverTLS() *TLS {
	return &TLS{Certificate: &c.server, AuthMode: AuthNone}
}

func (c *certificates) clientTLS(authority *testkit.Authority) *TLS {
	return &TLS{CA: []*x509.Certificate{authority.Cert}, ServerName: "localhost"}
}

// pair is a REP listening and a REQ dialling over TLS, and the URL.
func pair(t *testing.T, c *Context, listening, dialling *TLS) (*RepSocket, *ReqSocket, string) {
	t.Helper()
	server := held(NewRepSocket(c, &SocketOptions{TLS: listening}))(t)
	client := held(NewReqSocket(c, &SocketOptions{TLS: dialling}))(t)
	url := must(server.Listen(bg, "tls+tcp://127.0.0.1:0", nil))(t)
	if !strings.HasPrefix(url, "tls+tcp://127.0.0.1:") {
		t.Fatalf("%q", url)
	}
	return server, client, url
}

func TestARequestCrossesATLSPipeTheDiallerVerified(t *testing.T) {
	certs := makeCertificates(t)
	c := newContext(t)
	server, client, url := pair(t, c, certs.serverTLS(), certs.clientTLS(certs.authority))
	must(client.Dial(bg, url, nil))(t)
	done(t, client.Send(bg, []byte("over tls")))
	if got := must(server.Recv(bg))(t); string(got) != "over tls" {
		t.Fatalf("%q", got)
	}
	done(t, server.Send(bg, []byte("sealed")))
	if got := must(client.Recv(bg))(t); string(got) != "sealed" {
		t.Fatalf("%q", got)
	}
	pipe := must(client.Pipes())(t)[0]
	if pipe.Role != RoleDial || pipe.TLSVerified == nil || !*pipe.TLSVerified || !strings.HasPrefix(pipe.URL, "tls+tcp://") || pipe.Peer != ProtocolRep {
		t.Errorf("%+v", pipe)
	}
	if pipe.TLSCommonName != "weida-nng-test-server" || !strings.Contains(strings.Join(pipe.TLSAltNames, ","), "localhost") {
		t.Errorf("the server's certificate: %q %q", pipe.TLSCommonName, pipe.TLSAltNames)
	}
	// An ordinary TCP pipe says nothing about TLS.
	plain := held(NewPullSocket(c, nil))(t)
	pusher := held(NewPushSocket(c, nil))(t)
	connected(t, plain, pusher, "tcp://127.0.0.1:0")
	if verified := must(pusher.Pipes())(t)[0].TLSVerified; verified != nil {
		t.Errorf("a TCP pipe is verified %v", *verified)
	}
}

func TestAServerTheDiallerDoesNotTrustIsAPeerAuthenticationFailure(t *testing.T) {
	certs := makeCertificates(t)
	_, client, url := pair(t, newContext(t), certs.serverTLS(), certs.clientTLS(certs.other))
	_, err := client.Dial(bg, url, nil)
	failed(t, err, KindEPEERAUTH)
	if client.PipeCount() != 0 {
		t.Error("an untrusted server became a pipe")
	}
}

func TestACertificateForAnotherNameIsRefused(t *testing.T) {
	certs := makeCertificates(t)
	wrong := &TLS{CAPEM: certs.authority.PEM, ServerName: "elsewhere.example"}
	_, client, url := pair(t, newContext(t), certs.serverTLS(), wrong)
	_, err := client.Dial(bg, url, nil)
	failed(t, err, KindEPEERAUTH)
}

func TestAListenerThatAsksForAClientCertificateSeesIt(t *testing.T) {
	certs := makeCertificates(t)
	listening := &TLS{CA: []*x509.Certificate{certs.authority.Cert}, Certificate: &certs.server, AuthMode: AuthRequired}
	chain, key := testkit.IdentityPEM(t, certs.client)
	dialling := &TLS{CAPEM: certs.authority.PEM, ServerName: "localhost", CertificatePEM: chain, KeyPEM: key}
	server, client, url := pair(t, newContext(t), listening, dialling)
	must(client.Dial(bg, url, nil))(t)
	done(t, client.Send(bg, []byte("who am I")))
	if got := must(server.Recv(bg))(t); string(got) != "who am I" {
		t.Fatalf("%q", got)
	}
	pipe := must(server.Pipes())(t)[0]
	if pipe.Role != RoleListen || pipe.TLSVerified == nil || !*pipe.TLSVerified || pipe.TLSCommonName != "weida-nng-test-client" {
		t.Errorf("%+v", pipe)
	}
}

func TestADiallerWithNoCertificateIsRefusedWhereOneIsRequired(t *testing.T) {
	certs := makeCertificates(t)
	listening := &TLS{CA: []*x509.Certificate{certs.authority.Cert}, Certificate: &certs.server}
	server, client, url := pair(t, newContext(t), listening, certs.clientTLS(certs.authority))
	_, err := client.Dial(bg, url, nil)
	var e *Error
	if !errors.As(err, &e) || !strings.Contains(e.Message, "CertificateRequired") {
		t.Fatalf("%v, want the peer's alert", err)
	}
	if server.PipeCount() != 0 || client.PipeCount() != 0 {
		t.Error("a refused connection became a pipe")
	}
}

func TestAListenerWithNoCertificateIsRefusedWhenItListens(t *testing.T) {
	c := newContext(t)
	bare := held(NewRepSocket(c, &SocketOptions{TLS: &TLS{AuthMode: AuthNone}}))(t)
	_, err := bare.Listen(bg, "tls+tcp://127.0.0.1:0", nil)
	failed(t, err, KindEINVAL)
}

func TestTheAuthoritiesAreReadFromFilesWhenTheTermsAreBuilt(t *testing.T) {
	certs := makeCertificates(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "ca.pem")
	done(t, os.WriteFile(path, certs.authority.PEM, 0o600))
	dialling := &TLS{CAFiles: []string{path}, ServerName: "localhost"}
	server, client, url := pair(t, newContext(t), certs.serverTLS(), dialling)
	must(client.Dial(bg, url, nil))(t)
	done(t, client.Send(bg, []byte("trusted by file")))
	if got := must(server.Recv(bg))(t); string(got) != "trusted by file" {
		t.Fatalf("%q", got)
	}
	missing := &TLS{CAFiles: []string{filepath.Join(dir, "missing.pem")}}
	if err := missing.Validate(false); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%v, want the file's absence", err)
	}
	if _, err := NewReqSocket(newContext(t), &SocketOptions{TLS: missing}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a socket of missing terms: %v", err)
	}
}
