//go:build integration

package http

// The integration tier: HTTPS speaking HTTP/1.1 or negotiating HTTP/2 by
// ALPN, HTTP/3 over QUIC, a client certificate, and the refusals, the
// package's own client against its own server with throwaway certificates
// made here by testkit.NewAuthority (the Python package's
// tests/integration/test_tls.py).

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// material is the certificates every TLS test uses: the server's names
// localhost and 127.0.0.1, elsewhere's only elsewhere.test.
type material struct {
	ca, other *testkit.Authority
	server    tls.Certificate
	elsewhere tls.Certificate
	client    tls.Certificate
	caFile    string
}

func tlsMaterial(t *testing.T) *material {
	t.Helper()
	ca := testkit.NewAuthority(t, "weida-http-test-ca")
	m := &material{
		ca:        ca,
		other:     testkit.NewAuthority(t, "weida-http-test-other"),
		server:    ca.Issue(t, "weida-http-test-server", true),
		elsewhere: issueFor(t, ca, "elsewhere.test"),
		client:    ca.Issue(t, "weida-http-test-client", false),
		caFile:    filepath.Join(t.TempDir(), "ca.pem"),
	}
	if err := os.WriteFile(m.caFile, ca.PEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return m
}

// issueFor is a server certificate of the authority a for the DNS name
// alone: no localhost, no address.
func issueFor(t *testing.T, a *testkit.Authority, name string) tls.Certificate {
	t.Helper()
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-24 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der := must(x509.CreateCertificate(rand.Reader, template, a.Cert, &key.PublicKey, a.Key))(t)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// secured is a server bound to TLS, or QUIC, with the application running,
// presenting terms, and its base URL.
func secured(t *testing.T, terms *ServerTLS, quic bool) (*app, string) {
	t.Helper()
	server := must(NewServer(nil, nil))(t)
	bind := server.BindTLS
	if quic {
		bind = server.BindQUIC
	}
	address := must(bind(t.Context(), "127.0.0.1:0", terms))(t)
	return serve(t, server), "https://" + address.String()
}

func TestARequestRunsOverEachProtocolWithTheSameCalls(t *testing.T) {
	m := tlsMaterial(t)
	for _, c := range []struct {
		name     string
		protocol Protocol
		quic     bool
		version  HTTPVersion
	}{
		{"https-http1", ProtocolHTTP1, false, HTTP11},
		{"https-alpn-http2", ProtocolAuto, false, HTTP2},
		{"https-http2", ProtocolHTTP2, false, HTTP2},
		{"quic-http3", ProtocolHTTP3, true, HTTP3},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			a, base := secured(t, &ServerTLS{Certificate: &m.server}, c.quic)
			client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.ca.PEM}, Protocol: c.protocol})

			r, body := get(t, client, base+"/three")
			version, _ := r.Header.Get("x-version")
			scheme, _ := r.Header.Get("x-scheme")
			if r.Status != StatusOK || r.Version != c.version || version != c.version.String() || scheme != "https" || string(body) != "abc" {
				t.Errorf("%s, x-version %q, x-scheme %q, %q", r, version, scheme, body)
			}

			sent := pattern(256 << 10)
			echoed := must(client.Request(ctx, MethodPost, base+"/echo", nil, sent))(t)
			if got := must(echoed.Body.ReadAll(ctx, 1<<20))(t); echoed.Version != c.version || !bytes.Equal(got, sent) {
				t.Errorf("%s: %d bytes echoed", echoed, len(got))
			}
			echoed.Body.Close()

			streamed := must(client.Request(ctx, MethodGet, base+"/stream", nil, nil))(t)
			var all []byte
			for chunk, err := range streamed.Body.Chunks(ctx) {
				if err != nil {
					t.Fatal(err)
				}
				all = append(all, chunk...)
			}
			trailers := must(streamed.Body.Trailers())(t)
			if end, _ := trailers.Get("x-end"); string(all) != "onetwothree" || end != "done" {
				t.Errorf("%q, trailers %v", all, trailers)
			}
			streamed.Body.Close()

			o := must(client.Open(ctx, MethodPut, base+"/trailers", nil))(t)
			must(0, o.Write(ctx, []byte("upload")))(t)
			uploaded := must(o.Finish(ctx, must(NewFields("x-in", "carried"))(t)))(t)
			o.Close()
			if got := must(uploaded.Body.ReadAll(ctx, 100))(t); string(got) != "carried" {
				t.Errorf("%q", got)
			}
			uploaded.Body.Close()
			a.stop(t)
		})
	}
}

func TestFiftyRequestsShareOneHTTP2Connection(t *testing.T) {
	m := tlsMaterial(t)
	a, base := secured(t, &ServerTLS{Certificate: &m.server}, false)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.ca.PEM}})
	// One request first (B-394): requests that dial the origin at the same
	// moment each make an HTTP/2 connection, and the library closes all but
	// the first of them after its request, which the peer sees as a reset.
	if r, _ := get(t, client, base+"/three"); r.Version != HTTP2 {
		t.Fatalf("%s", r)
	}
	echoed := make([][]byte, 50)
	failed := make([]error, 50)
	var wg sync.WaitGroup
	for n := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := client.Request(t.Context(), MethodPost, base+"/echo", nil, pattern(2000+n))
			if err != nil {
				failed[n] = err
				return
			}
			defer r.Body.Close()
			if r.Version != HTTP2 {
				failed[n] = errors.New(r.String())
				return
			}
			echoed[n], failed[n] = r.Body.ReadAll(t.Context(), 1<<20)
		}()
	}
	wg.Wait()
	for n := range 50 {
		if failed[n] != nil || !bytes.Equal(echoed[n], pattern(2000+n)) {
			t.Errorf("request %d: %v, %d bytes", n, failed[n], len(echoed[n]))
		}
	}
	a.stop(t)
}

func TestACertificateOfAnotherAuthorityIsRefused(t *testing.T) {
	m := tlsMaterial(t)
	a, base := secured(t, &ServerTLS{Certificate: &m.server}, false)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.other.PEM}})
	if _, err := client.Request(t.Context(), MethodGet, base+"/three", nil, nil); !errors.Is(err, ErrTLS) {
		t.Errorf("%v, want ErrTLS", err)
	}
	a.stop(t)
}

func TestNoVerificationAcceptsAnyCertificate(t *testing.T) {
	m := tlsMaterial(t)
	a, base := secured(t, &ServerTLS{Certificate: &m.server}, false)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.other.PEM, InsecureSkipVerify: true}})
	if r, _ := get(t, client, base+"/three"); r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	a.stop(t)
}

func TestTheNameCheckedIsTheHostOfTheURL(t *testing.T) {
	// The server certificate carries localhost and 127.0.0.1, elsewhere's
	// only elsewhere.test: the same URL host, 127.0.0.1, is accepted by the
	// first server and refused by the second.
	m := tlsMaterial(t)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.ca.PEM}})
	a, base := secured(t, &ServerTLS{Certificate: &m.server}, false)
	port := base[strings.LastIndexByte(base, ':'):]
	for _, host := range []string{"127.0.0.1", "localhost"} {
		if r, _ := get(t, client, "https://"+host+port+"/three"); r.Status != StatusOK {
			t.Errorf("%s: %s", host, r)
		}
	}
	a.stop(t)

	elsewhere, base := secured(t, &ServerTLS{Certificate: &m.elsewhere}, false)
	if _, err := client.Request(t.Context(), MethodGet, base+"/three", nil, nil); !errors.Is(err, ErrTLS) {
		t.Errorf("%v, want ErrTLS", err)
	}
	elsewhere.stop(t)
}

func TestAClientCertificateIsRequiredWhenTheServerRequiresOne(t *testing.T) {
	m := tlsMaterial(t)
	terms := &ServerTLS{Certificate: &m.server, ClientCAs: []*x509.Certificate{m.ca.Cert}, ClientAuth: ClientAuthRequired}
	a, base := secured(t, terms, false)
	chain, key := testkit.IdentityPEM(t, m.client)
	for name, identity := range map[string]*ClientTLS{
		"a tls.Certificate": {RootCAsPEM: m.ca.PEM, Certificate: &m.client},
		"as PEM":            {RootCAsPEM: m.ca.PEM, CertificatePEM: chain, KeyPEM: key},
	} {
		if r, _ := get(t, newHTTPClient(t, &ClientOptions{TLS: identity}), base+"/three"); r.Status != StatusOK {
			t.Errorf("%s: %s", name, r)
		}
	}
	// TLS 1.3 reports a refused certificate after the handshake: the
	// request or the read of its body fails.
	without := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAsPEM: m.ca.PEM}})
	r, err := without.Request(t.Context(), MethodGet, base+"/three", nil, nil)
	if err == nil {
		_, err = r.Body.ReadAll(t.Context(), 10)
		r.Body.Close()
	}
	if !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a refusal", err)
	}
	a.stop(t)
}

func TestServerTermsAsPEMAndAnchorsAsCertificatesServeHTTP3(t *testing.T) {
	m := tlsMaterial(t)
	chain, key := testkit.IdentityPEM(t, m.server)
	a, base := secured(t, &ServerTLS{CertificatePEM: chain, KeyPEM: key}, true)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAs: []*x509.Certificate{m.ca.Cert}}, Protocol: ProtocolHTTP3})
	if r, _ := get(t, client, base+"/three"); r.Status != StatusOK || r.Version != HTTP3 {
		t.Errorf("%s", r)
	}
	a.stop(t)
}

func TestAnAnchorFileIsReadWhenTheOptionsAreBuilt(t *testing.T) {
	m := tlsMaterial(t)
	a, base := secured(t, &ServerTLS{Certificate: &m.server}, false)
	client := newHTTPClient(t, &ClientOptions{TLS: &ClientTLS{RootCAFiles: []string{m.caFile}}})
	if r, _ := get(t, client, base+"/three"); r.Status != StatusOK {
		t.Errorf("%s", r)
	}
	a.stop(t)
	missing := filepath.Join(t.TempDir(), "no-such-ca.pem")
	err := (&ClientOptions{TLS: &ClientTLS{RootCAFiles: []string{missing}}}).Validate()
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindTls || !strings.Contains(failure.Message, missing) {
		t.Errorf("%v, want Tls naming the file", err)
	}
}

func TestAServerNeedsAnIdentityItCanUse(t *testing.T) {
	m := tlsMaterial(t)
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	for name, terms := range map[string]*ServerTLS{
		"no identity":                              {},
		"an identity that is not PEM":              {CertificatePEM: []byte("not a chain"), KeyPEM: []byte("not a key")},
		"client certificates and no client anchor": {Certificate: &m.server, ClientAuth: ClientAuthRequired},
	} {
		if _, err := s.BindTLS(t.Context(), "127.0.0.1:0", terms); !errors.Is(err, ErrTLS) {
			t.Errorf("TLS, %s: %v, want ErrTLS", name, err)
		}
		if _, err := s.BindQUIC(t.Context(), "127.0.0.1:0", terms); !errors.Is(err, ErrTLS) {
			t.Errorf("QUIC, %s: %v, want ErrTLS", name, err)
		}
	}
}
