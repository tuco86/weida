//go:build integration

package amqp

// The integration tier: the SASL layer (Part 5 section 5.3) against a
// scripted peer that offers one mechanism and reports what the client
// sent (the Python package's tests/integration/test_sasl.py). EXTERNAL,
// which needs TLS to mean anything, is in tls_test.go.

import (
	"errors"
	"testing"
)

type saslInit struct {
	mechanism string
	response  []byte
}

// serving is a peer offering mechanism that hands what the client chose to
// the test, then serves a connection until the client closes it.
func serving(t *testing.T, mechanism string) (*peer, <-chan saslInit) {
	seen := make(chan saslInit, 1)
	p := startPeer(t, func(c *pconn) {
		m, r := c.sasl(mechanism)
		seen <- saslInit{m, r}
		c.handshake()
		c.expectClose()
	})
	return p, seen
}

func TestPlainSendsTheUsernameAndThePassword(t *testing.T) {
	p, seen := serving(t, "PLAIN")
	conn := connectTo(t, p, &ConnectOptions{SASLPlain: &SASLPlain{"guest", "s3cret"}})
	if s := must(conn.Options())(t); s.SASLMechanism != "PLAIN" || *s.SASLUsername != "guest" {
		t.Errorf("%+v", s)
	}
	done(t, p, conn)
	if got := <-seen; got.mechanism != "PLAIN" || string(got.response) != "\x00guest\x00s3cret" {
		t.Errorf("%+v", got)
	}
}

func TestAnonymousSendsNoCredentials(t *testing.T) {
	p, seen := serving(t, "ANONYMOUS")
	conn := connectTo(t, p, &ConnectOptions{SASLAnonymous: true})
	done(t, p, conn)
	if got := <-seen; got.mechanism != "ANONYMOUS" {
		t.Errorf("%+v", got)
	}
}

func TestAPeerThatOffersAnotherMechanismIsANamedFailure(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.read(8)
		c.write(saslHeader)
		c.write(saslFrame(described(pSASLMECHS, psymbols("SCRAM-SHA-256"))))
		c.closed()
	})
	_, err := Connect(t.Context(), "127.0.0.1", p.port, &ConnectOptions{ContainerID: "test", SASLPlain: &SASLPlain{"guest", "x"}})
	if !errors.Is(err, ErrNoSharedSASLMechanism) || !errors.Is(err, KindNoSharedSaslMechanism) {
		t.Errorf("%v", err)
	}
	p.ok(t)
}

func TestARefusedAuthenticationCarriesItsSASLCode(t *testing.T) {
	p := startPeer(t, func(c *pconn) {
		c.read(8)
		c.write(saslHeader)
		c.write(saslFrame(described(pSASLMECHS, psymbols("PLAIN"))))
		c.frame()
		c.write(saslFrame(described(pSASLOUTCOME, []byte{0x50, SASLCodeAuth})))
		c.closed()
	})
	_, err := Connect(t.Context(), "127.0.0.1", p.port, &ConnectOptions{ContainerID: "test", SASLPlain: &SASLPlain{"guest", "wrong"}})
	var refused *Error
	if !errors.As(err, &refused) || refused.Kind != KindSasl || refused.ReasonCode != SASLCodeAuth {
		t.Errorf("%v", err)
	}
	p.ok(t)
}
