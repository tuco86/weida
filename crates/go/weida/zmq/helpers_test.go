package zmq

// What the tests of both tiers share.

import (
	"errors"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }

func must2[A, B any](a A, b B, err error) func(*testing.T) (A, B) { return testkit.Must2(a, b, err) }

// ok fails the test on an error.
func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// frames is a message of text frames.
func frames(texts ...string) Multipart {
	m := make(Multipart, len(texts))
	for i, s := range texts {
		m[i] = []byte(s)
	}
	return m
}

// newContext is a context the test closes at its end.
func newContext(t *testing.T, options ContextOptions) *Context {
	t.Helper()
	c := must(NewContext(options))(t)
	t.Cleanup(func() { c.Close() })
	return c
}

// closer is what a test closes at its end.
type closer interface{ Close() error }

// keep closes what a test made at its end, and keeps it alive until then:
// Go collects a handle no live code refers to (internal/README.md,
// "Handles").
func keep[T closer](t *testing.T, v T) T {
	t.Helper()
	t.Cleanup(func() { v.Close() })
	return v
}

// failed is err as an *Error, or the test's failure.
func failed(t *testing.T, err error) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("%v (%T) is no *Error", err, err)
	}
	return e
}

// isKind reports whether err is an *Error of the kind k.
func isKind(err error, k Kind) bool {
	return errors.Is(err, k)
}
