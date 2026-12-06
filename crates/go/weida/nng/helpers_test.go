package nng

// What every test of the package shares, in both tiers. Go collects a
// handle no live code refers to (exact liveness), and a collected socket
// closes, so a test holds what it uses: held registers a Close that runs
// when the test ends, which keeps the value reachable until then.

import (
	"context"
	"errors"
	"io"
	"testing"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

var bg = context.Background()

func must[T any](v T, err error) func(*testing.T) T { return testkit.Must(v, err) }

// done fails the test on an error.
func done(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// held is must for a handle, which is closed when the test ends and held
// until then.
func held[T io.Closer](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { v.Close() })
		return v
	}
}

// ref is a pointer to v, for an option whose zero value differs from none.
func ref[T any](v T) *T { return &v }

// newContext is a context of the library's defaults, held by the test.
func newContext(t *testing.T) *Context {
	t.Helper()
	return held(NewContext(nil))(t)
}

// failed is err as an *Error of the kind want, or fails the test.
func failed(t *testing.T, err error, want Kind) *Error {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("%v (%T), want an *Error of kind %s", err, err, want)
	}
	if e.Kind != want || !errors.Is(err, want) {
		t.Fatalf("%v: kind %s, want %s", err, e.Kind, want)
	}
	return e
}
