package http

// The unit tier: what the library refuses before a request reaches a
// connection, what the arguments refuse before the library sees them, a
// server nobody bound, and closed handles (the Python package's
// tests/unit/test_requests.py and test_surfaces.py). Nothing here connects
// or listens: each request is refused by the op before it dials, each bind
// before it binds.

import (
	"context"
	"errors"
	"strings"
	"testing"
)

const nowhere = "http://127.0.0.1:9/"

// newClient is a client on a reactor of one thread, closed at the test's
// end.
func newClient(t *testing.T) *Client {
	t.Helper()
	c := must(NewContext(1))(t)
	client := must(NewClient(c, nil))(t)
	c.Close()
	t.Cleanup(func() { client.Close() })
	return client
}

func TestAMethodThatIsNotATokenIsRefusedByTheRequest(t *testing.T) {
	_, err := newClient(t).Request(t.Context(), "GE T", nowhere, nil, nil)
	if !errors.Is(err, ErrEncode) {
		t.Errorf("%v, want ErrEncode", err)
	}
}

func TestAURLTheClientCannotRequest(t *testing.T) {
	c := newClient(t)
	for _, url := range []string{"ftp://127.0.0.1/", "127.0.0.1/", "http://user:pw@127.0.0.1/"} {
		if _, err := c.Request(t.Context(), MethodGet, url, nil, nil); !errors.Is(err, ErrInvalidURL) {
			t.Errorf("%s: %v, want ErrInvalidURL", url, err)
		}
	}
}

func TestConnectIsAMethodAndIsRefusedNamingTheFeature(t *testing.T) {
	_, err := newClient(t).Request(t.Context(), MethodConnect, nowhere, nil, nil)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindUnsupported || failure.Condition != "CONNECT" {
		t.Errorf("%v, want Unsupported naming CONNECT", err)
	}
}

func TestHTTPSNeedsTLSTermsOnTheOptions(t *testing.T) {
	if _, err := newClient(t).Request(t.Context(), MethodGet, "https://127.0.0.1:1/", nil, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestAConnectionSpecificFieldIsRefused(t *testing.T) {
	header := must(NewFields("connection", "close"))(t)
	if _, err := newClient(t).Request(t.Context(), MethodGet, nowhere, header, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestTheClientServesOnAfterRefusals(t *testing.T) {
	c := newClient(t)
	for range 2 {
		if _, err := c.Request(t.Context(), MethodGet, "ftp://x/", nil, nil); !errors.Is(err, ErrInvalidURL) {
			t.Errorf("%v, want ErrInvalidURL", err)
		}
	}
}

func TestARefusedOpenIsRefusedAsARequestIs(t *testing.T) {
	if _, err := newClient(t).Open(t.Context(), MethodPut, "ftp://x/", nil); !errors.Is(err, ErrInvalidURL) {
		t.Errorf("%v, want ErrInvalidURL", err)
	}
}

func TestAMethodAndAURLWithANulAreRefusedNotTruncated(t *testing.T) {
	c := newClient(t)
	for name, call := range map[string]func() error{
		"method": func() error { _, err := c.Request(t.Context(), "GE\x00T", nowhere, nil, nil); return err },
		"url":    func() error { _, err := c.Request(t.Context(), MethodGet, nowhere+"\x00", nil, nil); return err },
		"open":   func() error { _, err := c.Open(t.Context(), MethodGet, nowhere+"\x00", nil); return err },
	} {
		if err := call(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "NUL") {
			t.Errorf("%s: %v, want ErrInval naming the NUL", name, err)
		}
	}
}

func TestEveryFormOfFieldsReachesTheLibrary(t *testing.T) {
	// Each of these reaches the library, which refuses the CONNECT.
	c := newClient(t)
	var empty Fields
	for _, header := range []*Fields{must(NewFields("a", "1"))(t), must(NewFields("a", "1", "a", "2"))(t), &empty, nil} {
		if _, err := c.Request(t.Context(), MethodConnect, nowhere, header, nil); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%v: %v, want ErrUnsupported", header, err)
		}
	}
}

func TestAnAddressThatIsNotIPAndPort(t *testing.T) {
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	for _, address := range []string{"localhost:80", "127.0.0.1", "", "127.0.0.1:0\x00"} {
		if _, err := s.BindTCP(t.Context(), address); !errors.Is(err, ErrInval) {
			t.Errorf("%q: %v, want ErrInval", address, err)
		}
	}
}

func TestAnAcceptWithNoTimeToWaitLosesNothing(t *testing.T) {
	// A context that already ended tries once, finds nothing, and the
	// next Accept starts afresh.
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 2 {
		if _, err := s.Accept(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("%v, want context.Canceled", err)
		}
	}
}

func TestAServerNobodyBoundShutsDownAtOnce(t *testing.T) {
	// B-395: an Accept on such a server is not ended by the shutdown, so
	// this test takes none after it.
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	if err := s.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestAClosedHandleRefusesWithClosedAndClosingTwiceIsFine(t *testing.T) {
	s := must(NewServer(nil, nil))(t)
	for range 2 {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}
	if _, err := s.Accept(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("Accept: %v, want ErrClosed", err)
	}
	if _, err := s.BindTCP(t.Context(), "127.0.0.1:0"); !errors.Is(err, ErrClosed) {
		t.Errorf("BindTCP: %v, want ErrClosed", err)
	}
	if err := s.Shutdown(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("Shutdown: %v, want ErrClosed", err)
	}
	c := newClient(t)
	c.Close()
	if _, err := c.Request(t.Context(), MethodGet, "http://127.0.0.1:1/", nil, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Request: %v, want ErrClosed", err)
	}
	if _, err := c.Open(t.Context(), MethodGet, "http://127.0.0.1:1/", nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Open: %v, want ErrClosed", err)
	}
}

func TestAClientAndAServerCanShareOneContext(t *testing.T) {
	c := must(NewContext(1))(t)
	defer c.Close()
	client := must(NewClient(c, nil))(t)
	defer client.Close()
	server := must(NewServer(c, nil))(t)
	defer server.Close()
	if client.String() != "Client()" || server.String() != "Server()" {
		t.Errorf("%s %s", client, server)
	}
}
