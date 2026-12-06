package http

// The unit tier: options, limits and TLS terms, each refusal where the
// options are built, and contexts (the Python package's
// tests/unit/test_options.py and test_surfaces.py). No socket.

import (
	"crypto/tls"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida"
)

// anchor is a throwaway self-signed certificate: a trust anchor needs no
// private key.
var anchor = []byte(`-----BEGIN CERTIFICATE-----
MIIBdzCCAR6gAwIBAgIUZDrLjHjI2MQ/vX8UOF1lYcNAarQwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0IGFuY2hvcjAgFw0yNjEyMDUwNDQz
MjBaGA8yMTI2MTExMTA0NDMyMFowITEfMB0GA1UEAwwWd2VpZGEtbXF0dCB0ZXN0
IGFuY2hvcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABAZPNArbIIol8+mgTZlJ
5J4uGxxuVMgfEimVdTiYLDYIRIAx+4WNExvUAS89eU3fwU7pW/DIBMFgA3d9PAzu
V9ejMjAwMB0GA1UdDgQWBBTAA2u9auudRqAxfCrsLYi1+lmwVTAPBgNVHRMBAf8E
BTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIC/km4YUCResdfwOFfGjngCkiwp/PkYC
Rfn66GIVLBChAiBcWHsWFOa0JjuB5URU7PgfhUXZmmJWxnFcRxcUpERnSQ==
-----END CERTIFICATE-----
`)

func TestTheDefaultsAreAccepted(t *testing.T) {
	for name, err := range map[string]error{
		"zero client options": (&ClientOptions{}).Validate(),
		"nil client options":  (*ClientOptions)(nil).Validate(),
		"zero server options": (&ServerOptions{}).Validate(),
		"nil server options":  (*ServerOptions)(nil).Validate(),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestEveryClientSettingIsOneTheLibraryTakes(t *testing.T) {
	o := &ClientOptions{
		TLS:                  &ClientTLS{RootCAsPEM: anchor},
		Protocol:             ProtocolHTTP2,
		ConnectTimeout:       2500 * time.Millisecond,
		IdleTimeout:          30 * time.Second,
		MaxIdlePerOrigin:     2,
		MaxResolvedAddresses: 4,
		StreamWindow:         65535,
		ConnectionWindow:     131070,
		Limits:               Limits{MaxHeadBytes: 1 << 14, MaxFields: 16, MaxChunkLine: 256, MaxFrameSize: 1 << 15},
	}
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	// 0 is a value of its own for the idle connections: a negative one
	// asks for it.
	if err := (&ClientOptions{IdleTimeout: -1, MaxIdlePerOrigin: -1}).Validate(); err != nil {
		t.Errorf("no idle connection kept: %v", err)
	}
}

func TestEveryServerSettingIsOneTheLibraryTakes(t *testing.T) {
	o := &ServerOptions{
		MaxConnections:       10,
		AcceptQueue:          2,
		MaxConcurrentStreams: 50,
		HeaderTimeout:        1500 * time.Millisecond,
		IdleTimeout:          20 * time.Second,
		CloseTimeout:         500 * time.Millisecond,
		StreamWindow:         65535,
		ConnectionWindow:     131070,
		Limits:               Limits{MaxFields: 16},
	}
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&ServerOptions{HeaderTimeout: -1, IdleTimeout: -1, CloseTimeout: -1}).Validate(); err != nil {
		t.Errorf("timeouts of 0: %v", err)
	}
}

func TestTheLibraryRefusesClientOptionsThatCannotWorkNamingTheOption(t *testing.T) {
	for name, o := range map[string]*ClientOptions{
		"stream_window":     {StreamWindow: 1 << 31},
		"connection_window": {ConnectionWindow: math.MaxUint32},
	} {
		err := o.Validate()
		var failure *Error
		if !errors.As(err, &failure) || failure.Kind != KindConfiguration || !strings.Contains(failure.Message, name) {
			t.Errorf("%s: %v, want Configuration naming it", name, err)
		}
	}
}

func TestTheLibraryRefusesServerOptionsThatCannotWorkNamingTheOption(t *testing.T) {
	for name, o := range map[string]*ServerOptions{
		"stream_window":     {StreamWindow: 1 << 31},
		"connection_window": {ConnectionWindow: 1 << 31},
	} {
		err := o.Validate()
		var failure *Error
		if !errors.As(err, &failure) || failure.Kind != KindConfiguration || !strings.Contains(failure.Message, name) {
			t.Errorf("%s: %v, want Configuration naming it", name, err)
		}
	}
}

func TestTheLimitsAreValidatedWithTheOptions(t *testing.T) {
	if err := (&ClientOptions{Limits: Limits{MaxFrameSize: 100}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a frame size of 100: %v", err)
	}
	if err := (&ServerOptions{Limits: Limits{MaxFrameSize: 1 << 24}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a frame size of 2^24: %v", err)
	}
	for _, size := range []uint32{16384, 1<<24 - 1} {
		if err := (&ClientOptions{Limits: Limits{MaxFrameSize: size}}).Validate(); err != nil {
			t.Errorf("a frame size of %d: %v", size, err)
		}
	}
}

func TestANegativeDurationIsRefusedNamingIt(t *testing.T) {
	// Where 0 is no value of its own, a negative duration is no value at all.
	if err := (&ClientOptions{ConnectTimeout: -time.Second}).Validate(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "ConnectTimeout") {
		t.Errorf("%v, want ErrInval naming ConnectTimeout", err)
	}
}

func TestAClientAndAServerTakeOptionsOrNil(t *testing.T) {
	c := must(NewContext(1))(t)
	defer c.Close()
	if _, err := NewClient(c, &ClientOptions{StreamWindow: 1 << 31}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a client with unusable options: %v", err)
	}
	if _, err := NewServer(c, &ServerOptions{StreamWindow: 1 << 31}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a server with unusable options: %v", err)
	}
	client := must(NewClient(c, nil))(t)
	server := must(NewServer(c, nil))(t)
	client.Close()
	server.Close()
}

func TestVerifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt(t *testing.T) {
	// It could only fail every handshake.
	err := (&ClientOptions{TLS: &ClientTLS{}}).Validate()
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindTls || failure.Message == "" {
		t.Errorf("%v, want Tls with its text", err)
	}
}

func TestNotVerifyingNeedsNoAnchor(t *testing.T) {
	if err := (&ClientOptions{TLS: &ClientTLS{InsecureSkipVerify: true}}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestAnchorsThatAreNotPEMAreRefusedWhenTheOptionsAreBuilt(t *testing.T) {
	if err := (&ClientOptions{TLS: &ClientTLS{RootCAsPEM: []byte("this is not PEM")}}).Validate(); !errors.Is(err, ErrTLS) {
		t.Errorf("%v, want ErrTLS", err)
	}
}

func TestTheTermsHaveNoServerName(t *testing.T) {
	// The name the certificate must carry is the host of each URL.
	if err := (&ClientOptions{TLS: &ClientTLS{RootCAsPEM: anchor, ServerName: "example.test"}}).Validate(); !errors.Is(err, ErrInval) {
		t.Errorf("%v, want ErrInval", err)
	}
}

func TestTheShapeOfAnIdentityIsChecked(t *testing.T) {
	for name, terms := range map[string]*ClientTLS{
		"a chain without its key":       {RootCAsPEM: anchor, CertificatePEM: anchor},
		"a certificate and PEM at once": {RootCAsPEM: anchor, Certificate: &tls.Certificate{}, KeyPEM: []byte("k")},
	} {
		if err := (&ClientOptions{TLS: terms}).Validate(); !errors.Is(err, ErrInval) {
			t.Errorf("client, %s: %v, want ErrInval", name, err)
		}
	}
	// A server's terms are refused before a bind starts.
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	for name, terms := range map[string]*ServerTLS{
		"nil terms":                     nil,
		"a chain without its key":       {CertificatePEM: anchor},
		"a certificate and PEM at once": {Certificate: &tls.Certificate{}, KeyPEM: []byte("k")},
		"a client auth of 3":            {ClientAuth: 3},
	} {
		if _, err := s.BindTLS(t.Context(), "127.0.0.1:0", terms); !errors.Is(err, ErrInval) {
			t.Errorf("server, %s: %v, want ErrInval", name, err)
		}
		if _, err := s.BindQUIC(t.Context(), "127.0.0.1:0", terms); !errors.Is(err, ErrInval) {
			t.Errorf("server over QUIC, %s: %v, want ErrInval", name, err)
		}
	}
}

func TestServerTermsThatAreNotPEMAreRefusedBeforeABindStarts(t *testing.T) {
	s := must(NewServer(nil, nil))(t)
	defer s.Close()
	for name, terms := range map[string]*ServerTLS{
		"an identity that is not PEM":     {CertificatePEM: []byte("not a chain"), KeyPEM: []byte("not a key")},
		"client anchors that are not PEM": {ClientCAsPEM: []byte("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")},
	} {
		if _, err := s.BindTLS(t.Context(), "127.0.0.1:0", terms); !errors.Is(err, ErrTLS) {
			t.Errorf("%s: %v, want ErrTLS", name, err)
		}
	}
	if _, err := s.BindTLS(t.Context(), "127.0.0.1:0", &ServerTLS{ClientCAFiles: []string{"/nonexistent/ca.pem"}}); err == nil || !strings.Contains(err.Error(), "/nonexistent/ca.pem") {
		t.Errorf("a missing client anchor file: %v", err)
	}
}

func TestTheAmbientReactorIsAbsent(t *testing.T) {
	// libweida_http owns its reactor and has no constructor that joins an
	// ambient one.
	_, err := CurrentContext()
	var failure *Error
	if !errors.As(err, &failure) || !errors.Is(err, ErrRuntime) || failure.Message == "" {
		t.Errorf("%v, want ErrRuntime with its text", err)
	}
}

func TestAContextOwnsAReactor(t *testing.T) {
	for _, threads := range []int{1, 0} {
		c := must(NewContext(threads))(t)
		if c.String() != "Context()" {
			t.Errorf("String: %s", c)
		}
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestTheWorkerThreadsAreAtLeastOne(t *testing.T) {
	if _, err := NewContext(-1); !errors.Is(err, ErrInval) {
		t.Errorf("%v, want ErrInval", err)
	}
}

func TestAClosedContextRefusesWithClosed(t *testing.T) {
	c := must(NewContext(1))(t)
	c.Close()
	if _, err := NewClient(c, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a client: %v, want ErrClosed", err)
	}
	if _, err := NewServer(c, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("a server: %v, want ErrClosed", err)
	}
}

func TestAClientOutlivesItsContext(t *testing.T) {
	// What a context made holds the reactor (R13): closing the context
	// first leaves the client working.
	c := must(NewContext(1))(t)
	client := must(NewClient(c, nil))(t)
	defer client.Close()
	c.Close()
	if _, err := client.Request(t.Context(), MethodGet, "ftp://x/", nil, nil); !errors.Is(err, ErrInvalidURL) {
		t.Errorf("%v, want ErrInvalidURL from a working client", err)
	}
}

func TestTheLibraryIsTheVersionWeidaReports(t *testing.T) {
	// One archive serves every package of the module.
	if Version() == "" || Version() != weida.Version() {
		t.Errorf("weida_http %q, weida %q", Version(), weida.Version())
	}
}
