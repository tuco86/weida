package nats

// The unit tier: every option is one of the Python package's keywords, a
// refusal comes where the options are built and the library's validation
// has the last word, the credential forms are alternatives, and a connect
// refuses what it cannot send before anything starts (the Python package's
// tests/unit/test_options.py and test_surfaces.py). No socket: a connect
// here is refused before it dials.

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// keywords is the Python keyword of every field of ConnectOptions but TLS
// and WorkerThreads, which are connect's own keywords there.
var keywords = map[string]string{
	"Name": "name", "Verbose": "verbose", "Pedantic": "pedantic", "Headers": "headers",
	"NoResponders": "no_responders", "Echo": "echo", "RequireTLS": "require_tls",
	"TLSServerName": "tls_server_name", "PingInterval": "ping_interval", "MaxPingsOut": "max_pings_out",
	"InboxPrefix": "inbox_prefix", "MaxSubscriptions": "max_subscriptions",
	"MaxPendingRequests": "max_pending_requests", "SubscriptionQueue": "subscription_queue",
	"MaxQueuedBytes": "max_queued_bytes", "OutgoingQueue": "outgoing_queue", "RefusalQueue": "refusal_queue",
	"MaxConnectURLs": "max_connect_urls", "MaxHeaderEntries": "max_header_entries",
	"MaxControlLine": "max_control_line", "MaxInboundControlLine": "max_inbound_control_line",
	"MaxInfoLine": "max_info_line", "MaxInboundPayload": "max_inbound_payload",
	"HandshakeTimeout": "handshake_timeout", "WriteTimeout": "write_timeout",
	"MaxResolvedAddresses": "max_resolved_addresses",
	"Token":                "token", "User": "user", "Password": "password", "JWT": "jwt", "Signer": "signer",
	"NKeySigner": "nkey_signer",
}

func yes() *bool { v := true; return &v }
func no() *bool  { v := false; return &v }

func u32(v uint32) *uint32 { return &v }

func TestThereAre32OptionsAndTLSAndTheReactorsThreads(t *testing.T) {
	if len(keywords) != 32 {
		t.Fatalf("%d keywords, Python's connect has 32", len(keywords))
	}
	fields := reflect.TypeFor[ConnectOptions]()
	seen := map[string]bool{}
	for i := range fields.NumField() {
		name := fields.Field(i).Name
		if name == "TLS" || name == "WorkerThreads" {
			continue
		}
		keyword, ok := keywords[name]
		if !ok || seen[keyword] {
			t.Errorf("the field %s is no keyword of Python's, or a second one", name)
		}
		seen[keyword] = true
	}
	if len(seen) != 32 || fields.NumField() != 34 {
		t.Errorf("%d keywords among %d fields", len(seen), fields.NumField())
	}
}

func TestTheDefaultsAreAccepted(t *testing.T) {
	if err := (&ConnectOptions{}).Validate(); err != nil {
		t.Errorf("the zero options: %v", err)
	}
	if err := (*ConnectOptions)(nil).Validate(); err != nil {
		t.Errorf("nil options: %v", err)
	}
}

func TestNoRespondersNeedsHeaders(t *testing.T) {
	err := (&ConnectOptions{Headers: no(), NoResponders: yes()}).Validate()
	if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "no_responders") {
		t.Errorf("%v, want ErrConfiguration naming no_responders", err)
	}
	if err := (&ConnectOptions{Headers: no(), NoResponders: no()}).Validate(); err != nil {
		t.Errorf("neither: %v", err)
	}
}

func TestTheLibrarysValidationHasTheLastWord(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"a refusal queue above its maximum":   {RefusalQueue: MaxRefusalQueue + 1},
		"a subscription queue above 2^61 - 1": {SubscriptionQueue: 1 << 62},
		"an outgoing queue above 2^61 - 1":    {OutgoingQueue: 1 << 62},
		// A duration that rounds to no millisecond is the library's zero.
		"a ping interval of less than half a millisecond":     {PingInterval: 400 * time.Microsecond},
		"a handshake timeout of less than half a millisecond": {HandshakeTimeout: time.Microsecond},
		"an inbox prefix that does not end in a dot":          {InboxPrefix: "_INBOX"},
	} {
		if err := o.Validate(); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: %v, want ErrConfiguration", name, err)
		}
	}
	// 0 is a value of the two bounds that are preferences, not refusals.
	if err := (&ConnectOptions{MaxConnectURLs: u32(0), MaxHeaderEntries: u32(0)}).Validate(); err != nil {
		t.Errorf("no connect URLs kept, no header entries: %v", err)
	}
}

func TestANegativeDurationIsAConfigurationErrorNamingIt(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"PingInterval":     {PingInterval: -time.Second},
		"HandshakeTimeout": {HandshakeTimeout: -time.Second},
		"WriteTimeout":     {WriteTimeout: -time.Millisecond},
	} {
		if err := o.Validate(); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v, want ErrConfiguration naming it", name, err)
		}
	}
}

func TestAStringWithANulIsRefusedNotTruncated(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"Name":        {Name: "a\x00b"},
		"InboxPrefix": {InboxPrefix: "_I\x00."},
		"Token":       {Token: "s\x00"},
		"Password":    {User: "u", Password: "p\x00"},
	} {
		if err := o.Validate(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v, want ErrInval naming it", name, err)
		}
	}
}

func TestEveryOptionWithAValidValueBuilds(t *testing.T) {
	o := &ConnectOptions{
		Name: "unit", Verbose: true, Pedantic: true, Headers: yes(), NoResponders: yes(), Echo: no(),
		TLSServerName: "localhost", PingInterval: 30 * time.Second, MaxPingsOut: 3, InboxPrefix: "_INBOX.unit.",
		MaxSubscriptions: 10, MaxPendingRequests: 10, SubscriptionQueue: 8, MaxQueuedBytes: 1024,
		OutgoingQueue: 8, RefusalQueue: 4, MaxConnectURLs: u32(4), MaxHeaderEntries: u32(4),
		MaxControlLine: 4096, MaxInboundControlLine: 4096, MaxInfoLine: 4096, MaxInboundPayload: 4096,
		HandshakeTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxResolvedAddresses: 2,
		WorkerThreads: 2,
	}
	kind, signer, err := o.credentialsKind()
	if err != nil || kind != credentialsNone || signer != nil {
		t.Errorf("credentials %d, signer %v: %v", kind, signer, err)
	}
	if err := o.Validate(); err != nil {
		t.Error(err)
	}
	for _, echo := range []*bool{nil, yes()} {
		if err := (&ConnectOptions{Echo: echo}).Validate(); err != nil {
			t.Errorf("echo %v: %v", echo, err)
		}
	}
}

func credentials(t *testing.T, o *ConnectOptions) (int, *Signer) {
	t.Helper()
	kind, signer, err := o.credentialsKind()
	if err != nil {
		t.Fatal(err)
	}
	return kind, signer
}

func TestTheCredentialFormIsTheOneGiven(t *testing.T) {
	s := must(NewSigner())(t)
	defer s.Close()
	for name, c := range map[string]struct {
		o      *ConnectOptions
		kind   int
		signer *Signer
	}{
		"none is the default":                  {&ConnectOptions{}, credentialsNone, nil},
		"a token":                              {&ConnectOptions{Token: "s3cret"}, credentialsToken, nil},
		"a user and a password":                {&ConnectOptions{User: "u", Password: "p"}, credentialsUserPassword, nil},
		"a JWT without a signer signs nothing": {&ConnectOptions{JWT: "eyJ"}, credentialsJWT, nil},
		"a JWT with a signer signs the nonce":  {&ConnectOptions{JWT: "eyJ", Signer: s}, credentialsJWT, s},
		"an NKey always signs":                 {&ConnectOptions{NKeySigner: s}, credentialsNKey, s},
	} {
		if kind, signer := credentials(t, c.o); kind != c.kind || signer != c.signer {
			t.Errorf("%s: form %d and signer %v, want %d and %v", name, kind, signer, c.kind, c.signer)
		}
	}
}

func TestTwoFormsAreAContradictionNotAnOrderOfFields(t *testing.T) {
	s := must(NewSigner())(t)
	defer s.Close()
	for name, o := range map[string]*ConnectOptions{
		"a token and a user":     {Token: "t", User: "u", Password: "p"},
		"a token and a JWT":      {Token: "t", JWT: "eyJ"},
		"a JWT and an NKey":      {JWT: "eyJ", NKeySigner: s},
		"a password and an NKey": {Password: "p", NKeySigner: s},
	} {
		if err := o.Validate(); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "one credential form") {
			t.Errorf("%s: %v, want ErrConfiguration", name, err)
		}
	}
}

func TestAUserWithoutAPasswordIsRefused(t *testing.T) {
	if err := (&ConnectOptions{User: "u"}).Validate(); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "together") {
		t.Errorf("a user alone: %v", err)
	}
	if err := (&ConnectOptions{Password: "p"}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a password alone: %v", err)
	}
}

func TestASignerWithoutAJWTIsRefused(t *testing.T) {
	s := must(NewSigner())(t)
	defer s.Close()
	if err := (&ConnectOptions{Signer: s}).Validate(); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "JWT") {
		t.Errorf("%v, want ErrConfiguration naming the JWT", err)
	}
}

func TestAConnectRefusesWhatItCannotSendBeforeItStarts(t *testing.T) {
	// Nothing listens on port 1, and nothing needs to: each is refused
	// before a reactor exists.
	for name, c := range map[string]struct {
		host string
		o    *ConnectOptions
		want error
	}{
		"an unknown option, in Python; here no_responders without headers": {"127.0.0.1", &ConnectOptions{Headers: no()}, ErrConfiguration},
		"an unbounded queue":          {"127.0.0.1", &ConnectOptions{SubscriptionQueue: 1 << 62}, ErrConfiguration},
		"a negative worker count":     {"127.0.0.1", &ConnectOptions{WorkerThreads: -1}, ErrConfiguration},
		"a host with a NUL":           {"127.0.0.1\x00", nil, ErrInval},
		"two credential forms":        {"127.0.0.1", &ConnectOptions{Token: "t", JWT: "j"}, ErrConfiguration},
		"terms with half an identity": {"127.0.0.1", &ConnectOptions{TLS: &TLS{InsecureSkipVerify: true, KeyPEM: []byte("k")}}, ErrInval},
	} {
		if _, err := Connect(t.Context(), c.host, 1, c.o); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
}

func TestARefusedConnectLeavesItsSignerUnclaimed(t *testing.T) {
	// A refusal before anything starts leaves the signer to the next
	// connect, fixed.
	s := must(NewSigner())(t)
	defer s.Close()
	if _, err := Connect(t.Context(), "127.0.0.1", 1, &ConnectOptions{NKeySigner: s, Headers: no()}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("%v, want ErrConfiguration", err)
	}
	if err := s.claim(); err != nil {
		t.Errorf("the signer was claimed: %v", err)
	}
	if err := s.claim(); !errors.Is(err, ErrInval) {
		t.Errorf("a second claim: %v, want ErrInval: a signer serves one connect", err)
	}
}

func TestTheAmbientReactorIsAbsent(t *testing.T) {
	// libweida_nats owns its reactor and has no constructor that joins an
	// ambient one.
	_, err := ConnectCurrent()
	if !errors.Is(err, ErrRuntime) || !strings.Contains(err.Error(), "ambient") {
		t.Errorf("%v, want ErrRuntime naming the ambient reactor", err)
	}
}

func TestAReactorNeedsAWorkerThread(t *testing.T) {
	if _, err := newReactor(0); !errors.Is(err, ErrRuntime) {
		t.Errorf("no thread: %v, want the library's ErrRuntime", err)
	}
	r := must(newReactor(1))(t)
	r.release()
	if !r.h.Closed() || r.acquire() {
		t.Error("the last user's release does not close the reactor")
	}
}

func TestASharedConnectTakesNoWorkerThreads(t *testing.T) {
	if _, err := ConnectSharing(t.Context(), nil, "127.0.0.1", 1, nil); !errors.Is(err, ErrInval) {
		t.Errorf("no other: %v, want ErrInval", err)
	}
	if _, err := ConnectSharing(t.Context(), &Connection{}, "127.0.0.1", 1, &ConnectOptions{WorkerThreads: 2}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestATrustAnchorIsEnoughToBuildTheTerms(t *testing.T) {
	ca := testkit.NewAuthority(t, "weida-nats-unit")
	if err := (&ConnectOptions{TLS: &TLS{RootCAsPEM: ca.PEM, ServerName: "localhost"}}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestAnchorsArePEMCertificatesOrBoth(t *testing.T) {
	ca := testkit.NewAuthority(t, "weida-nats-unit")
	for name, terms := range map[string]*TLS{
		"two PEM certificates":     {RootCAsPEM: append(append([]byte{}, ca.PEM...), ca.PEM...)},
		"an x509.Certificate":      {RootCAs: []*x509.Certificate{ca.Cert}},
		"a certificate and as PEM": {RootCAs: []*x509.Certificate{ca.Cert}, RootCAsPEM: ca.PEM},
	} {
		if err := (&ConnectOptions{TLS: terms}).Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := (&ConnectOptions{TLS: &TLS{RootCAs: []*x509.Certificate{nil}}}).Validate(); !errors.Is(err, ErrInval) {
		t.Errorf("a nil certificate: %v, want ErrInval", err)
	}
}

func TestVerifyingWithNoAnchorIsTheConnectsRefusal(t *testing.T) {
	// The library builds the terms into a configuration in the connect
	// (docs/c/nats.md, "Decisions"), so the terms alone build; the connect
	// refuses them (tls_test.go).
	if err := (&ConnectOptions{TLS: &TLS{}}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestNotVerifyingNeedsNoAnchor(t *testing.T) {
	if err := (&ConnectOptions{TLS: &TLS{InsecureSkipVerify: true}}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestTextThatIsNotPEMIsRefused(t *testing.T) {
	bad := []byte("-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n")
	if err := (&ConnectOptions{TLS: &TLS{RootCAsPEM: bad}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestAServerNameThatIsNeitherADNSNameNorAnAddressIsRefused(t *testing.T) {
	ca := testkit.NewAuthority(t, "weida-nats-unit")
	if err := (&ConnectOptions{TLS: &TLS{RootCAsPEM: ca.PEM, ServerName: "not a name!"}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestTheShapeOfAnIdentityIsChecked(t *testing.T) {
	ca := testkit.NewAuthority(t, "weida-nats-unit")
	for name, terms := range map[string]*TLS{
		"a chain without its key":       {RootCAsPEM: ca.PEM, CertificatePEM: ca.PEM},
		"a certificate and PEM at once": {RootCAsPEM: ca.PEM, Certificate: &tls.Certificate{}, KeyPEM: []byte("k")},
	} {
		if err := (&ConnectOptions{TLS: terms}).Validate(); !errors.Is(err, ErrInval) {
			t.Errorf("%s: %v, want ErrInval", name, err)
		}
	}
}

func TestAnEndedContextIsNotWhatRefusesAConnect(t *testing.T) {
	// The refusal precedes the wait: an ended context does not hide it.
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Connect(ended, "127.0.0.1", 1, &ConnectOptions{Headers: no()}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}
