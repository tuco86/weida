package mqtt

// The unit tier: what a CONNECT declares is refused where the options are
// built, the options of a session, contexts and the refusals of a connect
// that never starts (the Python package's tests/unit/test_options.py,
// test_session.py and test_surfaces.py). No socket: a connect here is
// refused before anything starts.

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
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
	if err := (&ConnectOptions{}).Validate(); err != nil {
		t.Errorf("the zero options: %v", err)
	}
	if err := (*ConnectOptions)(nil).Validate(); err != nil {
		t.Errorf("nil options: %v", err)
	}
}

func TestEveryOptionIsOneTheLibraryTakes(t *testing.T) {
	o := &ConnectOptions{
		ClientID:                   "c",
		NoCleanStart:               true,
		KeepAlive:                  30 * time.Second,
		SessionExpiry:              5 * time.Minute,
		UserName:                   "alice",
		Password:                   []byte("secret"),
		Will:                       &Will{Topic: "status/c", Payload: []byte("gone"), QoS: AtLeastOnce, Retain: true, Delay: 5 * time.Second, MessageExpiry: duration(time.Minute), ContentType: "text/plain", ResponseTopic: "status/ack", CorrelationData: []byte("w")},
		UserProperties:             []UserProperty{{"a", "1"}, {"a", "2"}},
		ReceiveMaximum:             7,
		MaximumPacketSize:          1 << 20,
		TopicAliasMaximum:          4,
		MaxSubscriptionIDs:         16,
		IncomingQueue:              128,
		ConnectTimeout:             3 * time.Second,
		PingTimeout:                2 * time.Second,
		WriteTimeout:               4 * time.Second,
		RequestResponseInformation: true,
		NoProblemInformation:       true,
		AuthenticationMethod:       "SCRAM",
		AuthenticationData:         []byte("first"),
		TLS:                        &TLS{RootCAsPEM: anchor, ServerName: "localhost"},
		MaxUserProperties:          8,
		IncomingQueueBytes:         1 << 20,
		MaxInflight:                10,
		MaxInflightBytes:           1 << 20,
		MaxAliasBytes:              4096,
		MaxAddresses:               2,
	}
	if err := o.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestAValueTheLibraryCannotUseIsRefused(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"a packet size above what the encoding expresses": {MaximumPacketSize: math.MaxUint32},
		"a keep alive above 65,535 s":                     {KeepAlive: MaxKeepAlive + time.Second},
	} {
		if err := o.Validate(); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: %v, want ErrConfiguration", name, err)
		}
	}
}

func TestAStringWithANulIsRefusedNotTruncated(t *testing.T) {
	err := (&ConnectOptions{ClientID: "a\x00b"}).Validate()
	if !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "ClientID") {
		t.Errorf("%v, want ErrInval naming ClientID", err)
	}
	if err := (&ConnectOptions{UserProperties: []UserProperty{{"a\x00", "b"}}}).Validate(); !errors.Is(err, ErrInval) {
		t.Errorf("a user property: %v, want ErrInval", err)
	}
}

func TestAnUnusableOptionIsRefusedWhereItIsChecked(t *testing.T) {
	// Authentication Data without an Authentication Method is a Protocol
	// Error ([MQTT-3.1.2-33]), refused naming the option.
	err := (&ConnectOptions{ClientID: "c", AuthenticationData: []byte("x")}).Validate()
	if !errors.Is(err, ErrConfiguration) || !strings.Contains(strings.ToLower(err.Error()), "authentication") {
		t.Errorf("%v, want ErrConfiguration naming the authentication", err)
	}
}

func TestAWillTopicIsATopicName(t *testing.T) {
	// [MQTT-3.1.3-10]: no wildcards, never zero-length; no alias exists
	// before the CONNACK.
	for _, illegal := range []string{"status/+", "status/#", ""} {
		err := (&ConnectOptions{ClientID: "c", Will: &Will{Topic: illegal, Payload: []byte("gone")}}).Validate()
		if !errors.Is(err, ErrInvalidTopic) && !errors.Is(err, ErrConfiguration) {
			t.Errorf("a Will on %q: %v", illegal, err)
		}
	}
	if err := (&ConnectOptions{ClientID: "c", Will: &Will{Topic: "status/c"}}).Validate(); err != nil {
		t.Errorf("a Will on a name, its payload empty: %v", err)
	}
}

func TestANegativeIntervalIsRefused(t *testing.T) {
	for name, o := range map[string]*ConnectOptions{
		"SessionExpiry":  {SessionExpiry: -time.Second},
		"ConnectTimeout": {ConnectTimeout: -time.Second},
		"PingTimeout":    {PingTimeout: -time.Second},
		"WriteTimeout":   {WriteTimeout: -time.Second},
	} {
		if err := o.Validate(); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v, want ErrInval naming it", name, err)
		}
	}
	// A negative keep alive is no refusal: it turns the mechanism off.
	if err := (&ConnectOptions{KeepAlive: -1}).Validate(); err != nil {
		t.Errorf("a keep alive off: %v", err)
	}
}

func TestATrustAnchorIsEnoughToBuildTheOptions(t *testing.T) {
	if err := (&ConnectOptions{TLS: &TLS{RootCAsPEM: anchor, ServerName: "localhost"}}).Validate(); err != nil {
		t.Error(err)
	}
}

func TestAnchorsArePEMCertificatesOrBoth(t *testing.T) {
	block, _ := pem.Decode(anchor)
	cert := must(x509.ParseCertificate(block.Bytes))(t)
	for name, terms := range map[string]*TLS{
		"two PEM certificates":     {RootCAsPEM: append(append([]byte{}, anchor...), anchor...)},
		"an x509.Certificate":      {RootCAs: []*x509.Certificate{cert}},
		"a certificate and as PEM": {RootCAs: []*x509.Certificate{cert}, RootCAsPEM: anchor},
	} {
		if err := (&ConnectOptions{TLS: terms}).Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := (&ConnectOptions{TLS: &TLS{RootCAs: []*x509.Certificate{nil}}}).Validate(); !errors.Is(err, ErrInval) {
		t.Errorf("a nil certificate: %v, want ErrInval", err)
	}
}

func TestVerifyingWithNoAnchorIsRefusedWhereTheOptionsAreBuilt(t *testing.T) {
	// It could only fail every handshake.
	if err := (&ConnectOptions{TLS: &TLS{}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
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
	if err := (&ConnectOptions{TLS: &TLS{RootCAsPEM: anchor, ServerName: "not a name!"}}).Validate(); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}

func TestTheShapeOfAnIdentityIsChecked(t *testing.T) {
	for name, terms := range map[string]*TLS{
		"a chain without its key":       {RootCAsPEM: anchor, CertificatePEM: anchor},
		"a certificate and PEM at once": {RootCAsPEM: anchor, Certificate: &tls.Certificate{}, KeyPEM: []byte("k")},
	} {
		if err := (&ConnectOptions{TLS: terms}).Validate(); !errors.Is(err, ErrInval) {
			t.Errorf("%s: %v, want ErrInval", name, err)
		}
	}
}

func TestAFreshSessionIsEmpty(t *testing.T) {
	s := must(NewSession("c", nil))(t)
	defer s.Close()
	subs := must(s.Subscriptions())(t)
	matching := must(s.Matching("a/b"))(t)
	if s.ClientID() != "c" || s.InFlight() != 0 || s.AwaitingPubrel() != 0 || !s.IsEmpty() || len(subs) != 0 || len(matching) != 0 {
		t.Errorf("%v: subscriptions %v, matching %v", s, subs, matching)
	}
}

func TestTheLimitsComeFromTheOptions(t *testing.T) {
	s := must(NewSession("c", &ConnectOptions{ReceiveMaximum: 7}))(t)
	defer s.Close()
	if s.ReceiveMaximum() != 7 || s.SendQuota() != 7 {
		t.Errorf("receive maximum %d, send quota %d: until a CONNACK declares the server's own, the quota is ours",
			s.ReceiveMaximum(), s.SendQuota())
	}
}

func TestTheDefaultsAreTheLibrarysLimits(t *testing.T) {
	s := must(NewSession("c", &ConnectOptions{}))(t)
	defer s.Close()
	if s.ReceiveMaximum() == 0 || s.SendQuota() != s.ReceiveMaximum() {
		t.Errorf("receive maximum %d, send quota %d", s.ReceiveMaximum(), s.SendQuota())
	}
}

func TestUnusableLimitsAreRefusedBySessionToo(t *testing.T) {
	if _, err := NewSession("c", &ConnectOptions{MaximumPacketSize: math.MaxUint32}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
	if _, err := NewSession("a\x00b", nil); !errors.Is(err, ErrInval) {
		t.Errorf("%v, want ErrInval", err)
	}
}

func TestASessionCanBeCleared(t *testing.T) {
	s := must(NewSession("c", nil))(t)
	defer s.Close()
	if err := s.Clear(); err != nil {
		t.Error(err)
	}
}

func TestAClosedSessionIsRefusedWithClosed(t *testing.T) {
	s := must(NewSession("c", nil))(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Clear(); !errors.Is(err, ErrClosed) {
		t.Errorf("Clear: %v, want ErrClosed", err)
	}
	if _, err := s.Subscriptions(); !errors.Is(err, ErrClosed) {
		t.Errorf("Subscriptions: %v, want ErrClosed", err)
	}
	if s.InFlight() != 0 || s.ClientID() != "" || s.String() != "Session(closed)" {
		t.Errorf("the getters of a closed session: %d %q %s", s.InFlight(), s.ClientID(), s)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
}

func TestTheStringNamesTheSession(t *testing.T) {
	s := must(NewSession("c", nil))(t)
	defer s.Close()
	if got := s.String(); !strings.Contains(got, `client_id="c"`) {
		t.Errorf("String: %s", got)
	}
}

func TestTheAmbientReactorIsAbsent(t *testing.T) {
	// libweida_mqtt owns its reactor and has no constructor that joins an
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

func TestAConnectRefusesWhatItCannotSendBeforeItStarts(t *testing.T) {
	c := must(NewContext(1))(t)
	defer c.Close()
	ctx := t.Context()
	if _, _, err := c.ConnectSession(ctx, "127.0.0.1:1883", nil, nil, nil); !errors.Is(err, ErrInval) {
		t.Errorf("no session: %v, want ErrInval", err)
	}
	if _, _, err := c.Connect(ctx, "127.0.0.1:1883", &ConnectOptions{AuthenticationData: []byte("x")}, nil); !errors.Is(err, ErrConfiguration) {
		t.Errorf("unusable options: %v, want ErrConfiguration", err)
	}
	if _, _, err := c.Connect(ctx, "127.0.0.1:1883\x00", nil, nil); !errors.Is(err, ErrInval) {
		t.Errorf("an address with a NUL: %v, want ErrInval", err)
	}
}

func TestAClosedContextRefusesAConnectWithClosed(t *testing.T) {
	c := must(NewContext(1))(t)
	c.Close()
	if _, _, err := c.Connect(t.Context(), "127.0.0.1:1883", nil, nil); !errors.Is(err, ErrClosed) {
		t.Errorf("%v, want ErrClosed", err)
	}
}

func TestAnAuthenticatorServesOneConnectAndAFailedOneClosesIt(t *testing.T) {
	c := must(NewContext(1))(t)
	c.Close()
	auth := must(NewAuthenticator())(t)
	if _, _, err := c.Connect(t.Context(), "127.0.0.1:1883", nil, auth); !errors.Is(err, ErrClosed) {
		t.Errorf("%v, want ErrClosed", err)
	}
	// The failed connect closed the authenticator: its loop has nothing to
	// serve and ends at once.
	for request, err := range auth.Requests(t.Context()) {
		t.Errorf("a closed authenticator served %v, %v", request, err)
	}
	open := must(NewContext(1))(t)
	defer open.Close()
	if _, _, err := open.Connect(t.Context(), "127.0.0.1:1883", nil, auth); !errors.Is(err, ErrInval) {
		t.Errorf("an authenticator a second time: %v, want ErrInval", err)
	}
}

func TestTheLibraryIsTheVersionWeidaReports(t *testing.T) {
	// One archive serves every package of the module.
	if Version() == "" || Version() != weida.Version() {
		t.Errorf("weida_mqtt %q, weida %q", Version(), weida.Version())
	}
}
