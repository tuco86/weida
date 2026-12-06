//go:build integration

package mqtt

// The integration tier: enhanced authentication (4.12), the server's AUTH
// rounds answered by the caller's Authenticator (the Python package's
// tests/integration/test_auth.py). The peer is scripted: it asks for the
// method the client named, sends one challenge, accepts the client's
// answer with a CONNACK that carries its own final data, and runs a
// re-authentication when the client asks for one.

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

const method = "X-TEST"

// exchange is what the authenticating peer saw.
type exchange struct {
	mu                       sync.Mutex
	connect                  connect
	answer, reauth, answer2  map[byte][]any
	answerReason, reauthCode byte
}

func authenticating(t *testing.T) (*peer, *exchange) {
	x := &exchange{}
	p := startPeer(t, nil, func(l *link) {
		c := parseConnect(l.must(pCONNECT))
		x.mu.Lock()
		x.connect = c
		x.mu.Unlock()
		l.send(authPacket(0x18, method, []byte("challenge-1")))
		reason, answer := authOf(l.must(pAUTH))
		x.mu.Lock()
		x.answerReason, x.answer = reason, answer
		x.mu.Unlock()
		l.send(connack(false, 0, props(prop{0x15, str(method)}, prop{0x16, bin([]byte("proof"))})))

		// A re-authentication, if the client asks for one.
		kind, _, body, err := l.read()
		if err != nil || kind != pAUTH {
			return
		}
		code, reauth := authOf(body)
		x.mu.Lock()
		x.reauthCode, x.reauth = code, reauth
		x.mu.Unlock()
		l.send(authPacket(0x18, method, []byte("challenge-2")))
		_, answer2 := authOf(l.must(pAUTH))
		x.mu.Lock()
		x.answer2 = answer2
		x.mu.Unlock()
		l.send(authPacket(0x00, method, []byte("proof-2")))
		l.drain()
	})
	return p, x
}

func authOptions() *ConnectOptions {
	return &ConnectOptions{ClientID: "auth-1", AuthenticationMethod: method, AuthenticationData: []byte("hello"), ConnectTimeout: 5 * time.Second}
}

// seen is one request an authenticator was handed.
type seen struct {
	kind AuthKind
	data string
	none bool
}

// served runs the loop over auth's requests in a goroutine of its own,
// handing each to handle; the channel yields what the loop was handed
// once it ended.
type served struct {
	mu   sync.Mutex
	got  []seen
	done <-chan testkit.Result[error]
}

func serve(t *testing.T, ctx context.Context, auth *Authenticator, handle func(r *AuthRequest) bool) *served {
	s := &served{}
	s.done = testkit.Async(func() (error, error) {
		for r, err := range auth.Requests(ctx) {
			if err != nil {
				return err, nil
			}
			s.mu.Lock()
			s.got = append(s.got, seen{r.Kind(), string(r.Data()), r.Data() == nil})
			s.mu.Unlock()
			if !handle(r) {
				break
			}
		}
		return nil, nil
	})
	return s
}

func (s *served) requests() []seen {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.got)
}

func (s *served) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = nil
}

// answers answers like a mechanism: it proves itself to the server's
// challenge and checks the server's final data.
func answers(t *testing.T) func(r *AuthRequest) bool {
	return func(r *AuthRequest) bool {
		var answer []byte
		switch {
		case r.Kind() == Challenge && r.Data() == nil:
			answer = []byte("answer:first")
		case r.Kind() == Challenge:
			answer = append([]byte("answer:"), r.Data()...)
		case r.Kind() == Finish && string(r.Data()) != "proof" && string(r.Data()) != "proof-2":
			t.Errorf("the server's final data %q", r.Data())
		}
		if err := r.Respond(answer); err != nil {
			t.Errorf("Respond: %v", err)
		}
		return true
	}
}

func authConnect(t *testing.T, p *peer, auth *Authenticator) (*Client, *Events, error) {
	t.Helper()
	c := newContext(t, 1)
	client, events, err := c.Connect(t.Context(), p.address, authOptions(), auth)
	if err == nil {
		t.Cleanup(func() {
			client.Close()
			events.Close()
		})
	}
	return client, events, err
}

func TestTheRoundsAreAnsweredByTheAuthenticator(t *testing.T) {
	p, x := authenticating(t)
	auth := must(NewAuthenticator())(t)
	s := serve(t, t.Context(), auth, answers(t))
	client, _ := must2(authConnect(t, p, auth))(t)
	if got := s.requests(); !slices.Equal(got, []seen{{Challenge, "challenge-1", false}, {Finish, "proof", false}}) {
		t.Errorf("the authenticator was handed %v", got)
	}
	x.mu.Lock()
	if !slices.Equal(x.connect.properties[0x15], []any{method}) || string(x.connect.properties[0x16][0].([]byte)) != "hello" {
		t.Errorf("the CONNECT's method and data: %v", x.connect.properties)
	}
	if x.answerReason != 0x18 || string(x.answer[0x16][0].([]byte)) != "answer:challenge-1" {
		t.Errorf("the answer: reason 0x%02X, %v", x.answerReason, x.answer)
	}
	x.mu.Unlock()
	disconnect(t, client)
	client.Close()
	// Closing the client closed its authenticator, which ended the loop.
	if loopErr := must(testkit.Await(s.done))(t); loopErr != nil {
		t.Errorf("the loop ended with %v", loopErr)
	}
	p.ok(t)
}

func TestAnAuthenticatorMayAnswerFromAnotherGoroutine(t *testing.T) {
	p, x := authenticating(t)
	auth := must(NewAuthenticator())(t)
	serve(t, t.Context(), auth, func(r *AuthRequest) bool {
		go func() {
			answer := []byte("elsewhere:")
			if r.Kind() == Challenge {
				answer = append(answer, r.Data()...)
			}
			if err := r.Respond(answer); err != nil {
				t.Errorf("Respond: %v", err)
			}
		}()
		return true
	})
	client, _ := must2(authConnect(t, p, auth))(t)
	x.mu.Lock()
	if string(x.answer[0x16][0].([]byte)) != "elsewhere:challenge-1" {
		t.Errorf("the answer: %v", x.answer)
	}
	x.mu.Unlock()
	disconnect(t, client)
}

func TestARefusedChallengeFailsTheConnect(t *testing.T) {
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	serve(t, t.Context(), auth, func(r *AuthRequest) bool {
		if err := r.Refuse(nil); err != nil {
			t.Errorf("Refuse: %v", err)
		}
		return true
	})
	_, _, err := authConnect(t, p, auth)
	if !errors.Is(err, ErrAuthenticationFailed) || !errors.Is(err, KindAuthenticationFailed) || errors.Unwrap(err) != nil {
		t.Errorf("%v, want AuthenticationFailed with no cause", err)
	}
}

func TestALoopThatStopsUnansweredIsARefusal(t *testing.T) {
	// Python's handler that returns nothing.
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	s := serve(t, t.Context(), auth, func(*AuthRequest) bool { return false })
	_, _, err := authConnect(t, p, auth)
	if !errors.Is(err, ErrAuthenticationFailed) || !errors.Is(err, ErrAuthenticatorStopped) {
		t.Errorf("%v, want AuthenticationFailed caused by the stopped loop", err)
	}
	must(testkit.Await(s.done))(t)
}

func TestAServerThatDoesNotProveItselfIsRefused(t *testing.T) {
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	serve(t, t.Context(), auth, func(r *AuthRequest) bool {
		if r.Kind() == Challenge {
			r.Respond([]byte("answer"))
		} else {
			r.Refuse(nil)
		}
		return true
	})
	if _, _, err := authConnect(t, p, auth); !errors.Is(err, ErrAuthenticationFailed) {
		t.Errorf("%v, want AuthenticationFailed", err)
	}
}

func TestARefusalForACauseFailsTheConnectWithThatCause(t *testing.T) {
	// Python's handler that raised: the connect's failure is chained to it.
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	locked := errors.New("the keyring is locked")
	serve(t, t.Context(), auth, func(r *AuthRequest) bool {
		r.Refuse(locked)
		return true
	})
	_, _, err := authConnect(t, p, auth)
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindAuthenticationFailed || !errors.Is(err, locked) || failure.Cause != locked {
		t.Errorf("%v, want AuthenticationFailed caused by the locked keyring", err)
	}
}

func TestALoopWhoseContextEndsIsTheCause(t *testing.T) {
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	gone := errors.New("the program is shutting down")
	s := serve(t, ctx, auth, func(*AuthRequest) bool {
		cancel(gone)
		return true
	})
	_, _, err := authConnect(t, p, auth)
	if !errors.Is(err, ErrAuthenticationFailed) || !errors.Is(err, gone) {
		t.Errorf("%v, want AuthenticationFailed caused by the context's cause", err)
	}
	if loopErr := must(testkit.Await(s.done))(t); !errors.Is(loopErr, context.Canceled) {
		t.Errorf("the loop yielded %v, want context.Canceled", loopErr)
	}
}

func TestARequestNoLoopAnswersIsRefusedAtItsBound(t *testing.T) {
	p, _ := authenticating(t)
	auth := must(NewAuthenticator())(t)
	if err := auth.SetBound(50 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := auth.SetBound(-time.Second); !errors.Is(err, ErrInval) {
		t.Errorf("a negative bound: %v, want ErrInval", err)
	}
	if _, _, err := authConnect(t, p, auth); !errors.Is(err, ErrAuthenticationFailed) {
		t.Errorf("%v, want AuthenticationFailed", err)
	}
}

func TestWithoutAnAuthenticatorTheServersChallengeFailsTheConnect(t *testing.T) {
	p, _ := authenticating(t)
	if _, _, err := authConnect(t, p, nil); !errors.As(err, new(*Error)) {
		t.Errorf("%v, want a failed connect", err)
	}
}

func TestAReauthenticationAsksTheSameAuthenticatorAgain(t *testing.T) {
	// The first request of a re-authentication has no data of the server's:
	// the client speaks first, and the answer is its initial data.
	p, x := authenticating(t)
	auth := must(NewAuthenticator())(t)
	s := serve(t, t.Context(), auth, answers(t))
	client, _ := must2(authConnect(t, p, auth))(t)
	s.clear()
	if err := client.Reauthenticate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := s.requests(); !slices.Equal(got, []seen{{Challenge, "", true}, {Challenge, "challenge-2", false}, {Finish, "proof-2", false}}) {
		t.Errorf("the authenticator was handed %v", got)
	}
	x.mu.Lock()
	if x.reauthCode != 0x19 || string(x.reauth[0x16][0].([]byte)) != "answer:first" || string(x.answer2[0x16][0].([]byte)) != "answer:challenge-2" {
		t.Errorf("Re-authenticate 0x%02X, %v, then %v", x.reauthCode, x.reauth, x.answer2)
	}
	x.mu.Unlock()
	disconnect(t, client)
}

func TestReauthenticatingWithoutAMethodIsAConfigurationError(t *testing.T) {
	p := plain(t)
	c := newContext(t, 1)
	client, events := must2(c.Connect(t.Context(), p.address, &ConnectOptions{ClientID: "plain", ConnectTimeout: 5 * time.Second}, nil))(t)
	defer events.Close()
	defer client.Close()
	if err := client.Reauthenticate(t.Context()); !errors.Is(err, ErrConfiguration) {
		t.Errorf("%v, want ErrConfiguration", err)
	}
}
