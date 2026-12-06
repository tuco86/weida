//go:build integration

package nats

// The integration tier: credentials on the CONNECT line, and the signers
// that answer the server's nonce (the Python package's
// tests/integration/test_credentials.py). The challenging server's INFO
// carries a nonce, and the CONNECT it records is what the client wrote. A
// signer is the nonce queue the caller serves: it hands the nonce over
// unchanged, and the answer is what the library puts on the line. Every
// connect here that returns is the proof that the queue is served while it
// waits.

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

const nonce = "bm9uY2UtMTIz"

// challenging is a server whose INFO asks for authentication and carries
// a nonce.
func challenging(t *testing.T) *server {
	info := fullInfo()
	info["auth_required"], info["nonce"] = true, nonce
	return startServer(t, info, nil)
}

// signed is what a signer's loop was handed and how it ended.
type signed struct {
	mu     sync.Mutex
	nonces []string
	done   <-chan testkit.Result[error]
}

func (s *signed) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.nonces)
}

// serveSigner ranges over the signer's requests in a goroutine of its own,
// handing each to handle; done yields the loop's error once it ended.
func serveSigner(ctx context.Context, signer *Signer, handle func(r *NonceRequest) bool) *signed {
	s := &signed{}
	s.done = testkit.Async(func() (error, error) {
		for r, err := range signer.Requests(ctx) {
			if err != nil {
				return err, nil
			}
			s.mu.Lock()
			s.nonces = append(s.nonces, string(r.Nonce()))
			s.mu.Unlock()
			if !handle(r) {
				break
			}
		}
		return nil, nil
	})
	return s
}

func answer(t *testing.T, signature, publicKey string) func(r *NonceRequest) bool {
	return func(r *NonceRequest) bool {
		if err := r.Answer(signature, publicKey); err != nil {
			t.Errorf("Answer: %v", err)
		}
		return true
	}
}

func dial(t *testing.T, s *server, o *ConnectOptions) (*Connection, error) {
	t.Helper()
	c, err := Connect(t.Context(), "127.0.0.1", s.port, o)
	if err == nil {
		t.Cleanup(func() { c.Close() })
	}
	return c, err
}

func TestAToken(t *testing.T) {
	s := startServer(t, nil, nil)
	shutdown(t, connected(t, s, &ConnectOptions{Token: "s3cret"}))
	if s.connectLine()["auth_token"] != "s3cret" {
		t.Errorf("CONNECT %v", s.connectLine())
	}
}

func TestAUserAndAPassword(t *testing.T) {
	s := startServer(t, nil, nil)
	shutdown(t, connected(t, s, &ConnectOptions{User: "alice", Password: "hunter2"}))
	if line := s.connectLine(); line["user"] != "alice" || line["pass"] != "hunter2" {
		t.Errorf("CONNECT %v", line)
	}
}

func TestAJWTWithoutASignerSignsNothing(t *testing.T) {
	s := startServer(t, nil, nil)
	shutdown(t, connected(t, s, &ConnectOptions{JWT: "eyJ.payload.sig"}))
	if line := s.connectLine(); line["jwt"] != "eyJ.payload.sig" || line["sig"] != nil {
		t.Errorf("CONNECT %v", line)
	}
}

func TestAnNKeySignerGetsTheNonceUnchangedAndAnswersAPair(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	served := serveSigner(t.Context(), signer, answer(t, "SIGNATURE", "UPUBLICKEY"))
	shutdown(t, must(dial(t, s, &ConnectOptions{NKeySigner: signer}))(t))
	if got := served.seen(); !slices.Equal(got, []string{nonce}) {
		t.Errorf("the signer was handed %q", got)
	}
	if line := s.connectLine(); line["sig"] != "SIGNATURE" || line["nkey"] != "UPUBLICKEY" {
		t.Errorf("CONNECT %v", line)
	}
	// The connect closed its signer, which ended the loop.
	if loopErr := must(testkit.Await(served.done))(t); loopErr != nil {
		t.Errorf("the loop ended with %v", loopErr)
	}
	if err := signer.SetBound(time.Second); !errors.Is(err, ErrClosed) {
		t.Errorf("the signer after its connect: %v, want ErrClosed", err)
	}
}

func TestAJWTSignerAnswersABareSignature(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	serveSigner(t.Context(), signer, answer(t, "SIGNATURE", ""))
	shutdown(t, must(dial(t, s, &ConnectOptions{JWT: "eyJ.payload.sig", Signer: signer}))(t))
	if line := s.connectLine(); line["jwt"] != "eyJ.payload.sig" || line["sig"] != "SIGNATURE" || line["nkey"] != nil {
		t.Errorf("CONNECT %v", line)
	}
}

func TestASignerMayAnswerFromAnotherGoroutine(t *testing.T) {
	// Python's coroutine signer: the answer is computed elsewhere.
	s := challenging(t)
	signer := must(NewSigner())(t)
	serveSigner(t.Context(), signer, func(r *NonceRequest) bool {
		go func() {
			if err := r.Answer("ELSEWHERE", ""); err != nil {
				t.Errorf("Answer: %v", err)
			}
		}()
		return true
	})
	shutdown(t, must(dial(t, s, &ConnectOptions{JWT: "eyJ", Signer: signer}))(t))
	if s.connectLine()["sig"] != "ELSEWHERE" {
		t.Errorf("CONNECT %v", s.connectLine())
	}
}

func TestARefusalForACauseFailsTheConnectWithThatCause(t *testing.T) {
	// Python's signer that raised: the connect's failure is chained to it.
	s := challenging(t)
	signer := must(NewSigner())(t)
	locked := errors.New("the key is locked")
	serveSigner(t.Context(), signer, func(r *NonceRequest) bool {
		r.Refuse(locked)
		return true
	})
	_, err := dial(t, s, &ConnectOptions{NKeySigner: signer})
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != KindSignature || failure.Cause != locked || !errors.Is(err, locked) {
		t.Errorf("%v, want Signature caused by the locked key", err)
	}
}

func TestARefusalWithoutACauseFailsTheConnect(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	serveSigner(t.Context(), signer, func(r *NonceRequest) bool {
		if err := r.Refuse(nil); err != nil {
			t.Errorf("Refuse: %v", err)
		}
		return true
	})
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrSignature) || errors.Unwrap(err) != nil {
		t.Errorf("%v, want Signature with no cause", err)
	}
}

func TestAnAnswerThatCannotBeGivenFailsTheConnect(t *testing.T) {
	// Python's answer of another shape: a signature with a NUL cannot cross,
	// so the request is refused with that as the cause.
	s := challenging(t)
	signer := must(NewSigner())(t)
	answered := make(chan error, 1)
	serveSigner(t.Context(), signer, func(r *NonceRequest) bool {
		answered <- r.Answer("SIG\x00", "UKEY")
		return true
	})
	_, err := dial(t, s, &ConnectOptions{NKeySigner: signer})
	var failure *Error
	if !errors.Is(err, ErrSignature) || !errors.As(errors.Unwrap(err), &failure) || failure.Code != CodeInval {
		t.Errorf("%v, want Signature caused by the ErrInval", err)
	}
	if err := <-answered; !errors.Is(err, ErrInval) {
		t.Errorf("Answer: %v, want ErrInval", err)
	}
}

func TestAnNKeyAnswerWithoutAPublicKeyFailsTheConnect(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	serveSigner(t.Context(), signer, answer(t, "SIGNATURE", ""))
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrSignature) {
		t.Errorf("%v, want Signature", err)
	}
}

func TestALoopThatStopsUnansweredIsARefusal(t *testing.T) {
	// Python's signer that returns nothing.
	s := challenging(t)
	signer := must(NewSigner())(t)
	served := serveSigner(t.Context(), signer, func(*NonceRequest) bool { return false })
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrSignature) || !errors.Is(err, ErrSignerStopped) {
		t.Errorf("%v, want Signature caused by the stopped loop", err)
	}
	must(testkit.Await(served.done))(t)
}

func TestALoopWhoseContextEndsIsTheCause(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	ctx, cancel := context.WithCancelCause(t.Context())
	gone := errors.New("the program is shutting down")
	served := serveSigner(ctx, signer, func(*NonceRequest) bool {
		cancel(gone)
		return true
	})
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrSignature) || !errors.Is(err, gone) {
		t.Errorf("%v, want Signature caused by the context's cause", err)
	}
	if loopErr := must(testkit.Await(served.done))(t); !errors.Is(loopErr, context.Canceled) {
		t.Errorf("the loop yielded %v, want context.Canceled", loopErr)
	}
}

func TestARequestNoLoopAnswersIsRefusedAtItsBound(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	must(0, signer.SetBound(50*time.Millisecond))(t)
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrSignature) {
		t.Errorf("%v, want Signature", err)
	}
}

func TestASignerServesOneConnect(t *testing.T) {
	s := challenging(t)
	signer := must(NewSigner())(t)
	serveSigner(t.Context(), signer, answer(t, "SIGNATURE", "UKEY"))
	shutdown(t, must(dial(t, s, &ConnectOptions{NKeySigner: signer}))(t))
	if _, err := dial(t, s, &ConnectOptions{NKeySigner: signer}); !errors.Is(err, ErrInval) {
		t.Errorf("a second connect with the signer: %v, want ErrInval", err)
	}
}
