//go:build integration

package nats

// The integration tier: what the server refuses after the call returned
// (the Python package's tests/integration/test_refusals.py). Publishing
// succeeds when the operation was queued for the driver, and nothing more,
// so an -ERR that leaves the connection alone arrives later and elsewhere:
// on a reader made by Refusals, and on the subscription it ended.

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
)

var (
	publishDenied   = []byte("-ERR 'Permissions Violation for Publish to \"secret.x\"'\r\n")
	subscribeDenied = []byte("-ERR 'Permissions Violation for Subscription to \"secret.>\" (sid \"1\")'\r\n")
)

func refusals(t *testing.T, c *Connection) *Refusals {
	t.Helper()
	r := must(c.Refusals())(t)
	t.Cleanup(func() { r.Close() })
	return r
}

func TestARefusedPublishArrivesOnTheReader(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	if got, err := r.TryNext(); got != nil || err != nil {
		t.Errorf("a refusal before any: %v, %v", got, err)
	}
	must(0, c.Publish(t.Context(), "secret.x", []byte("nope")))(t)
	s.send(publishDenied)
	refusal := must(r.Next(t.Context()))(t)
	if refusal.Kind != RefusalPermissionViolation || refusal.Subject == nil || *refusal.Subject != "secret.x" ||
		!strings.HasPrefix(refusal.Reason, "Permissions Violation for Publish") || !strings.Contains(refusal.String(), "secret.x") {
		t.Errorf("%v", refusal)
	}
	// The connection is left alone: nothing ended.
	if !must(c.State())(t).IsUsable() {
		t.Error("the refusal ended the connection")
	}
	shutdown(t, c)
}

func TestAnInvalidSubjectNamesNoSubject(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	s.send([]byte("-ERR 'Invalid Subject'\r\n"))
	if refusal := must(r.Next(t.Context()))(t); refusal.Kind != RefusalInvalidSubject || refusal.Subject != nil {
		t.Errorf("%v", refusal)
	}
	shutdown(t, c)
}

func TestTheSubscriptionLimitIsItsOwnKind(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	s.send([]byte("-ERR 'Maximum Subscriptions Exceeded'\r\n"))
	if refusal := must(r.Next(t.Context()))(t); refusal.Kind != RefusalSubscriptionLimit {
		t.Errorf("%v", refusal)
	}
	shutdown(t, c)
}

func TestTheReaderIsAnIteratorThatEndsWithTheConnection(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	s.send(publishDenied)
	var seen []RefusalKind
	for refusal, err := range r.All(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, refusal.Kind)
		shutdown(t, c)
	}
	if !slices.Equal(seen, []RefusalKind{RefusalPermissionViolation}) {
		t.Errorf("%v", seen)
	}
	if got, err := r.Next(t.Context()); err != io.EOF {
		t.Errorf("after the end: %v, %v, want io.EOF", got, err)
	}
}

func TestTheReaderWaitsWithAContext(t *testing.T) {
	// Python's Refusals.next(timeout): the caller's context ends the wait.
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if got, err := r.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v, %v, want the deadline", got, err)
	}
	s.send(publishDenied)
	if refusal := must(r.Next(t.Context()))(t); *refusal.Subject != "secret.x" {
		t.Errorf("%v", refusal)
	}
	shutdown(t, c)
	if got, err := r.Next(t.Context()); err != io.EOF {
		t.Errorf("after the end: %v, %v, want io.EOF", got, err)
	}
	if got, err := r.TryNext(); err != io.EOF {
		t.Errorf("a try after the end: %v, %v, want io.EOF", got, err)
	}
}

func TestARefusalThatEndsASubscriptionIsOnTheSubscription(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, nil)
	r := refusals(t, c)
	secret := subscribed(t, c, "secret.>")
	if secret.SID() != 1 || must(secret.Refusal())(t) != nil {
		t.Errorf("sid %d, a refusal before any", secret.SID())
	}
	s.send(subscribeDenied)
	// The subscription ended, and says why.
	if m, err := secret.Next(t.Context()); err != io.EOF {
		t.Errorf("%v, %v, want io.EOF", m, err)
	}
	refusal := must(secret.Refusal())(t)
	if refusal == nil || refusal.Kind != RefusalPermissionViolation || *refusal.Subject != "secret.>" {
		t.Errorf("%v", refusal)
	}
	// The connection's reader saw it too.
	if seen := must(r.Next(t.Context()))(t); *seen.Subject != "secret.>" {
		t.Errorf("%v", seen)
	}
	shutdown(t, c)
}

func TestAReaderThatFallsBehindCountsWhatItLost(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, &ConnectOptions{RefusalQueue: 1})
	r := refusals(t, c)
	if lost := must(r.Lost())(t); lost != 0 {
		t.Errorf("lost %d", lost)
	}
	for range 3 {
		s.send(publishDenied)
	}
	must(0, c.Flush(t.Context()))(t)
	if refusal := must(r.Next(t.Context()))(t); *refusal.Subject != "secret.x" {
		t.Errorf("%v", refusal)
	}
	if lost := must(r.Lost())(t); lost != 2 {
		t.Errorf("lost %d, want 2", lost)
	}
	shutdown(t, c)
}

func TestAFullQueueDropsACopyAndCountsIt(t *testing.T) {
	s := startServer(t, nil, nil)
	c := connected(t, s, &ConnectOptions{SubscriptionQueue: 1})
	orders := subscribed(t, c, "orders.>")
	if dropped := must(orders.Dropped())(t); dropped != 0 {
		t.Errorf("dropped %d", dropped)
	}
	for _, p := range []string{"0", "1", "2"} {
		s.sendMsg("orders.a", orders.SID(), []byte(p))
	}
	must(0, c.Flush(t.Context()))(t)
	// Core NATS is at-most-once: the first copy fit, the others are gone.
	if dropped := must(orders.Dropped())(t); dropped != 2 {
		t.Errorf("dropped %d, want 2", dropped)
	}
	if m := next(t, orders); string(m.Payload) != "0" {
		t.Errorf("%s", m.Payload)
	}
	if m, err := orders.TryNext(); m != nil || err != nil {
		t.Errorf("%v, %v", m, err)
	}
	shutdown(t, c)
}
