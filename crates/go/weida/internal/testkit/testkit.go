// Package testkit is the test code every package of the module shares:
// imported by tests only, never by a package's own code. No helper has a
// time limit (AGENTS.md): a wait that should succeed waits without bound,
// and go test's -timeout is the hang guard.
package testkit

import (
	"runtime"
	"strings"
	"testing"
)

// Must fails the test on an error and returns the value otherwise:
// Must(f())(t).
func Must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// Must2 is Must for a function of two values and an error (a connect's
// client and events): a, b := Must2(f())(t).
func Must2[A, B any](a A, b B, err error) func(*testing.T) (A, B) {
	return func(t *testing.T) (A, B) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return a, b
	}
}

// Result is what a function run by Async returned.
type Result[T any] struct {
	Value T
	Err   error
}

// Async runs f in a goroutine of its own; Await takes its result.
func Async[T any](f func() (T, error)) <-chan Result[T] {
	c := make(chan Result[T], 1)
	go func() {
		v, err := f()
		c <- Result[T]{v, err}
	}()
	return c
}

// Await waits for the result of Async.
func Await[T any](c <-chan Result[T]) (T, error) {
	r := <-c
	return r.Value, r.Err
}

// waitFrame is the frame of every goroutine parked by the module's shared
// waits (internal.Library.Wait).
const waitFrame = "/internal.(*Library).Wait("

// UntilParked waits until n goroutines are parked in Go's netpoller inside
// the module's shared wait, called from the function named caller, e.g.
// "(*Replier).Accept": the test then knows they wait before it acts.
func UntilParked(t *testing.T, caller string, n int) {
	t.Helper()
	buf := make([]byte, 1<<20)
	for {
		stacks := string(buf[:runtime.Stack(buf, true)])
		parked := 0
		for _, g := range strings.Split(stacks, "\n\n") {
			if strings.Contains(g, "[IO wait") && strings.Contains(g, waitFrame) && strings.Contains(g, caller) {
				parked++
			}
		}
		if parked >= n {
			return
		}
		runtime.Gosched()
	}
}
