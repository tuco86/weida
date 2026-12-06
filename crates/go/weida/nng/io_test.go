//go:build integration

package nng

// What the integration tier shares: loopback sockets, ipc:// paths and
// inproc:// names of this process. No helper has a time limit: a wait that
// should end waits without bound, and go test's -timeout is the hang
// guard (AGENTS.md).

import (
	"context"
	"os"
	"testing"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal/testkit"
)

// endpoint is the surface of every socket type a test connects.
type endpoint interface {
	Listen(ctx context.Context, url string, options *EndpointOptions) (string, error)
	Dial(ctx context.Context, url string, options *EndpointOptions) (string, error)
	PipeCount() int
}

// untilPipes waits until s holds n pipes: a publication or a survey sent
// before the pipe exists reaches nobody.
func untilPipes(s interface{ PipeCount() int }, n int) {
	for s.PipeCount() < n {
		time.Sleep(5 * time.Millisecond)
	}
}

// connected has first listen on url and second dial it, waits for the
// pipe on each, and returns the URL bound.
func connected(t *testing.T, first, second endpoint, url string) string {
	t.Helper()
	bound := must(first.Listen(bg, url, nil))(t)
	must(second.Dial(bg, bound, nil))(t)
	untilPipes(first, 1)
	untilPipes(second, 1)
	return bound
}

// ipcDir is a directory for ipc:// sockets, short enough for NNG's 128
// bytes of URL and the kernel's path limit (t.TempDir has the test's name
// in it).
func ipcDir(t *testing.T) string {
	t.Helper()
	dir := must(os.MkdirTemp("", "weida-nng-"))(t)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// untilReceiving waits until n goroutines are parked in a receive of this
// package (a socket's or a context's), so that a test acts only once they
// wait.
func untilReceiving(t *testing.T, n int) {
	t.Helper()
	testkit.UntilParked(t, "nng.takeRecv(", n)
}

// untilServing waits until n loops over a pipe-event gate are parked
// waiting for its next event (the iterator of internal.Queue.Serve).
func untilServing(t *testing.T, n int) {
	t.Helper()
	testkit.UntilParked(t, "internal.(*Queue[...]).Serve.", n)
}
