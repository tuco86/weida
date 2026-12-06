//go:build integration

package zmq

// What a REQ/REP round trip costs from Go: the shape of
// crates/zmq/weida-zmq/examples/roundtrip_cost.rs, the Python package's
// roundtrip_cost.py and the other packages' (one request out, one reply
// back, over inproc:// and loopback tcp://, at an empty payload and at 1
// KiB, both sockets driven from one goroutine), as a benchmark reporting the
// median round trip after 200 to warm up:
//
//	./check.sh go ../../../target/go-lib test -tags integration -run '^$' -bench RoundTrip -benchtime 2000x ./zmq/
//
// docs/libraries/zmq-go.md §8.1 records the figures.

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func BenchmarkRoundTrip(b *testing.B) {
	for _, transport := range []string{"inproc", "tcp"} {
		for _, size := range []int{0, 1024} {
			b.Run(fmt.Sprintf("%s/%d", transport, size), func(b *testing.B) {
				ctx := b.Context()
				c, err := NewContext(ContextOptions{"worker_threads": 2})
				if err != nil {
					b.Fatal(err)
				}
				defer c.Close()
				server, err := NewRepSocket(c, nil)
				if err != nil {
					b.Fatal(err)
				}
				defer server.Close()
				client, err := NewReqSocket(c, nil)
				if err != nil {
					b.Fatal(err)
				}
				defer client.Close()
				endpoint := "inproc://cost"
				if transport == "tcp" {
					endpoint = "tcp://127.0.0.1:0"
				}
				bound, err := server.Bind(ctx, endpoint)
				if err != nil {
					b.Fatal(err)
				}
				if err := client.Connect(ctx, bound); err != nil {
					b.Fatal(err)
				}
				payload := Multipart{make([]byte, size)}
				roundTrip := func() {
					if err := client.Send(ctx, payload); err != nil {
						b.Fatal(err)
					}
					request, err := server.Recv(ctx)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := server.Send(ctx, request); err != nil {
						b.Fatal(err)
					}
					if _, err := client.Recv(ctx); err != nil {
						b.Fatal(err)
					}
				}
				for range 200 {
					roundTrip()
				}
				var samples []time.Duration
				for b.Loop() {
					started := time.Now()
					roundTrip()
					samples = append(samples, time.Since(started))
				}
				slices.Sort(samples)
				b.ReportMetric(float64(samples[len(samples)/2].Nanoseconds()), "ns/median")
			})
		}
	}
}
