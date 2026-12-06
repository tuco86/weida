package main

import (
	"context"
	"errors"
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/nng"
)

func init() { register("nng", nngPart) }

// nngPart exercises the Scalability Protocols in-process: a context on its
// own reactor, validated options, the option table, a REQ/REP round trip
// over inproc:// whose pipe the replier's gate admits while the dial
// waits, the record of a refusal read through the same archive, and the
// shutdown.
func nngPart(ctx context.Context) (string, error) {
	c, err := nng.NewContext(&nng.ContextConfig{WorkerThreads: 1})
	if err != nil {
		return "", err
	}
	defer c.Close()
	if err := (&nng.SocketOptions{MaxTTL: 4}).Validate(); err != nil {
		return "", err
	}
	if row, ok := nng.OptionNamed("NNG_OPT_RECVMAXSZ"); !ok || !row.Honoured {
		return "", fmt.Errorf("NNG_OPT_RECVMAXSZ: %v %v, want an honoured row", row, ok)
	}
	server, err := nng.NewRepSocket(c, nil)
	if err != nil {
		return "", err
	}
	defer server.Close()
	client, err := nng.NewReqSocket(c, nil)
	if err != nil {
		return "", err
	}
	defer client.Close()
	events, err := server.PipeEvents(0)
	if err != nil {
		return "", err
	}
	admitted := make(chan error, 1)
	go func() {
		for event, err := range events.Serve(ctx) {
			if err != nil || event.Kind() == nng.AddPre {
				if err == nil {
					err = event.Accept()
				}
				admitted <- err
				return
			}
		}
	}()
	url, err := server.Listen(ctx, "inproc://go-combination", nil)
	if err != nil {
		return "", err
	}
	if _, err := client.Dial(ctx, url, nil); err != nil {
		return "", err
	}
	if err := <-admitted; err != nil {
		return "", fmt.Errorf("the gate: %w", err)
	}
	if err := client.Send(ctx, []byte("ping")); err != nil {
		return "", err
	}
	if request, err := server.Recv(ctx); err != nil || string(request) != "ping" {
		return "", fmt.Errorf("the request %q: %v", request, err)
	}
	if err := server.Send(ctx, []byte("pong")); err != nil {
		return "", err
	}
	if reply, err := client.Recv(ctx); err != nil || string(reply) != "pong" {
		return "", fmt.Errorf("the reply %q: %v", reply, err)
	}
	var refused *nng.Error
	if _, err := client.Dial(ctx, "ws://127.0.0.1:1", nil); !errors.As(err, &refused) || refused.Kind != nng.KindENOTSUP || refused.Condition == "" {
		return "", fmt.Errorf("a ws:// dial: %v, want ENOTSUP naming the transport", err)
	}
	events.Close()
	server.Close()
	client.Close()
	if open, err := c.Shutdown(ctx); err != nil || open != 0 {
		return "", fmt.Errorf("the shutdown: %d sockets open, %v", open, err)
	}
	return nng.Version(), nil
}
