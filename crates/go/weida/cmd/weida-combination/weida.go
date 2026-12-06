package main

import (
	"bytes"
	"context"
	"fmt"
	"os"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida"
)

func init() { register("weida", weidaPart) }

// weidaPart makes one Req/Rep round trip over the in-process bus.
func weidaPart(ctx context.Context) (string, error) {
	rt, err := weida.NewRuntime(nil)
	if err != nil {
		return "", err
	}
	listener, err := rt.Listener()
	if err != nil {
		return "", err
	}
	defer listener.Close()
	bus := fmt.Sprintf("go-combination-%d", os.Getpid())
	binding, err := listener.BindInproc(bus)
	if err != nil {
		return "", err
	}
	defer binding.Close()
	replier, err := listener.Replier("/echo")
	if err != nil {
		return "", err
	}
	defer replier.Close()
	trust, err := weida.NewTrust()
	if err != nil {
		return "", err
	}
	defer trust.Close()
	terms, err := weida.NewClientTLS(trust)
	if err != nil {
		return "", err
	}
	defer terms.Close()
	requester, err := rt.Requester(terms)
	if err != nil {
		return "", err
	}
	defer requester.Close()
	if err := requester.Connect(ctx, "weida+inproc://"+bus+"/echo"); err != nil {
		return "", err
	}

	served := make(chan error, 1)
	go func() { served <- echo(ctx, replier) }()
	reply, err := requester.Request(ctx, []byte("ping"))
	if err != nil {
		return "", err
	}
	msg, err := reply.Collect(ctx, 1024)
	if err != nil {
		return "", err
	}
	if err := <-served; err != nil {
		return "", fmt.Errorf("serving: %w", err)
	}
	if !bytes.Equal(msg.Payload, []byte("PING")) {
		return "", fmt.Errorf("reply %q, want \"PING\"", msg.Payload)
	}
	return weida.Version(), rt.Shutdown(ctx)
}

// echo answers one request with its body in upper case.
func echo(ctx context.Context, replier *weida.Replier) error {
	request, err := replier.Accept(ctx)
	if err != nil {
		return err
	}
	defer request.Close()
	body, err := request.TakeBody()
	if err != nil {
		return err
	}
	msg, err := body.Collect(ctx, 1024)
	if err != nil {
		return err
	}
	reply, err := request.Reply(ctx, nil)
	if err != nil {
		return err
	}
	defer reply.Close()
	if _, err := reply.WriteContext(ctx, bytes.ToUpper(msg.Payload)); err != nil {
		return err
	}
	delivery, err := reply.Finish()
	if err != nil {
		return err
	}
	return delivery.Delivered(ctx)
}
