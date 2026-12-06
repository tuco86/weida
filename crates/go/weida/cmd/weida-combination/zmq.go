package main

import (
	"context"
	"errors"
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/zmq"
)

func init() { register("zmq", zmqPart) }

// zmqPart exercises ZeroMQ with no peer: a context on its own reactor, a
// REQ/REP round trip over inproc://, the option table and the record of a
// refusal read through the same archive, and a CURVE key pair.
func zmqPart(ctx context.Context) (string, error) {
	c, err := zmq.NewContext(nil)
	if err != nil {
		return "", err
	}
	defer c.Close()
	server, err := zmq.NewRepSocket(c, nil)
	if err != nil {
		return "", err
	}
	defer server.Close()
	client, err := zmq.NewReqSocket(c, zmq.SocketOptions{"ZMQ_SNDHWM": 10})
	if err != nil {
		return "", err
	}
	defer client.Close()
	endpoint, err := server.Bind(ctx, "inproc://go-combination")
	if err != nil {
		return "", err
	}
	if err := client.Connect(ctx, endpoint); err != nil {
		return "", err
	}
	if err := client.Send(ctx, zmq.Multipart{[]byte("ping")}); err != nil {
		return "", err
	}
	request, err := server.Recv(ctx)
	if err != nil || !request.Equal(zmq.Multipart{[]byte("ping")}) {
		return "", fmt.Errorf("REP received %v: %v", request, err)
	}
	if sent, err := server.Send(ctx, zmq.Multipart{[]byte("pong")}); err != nil || sent != zmq.Queued {
		return "", fmt.Errorf("REP sent %v: %v", sent, err)
	}
	if reply, err := client.Recv(ctx); err != nil || !reply.Equal(zmq.Multipart{[]byte("pong")}) {
		return "", fmt.Errorf("REQ received %v: %v", reply, err)
	}
	var refused *zmq.Error
	if _, err := zmq.NewPullSocket(c, zmq.SocketOptions{"ZMQ_TOS": 1}); !errors.As(err, &refused) ||
		refused.Kind != zmq.KindEINVAL || refused.Errno != "EINVAL" {
		return "", fmt.Errorf("ZMQ_TOS: %v, want the library's EINVAL naming the refusal", err)
	}
	if row, ok := zmq.LookupOption("ZMQ_SNDHWM"); !ok || !row.Honoured {
		return "", fmt.Errorf("ZMQ_SNDHWM is not an honoured row: %v", row)
	}
	public, secret, err := zmq.CurveKeypair()
	if err != nil {
		return "", err
	}
	if derived, err := secret.PublicKey(); err != nil || !derived.Equal(public) {
		return "", fmt.Errorf("the secret key does not derive its public key: %v", err)
	}
	return zmq.Version(), nil
}
