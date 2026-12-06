package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/amqp"
)

func init() { register("amqp", amqpPart) }

// amqpPart exercises the AMQP client with no peer: a context on its own
// reactor, options validated and read back, a message encoded and decoded
// through the library, an outcome made and read, a terminus's round trip,
// the record of a refusal read through the same archive, and a connect
// refused before it starts.
func amqpPart(ctx context.Context) (string, error) {
	c, err := amqp.NewContext(1)
	if err != nil {
		return "", err
	}
	defer c.Close()
	settings, err := (&amqp.ConnectOptions{ContainerID: "go-combination", MaxFrameSize: 4096}).Validate()
	if err != nil {
		return "", err
	}
	if settings.ContainerID != "go-combination" || settings.MaxFrameSize != 4096 {
		return "", fmt.Errorf("the options read back as %+v", settings)
	}
	octets, err := amqp.EncodeMessage(&amqp.Message{
		Body:               amqp.Data([]byte("payload")),
		Subject:            "combination",
		MessageAnnotations: amqp.Map{{Key: "x-opt-part", Value: "amqp"}},
	})
	if err != nil {
		return "", err
	}
	sections, err := amqp.DecodeMessage(octets)
	if err != nil {
		return "", err
	}
	if part, _ := sections.MessageAnnotations.Get("x-opt-part"); string(sections.Body.Bytes()) != "payload" || part != "amqp" {
		return "", fmt.Errorf("the message came back as %+v", sections)
	}
	outcome, err := (&amqp.Disposition{Outcome: amqp.Released}).Read()
	if err != nil {
		return "", err
	}
	if !outcome.MayBeRedelivered || outcome.IncrementsDeliveryCount {
		return "", fmt.Errorf("released reads as %+v", outcome)
	}
	source, err := amqp.EncodeSource(&amqp.Source{Address: "/queues/in", DistributionMode: amqp.Copy})
	if err != nil {
		return "", err
	}
	back, err := amqp.DecodeSource(source)
	if err != nil || back.Address != "/queues/in" || back.DistributionMode != amqp.Copy {
		return "", fmt.Errorf("the source came back as %+v: %v", back, err)
	}
	var refused *amqp.Error
	if _, err := c.Connect(ctx, "127.0.0.1", amqp.Port, &amqp.ConnectOptions{MaxFrameSize: 511}); !errors.As(err, &refused) ||
		refused.Kind != amqp.KindConfiguration || !strings.Contains(refused.Message, "MIN-MAX-FRAME-SIZE") {
		return "", fmt.Errorf("a connect with a frame size of 511: %v, want Configuration naming MIN-MAX-FRAME-SIZE", err)
	}
	return amqp.Version(), nil
}
