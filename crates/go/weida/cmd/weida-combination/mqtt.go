package main

import (
	"context"
	"errors"
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/mqtt"
)

func init() { register("mqtt", mqttPart) }

// mqttPart exercises the MQTT client with no peer: a context on its own
// reactor, a session from validated options, the matcher, the record of a
// refusal read through the same archive, and a connect refused before it
// starts.
func mqttPart(ctx context.Context) (string, error) {
	c, err := mqtt.NewContext(1)
	if err != nil {
		return "", err
	}
	defer c.Close()
	options := &mqtt.ConnectOptions{ClientID: "go-combination", ReceiveMaximum: 7}
	if err := options.Validate(); err != nil {
		return "", err
	}
	session, err := mqtt.NewSession(options.ClientID, options)
	if err != nil {
		return "", err
	}
	defer session.Close()
	if session.ReceiveMaximum() != 7 || !session.IsEmpty() {
		return "", fmt.Errorf("session %v: receive maximum %d", session, session.ReceiveMaximum())
	}
	if ok, err := mqtt.Matches("sport/#", "sport"); !ok || err != nil {
		return "", fmt.Errorf("sport/# does not match sport: %v", err)
	}
	var refused *mqtt.Error
	if err := mqtt.CheckTopicFilter("a/#/b"); !errors.As(err, &refused) || refused.Kind != mqtt.KindInvalidTopic || refused.Condition == "" {
		return "", fmt.Errorf("a/#/b: %v, want InvalidTopic naming the rule", err)
	}
	unusable := &mqtt.ConnectOptions{AuthenticationData: []byte("x")}
	if _, _, err := c.Connect(ctx, "127.0.0.1:1883", unusable, nil); !errors.Is(err, mqtt.ErrConfiguration) {
		return "", fmt.Errorf("a connect with unusable options: %v, want ErrConfiguration", err)
	}
	return mqtt.Version(), nil
}
