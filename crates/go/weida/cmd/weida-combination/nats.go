package main

import (
	"context"
	"errors"
	"fmt"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/nats"
)

func init() { register("nats", natsPart) }

// natsPart exercises the Core NATS client with no peer: options built and
// validated by the library, the subject matcher, the record of a refusal
// read through the same archive, a signer's nonce queue, and connects
// refused before they start.
func natsPart(ctx context.Context) (string, error) {
	options := &nats.ConnectOptions{Name: "go-combination", SubscriptionQueue: 7, InboxPrefix: "_INBOX.combination."}
	if err := options.Validate(); err != nil {
		return "", err
	}
	if ok, err := nats.Matches("orders.>", "orders.eu.created"); !ok || err != nil {
		return "", fmt.Errorf("orders.> does not match orders.eu.created: %v", err)
	}
	var refused *nats.Error
	if err := nats.CheckPublishSubject("orders.*"); !errors.As(err, &refused) || refused.Kind != nats.KindInvalidSubject || refused.Condition == "" {
		return "", fmt.Errorf("orders.*: %v, want InvalidSubject naming the rule", err)
	}
	signer, err := nats.NewSigner()
	if err != nil {
		return "", err
	}
	defer signer.Close()
	no := false
	unusable := &nats.ConnectOptions{Headers: &no, NKeySigner: signer}
	if _, err := nats.Connect(ctx, "127.0.0.1", nats.DefaultPort, unusable); !errors.Is(err, nats.ErrConfiguration) {
		return "", fmt.Errorf("a connect with unusable options: %v, want ErrConfiguration", err)
	}
	if _, err := nats.ConnectCurrent(); !errors.Is(err, nats.ErrRuntime) {
		return "", fmt.Errorf("the ambient reactor: %v, want ErrRuntime", err)
	}
	return nats.Version(), nil
}
