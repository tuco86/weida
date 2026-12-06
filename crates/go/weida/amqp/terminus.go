package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"fmt"
	"math"
	"time"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Source is the source terminus of a link: where messages come from
// (Part 3 section 3.5.3). A sender names a target and a receiver a source;
// either end may give the other's too. Every zero field leaves the
// library's default; read back from a peer's attach, every field has the
// peer's value.
type Source struct {
	// Address names the node, "" for none: with Dynamic the peer creates
	// one and reports its address (Negotiated.RemoteSource.Address).
	Address      string
	Durable      Durability
	ExpiryPolicy ExpiryPolicy
	// Timeout is how long the terminus outlives its expiry policy, in
	// whole seconds (rounded).
	Timeout               time.Duration
	Dynamic               bool
	DynamicNodeProperties Map
	DistributionMode      DistributionMode
	// Filter is a map of filters (its string keys are symbols), for
	// instance a Described selector; the library validates and carries it
	// and interprets none of it.
	Filter Map
	// DefaultOutcome is one value (a Described outcome), nil for none.
	DefaultOutcome any
	// Outcomes lists the outcome symbols the source supports.
	Outcomes     []string
	Capabilities []string
}

// Target is the target terminus of a link: where messages go (Part 3
// section 3.5.4). A Target with no Address is the anonymous terminus: every
// message then carries its To.
type Target struct {
	Address               string
	Durable               Durability
	ExpiryPolicy          ExpiryPolicy
	Timeout               time.Duration
	Dynamic               bool
	DynamicNodeProperties Map
	Capabilities          []string
}

func (s *Source) String() string {
	return fmt.Sprintf("Source(address=%q, dynamic=%v)", s.Address, s.Dynamic)
}

func (t *Target) String() string {
	return fmt.Sprintf("Target(address=%q, dynamic=%v)", t.Address, t.Dynamic)
}

// seconds is a terminus timeout in whole seconds.
func seconds(d time.Duration) (C.uint32_t, error) {
	if d < 0 {
		return 0, inval("Timeout is negative")
	}
	s := (d + time.Second/2) / time.Second
	if s > math.MaxUint32 {
		return 0, inval("Timeout is beyond %d seconds", uint32(math.MaxUint32))
	}
	return C.uint32_t(s), nil
}

// build is the source as a C handle the caller drops.
func (s *Source) build() (*C.weida_amqp_source, error) {
	var out *C.weida_amqp_source
	var e internal.Record
	if err := check(C.go_amqp_source_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := s.configure(out, &e); err != nil {
		C.weida_amqp_source_drop(out)
		return nil, err
	}
	return out, nil
}

func (s *Source) configure(out *C.weida_amqp_source, e *internal.Record) error {
	if s.Address != "" {
		if err := withString("Source.Address", s.Address, func(v *C.char) C.int {
			return C.go_amqp_source_set_address(out, v, rec(e))
		}, e); err != nil {
			return err
		}
	}
	var steps []func() (C.int, error)
	if s.Durable != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := s.Durable.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_durable(out, v, rec(e)), nil
		})
	}
	if s.ExpiryPolicy != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := s.ExpiryPolicy.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_expiry_policy(out, v, rec(e)), nil
		})
	}
	if s.Timeout != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := seconds(s.Timeout)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_timeout(out, v, rec(e)), nil
		})
	}
	if s.Dynamic {
		steps = append(steps, func() (C.int, error) { return C.go_amqp_source_set_dynamic(out, 1, rec(e)), nil })
	}
	if s.DynamicNodeProperties != nil {
		steps = append(steps, func() (C.int, error) {
			b, err := encoded("Source.DynamicNodeProperties", s.DynamicNodeProperties, true)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_dynamic_node_properties(out, bytesIn(b), C.size_t(len(b)), rec(e)), nil
		})
	}
	if s.DistributionMode != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := s.DistributionMode.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_distribution_mode(out, v, rec(e)), nil
		})
	}
	if s.Filter != nil {
		steps = append(steps, func() (C.int, error) {
			b, err := encoded("Source.Filter", s.Filter, true)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_filter(out, bytesIn(b), C.size_t(len(b)), rec(e)), nil
		})
	}
	if s.DefaultOutcome != nil {
		steps = append(steps, func() (C.int, error) {
			b, err := encoded("Source.DefaultOutcome", s.DefaultOutcome, false)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_source_set_default_outcome(out, bytesIn(b), C.size_t(len(b)), rec(e)), nil
		})
	}
	if err := run(steps, e); err != nil {
		return err
	}
	if err := addAll("Source.Outcomes", s.Outcomes, func(v *C.char) C.int {
		return C.go_amqp_source_add_outcome(out, v, rec(e))
	}, e); err != nil {
		return err
	}
	return addAll("Source.Capabilities", s.Capabilities, func(v *C.char) C.int {
		return C.go_amqp_source_add_capability(out, v, rec(e))
	}, e)
}

// run runs each step, checking its status, until one fails.
func run(steps []func() (C.int, error), e *internal.Record) error {
	for _, step := range steps {
		rc, err := step()
		if err != nil {
			return err
		}
		if err := check(rc, e); err != nil {
			return err
		}
	}
	return nil
}

// takeSource copies a source handle out and drops it.
func takeSource(p *C.weida_amqp_source) (*Source, error) {
	defer C.weida_amqp_source_drop(p)
	var n C.size_t
	address := C.weida_amqp_source_address(p, &n)
	s := &Source{
		Address:          str(address, n),
		Durable:          durabilityOf(C.weida_amqp_source_durable(p)),
		ExpiryPolicy:     expiryPolicyOf(C.weida_amqp_source_expiry_policy(p)),
		Timeout:          time.Duration(C.weida_amqp_source_timeout(p)) * time.Second,
		Dynamic:          C.weida_amqp_source_dynamic(p) == 1,
		DistributionMode: distributionModeOf(C.weida_amqp_source_distribution_mode(p)),
		Outcomes: listed(C.weida_amqp_source_outcome_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_source_outcome_at(p, i, l)
		}),
		Capabilities: listed(C.weida_amqp_source_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_source_capability_at(p, i, l)
		}),
	}
	properties := C.weida_amqp_source_dynamic_node_properties(p, &n)
	var err error
	if s.DynamicNodeProperties, err = decodedMap(octets(properties, n)); err != nil {
		return nil, err
	}
	filter := C.weida_amqp_source_filter(p, &n)
	if s.Filter, err = decodedMap(octets(filter, n)); err != nil {
		return nil, err
	}
	outcome := C.weida_amqp_source_default_outcome(p, &n)
	if s.DefaultOutcome, err = decoded(octets(outcome, n)); err != nil {
		return nil, err
	}
	return s, nil
}

// build is the target as a C handle the caller drops.
func (t *Target) build() (*C.weida_amqp_target, error) {
	var out *C.weida_amqp_target
	var e internal.Record
	if err := check(C.go_amqp_target_new(&out, rec(&e)), &e); err != nil {
		return nil, err
	}
	if err := t.configure(out, &e); err != nil {
		C.weida_amqp_target_drop(out)
		return nil, err
	}
	return out, nil
}

func (t *Target) configure(out *C.weida_amqp_target, e *internal.Record) error {
	if t.Address != "" {
		if err := withString("Target.Address", t.Address, func(v *C.char) C.int {
			return C.go_amqp_target_set_address(out, v, rec(e))
		}, e); err != nil {
			return err
		}
	}
	var steps []func() (C.int, error)
	if t.Durable != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := t.Durable.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_target_set_durable(out, v, rec(e)), nil
		})
	}
	if t.ExpiryPolicy != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := t.ExpiryPolicy.wire()
			if err != nil {
				return 0, err
			}
			return C.go_amqp_target_set_expiry_policy(out, v, rec(e)), nil
		})
	}
	if t.Timeout != 0 {
		steps = append(steps, func() (C.int, error) {
			v, err := seconds(t.Timeout)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_target_set_timeout(out, v, rec(e)), nil
		})
	}
	if t.Dynamic {
		steps = append(steps, func() (C.int, error) { return C.go_amqp_target_set_dynamic(out, 1, rec(e)), nil })
	}
	if t.DynamicNodeProperties != nil {
		steps = append(steps, func() (C.int, error) {
			b, err := encoded("Target.DynamicNodeProperties", t.DynamicNodeProperties, true)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_target_set_dynamic_node_properties(out, bytesIn(b), C.size_t(len(b)), rec(e)), nil
		})
	}
	if err := run(steps, e); err != nil {
		return err
	}
	return addAll("Target.Capabilities", t.Capabilities, func(v *C.char) C.int {
		return C.go_amqp_target_add_capability(out, v, rec(e))
	}, e)
}

// takeTarget copies a target handle out and drops it.
func takeTarget(p *C.weida_amqp_target) (*Target, error) {
	defer C.weida_amqp_target_drop(p)
	var n C.size_t
	address := C.weida_amqp_target_address(p, &n)
	t := &Target{
		Address:      str(address, n),
		Durable:      durabilityOf(C.weida_amqp_target_durable(p)),
		ExpiryPolicy: expiryPolicyOf(C.weida_amqp_target_expiry_policy(p)),
		Timeout:      time.Duration(C.weida_amqp_target_timeout(p)) * time.Second,
		Dynamic:      C.weida_amqp_target_dynamic(p) == 1,
		Capabilities: listed(C.weida_amqp_target_capability_count(p), func(i C.size_t, l *C.size_t) *C.char {
			return C.weida_amqp_target_capability_at(p, i, l)
		}),
	}
	properties := C.weida_amqp_target_dynamic_node_properties(p, &n)
	var err error
	if t.DynamicNodeProperties, err = decodedMap(octets(properties, n)); err != nil {
		return nil, err
	}
	return t, nil
}

// takeBytes copies a bytes handle out and drops it.
func takeBytes(p *C.weida_amqp_bytes) []byte {
	defer C.weida_amqp_bytes_drop(p)
	var n C.size_t
	data := C.weida_amqp_bytes_data(p, &n)
	return octets(data, n)
}

// EncodeSource is the source as the described list a peer's attach
// carries (Source::to_value).
func EncodeSource(s *Source) ([]byte, error) {
	if s == nil {
		return nil, inval("the source is nil")
	}
	p, err := s.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_source_drop(p)
	var out *C.weida_amqp_bytes
	var e internal.Record
	if err := check(C.go_amqp_source_encode(p, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeBytes(out), nil
}

// DecodeSource is the source an encoded one holds (Source::from_value).
func DecodeSource(octets []byte) (*Source, error) {
	var out *C.weida_amqp_source
	var e internal.Record
	if err := check(C.go_amqp_source_decode(bytesIn(octets), C.size_t(len(octets)), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeSource(out)
}

// EncodeTarget is the target as the described list a peer's attach
// carries (Target::to_value).
func EncodeTarget(t *Target) ([]byte, error) {
	if t == nil {
		return nil, inval("the target is nil")
	}
	p, err := t.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_target_drop(p)
	var out *C.weida_amqp_bytes
	var e internal.Record
	if err := check(C.go_amqp_target_encode(p, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeBytes(out), nil
}

// DecodeTarget is the target an encoded one holds (Target::from_value).
func DecodeTarget(octets []byte) (*Target, error) {
	var out *C.weida_amqp_target
	var e internal.Record
	if err := check(C.go_amqp_target_decode(bytesIn(octets), C.size_t(len(octets)), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeTarget(out)
}
