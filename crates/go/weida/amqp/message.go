package amqp

// #include "weida_amqp_go.h"
import "C"

import (
	"fmt"
	"reflect"
	"sync"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// Body is a message's body sections (Part 3 section 3.2): data sections,
// each kept, amqp-sequence sections, each a list, or one amqp-value. Data,
// Text, Value and Sequence make one; the zero Body is no body, which a
// message read may have (Part 3 does not permit it, a peer may still send
// it) and a message sent may not.
type Body struct {
	Kind     BodyKind
	Data     [][]byte
	Sequence [][]any
	Value    any
}

// Data is a body of data sections, one per argument: what a payload is.
func Data(sections ...[]byte) Body { return Body{Kind: BodyData, Data: sections} }

// Text is an amqp-value body of a string (what every broker's own example
// sends): a string is not bytes, and the section is the sender's to
// choose.
func Text(s string) Body { return Body{Kind: BodyValue, Value: s} }

// Value is an amqp-value body of any value Encode spells.
func Value(v any) Body { return Body{Kind: BodyValue, Value: v} }

// Sequence is a body of amqp-sequence sections, each a list.
func Sequence(sections ...[]any) Body { return Body{Kind: BodySequence, Sequence: sections} }

// Bytes is the data sections joined (Python's body() of a data body), nil
// for another kind of body.
func (b Body) Bytes() []byte {
	if b.Kind != BodyData {
		return nil
	}
	var out []byte
	for _, d := range b.Data {
		out = append(out, d...)
	}
	if out == nil {
		out = []byte{}
	}
	return out
}

// Message is one message to send: the body, and the sections around it
// (Part 3 section 3.2), each field the Python package's keyword. A zero
// field is not sent; a message is copied by the call that sends it, so one
// built once is sent as it is any number of times.
type Message struct {
	Body Body

	// The header, sent when one of its fields is set. Durable is a demand,
	// not a hint: a target that cannot honour it MUST refuse the message.
	Durable       bool
	Priority      *uint8
	TTL           *time.Duration
	FirstAcquirer *bool
	DeliveryCount *uint32

	// The properties. MessageID and CorrelationID are a string, an
	// unsigned integer (ulong), []byte or a UUID; nil for none. A zero
	// time is none.
	MessageID          any
	UserID             []byte
	To                 string
	Subject            string
	ReplyTo            string
	CorrelationID      any
	ContentType        string
	ContentEncoding    string
	AbsoluteExpiryTime time.Time
	CreationTime       time.Time
	GroupID            string
	GroupSequence      *uint32
	ReplyToGroupID     string

	// ApplicationProperties are string keys to simple values (Part 3
	// section 3.2.5): a list, a map or a described value is refused by the
	// library.
	ApplicationProperties Map
	// The annotations and the footer: maps whose string keys are symbols.
	MessageAnnotations  Map
	DeliveryAnnotations Map
	Footer              Map
}

func (m *Message) String() string {
	return fmt.Sprintf("Message(%s, subject=%q)", m.Body.Kind, m.Subject)
}

// build is the message as a C handle the caller drops.
func (m *Message) build() (*C.weida_amqp_message, error) {
	if m == nil {
		return nil, inval("the message is nil")
	}
	var out *C.weida_amqp_message
	var e internal.Record
	var rc C.int
	switch m.Body.Kind {
	case BodyData:
		if len(m.Body.Data) == 0 {
			return nil, inval("a data body has at least one section")
		}
		first := m.Body.Data[0]
		if first == nil {
			first = []byte{}
		}
		rc = C.go_amqp_message_new_data(bytesIn(first), C.size_t(len(first)), &out, rec(&e))
	case BodyValue:
		b, err := encoded("Body.Value", m.Body.Value, false)
		if err != nil {
			return nil, err
		}
		rc = C.go_amqp_message_new_value(bytesIn(b), C.size_t(len(b)), &out, rec(&e))
	case BodySequence:
		if len(m.Body.Sequence) == 0 {
			return nil, inval("a sequence body has at least one section")
		}
		rc = C.go_amqp_message_new(&out, rec(&e))
	case BodyEmpty:
		return nil, inval("a message needs a body: Data, Text, Value or Sequence")
	default:
		return nil, inval("%s is not a body kind", m.Body.Kind)
	}
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if err := m.configure(out, &e); err != nil {
		C.weida_amqp_message_drop(out)
		return nil, err
	}
	return out, nil
}

func (m *Message) configure(out *C.weida_amqp_message, e *internal.Record) error {
	var steps []func() (C.int, error)
	switch m.Body.Kind {
	case BodyData:
		for _, d := range m.Body.Data[1:] {
			if d == nil {
				d = []byte{}
			}
			steps = append(steps, func() (C.int, error) {
				return C.go_amqp_message_add_body_data(out, bytesIn(d), C.size_t(len(d)), rec(e)), nil
			})
		}
	case BodySequence:
		for _, section := range m.Body.Sequence {
			steps = append(steps, func() (C.int, error) {
				if section == nil {
					section = []any{}
				}
				b, err := encoded("Body.Sequence", section, false)
				if err != nil {
					return 0, err
				}
				return C.go_amqp_message_add_body_sequence(out, bytesIn(b), C.size_t(len(b)), rec(e)), nil
			})
		}
	}
	if m.Durable || m.Priority != nil || m.TTL != nil || m.FirstAcquirer != nil || m.DeliveryCount != nil {
		steps = append(steps, func() (C.int, error) { return C.go_amqp_message_set_durable(out, flag(m.Durable), rec(e)), nil })
	}
	if m.Priority != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_priority(out, C.uint8_t(*m.Priority), rec(e)), nil
		})
	}
	if m.TTL != nil {
		steps = append(steps, func() (C.int, error) {
			ms, err := millis("TTL", *m.TTL)
			if err != nil {
				return 0, err
			}
			return C.go_amqp_message_set_ttl_ms(out, C.int64_t(ms), rec(e)), nil
		})
	}
	if m.FirstAcquirer != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_first_acquirer(out, flag(*m.FirstAcquirer), rec(e)), nil
		})
	}
	if m.DeliveryCount != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_delivery_count(out, C.uint32_t(*m.DeliveryCount), rec(e)), nil
		})
	}
	if err := run(steps, e); err != nil {
		return err
	}
	strs := []struct {
		name, value string
		set         func(*C.char) C.int
	}{
		{"To", m.To, func(v *C.char) C.int { return C.go_amqp_message_set_to(out, v, rec(e)) }},
		{"Subject", m.Subject, func(v *C.char) C.int { return C.go_amqp_message_set_subject(out, v, rec(e)) }},
		{"ReplyTo", m.ReplyTo, func(v *C.char) C.int { return C.go_amqp_message_set_reply_to(out, v, rec(e)) }},
		{"ContentType", m.ContentType, func(v *C.char) C.int { return C.go_amqp_message_set_content_type(out, v, rec(e)) }},
		{"ContentEncoding", m.ContentEncoding, func(v *C.char) C.int { return C.go_amqp_message_set_content_encoding(out, v, rec(e)) }},
		{"GroupID", m.GroupID, func(v *C.char) C.int { return C.go_amqp_message_set_group_id(out, v, rec(e)) }},
		{"ReplyToGroupID", m.ReplyToGroupID, func(v *C.char) C.int { return C.go_amqp_message_set_reply_to_group_id(out, v, rec(e)) }},
	}
	for _, s := range strs {
		if s.value != "" {
			if err := withString(s.name, s.value, s.set, e); err != nil {
				return err
			}
		}
	}
	if err := setIdentifier("MessageID", m.MessageID, identifierSetters{
		ulong: func(v C.uint64_t) C.int { return C.go_amqp_message_set_message_id_ulong(out, v, rec(e)) },
		uuid:  func(v *C.uint8_t) C.int { return C.go_amqp_message_set_message_id_uuid(out, v, rec(e)) },
		binary: func(v *C.uint8_t, n C.size_t) C.int {
			return C.go_amqp_message_set_message_id_binary(out, v, n, rec(e))
		},
		string: func(v *C.char) C.int { return C.go_amqp_message_set_message_id_string(out, v, rec(e)) },
	}, e); err != nil {
		return err
	}
	if err := setIdentifier("CorrelationID", m.CorrelationID, identifierSetters{
		ulong: func(v C.uint64_t) C.int { return C.go_amqp_message_set_correlation_id_ulong(out, v, rec(e)) },
		uuid:  func(v *C.uint8_t) C.int { return C.go_amqp_message_set_correlation_id_uuid(out, v, rec(e)) },
		binary: func(v *C.uint8_t, n C.size_t) C.int {
			return C.go_amqp_message_set_correlation_id_binary(out, v, n, rec(e))
		},
		string: func(v *C.char) C.int { return C.go_amqp_message_set_correlation_id_string(out, v, rec(e)) },
	}, e); err != nil {
		return err
	}
	steps = steps[:0]
	if m.UserID != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_user_id(out, bytesIn(m.UserID), C.size_t(len(m.UserID)), rec(e)), nil
		})
	}
	if m.GroupSequence != nil {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_group_sequence(out, C.uint32_t(*m.GroupSequence), rec(e)), nil
		})
	}
	if !m.AbsoluteExpiryTime.IsZero() {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_absolute_expiry_time(out, C.int64_t(m.AbsoluteExpiryTime.UnixMilli()), rec(e)), nil
		})
	}
	if !m.CreationTime.IsZero() {
		steps = append(steps, func() (C.int, error) {
			return C.go_amqp_message_set_creation_time(out, C.int64_t(m.CreationTime.UnixMilli()), rec(e)), nil
		})
	}
	if err := run(steps, e); err != nil {
		return err
	}
	for _, p := range m.ApplicationProperties {
		key, ok := keyText(p.Key)
		if !ok {
			return inval("an application property's key is a string, not a %T", p.Key)
		}
		b, err := encoded("ApplicationProperties["+key+"]", p.Value, false)
		if err != nil {
			return err
		}
		if err := withString("an application property's key", key, func(k *C.char) C.int {
			return C.go_amqp_message_set_property_encoded(out, k, bytesIn(b), C.size_t(len(b)), rec(e))
		}, e); err != nil {
			return err
		}
	}
	sections := []struct {
		name  string
		value Map
		set   func(*C.uint8_t, C.size_t) C.int
	}{
		{"MessageAnnotations", m.MessageAnnotations, func(b *C.uint8_t, n C.size_t) C.int {
			return C.go_amqp_message_set_message_annotations(out, b, n, rec(e))
		}},
		{"DeliveryAnnotations", m.DeliveryAnnotations, func(b *C.uint8_t, n C.size_t) C.int {
			return C.go_amqp_message_set_delivery_annotations(out, b, n, rec(e))
		}},
		{"Footer", m.Footer, func(b *C.uint8_t, n C.size_t) C.int { return C.go_amqp_message_set_footer(out, b, n, rec(e)) }},
	}
	for _, s := range sections {
		if s.value == nil {
			continue
		}
		b, err := encoded(s.name, s.value, true)
		if err != nil {
			return err
		}
		if err := check(s.set(bytesIn(b), C.size_t(len(b))), e); err != nil {
			return err
		}
	}
	return nil
}

type identifierSetters struct {
	ulong  func(C.uint64_t) C.int
	uuid   func(*C.uint8_t) C.int
	binary func(*C.uint8_t, C.size_t) C.int
	string func(*C.char) C.int
}

// setIdentifier sets a message-id or correlation-id of one of its four
// types (Part 3 section 3.2.4).
func setIdentifier(name string, v any, set identifierSetters, e *internal.Record) error {
	switch id := v.(type) {
	case nil:
		return nil
	case string:
		return withString(name, id, set.string, e)
	case UUID:
		return check(set.uuid((*C.uint8_t)(unsafe.Pointer(&id[0]))), e)
	case []byte:
		return check(set.binary(bytesIn(id), C.size_t(len(id))), e)
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return check(set.ulong(C.uint64_t(r.Uint())), e)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if r.Int() < 0 {
			return inval("%s is a ulong, and %d is negative", name, r.Int())
		}
		return check(set.ulong(C.uint64_t(r.Int())), e)
	}
	return inval("%s is a string, an unsigned integer (ulong), []byte or a UUID, not a %T", name, v)
}

// EncodeMessage is the message as the octets of its sections, what a
// transfer carries (Message::encode).
func EncodeMessage(m *Message) ([]byte, error) {
	p, err := m.build()
	if err != nil {
		return nil, err
	}
	defer C.weida_amqp_message_drop(p)
	var out *C.weida_amqp_bytes
	var e internal.Record
	if err := check(C.go_amqp_message_encode(p, &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	return takeBytes(out), nil
}

// Header is a message's header section as it was read.
type Header struct {
	Durable       bool
	Priority      uint8
	TTL           *time.Duration
	FirstAcquirer bool
	DeliveryCount uint32
}

// Properties is a message's properties section as it was read: a field
// the sender did not set is nil.
type Properties struct {
	MessageID          any // string, uint64, []byte or UUID
	UserID             []byte
	To                 *string
	Subject            *string
	ReplyTo            *string
	CorrelationID      any
	ContentType        *string
	ContentEncoding    *string
	AbsoluteExpiryTime *time.Time
	CreationTime       *time.Time
	GroupID            *string
	GroupSequence      *uint32
	ReplyToGroupID     *string
}

// Sections are the sections of a message read, decoded: nil for a section
// the message does not have (Properties nil when it sets no field: the
// library has no "section present" question for it). Annotations and the
// footer keep their symbol keys, which Map.Get finds by text.
type Sections struct {
	Header                *Header
	DeliveryAnnotations   Map
	MessageAnnotations    Map
	Properties            *Properties
	ApplicationProperties Map
	Body                  Body
	Footer                Map
	// BareMessage is the properties, the application properties and the
	// body exactly as they arrived: what a signature covers, which MUST
	// NOT be modified (Part 3 section 3.2).
	BareMessage []byte
	// Length is the octets the whole message occupied.
	Length int
}

// DecodeMessage is the sections octets encode (Message::decode):
// ErrDecode for octets that are not a message, and for a section the
// library cannot hold (an application property key that is not a string,
// an annotation that is not a map).
func DecodeMessage(octets []byte) (*Sections, error) {
	var m *C.weida_amqp_message
	var offset, length, used C.size_t
	var e internal.Record
	rc := C.go_amqp_message_decode(bytesIn(octets), C.size_t(len(octets)), &m, &offset, &length, &used, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	defer C.weida_amqp_message_drop(m)
	s, err := readSections(m)
	if err != nil {
		return nil, err
	}
	s.BareMessage = append([]byte{}, octets[offset:offset+length]...)
	s.Length = int(used)
	return s, nil
}

// readSections copies the sections of a message handle.
func readSections(m *C.weida_amqp_message) (*Sections, error) {
	s := &Sections{}
	if C.weida_amqp_message_has_header(m) == 1 {
		s.Header = &Header{
			Durable:       C.weida_amqp_message_durable(m) == 1,
			Priority:      uint8(C.weida_amqp_message_priority(m)),
			TTL:           optMillis(C.weida_amqp_message_ttl_ms(m)),
			FirstAcquirer: C.weida_amqp_message_first_acquirer(m) == 1,
			DeliveryCount: uint32(C.weida_amqp_message_delivery_count(m)),
		}
	}
	p, err := readProperties(m)
	if err != nil {
		return nil, err
	}
	s.Properties = p
	if C.weida_amqp_message_has_application_properties(m) == 1 {
		n := C.weida_amqp_message_property_count(m)
		s.ApplicationProperties = make(Map, 0, int(n))
		for i := range n {
			var l C.size_t
			key := C.weida_amqp_message_property_key(m, i, &l)
			k := str(key, l)
			value := C.weida_amqp_message_property_encoded(m, i, &l)
			v, err := Decode(octets(value, l))
			if err != nil {
				return nil, err
			}
			s.ApplicationProperties = append(s.ApplicationProperties, Pair{k, v})
		}
	}
	var n C.size_t
	annotations := C.weida_amqp_message_message_annotations(m, &n)
	if s.MessageAnnotations, err = decodedMap(octets(annotations, n)); err != nil {
		return nil, err
	}
	delivery := C.weida_amqp_message_delivery_annotations(m, &n)
	if s.DeliveryAnnotations, err = decodedMap(octets(delivery, n)); err != nil {
		return nil, err
	}
	footer := C.weida_amqp_message_footer(m, &n)
	if s.Footer, err = decodedMap(octets(footer, n)); err != nil {
		return nil, err
	}
	if s.Body, err = readBody(m); err != nil {
		return nil, err
	}
	return s, nil
}

func readBody(m *C.weida_amqp_message) (Body, error) {
	kind := BodyKind(C.weida_amqp_message_body_kind(m))
	count := C.weida_amqp_message_body_count(m)
	b := Body{Kind: kind}
	var n C.size_t
	switch kind {
	case BodyData:
		for i := range count {
			data := C.weida_amqp_message_body_data(m, i, &n)
			section := octets(data, n)
			if section == nil {
				section = []byte{}
			}
			b.Data = append(b.Data, section)
		}
	case BodyValue:
		value := C.weida_amqp_message_body_encoded(m, 0, &n)
		v, err := Decode(octets(value, n))
		if err != nil {
			return Body{}, err
		}
		b.Value = v
	case BodySequence:
		for i := range count {
			section := C.weida_amqp_message_body_encoded(m, i, &n)
			v, err := Decode(octets(section, n))
			if err != nil {
				return Body{}, err
			}
			list, ok := v.([]any)
			if !ok {
				return Body{}, decodeError(fmt.Sprintf("an amqp-sequence section is a %T, not a list", v))
			}
			b.Sequence = append(b.Sequence, list)
		}
	}
	return b, nil
}

func readProperties(m *C.weida_amqp_message) (*Properties, error) {
	p := &Properties{}
	found := false
	var n C.size_t
	strs := []struct {
		to  **string
		get func(*C.size_t) *C.char
	}{
		{&p.To, func(l *C.size_t) *C.char { return C.weida_amqp_message_to(m, l) }},
		{&p.Subject, func(l *C.size_t) *C.char { return C.weida_amqp_message_subject(m, l) }},
		{&p.ReplyTo, func(l *C.size_t) *C.char { return C.weida_amqp_message_reply_to(m, l) }},
		{&p.ContentType, func(l *C.size_t) *C.char { return C.weida_amqp_message_content_type(m, l) }},
		{&p.ContentEncoding, func(l *C.size_t) *C.char { return C.weida_amqp_message_content_encoding(m, l) }},
		{&p.GroupID, func(l *C.size_t) *C.char { return C.weida_amqp_message_group_id(m, l) }},
		{&p.ReplyToGroupID, func(l *C.size_t) *C.char { return C.weida_amqp_message_reply_to_group_id(m, l) }},
	}
	for _, s := range strs {
		v := s.get(&n)
		if *s.to = optStr(v, n); *s.to != nil {
			found = true
		}
	}
	user := C.weida_amqp_message_user_id(m, &n)
	if p.UserID = octets(user, n); p.UserID != nil {
		found = true
	}
	var err error
	if p.MessageID, err = readIdentifier(C.weida_amqp_message_message_id_kind(m), identifierGetters{
		ulong:  func(v *C.uint64_t, e *internal.Record) C.int { return C.go_amqp_message_message_id_ulong(m, v, rec(e)) },
		uuid:   func(v *C.uint8_t, e *internal.Record) C.int { return C.go_amqp_message_message_id_uuid(m, v, rec(e)) },
		binary: func(l *C.size_t) *C.uint8_t { return C.weida_amqp_message_message_id_binary(m, l) },
		string: func(l *C.size_t) *C.char { return C.weida_amqp_message_message_id_string(m, l) },
	}); err != nil {
		return nil, err
	}
	if p.CorrelationID, err = readIdentifier(C.weida_amqp_message_correlation_id_kind(m), identifierGetters{
		ulong: func(v *C.uint64_t, e *internal.Record) C.int {
			return C.go_amqp_message_correlation_id_ulong(m, v, rec(e))
		},
		uuid: func(v *C.uint8_t, e *internal.Record) C.int {
			return C.go_amqp_message_correlation_id_uuid(m, v, rec(e))
		},
		binary: func(l *C.size_t) *C.uint8_t { return C.weida_amqp_message_correlation_id_binary(m, l) },
		string: func(l *C.size_t) *C.char { return C.weida_amqp_message_correlation_id_string(m, l) },
	}); err != nil {
		return nil, err
	}
	if p.MessageID != nil || p.CorrelationID != nil {
		found = true
	}
	var e internal.Record
	times := []struct {
		to  **time.Time
		get func(*C.int64_t) C.int
	}{
		{&p.AbsoluteExpiryTime, func(v *C.int64_t) C.int { return C.go_amqp_message_absolute_expiry_time(m, v, rec(&e)) }},
		{&p.CreationTime, func(v *C.int64_t) C.int { return C.go_amqp_message_creation_time(m, v, rec(&e)) }},
	}
	for _, t := range times {
		var ms C.int64_t
		rc := t.get(&ms)
		if err := check(rc, &e); err != nil {
			return nil, err
		}
		if rc == 1 {
			at := time.UnixMilli(int64(ms)).UTC()
			*t.to = &at
			found = true
		}
	}
	var sequence C.uint32_t
	rc := C.go_amqp_message_group_sequence(m, &sequence, rec(&e))
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	if rc == 1 {
		v := uint32(sequence)
		p.GroupSequence = &v
		found = true
	}
	if !found {
		return nil, nil
	}
	return p, nil
}

type identifierGetters struct {
	ulong  func(*C.uint64_t, *internal.Record) C.int
	uuid   func(*C.uint8_t, *internal.Record) C.int
	binary func(*C.size_t) *C.uint8_t
	string func(*C.size_t) *C.char
}

func readIdentifier(kind C.int, get identifierGetters) (any, error) {
	var e internal.Record
	var n C.size_t
	switch kind {
	case C.WEIDA_AMQP_MESSAGE_ID_ULONG:
		var v C.uint64_t
		if err := check(get.ulong(&v, &e), &e); err != nil {
			return nil, err
		}
		return uint64(v), nil
	case C.WEIDA_AMQP_MESSAGE_ID_UUID:
		var v UUID
		if err := check(get.uuid((*C.uint8_t)(unsafe.Pointer(&v[0])), &e), &e); err != nil {
			return nil, err
		}
		return v, nil
	case C.WEIDA_AMQP_MESSAGE_ID_BINARY:
		b := get.binary(&n)
		v := octets(b, n)
		if v == nil {
			v = []byte{}
		}
		return v, nil
	case C.WEIDA_AMQP_MESSAGE_ID_STRING:
		s := get.string(&n)
		return str(s, n), nil
	}
	return nil, nil
}

// Delivery is one message the peer sent, however many frames it took,
// copied out when it arrived: holding one pins nothing of the connection.
type Delivery struct {
	// ID is the session-scoped delivery-id a disposition names: the number
	// every settling call takes.
	ID uint32
	// Tag is the sender's delivery-tag.
	Tag           []byte
	MessageFormat uint32
	// Settled says whether the sender settled as it sent: no disposition is
	// expected, and settling it writes nothing.
	Settled bool
	// Handle is this end's handle of the link it arrived on.
	Handle uint32
	// Payload is the message's octets, every section, exactly as they
	// arrived.
	Payload []byte

	mu       sync.Mutex
	sections *Sections
}

func (d *Delivery) String() string {
	return fmt.Sprintf("Delivery(id=%d, tag=%q, settled=%v, %d octets)", d.ID, d.Tag, d.Settled, len(d.Payload))
}

// Sections are the delivery's sections, decoded on the first call and
// kept, so every call returns the same *Sections. A payload that does not
// decode is ErrDecode on every call (nothing is kept), and the delivery
// stays settleable.
func (d *Delivery) Sections() (*Sections, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sections == nil {
		s, err := DecodeMessage(d.Payload)
		if err != nil {
			return nil, err
		}
		d.sections = s
	}
	return d.sections, nil
}

// takeDelivery copies a delivery handle out and drops it.
func takeDelivery(p *C.weida_amqp_delivery) *Delivery {
	defer C.weida_amqp_delivery_drop(p)
	var n C.size_t
	tag := C.weida_amqp_delivery_tag(p, &n)
	d := &Delivery{
		ID:            uint32(C.weida_amqp_delivery_id(p)),
		Tag:           octets(tag, n),
		MessageFormat: uint32(C.weida_amqp_delivery_message_format(p)),
		Settled:       C.weida_amqp_delivery_settled(p) == 1,
		Handle:        uint32(C.weida_amqp_delivery_handle(p)),
	}
	payload := C.weida_amqp_delivery_payload(p, &n)
	d.Payload = octets(payload, n)
	if d.Payload == nil {
		d.Payload = []byte{}
	}
	if d.Tag == nil {
		d.Tag = []byte{}
	}
	return d
}

// Sent is a send that finished: the delivery's id and tag, the frames its
// transfer took, and whether it was settled as it was sent (then no
// outcome is coming).
type Sent struct {
	DeliveryID  uint32
	DeliveryTag []byte
	Frames      int
	Settled     bool
}

func takeSent(p *C.weida_amqp_sent) Sent {
	defer C.weida_amqp_sent_drop(p)
	var n C.size_t
	tag := C.weida_amqp_sent_delivery_tag(p, &n)
	s := Sent{
		DeliveryID:  uint32(C.weida_amqp_sent_delivery_id(p)),
		DeliveryTag: octets(tag, n),
		Frames:      int(C.weida_amqp_sent_frames(p)),
		Settled:     C.weida_amqp_sent_settled(p) == 1,
	}
	if s.DeliveryTag == nil {
		s.DeliveryTag = []byte{}
	}
	return s
}

// Condition is an AMQP error condition as it was read: its symbol and its
// description, nil for none.
type Condition struct {
	Name        string
	Description *string
}

// String is the condition as its Display has it: "name" or "name:
// description".
func (c *Condition) String() string {
	if c.Description == nil {
		return c.Name
	}
	return c.Name + ": " + *c.Description
}

// takeCondition copies a condition handle out and drops it.
func takeCondition(p *C.weida_amqp_condition) *Condition {
	defer C.weida_amqp_condition_drop(p)
	var n C.size_t
	name := C.weida_amqp_condition_name(p, &n)
	c := &Condition{Name: str(name, n)}
	if C.weida_amqp_condition_has_description(p) == 1 {
		description := C.weida_amqp_condition_description(p, &n)
		c.Description = optStr(description, n)
	}
	return c
}

// optCondition is the condition a getter writes with 1, nil for 0.
func optCondition(get func(**C.weida_amqp_condition, *internal.Record) C.int) (*Condition, error) {
	var out *C.weida_amqp_condition
	var e internal.Record
	rc := get(&out, &e)
	if err := check(rc, &e); err != nil || rc != 1 {
		return nil, err
	}
	return takeCondition(out), nil
}

// Outcome is what the peer committed to for a delivery: one of the four
// terminal states of Part 3 section 3.4, with the two questions an
// application asks of it answered from Part 3's table.
type Outcome struct {
	Kind OutcomeKind
	// MayBeRedelivered: may the message reach a consumer again (released
	// and modified put it back; accepted and rejected end its life at this
	// node).
	MayBeRedelivered bool
	// IncrementsDeliveryCount: does this attempt count against a
	// redelivery limit.
	IncrementsDeliveryCount bool
	// Error is the condition a rejected outcome carried, nil for none.
	Error *Condition
	// DeliveryFailed and UndeliverableHere are a modified outcome's flags,
	// nil where the peer left them unset (unset is not false: it leaves the
	// node's own policy in charge).
	DeliveryFailed    *bool
	UndeliverableHere *bool
	// MessageAnnotations are the annotations a modified outcome carried.
	MessageAnnotations Map
}

// String is the outcome's name, as the specification spells it.
func (o *Outcome) String() string { return o.Kind.String() }

// takeOutcome copies an outcome handle out and drops it.
func takeOutcome(p *C.weida_amqp_outcome) (*Outcome, error) {
	defer C.weida_amqp_outcome_drop(p)
	o := &Outcome{
		Kind:                    OutcomeKind(C.weida_amqp_outcome_kind(p)),
		MayBeRedelivered:        C.weida_amqp_outcome_may_be_redelivered(p) == 1,
		IncrementsDeliveryCount: C.weida_amqp_outcome_increments_delivery_count(p) == 1,
		DeliveryFailed:          fromTristate(C.weida_amqp_outcome_delivery_failed(p)),
		UndeliverableHere:       fromTristate(C.weida_amqp_outcome_undeliverable_here(p)),
	}
	if name := C.GoString(C.weida_amqp_outcome_name(p)); name != o.Kind.String() {
		return nil, decodeError(fmt.Sprintf("the outcome %s is named %q", o.Kind, name))
	}
	var err error
	if o.Error, err = optCondition(func(out **C.weida_amqp_condition, e *internal.Record) C.int {
		return C.go_amqp_outcome_error(p, out, rec(e))
	}); err != nil {
		return nil, err
	}
	var n C.size_t
	annotations := C.weida_amqp_outcome_message_annotations(p, &n)
	if o.MessageAnnotations, err = decodedMap(octets(annotations, n)); err != nil {
		return nil, err
	}
	return o, nil
}

// optOutcome is the outcome a getter writes with 1, nil for 0.
func optOutcome(get func(**C.weida_amqp_outcome, *internal.Record) C.int) (*Outcome, error) {
	var out *C.weida_amqp_outcome
	var e internal.Record
	rc := get(&out, &e)
	if err := check(rc, &e); err != nil || rc != 1 {
		return nil, err
	}
	return takeOutcome(out)
}

// Disposition is a terminal state this end settles deliveries with
// (Link.SettleRange): an outcome and, for a rejected one, its condition,
// for a modified one its flags and annotations. A field of another kind is
// not sent. Received, the one non-terminal state, and a kind outside the
// four are ErrConfiguration with the reason, never defaulted: defaulting a
// misspelled name would settle a delivery the caller meant otherwise.
type Disposition struct {
	Outcome OutcomeKind
	// Condition and Description are a rejected outcome's error ("" none).
	Condition, Description string
	// DeliveryFailed and UndeliverableHere are a modified outcome's flags,
	// nil for unset.
	DeliveryFailed, UndeliverableHere *bool
	// MessageAnnotations are a modified outcome's annotations.
	MessageAnnotations Map
}

// build is the disposition as a C outcome the caller drops.
func (d *Disposition) build() (*C.weida_amqp_outcome, error) {
	if err := d.Outcome.check(); err != nil {
		return nil, err
	}
	condition, err := optCString("Condition", d.Condition)
	if err != nil {
		return nil, err
	}
	defer internal.Free(condition)
	description, err := optCString("Description", d.Description)
	if err != nil {
		return nil, err
	}
	defer internal.Free(description)
	var out *C.weida_amqp_outcome
	var e internal.Record
	if err := check(C.go_amqp_outcome_new(C.int(d.Outcome), &out, rec(&e)), &e); err != nil {
		return nil, err
	}
	var steps []func() (C.int, error)
	switch d.Outcome {
	case Rejected:
		if condition != nil {
			steps = append(steps, func() (C.int, error) {
				return C.go_amqp_outcome_set_error(out, condition, description, rec(&e)), nil
			})
		}
	case Modified:
		steps = append(steps,
			func() (C.int, error) {
				return C.go_amqp_outcome_set_delivery_failed(out, tristate(d.DeliveryFailed), rec(&e)), nil
			},
			func() (C.int, error) {
				return C.go_amqp_outcome_set_undeliverable_here(out, tristate(d.UndeliverableHere), rec(&e)), nil
			})
		if d.MessageAnnotations != nil {
			steps = append(steps, func() (C.int, error) {
				b, err := encoded("MessageAnnotations", d.MessageAnnotations, true)
				if err != nil {
					return 0, err
				}
				return C.go_amqp_outcome_set_message_annotations(out, bytesIn(b), C.size_t(len(b)), rec(&e)), nil
			})
		}
	}
	if err := run(steps, &e); err != nil {
		C.weida_amqp_outcome_drop(out)
		return nil, err
	}
	return out, nil
}

// Read is the disposition as the library makes it, read back: the
// outcome a peer that settled with it would report.
func (d *Disposition) Read() (*Outcome, error) {
	p, err := d.build()
	if err != nil {
		return nil, err
	}
	return takeOutcome(p)
}
