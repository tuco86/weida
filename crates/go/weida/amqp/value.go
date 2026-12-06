package amqp

// The AMQP values the library carries as encoded bytes and interprets none
// of (annotations, the footer, application property values, terminus
// filters and node properties, a default outcome, an amqp-value or
// amqp-sequence body), in Go types: the port of the Python package's
// _amqp_value with Go's types for AMQP's (docs/libraries/amqp-go.md §6).

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// Symbol is an AMQP symbol: ASCII text that encodes as one (Python's
// Symbol). Map.Get finds a Symbol key by a string of its text and the
// other way round, as a Python dict does.
type Symbol string

// Described is a described value: a descriptor (a Symbol or a uint64) and
// the value it describes, as filters and outcomes are.
type Described struct {
	Descriptor any
	Value      any
}

// UUID is an AMQP uuid, its 16 octets.
type UUID [16]byte

// Char is an AMQP char, one UTF-32 code point.
type Char rune

// Decimal32, Decimal64 and Decimal128 are AMQP's decimals as their IEEE
// 754 octets, which the codec carries and does not interpret.
type (
	Decimal32  [4]byte
	Decimal64  [8]byte
	Decimal128 [16]byte
)

// Pair is one entry of a Map.
type Pair struct {
	Key, Value any
}

// Map is an AMQP map in the order of its encoding: a decoded map is one,
// and Encode takes one as well as a Go map. Any value is a key, a []byte
// or a list too.
type Map []Pair

// Get is the value of key and whether the map has it. A string and a
// Symbol of the same text are the same key; other keys compare as the
// values Decode makes (an int64 for a long, a uint32 for a uint).
func (m Map) Get(key any) (any, bool) {
	for _, p := range m {
		if sameKey(p.Key, key) {
			return p.Value, true
		}
	}
	return nil, false
}

func sameKey(a, b any) bool {
	at, aok := keyText(a)
	bt, bok := keyText(b)
	if aok || bok {
		return aok && bok && at == bt
	}
	return reflect.DeepEqual(a, b)
}

func keyText(v any) (string, bool) {
	switch k := v.(type) {
	case string:
		return k, true
	case Symbol:
		return string(k), true
	}
	return "", false
}

// MapOf is the Go map m as a Map, its entries in the order of their keys'
// text, so the encoding of one map is always the same.
func MapOf[K comparable, V any](m map[K]V) Map {
	out := make(Map, 0, len(m))
	for k, v := range m {
		out = append(out, Pair{k, v})
	}
	slices.SortFunc(out, func(a, b Pair) int {
		return strings.Compare(fmt.Sprint(a.Key), fmt.Sprint(b.Key))
	})
	return out
}

// Encode is the canonical encoding of value (Part 1 section 1.6):
//
//	nil                           null
//	bool                          boolean
//	int8, int16, int32            byte, short, int
//	int, int64                    long
//	uint8, uint16, uint32         ubyte, ushort, uint
//	uint, uint64                  ulong
//	float32, float64              float, double
//	Char                          char
//	time.Time                     timestamp (milliseconds since the epoch)
//	UUID                          uuid
//	Decimal32, 64, 128            decimal32, 64, 128
//	[]byte                        binary
//	string                        string (UTF-8)
//	Symbol                        symbol (ASCII)
//	[]any, any other slice        list
//	Map, a Go map                 map (a Go map's entries in the order of their encoded keys)
//	Described                     a described value
//
// and a named type of one of the basic kinds as that kind. A value of
// another type, a string that is not UTF-8 and a symbol that is not ASCII
// are ErrInval naming why.
func Encode(value any) ([]byte, error) {
	return encode(nil, value, false)
}

// EncodeWithSymbolKeys is Encode with the string keys of every map encoded
// as symbols: what message and delivery annotations, a footer, a filter
// and a modified outcome's annotations have (Python's symbol_keys).
func EncodeWithSymbolKeys(value any) ([]byte, error) {
	return encode(nil, value, true)
}

func variable(out []byte, small, large byte, b []byte) []byte {
	if len(b) < 256 {
		return append(append(out, small, byte(len(b))), b...)
	}
	return append(binary.BigEndian.AppendUint32(append(out, large), uint32(len(b))), b...)
}

func encode(out []byte, value any, symbolKeys bool) ([]byte, error) {
	switch v := value.(type) {
	case nil:
		return append(out, 0x40), nil
	case bool:
		if v {
			return append(out, 0x41), nil
		}
		return append(out, 0x42), nil
	case Symbol:
		for i := range len(v) {
			if v[i] >= 0x80 {
				return nil, inval("the symbol %q is not ASCII", string(v))
			}
		}
		return variable(out, 0xA3, 0xB3, []byte(v)), nil
	case string:
		if !utf8.ValidString(v) {
			return nil, inval("a string is UTF-8, and %q is not", v)
		}
		return variable(out, 0xA1, 0xB1, []byte(v)), nil
	case []byte:
		return variable(out, 0xA0, 0xB0, v), nil
	case int8:
		return append(out, 0x51, byte(v)), nil
	case int16:
		return binary.BigEndian.AppendUint16(append(out, 0x61), uint16(v)), nil
	case int32:
		return binary.BigEndian.AppendUint32(append(out, 0x71), uint32(v)), nil
	case int:
		return binary.BigEndian.AppendUint64(append(out, 0x81), uint64(v)), nil
	case int64:
		return binary.BigEndian.AppendUint64(append(out, 0x81), uint64(v)), nil
	case uint8:
		return append(out, 0x50, v), nil
	case uint16:
		return binary.BigEndian.AppendUint16(append(out, 0x60), v), nil
	case uint32:
		return binary.BigEndian.AppendUint32(append(out, 0x70), v), nil
	case uint:
		return binary.BigEndian.AppendUint64(append(out, 0x80), uint64(v)), nil
	case uint64:
		return binary.BigEndian.AppendUint64(append(out, 0x80), v), nil
	case float32:
		return binary.BigEndian.AppendUint32(append(out, 0x72), math.Float32bits(v)), nil
	case float64:
		return binary.BigEndian.AppendUint64(append(out, 0x82), math.Float64bits(v)), nil
	case Char:
		return binary.BigEndian.AppendUint32(append(out, 0x73), uint32(v)), nil
	case time.Time:
		return binary.BigEndian.AppendUint64(append(out, 0x83), uint64(v.UnixMilli())), nil
	case UUID:
		return append(append(out, 0x98), v[:]...), nil
	case Decimal32:
		return append(append(out, 0x74), v[:]...), nil
	case Decimal64:
		return append(append(out, 0x84), v[:]...), nil
	case Decimal128:
		return append(append(out, 0x94), v[:]...), nil
	case Described:
		out, err := encode(append(out, 0x00), v.Descriptor, symbolKeys)
		if err != nil {
			return nil, err
		}
		return encode(out, v.Value, symbolKeys)
	case Map:
		return encodeMap(out, v, symbolKeys)
	case []any:
		return encodeList(out, len(v), func(i int) any { return v[i] }, symbolKeys)
	}
	return encodeReflect(out, value, symbolKeys)
}

// encodeReflect encodes a value of a named basic type, a slice or a Go
// map.
func encodeReflect(out []byte, value any, symbolKeys bool) ([]byte, error) {
	r := reflect.ValueOf(value)
	switch r.Kind() {
	case reflect.Bool:
		return encode(out, r.Bool(), symbolKeys)
	case reflect.String:
		return encode(out, r.String(), symbolKeys)
	case reflect.Int8:
		return encode(out, int8(r.Int()), symbolKeys)
	case reflect.Int16:
		return encode(out, int16(r.Int()), symbolKeys)
	case reflect.Int32:
		return encode(out, int32(r.Int()), symbolKeys)
	case reflect.Int, reflect.Int64:
		return encode(out, r.Int(), symbolKeys)
	case reflect.Uint8:
		return encode(out, uint8(r.Uint()), symbolKeys)
	case reflect.Uint16:
		return encode(out, uint16(r.Uint()), symbolKeys)
	case reflect.Uint32:
		return encode(out, uint32(r.Uint()), symbolKeys)
	case reflect.Uint, reflect.Uint64:
		return encode(out, r.Uint(), symbolKeys)
	case reflect.Float32:
		return encode(out, float32(r.Float()), symbolKeys)
	case reflect.Float64:
		return encode(out, r.Float(), symbolKeys)
	case reflect.Slice:
		if r.Type().Elem().Kind() == reflect.Uint8 {
			return encode(out, r.Bytes(), symbolKeys)
		}
		return encodeList(out, r.Len(), func(i int) any { return r.Index(i).Interface() }, symbolKeys)
	case reflect.Map:
		m := make(Map, 0, r.Len())
		iter := r.MapRange()
		for iter.Next() {
			m = append(m, Pair{iter.Key().Interface(), iter.Value().Interface()})
		}
		keys := make([][]byte, len(m))
		for i, p := range m {
			k, err := encode(nil, p.Key, symbolKeys)
			if err != nil {
				return nil, err
			}
			keys[i] = k
		}
		order := make([]int, len(m))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int { return bytes.Compare(keys[a], keys[b]) })
		sorted := make(Map, len(m))
		for i, j := range order {
			sorted[i] = m[j]
		}
		return encodeMap(out, sorted, symbolKeys)
	}
	return nil, inval("a %T has no AMQP encoding", value)
}

func encodeList(out []byte, n int, at func(int) any, symbolKeys bool) ([]byte, error) {
	if n == 0 {
		return append(out, 0x45), nil
	}
	var items []byte
	for i := range n {
		var err error
		if items, err = encode(items, at(i), symbolKeys); err != nil {
			return nil, err
		}
	}
	return compound(out, 0xD0, n, items), nil
}

func encodeMap(out []byte, m Map, symbolKeys bool) ([]byte, error) {
	var items []byte
	for _, p := range m {
		key := p.Key
		if s, ok := key.(string); ok && symbolKeys {
			key = Symbol(s)
		}
		var err error
		if items, err = encode(items, key, symbolKeys); err != nil {
			return nil, err
		}
		if items, err = encode(items, p.Value, symbolKeys); err != nil {
			return nil, err
		}
	}
	return compound(out, 0xD1, 2*len(m), items), nil
}

// compound is a list32 or map32 of count elements.
func compound(out []byte, code byte, count int, items []byte) []byte {
	out = binary.BigEndian.AppendUint32(append(out, code), uint32(len(items)+4))
	return append(binary.BigEndian.AppendUint32(out, uint32(count)), items...)
}

// Decode is the one value octets encodes, in the types Encode takes: each
// AMQP type as its Go type (a smalluint is a uint32, a smalllong an
// int64), a timestamp as a time.Time in UTC, a list and an array as []any
// (the elements of a described array each a Described), a map as a Map in
// the order of the encoding. Octets that are not exactly one value (cut
// short, followed by more, an unknown constructor, a map of an odd count,
// a string that is not UTF-8) are ErrDecode naming why.
func Decode(octets []byte) (any, error) {
	d := &decoder{b: octets}
	v, err := d.value()
	if err != nil {
		return nil, err
	}
	if d.at != len(octets) {
		return nil, decodeError("octets follow the value")
	}
	return v, nil
}

func decodeError(why string) error {
	return lib.Fail(int(CodeDecode), "not one AMQP value: "+why)
}

var errShort = decodeError("a value is cut short")

type decoder struct {
	b  []byte
	at int
}

func (d *decoder) take(n int) ([]byte, error) {
	if n < 0 || d.at+n > len(d.b) {
		return nil, errShort
	}
	v := d.b[d.at : d.at+n]
	d.at += n
	return v, nil
}

func (d *decoder) byte() (byte, error) {
	b, err := d.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (d *decoder) value() (any, error) {
	code, err := d.byte()
	if err != nil {
		return nil, err
	}
	if code == 0x00 {
		descriptor, err := d.value()
		if err != nil {
			return nil, err
		}
		v, err := d.value()
		if err != nil {
			return nil, err
		}
		return Described{descriptor, v}, nil
	}
	return d.as(code)
}

// width is the octets of the fixed-width constructors.
var width = map[byte]int{
	0x50: 1, 0x51: 1, 0x52: 1, 0x53: 1, 0x54: 1, 0x55: 1, 0x56: 1,
	0x60: 2, 0x61: 2,
	0x70: 4, 0x71: 4, 0x72: 4, 0x73: 4, 0x74: 4,
	0x80: 8, 0x81: 8, 0x82: 8, 0x83: 8, 0x84: 8,
	0x94: 16, 0x98: 16,
}

// as is the value of the constructor code whose octets follow.
func (d *decoder) as(code byte) (any, error) {
	switch code {
	case 0x40:
		return nil, nil
	case 0x41:
		return true, nil
	case 0x42:
		return false, nil
	case 0x43:
		return uint32(0), nil
	case 0x44:
		return uint64(0), nil
	case 0x45:
		return []any{}, nil
	}
	if n, ok := width[code]; ok {
		b, err := d.take(n)
		if err != nil {
			return nil, err
		}
		return fixed(code, b), nil
	}
	switch code {
	case 0xA0, 0xA1, 0xA3, 0xB0, 0xB1, 0xB3:
		n, err := d.size(code >= 0xB0)
		if err != nil {
			return nil, err
		}
		b, err := d.take(n)
		if err != nil {
			return nil, err
		}
		switch code {
		case 0xA0, 0xB0:
			return bytes.Clone(b), nil
		case 0xA3, 0xB3:
			return Symbol(b), nil
		}
		if !utf8.Valid(b) {
			return nil, decodeError("a string is not UTF-8")
		}
		return string(b), nil
	case 0xC0, 0xC1, 0xD0, 0xD1:
		return d.compound(code)
	case 0xE0, 0xF0:
		return d.array(code == 0xF0)
	}
	return nil, decodeError(fmt.Sprintf("the constructor 0x%02x is not an AMQP type", code))
}

func fixed(code byte, b []byte) any {
	be := binary.BigEndian
	switch code {
	case 0x50:
		return b[0]
	case 0x51:
		return int8(b[0])
	case 0x52:
		return uint32(b[0])
	case 0x53:
		return uint64(b[0])
	case 0x54:
		return int32(int8(b[0]))
	case 0x55:
		return int64(int8(b[0]))
	case 0x56:
		return b[0] != 0
	case 0x60:
		return be.Uint16(b)
	case 0x61:
		return int16(be.Uint16(b))
	case 0x70:
		return be.Uint32(b)
	case 0x71:
		return int32(be.Uint32(b))
	case 0x72:
		return math.Float32frombits(be.Uint32(b))
	case 0x73:
		return Char(be.Uint32(b))
	case 0x74:
		return Decimal32(b)
	case 0x80:
		return be.Uint64(b)
	case 0x81:
		return int64(be.Uint64(b))
	case 0x82:
		return math.Float64frombits(be.Uint64(b))
	case 0x83:
		return time.UnixMilli(int64(be.Uint64(b))).UTC()
	case 0x84:
		return Decimal64(b)
	case 0x94:
		return Decimal128(b)
	}
	return UUID(b)
}

// size reads a one- or four-octet size or count.
func (d *decoder) size(wide bool) (int, error) {
	if !wide {
		b, err := d.byte()
		return int(b), err
	}
	b, err := d.take(4)
	if err != nil {
		return 0, err
	}
	n := binary.BigEndian.Uint32(b)
	if uint64(n) > uint64(len(d.b)) {
		return 0, errShort
	}
	return int(n), nil
}

// body is the octets of a compound or an array (its size counts the count
// and the elements) and its count.
func (d *decoder) body(wide bool) (*decoder, int, error) {
	n, err := d.size(wide)
	if err != nil {
		return nil, 0, err
	}
	b, err := d.take(n)
	if err != nil {
		return nil, 0, err
	}
	inner := &decoder{b: b}
	count, err := inner.size(wide)
	if err != nil {
		return nil, 0, err
	}
	return inner, count, nil
}

func (d *decoder) compound(code byte) (any, error) {
	inner, count, err := d.body(code >= 0xD0)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, min(count, len(inner.b)))
	for range count {
		v, err := inner.value()
		if err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	if inner.at != len(inner.b) {
		return nil, decodeError("a compound's size is not its elements'")
	}
	if code == 0xC0 || code == 0xD0 {
		return items, nil
	}
	if count%2 != 0 {
		return nil, decodeError("a map holds an odd number of values")
	}
	m := make(Map, 0, count/2)
	for i := 0; i < count; i += 2 {
		m = append(m, Pair{items[i], items[i+1]})
	}
	return m, nil
}

func (d *decoder) array(wide bool) (any, error) {
	inner, count, err := d.body(wide)
	if err != nil {
		return nil, err
	}
	element, err := inner.byte()
	if err != nil {
		return nil, err
	}
	var descriptor any
	described := element == 0x00
	if described {
		if descriptor, err = inner.value(); err != nil {
			return nil, err
		}
		if element, err = inner.byte(); err != nil {
			return nil, err
		}
	}
	items := make([]any, 0, min(count, len(inner.b)))
	for range count {
		v, err := inner.as(element)
		if err != nil {
			return nil, err
		}
		if described {
			v = Described{descriptor, v}
		}
		items = append(items, v)
	}
	if inner.at != len(inner.b) {
		return nil, decodeError("an array's size is not its elements'")
	}
	return items, nil
}

// encoded is value's encoding for the argument name of a C call, its
// string keys symbols when symbolKeys.
func encoded(name string, value any, symbolKeys bool) ([]byte, error) {
	b, err := encode(nil, value, symbolKeys)
	if err != nil {
		var e *Error
		if errors.As(err, &e) {
			return nil, lib.Fail(int(e.Code), name+": "+e.Message)
		}
		return nil, err
	}
	return b, nil
}

// decoded is the value of octets a getter returned, nil for none.
func decoded(b []byte) (any, error) {
	if b == nil {
		return nil, nil
	}
	return Decode(b)
}

// decodedMap is the map octets a getter returned encode, nil for none.
func decodedMap(b []byte) (Map, error) {
	v, err := decoded(b)
	if err != nil || v == nil {
		return nil, err
	}
	m, ok := v.(Map)
	if !ok {
		return nil, decodeError(fmt.Sprintf("a %T where a map belongs", v))
	}
	return m, nil
}
