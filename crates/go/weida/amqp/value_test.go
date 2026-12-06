package amqp

// The unit tier: the AMQP codec of the values the library carries as
// bytes: exact encodings, a round trip of every shape, the compact forms a
// peer sends, and what a value the codec cannot spell does (the Python
// package's tests/unit/test_amqp_value.py and BEAM's additions). No socket.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func be64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func TestTheScalarsEncodeAsTheSpecificationHasThem(t *testing.T) {
	for _, c := range []struct {
		value any
		want  []byte
	}{
		{nil, []byte{0x40}},
		{true, []byte{0x41}},
		{false, []byte{0x42}},
		{-2, append([]byte{0x81}, be64(uint64(1<<64-2))...)},
		{uint64(1 << 63), append([]byte{0x80}, be64(1<<63)...)},
		{1.5, append([]byte{0x82}, be64(math.Float64bits(1.5))...)},
		{"a", []byte{0xA1, 1, 'a'}},
		{Symbol("a"), []byte{0xA3, 1, 'a'}},
		{[]byte("ab"), []byte{0xA0, 2, 'a', 'b'}},
		{UUID{15: 1}, append([]byte{0x98}, append(make([]byte, 15), 1)...)},
		{[]any{}, []byte{0x45}},
		{int8(-1), []byte{0x51, 0xFF}},
		{int16(-1), []byte{0x61, 0xFF, 0xFF}},
		{int32(1), []byte{0x71, 0, 0, 0, 1}},
		{uint8(7), []byte{0x50, 7}},
		{uint16(7), []byte{0x60, 0, 7}},
		{uint32(7), []byte{0x70, 0, 0, 0, 7}},
		{float32(1), []byte{0x72, 0x3F, 0x80, 0, 0}},
		{Char('a'), []byte{0x73, 0, 0, 0, 'a'}},
		{time.UnixMilli(1700000000000), append([]byte{0x83}, be64(1700000000000)...)},
		{Decimal32{1, 2, 3, 4}, []byte{0x74, 1, 2, 3, 4}},
	} {
		got, err := Encode(c.value)
		if err != nil || !bytes.Equal(got, c.want) {
			t.Errorf("Encode(%#v) = % x %v, want % x", c.value, got, err, c.want)
		}
	}
}

func TestALongStringTakesTheFourOctetLength(t *testing.T) {
	text := strings.Repeat("x", 300)
	got := must(Encode(text))(t)
	want := append(binary.BigEndian.AppendUint32([]byte{0xB1}, 300), text...)
	if !bytes.Equal(got, want) {
		t.Fatalf("% x", got[:8])
	}
	if back := must(Decode(got))(t); back != text {
		t.Error("the round trip")
	}
}

func TestAMapOfAnnotationsHasSymbolKeys(t *testing.T) {
	// String keys are symbols in an annotation-like section, strings
	// elsewhere.
	annotations := must(EncodeWithSymbolKeys(Map{{"x-opt", int64(1)}}))(t)
	if annotations[0] != 0xD1 || !bytes.Contains(annotations, []byte("\xa3\x05x-opt")) {
		t.Errorf("% x", annotations)
	}
	if plain := must(Encode(Map{{"x-opt", int64(1)}}))(t); !bytes.Contains(plain, []byte("\xa1\x05x-opt")) {
		t.Errorf("% x", plain)
	}
	nested := must(EncodeWithSymbolKeys(Map{{"outer", Map{{"inner", true}}}}))(t)
	if !bytes.Contains(nested, []byte("\xa3\x05inner")) {
		t.Errorf("the keys of a nested map: % x", nested)
	}
}

func TestAValueSurvivesARoundTrip(t *testing.T) {
	for _, v := range []any{
		nil, true, false, int64(0), int64(math.MinInt64), uint64(math.MaxUint64), 3.25, float32(0.5),
		"text", "ünïcode", Symbol("sym"), []byte{0, 0xFF}, []byte{},
		int8(-8), int16(-16), int32(-32), uint8(8), uint16(16), uint32(32),
		Char('☺'), time.UnixMilli(1700000000123).UTC(), UUID{1, 2, 3}, Decimal64{8}, Decimal128{16},
		[]any{int64(1), "two", []any{3.0, nil}},
		Map{{"a", int64(1)}, {"b", []any{true}}},
		Map{{Symbol("k"), Described{Symbol("d"), []any{int64(1), int64(2)}}}},
		Map{{[]byte("key"), int64(1)}, {[]any{int64(1)}, "list key"}},
		Described{uint64(7), "x"},
		strings.Repeat("y", 300),
	} {
		back, err := Decode(must(EncodeWithSymbolKeys(v))(t))
		if err != nil {
			t.Errorf("%#v: %v", v, err)
			continue
		}
		want := v
		if m, ok := v.(Map); ok {
			want = symbolKeyed(m)
		}
		if !reflect.DeepEqual(back, want) {
			t.Errorf("%#v came back %#v", v, back)
		}
	}
}

// symbolKeyed is m with its string keys symbols, as EncodeWithSymbolKeys
// writes them.
func symbolKeyed(m Map) Map {
	out := Map{}
	for _, p := range m {
		if s, ok := p.Key.(string); ok {
			p.Key = Symbol(s)
		}
		if inner, ok := p.Value.(Map); ok {
			p.Value = symbolKeyed(inner)
		}
		out = append(out, p)
	}
	return out
}

func TestTheCompactEncodingsAPeerSendsAreRead(t *testing.T) {
	for _, c := range []struct {
		octets []byte
		want   any
	}{
		{[]byte{0x43}, uint32(0)},
		{[]byte{0x44}, uint64(0)},
		{[]byte{0x52, 0x05}, uint32(5)},
		{[]byte{0x55, 0xFE}, int64(-2)},
		{[]byte{0x54, 0xFE}, int32(-2)},
		{[]byte{0x56, 0x01}, true},
		{[]byte{0x53, 0x24}, uint64(0x24)},
		{[]byte{0xC0, 0x03, 0x01, 0x52, 0x07}, []any{uint32(7)}},
		{[]byte{0xC1, 0x05, 0x02, 0x52, 0x01, 0x52, 0x02}, Map{{uint32(1), uint32(2)}}},
		{append([]byte{0x83}, be64(1700000000000)...), time.UnixMilli(1700000000000).UTC()},
		{[]byte{0x73, 0, 0, 0x26, 0x3A}, Char('\u263a')},
	} {
		if got := must(Decode(c.octets))(t); !reflect.DeepEqual(got, c.want) {
			t.Errorf("Decode(% x) = %#v, want %#v", c.octets, got, c.want)
		}
	}
}

func TestAnArrayIsAList(t *testing.T) {
	// array8 of three smalluints: size 5 (count, constructor, three
	// elements).
	if got := must(Decode([]byte{0xE0, 0x05, 0x03, 0x52, 0x01, 0x02, 0x03}))(t); !reflect.DeepEqual(got, []any{uint32(1), uint32(2), uint32(3)}) {
		t.Errorf("%#v", got)
	}
	// An array of sym8, as capabilities arrive.
	symbols := []byte{0xE0, 0x07, 0x02, 0xA3, 0x01, 'a', 0x02, 'b', 'c'}
	if got := must(Decode(symbols))(t); !reflect.DeepEqual(got, []any{Symbol("a"), Symbol("bc")}) {
		t.Errorf("%#v", got)
	}
	// A described array of two list0, whose elements take no octets: each
	// element described.
	described := []byte{0xE0, 0x05, 0x02, 0x00, 0x53, 0x24, 0x45}
	want := []any{Described{uint64(0x24), []any{}}, Described{uint64(0x24), []any{}}}
	if got := must(Decode(described))(t); !reflect.DeepEqual(got, want) {
		t.Errorf("%#v", got)
	}
}

func TestASymbolKeyIsFoundByItsText(t *testing.T) {
	m := must(Decode(must(EncodeWithSymbolKeys(Map{{"x", int64(1)}, {[]byte("b"), int64(2)}}))(t)))(t).(Map)
	if _, ok := m[0].Key.(Symbol); !ok {
		t.Fatalf("the key is a %T", m[0].Key)
	}
	for _, key := range []any{"x", Symbol("x")} {
		if v, ok := m.Get(key); !ok || v != int64(1) {
			t.Errorf("Get(%#v) = %v %v", key, v, ok)
		}
	}
	if v, ok := m.Get([]byte("b")); !ok || v != int64(2) {
		t.Errorf("a binary key: %v %v", v, ok)
	}
	if _, ok := m.Get("y"); ok {
		t.Error("a key that is not there")
	}
}

func TestGoValuesEncodeByTheirKind(t *testing.T) {
	type name string
	type count uint16
	got := must(Encode(map[string]any{"b": name("n"), "a": []count{1}}))(t)
	want := must(Encode(Map{{"a", []any{uint16(1)}}, {"b", "n"}}))(t)
	if !bytes.Equal(got, want) {
		t.Errorf("a Go map is in the order of its encoded keys: % x, want % x", got, want)
	}
	if m := MapOf(map[string]int{"b": 2, "a": 1}); !reflect.DeepEqual(m, Map{{"a", 1}, {"b", 2}}) {
		t.Errorf("MapOf: %v", m)
	}
}

func TestOctetsThatAreNotOneValueAreRefused(t *testing.T) {
	for _, bad := range [][]byte{
		{},
		[]byte("\xa1\x05ab"),
		[]byte("\x81\x00"),
		[]byte("\xd0\x00\x00\x00\x10\x00\x00\x00\x01"),
		[]byte("\x40\x40"),
		[]byte("\x01"),
		[]byte("\xc1\x02\x01\x40"),
		[]byte("\xa1\x01\xff"),
	} {
		if _, err := Decode(bad); !errors.Is(err, ErrDecode) {
			t.Errorf("Decode(% x) = %v, want ErrDecode", bad, err)
		}
	}
}

func TestWhatHasNoEncodingIsRefusedNamingTheType(t *testing.T) {
	if _, err := Encode(make(chan int)); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "chan int") {
		t.Errorf("%v", err)
	}
	if _, err := Encode([]any{struct{}{}}); !errors.Is(err, ErrInval) {
		t.Errorf("%v", err)
	}
}

func TestASymbolIsASCIIAndAStringIsUTF8(t *testing.T) {
	if _, err := Encode(Symbol("ü")); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "ASCII") {
		t.Errorf("%v", err)
	}
	if _, err := Encode("\xff"); !errors.Is(err, ErrInval) || !strings.Contains(err.Error(), "UTF-8") {
		t.Errorf("%v", err)
	}
}
