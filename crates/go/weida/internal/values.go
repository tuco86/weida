package internal

/*
#include <stdlib.h>
*/
import "C"

import (
	"math"
	"strings"
	"time"
	"unsafe"
)

// The type parameter T of these functions is the calling package's C type
// (C.char, C.uint8_t), so a package gets its own pointer type back without
// a conversion: CString[C.char](lib, s) is a *C.char of the caller.

// Size is a length as a package's cgo gives it (C.size_t, C.int) or Go's.
type Size interface {
	~int | ~int32 | ~int64 | ~uint | ~uint32 | ~uint64 | ~uintptr
}

// CString is a C copy of s for one call (R7: strings in), released with
// Free. A string with a NUL in it is the library's EINVAL, which C would
// otherwise see cut short.
func CString[T any](l *Library, s string) (*T, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, l.Inval()
	}
	return (*T)(unsafe.Pointer(C.CString(s))), nil
}

// OptCString is CString, nil for nil: an optional string in (a NULL
// argument).
func OptCString[T any](l *Library, s *string) (*T, error) {
	if s == nil {
		return nil, nil
	}
	return CString[T](l, *s)
}

// CStringArg is CString for the argument name: a NUL in s is the
// library's EINVAL naming it ("Topic holds a NUL byte").
func CStringArg[T any](l *Library, name, s string) (*T, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, l.Fail(EINVAL, name+" holds a NUL byte")
	}
	return (*T)(unsafe.Pointer(C.CString(s))), nil
}

// Millis is d in whole milliseconds, rounded to the nearest, for a
// library's `_ms` argument; a negative d is the library's EINVAL naming the
// argument name.
func Millis(l *Library, name string, d time.Duration) (int64, error) {
	if d < 0 {
		return 0, l.Fail(EINVAL, name+" is negative")
	}
	if d > math.MaxInt64-time.Millisecond/2 {
		return int64(d / time.Millisecond), nil
	}
	return int64((d + time.Millisecond/2) / time.Millisecond), nil
}

// OptMillis is Millis, -1 (R7: none) for nil: an optional duration in.
func OptMillis(l *Library, name string, d *time.Duration) (int64, error) {
	if d == nil {
		return -1, nil
	}
	return Millis(l, name, *d)
}

// Micros is a library's `_us` value out as a duration, the longest
// duration for one beyond it.
func Micros(us uint64) time.Duration {
	if us > math.MaxInt64/uint64(time.Microsecond) {
		return math.MaxInt64
	}
	return time.Duration(us) * time.Microsecond
}

// Free releases what CString, OptCString or CStrings allocated; nil is
// allowed.
func Free[T any](p *T) {
	C.free(unsafe.Pointer(p))
}

// CStrings is a C copy of each of ss, for a `const char *const *` and its
// length (mqtt's unsubscribe, weida's names): pass unsafe.SliceData of the
// result, nil for none. FreeAll releases them.
func CStrings[T any](l *Library, ss []string) ([]*T, error) {
	out := make([]*T, 0, len(ss))
	for _, s := range ss {
		c, err := CString[T](l, s)
		if err != nil {
			FreeAll(out)
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// FreeAll releases the strings of CStrings.
func FreeAll[T any](ps []*T) {
	for _, p := range ps {
		Free(p)
	}
}

// BytesIn is p for a C call that only reads it for that call (R7: bytes
// in; the cgo pointer rules allow it, since C keeps no Go pointer); nil for
// a nil slice, which C takes with a length of 0.
func BytesIn[T any](p []byte) *T {
	return (*T)(unsafe.Pointer(unsafe.SliceData(p)))
}

// String copies a string a handle lends (R7: NUL-terminated, its exact
// length written to len_out) or n bytes of text an out-parameter points to;
// "" for NULL. Call the C function in a statement of its own and read its
// out-parameters after it (internal/README.md, "Calling C").
func String[T any, N Size](s *T, n N) string {
	if s == nil {
		return ""
	}
	return string(unsafe.Slice((*byte)(unsafe.Pointer(s)), int(n)))
}

// OptString is String, nil for NULL: an absent value.
func OptString[T any, N Size](s *T, n N) *string {
	if s == nil {
		return nil
	}
	v := String(s, n)
	return &v
}

// Bytes copies the n bytes at p (bytes a handle lends, or an out-parameter
// such as zmq's `const uint8_t **`); nil for NULL, empty for a pointer with
// a length of 0.
func Bytes[T any, N Size](p *T, n N) []byte {
	if p == nil {
		return nil
	}
	out := make([]byte, int(n))
	copy(out, unsafe.Slice((*byte)(unsafe.Pointer(p)), int(n)))
	return out
}

// List is the n items at(i), in order: a list handle read whole (zmq's byte
// lists, http's field lists, nng's pipe infos, weida's peer chain).
func List[T any, N Size](n N, at func(i N) T) []T {
	out := make([]T, 0, int(n))
	for i := N(0); i < n; i++ {
		out = append(out, at(i))
	}
	return out
}
