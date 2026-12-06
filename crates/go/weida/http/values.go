package http

// #include "weida_http_go.h"
import "C"

import (
	"fmt"
	"iter"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// --- methods and statuses ----------------------------------------------------

// The nine methods of RFC 9110, as net/http names them. A method is a
// string, case-sensitive; any other token is a method too. CONNECT is a
// method a client refuses to send (ErrUnsupported naming "CONNECT").
const (
	MethodGet     = "GET"
	MethodHead    = "HEAD"
	MethodPost    = "POST"
	MethodPut     = "PUT"
	MethodDelete  = "DELETE"
	MethodOptions = "OPTIONS"
	MethodPatch   = "PATCH"
	MethodTrace   = "TRACE"
	MethodConnect = "CONNECT"
)

// tchars are the octets of a token (RFC 9110 §5.6.2).
const tchars = "!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// CheckMethod is nil for a method that is a token (RFC 9110 §9.1) and
// ErrEncode otherwise, the refusal a request with it fails with: Python's
// Method(token).
func CheckMethod(token string) error {
	if token == "" {
		return lib.Fail(int(CodeEncode), "method is not a token")
	}
	for i := range len(token) {
		if strings.IndexByte(tchars, token[i]) < 0 {
			return lib.Fail(int(CodeEncode), "method is not a token")
		}
	}
	return nil
}

// Status is a response status: three digits, 100 to 999. The six the
// library names are constants, named as net/http names them; any other
// code is a status too.
type Status int

// The six statuses of the library (WEIDA_HTTP_STATUS_*).
const (
	StatusOK                  Status = C.WEIDA_HTTP_STATUS_OK
	StatusNoContent           Status = C.WEIDA_HTTP_STATUS_NO_CONTENT
	StatusBadRequest          Status = C.WEIDA_HTTP_STATUS_BAD_REQUEST
	StatusNotFound            Status = C.WEIDA_HTTP_STATUS_NOT_FOUND
	StatusInternalServerError Status = C.WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR
	StatusNotImplemented      Status = C.WEIDA_HTTP_STATUS_NOT_IMPLEMENTED
)

// NewStatus is code as a Status, ErrProtocol outside 100 to 999 (Rust's
// Status::new, Python's Status(code)).
func NewStatus(code int) (Status, error) {
	if code < 100 || code > 999 {
		return 0, lib.Fail(int(CodeProtocol), fmt.Sprintf("status %d is not three digits", code))
	}
	return Status(code), nil
}

// statusIs asks the library's classification f of s; false for a status
// outside 100 to 999, which it refuses.
func statusIs(s Status, f func(C.uint16_t) C.int) bool {
	if s < 100 || s > 999 {
		return false
	}
	return f(C.uint16_t(s)) == 1
}

// IsInformational reports whether s is a 1xx status
// (weida_http_status_is_informational).
func (s Status) IsInformational() bool {
	return statusIs(s, func(c C.uint16_t) C.int { return C.weida_http_status_is_informational(c) })
}

// IsSuccess reports whether s is a 2xx status (weida_http_status_is_success).
func (s Status) IsSuccess() bool {
	return statusIs(s, func(c C.uint16_t) C.int { return C.weida_http_status_is_success(c) })
}

// IsRedirection reports whether s is a 3xx status
// (weida_http_status_is_redirection).
func (s Status) IsRedirection() bool {
	return statusIs(s, func(c C.uint16_t) C.int { return C.weida_http_status_is_redirection(c) })
}

// --- versions, protocols, schemes ---------------------------------------------

// HTTPVersion is the HTTP version an exchange used (Python's Version; Go's
// Version is the library's, as in every package of the module).
type HTTPVersion int

// The three versions of the library.
const (
	HTTP11 HTTPVersion = C.WEIDA_HTTP_VERSION_HTTP11
	HTTP2  HTTPVersion = C.WEIDA_HTTP_VERSION_HTTP2
	HTTP3  HTTPVersion = C.WEIDA_HTTP_VERSION_HTTP3
)

// String spells the version as net/http's Proto does: "HTTP/1.1",
// "HTTP/2", "HTTP/3".
func (v HTTPVersion) String() string {
	switch v {
	case HTTP11:
		return "HTTP/1.1"
	case HTTP2:
		return "HTTP/2"
	case HTTP3:
		return "HTTP/3"
	}
	return fmt.Sprintf("HTTPVersion(%d)", int(v))
}

// Protocol is which HTTP version a client speaks.
type Protocol int

// ProtocolAuto, the default, speaks HTTP/2 over TLS where the server agrees
// by ALPN and HTTP/1.1 otherwise; ProtocolHTTP1 only HTTP/1.1;
// ProtocolHTTP2 only HTTP/2, over TLS; ProtocolHTTP3 HTTP/3 over QUIC.
const (
	ProtocolAuto  Protocol = C.WEIDA_HTTP_PROTOCOL_AUTO
	ProtocolHTTP1 Protocol = C.WEIDA_HTTP_PROTOCOL_HTTP1
	ProtocolHTTP2 Protocol = C.WEIDA_HTTP_PROTOCOL_HTTP2
	ProtocolHTTP3 Protocol = C.WEIDA_HTTP_PROTOCOL_HTTP3
)

func (p Protocol) String() string {
	switch p {
	case ProtocolAuto:
		return "auto"
	case ProtocolHTTP1:
		return "http1"
	case ProtocolHTTP2:
		return "http2"
	case ProtocolHTTP3:
		return "http3"
	}
	return fmt.Sprintf("Protocol(%d)", int(p))
}

// ClientAuth is what a server asks of a client's certificate.
type ClientAuth int

// ClientAuthNone, the default, asks for none; ClientAuthOptional verifies
// one when presented; ClientAuthRequired requires one. The last two need
// client anchors (ServerTLS.ClientCAs).
const (
	ClientAuthNone     ClientAuth = C.WEIDA_HTTP_CLIENT_AUTH_NONE
	ClientAuthOptional ClientAuth = C.WEIDA_HTTP_CLIENT_AUTH_OPTIONAL
	ClientAuthRequired ClientAuth = C.WEIDA_HTTP_CLIENT_AUTH_REQUIRED
)

func (a ClientAuth) String() string {
	switch a {
	case ClientAuthNone:
		return "none"
	case ClientAuthOptional:
		return "optional"
	case ClientAuthRequired:
		return "required"
	}
	return fmt.Sprintf("ClientAuth(%d)", int(a))
}

// schemeOf is a WEIDA_HTTP_SCHEME_* constant as text, "http" or "https",
// as net/url spells a scheme.
func schemeOf(code C.int) string {
	switch code {
	case C.WEIDA_HTTP_SCHEME_HTTP:
		return "http"
	case C.WEIDA_HTTP_SCHEME_HTTPS:
		return "https"
	}
	return fmt.Sprintf("scheme(%d)", int(code))
}

// What this side accepts from its peer by default (Limits).
const (
	DefaultMaxHeadBytes = C.WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES
	DefaultMaxFields    = C.WEIDA_HTTP_DEFAULT_MAX_FIELDS
	DefaultMaxChunkLine = C.WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE
	DefaultMaxFrameSize = C.WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE
)

// --- fields ---------------------------------------------------------------------

// Field is one field of an HTTP message: its name, lowercased as the
// library keeps it, its value's octets (a Go string holds any octets), and
// whether it is sensitive: never indexed by HTTP/2 or HTTP/3 header
// compression and never printed.
type Field struct {
	Name      string
	Value     string
	Sensitive bool
}

// Fields are the fields of an HTTP message, in order, names
// case-insensitive: the weida-http Fields, with net/http's Header lookups
// (Get, Values) but not its map, since a name may repeat around others and
// the order is the message's. The zero value is empty and ready to use; a
// nil *Fields is no fields wherever one is taken. Add and Set refuse, at the
// line that wrote them, what the wire cannot carry: the library judges the
// name and the value (ErrEncode). A Fields is not safe to change from two
// goroutines at once.
type Fields struct {
	list []Field
}

// NewFields is the fields of name, value pairs, in order: NewFields("accept",
// "*/*", "x-a", "1"). An odd count is ErrInval; a field the wire cannot
// carry ErrEncode.
func NewFields(pairs ...string) (*Fields, error) {
	if len(pairs)%2 != 0 {
		return nil, lib.Fail(internal.EINVAL, "fields are name, value pairs")
	}
	f := &Fields{}
	for i := 0; i < len(pairs); i += 2 {
		if err := f.Add(pairs[i], pairs[i+1]); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// Add adds a field after the others (Fields::append).
func (f *Fields) Add(name, value string) error {
	return f.add(name, value, false)
}

// AddSensitive adds a field that is never indexed by HTTP/2 or HTTP/3
// header compression and prints as <redacted>: a credential
// (Fields::append_sensitive).
func (f *Fields) AddSensitive(name, value string) error {
	return f.add(name, value, true)
}

func (f *Fields) add(name, value string, sensitive bool) error {
	if err := judge(name, value); err != nil {
		return err
	}
	f.list = append(f.list, Field{Name: lower(name), Value: value, Sensitive: sensitive})
	return nil
}

// Set replaces every field named name with one holding value, after the
// others (Fields::insert).
func (f *Fields) Set(name, value string) error {
	if err := judge(name, value); err != nil {
		return err
	}
	key := lower(name)
	f.list = slices.DeleteFunc(f.list, func(e Field) bool { return e.Name == key })
	f.list = append(f.list, Field{Name: key, Value: value})
	return nil
}

// Remove removes every field named name and reports whether there was one.
func (f *Fields) Remove(name string) bool {
	key := lower(name)
	n := len(f.list)
	f.list = slices.DeleteFunc(f.list, func(e Field) bool { return e.Name == key })
	return len(f.list) != n
}

// Get is the first value of name, false when there is none.
func (f *Fields) Get(name string) (string, bool) {
	if f == nil {
		return "", false
	}
	key := lower(name)
	for _, e := range f.list {
		if e.Name == key {
			return e.Value, true
		}
	}
	return "", false
}

// Values is every value of name, in order (net/http's Header.Values,
// Python's get_all); nil when there is none.
func (f *Fields) Values(name string) []string {
	if f == nil {
		return nil
	}
	key := lower(name)
	var out []string
	for _, e := range f.list {
		if e.Name == key {
			out = append(out, e.Value)
		}
	}
	return out
}

// Has reports whether a field is named name.
func (f *Fields) Has(name string) bool {
	_, ok := f.Get(name)
	return ok
}

// Len is the number of fields.
func (f *Fields) Len() int {
	if f == nil {
		return 0
	}
	return len(f.list)
}

// All is every field as a name and its value, in order.
func (f *Fields) All() iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		if f == nil {
			return
		}
		for _, e := range f.list {
			if !yield(e.Name, e.Value) {
				return
			}
		}
	}
}

// List is a copy of every field, in order.
func (f *Fields) List() []Field {
	if f == nil {
		return nil
	}
	return slices.Clone(f.list)
}

// Clone is an independent copy; nil for nil.
func (f *Fields) Clone() *Fields {
	if f == nil {
		return nil
	}
	return &Fields{list: slices.Clone(f.list)}
}

// Equal reports whether f and g hold the same names and values in the same
// order; nil equals empty.
func (f *Fields) Equal(g *Fields) bool {
	if f.Len() != g.Len() {
		return false
	}
	for i := range f.Len() {
		if f.list[i].Name != g.list[i].Name || f.list[i].Value != g.list[i].Value {
			return false
		}
	}
	return true
}

// String lists the fields, a sensitive value as <redacted>.
func (f *Fields) String() string {
	var b strings.Builder
	b.WriteString("Fields[")
	for i, e := range f.List() {
		if i > 0 {
			b.WriteString(", ")
		}
		value := strconv.Quote(e.Value)
		if e.Sensitive {
			value = "<redacted>"
		}
		b.WriteString(e.Name + ": " + value)
	}
	b.WriteString("]")
	return b.String()
}

// lower lowercases ASCII, as the library lowercases a name and compares
// one ignoring ASCII case.
func lower(s string) string {
	for i := range len(s) {
		if c := s[i]; 'A' <= c && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if 'A' <= b[j] && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

// judge has the library judge a field on a list of its own: ErrEncode for a
// name that is not a token or a value the wire cannot carry, ErrInval for a
// name with a NUL in it.
func judge(name, value string) error {
	var list *C.weida_http_fields
	var e internal.Record
	if err := check(C.go_http_fields_new(&list, rec(&e)), &e); err != nil {
		return err
	}
	defer C.weida_http_fields_drop(list)
	return appendField(list, Field{Name: name, Value: value})
}

// appendField appends one field to a C list.
func appendField(list *C.weida_http_fields, f Field) error {
	n, err := cString("name", f.Name)
	if err != nil {
		return err
	}
	defer internal.Free(n)
	v := unsafe.StringData(f.Value)
	var e internal.Record
	var rc C.int
	if f.Sensitive {
		rc = C.go_http_fields_append_sensitive(list, n, (*C.uint8_t)(v), C.size_t(len(f.Value)), rec(&e))
	} else {
		rc = C.go_http_fields_append(list, n, (*C.uint8_t)(v), C.size_t(len(f.Value)), rec(&e))
	}
	return check(rc, &e)
}

// build is the fields as a C list for one call, nil (no fields) for none;
// the caller drops it with C.weida_http_fields_drop.
func (f *Fields) build() (*C.weida_http_fields, error) {
	if f.Len() == 0 {
		return nil, nil
	}
	var list *C.weida_http_fields
	var e internal.Record
	if err := check(C.go_http_fields_new(&list, rec(&e)), &e); err != nil {
		return nil, err
	}
	for _, field := range f.list {
		if err := appendField(list, field); err != nil {
			C.weida_http_fields_drop(list)
			return nil, err
		}
	}
	return list, nil
}

// withFields runs call with f as a C list, which it drops afterwards.
func withFields(f *Fields, call func(list *C.weida_http_fields) error) error {
	list, err := f.build()
	if err != nil {
		return err
	}
	defer C.weida_http_fields_drop(list)
	return call(list)
}

// readFields copies a received field list out and drops it: the fields of
// a response, a request or a trailer section, already judged by the
// library's decoder.
func readFields(l *C.weida_http_field_list) *Fields {
	defer C.weida_http_field_list_drop(l)
	n := C.weida_http_field_list_len(l)
	return &Fields{list: internal.List(n, func(i C.size_t) Field {
		var length C.size_t
		name := C.weida_http_field_list_name_at(l, i, &length)
		f := Field{Name: internal.String(name, length)}
		value := C.weida_http_field_list_value_at(l, i, &length)
		f.Value = internal.String(value, length)
		return f
	})}
}

// --- URLs and addresses -----------------------------------------------------------

// URL is an absolute http or https URL as the library parses it: userinfo
// is refused, a fragment dropped, every octet must be visible ASCII. It is
// a comparable value.
type URL struct {
	// Scheme is "http" or "https".
	Scheme string
	// Host is a name or an IP address (IPv6 without brackets).
	Host string
	// Port is the URL's, or the scheme's default.
	Port int
	// PathAndQuery starts with "/".
	PathAndQuery string
	// Authority is what a request sends as host or :authority: the host
	// and, when it is not the scheme's default, the port.
	Authority string
}

// ParseURL parses text as the library does (Url::parse): ErrInvalidURL
// naming the rule a URL broke.
func ParseURL(text string) (URL, error) {
	t, err := cString("url", text)
	if err != nil {
		return URL{}, err
	}
	defer internal.Free(t)
	var u *C.weida_http_url
	var e internal.Record
	if err := check(C.go_http_url_parse(t, &u, rec(&e)), &e); err != nil {
		return URL{}, err
	}
	defer C.weida_http_url_drop(u)
	var n C.size_t
	out := URL{Scheme: schemeOf(C.weida_http_url_scheme(u)), Port: int(C.weida_http_url_port(u))}
	host := C.weida_http_url_host(u, &n)
	out.Host = internal.String(host, n)
	path := C.weida_http_url_path_and_query(u, &n)
	out.PathAndQuery = internal.String(path, n)
	authority := C.weida_http_url_authority(u, &n)
	out.Authority = internal.String(authority, n)
	return out, nil
}

// String is the URL as a request takes it.
func (u URL) String() string {
	return u.Scheme + "://" + u.Authority + u.PathAndQuery
}

// addressOf is the address a bind reports: the address text the library
// wrote, which it drops, as an address and port.
func addressOf(port C.uint16_t, text *C.weida_http_text) (netip.AddrPort, error) {
	defer C.weida_http_text_drop(text)
	var n C.size_t
	data := C.weida_http_text_data(text, &n)
	s := internal.String(data, n)
	address, err := netip.ParseAddrPort(s)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("weida_http: the bound address %q: %w", s, err)
	}
	if address.Port() != uint16(port) {
		return netip.AddrPort{}, fmt.Errorf("weida_http: the bound address %q is not port %d", s, port)
	}
	return address, nil
}

// --- what crosses cgo ---------------------------------------------------------------

// cString is s as a C string for one call, or the ErrInval naming the
// argument when s holds a NUL, which C would see cut short.
func cString(name, s string) (*C.char, error) {
	return internal.CStringArg[C.char](lib, name, s)
}

// bytesIn is b for one C call that copies it: NULL for nil.
func bytesIn(b []byte) *C.uint8_t {
	return internal.BytesIn[C.uint8_t](b)
}

// millis is d in whole milliseconds, rounded, for the option name; a
// negative duration is ErrInval.
func millis(name string, d time.Duration) (uint64, error) {
	ms, err := internal.Millis(lib, name, d)
	return uint64(ms), err
}
