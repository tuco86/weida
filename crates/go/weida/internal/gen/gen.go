package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// A library the module binds: its prefix ("weida_", "weida_mqtt_") and the
// header cbindgen writes for it, from the workspace root.
type library struct {
	prefix string
	header string
}

// The libraries of libweida_full (crates/weida-full-c/header.sh lists the
// same headers): weida and every protocol.
var libraries = []library{
	{"weida_", "crates/weida-c/include/weida.h"},
	{"weida_amqp_", "crates/amqp/weida-amqp-c/include/weida_amqp.h"},
	{"weida_http_", "crates/http/weida-http-c/include/weida_http.h"},
	{"weida_mqtt_", "crates/mqtt/weida-mqtt-c/include/weida_mqtt.h"},
	{"weida_nats_", "crates/nats/weida-nats-c/include/weida_nats.h"},
	{"weida_nng_", "crates/nng/weida-nng-c/include/weida_nng.h"},
	{"weida_zmq_", "crates/zmq/weida-zmq-c/include/weida_zmq.h"},
}

// The hand-written C every generated header includes; the one file of
// include/ the generator does not write.
const coreHeader = "weida_go_core.h"

// base is the library's header name without ".h": "weida", "weida_mqtt".
func (l library) base() string { return strings.TrimSuffix(l.prefix, "_") }

// wrappers is the name of the library's generated header: "weida_go.h",
// "weida_mqtt_go.h".
func (l library) wrappers() string { return l.base() + "_go.h" }

// short is what follows "go_" in a wrapper's name, before the function's
// own: "" for weida, "mqtt_" for weida_mqtt.
func (l library) short() string { return strings.TrimPrefix(l.prefix, "weida_") }

// A C function declaration: its return type, name and parameters.
type function struct {
	ret    string
	name   string
	params []param
}

type param struct {
	decl string // the whole parameter, e.g. "const uint8_t *data"
	name string // its name, e.g. "data"
}

var (
	blockComment = regexp.MustCompile(`(?s)/\*.*?\*/`)
	lineComment  = regexp.MustCompile(`//[^\n]*`)
	declaration  = regexp.MustCompile(`(?m)^([A-Za-z_][\w \t*]*?)\b(weida_\w+)\s*\(([^;{}]*?)\)\s*;`)
	trailingName = regexp.MustCompile(`([A-Za-z_]\w*)\s*$`)
	condition    = regexp.MustCompile(`(?m)^\s*#\s*(if|ifdef|ifndef|elif)\b(.*)$`)
)

// parse reads the function declarations of a cbindgen header. It refuses a
// header whose declarations depend on a preprocessor condition beyond its
// include guard and the C++ linkage block: a wrapper would not compile where
// the condition is false.
func parse(src string) ([]function, error) {
	for _, m := range condition.FindAllStringSubmatch(src, -1) {
		kind, arg := m[1], strings.TrimSpace(m[2])
		if (kind == "ifndef" && strings.HasSuffix(arg, "_H")) || (kind == "ifdef" && arg == "__cplusplus") {
			continue
		}
		return nil, fmt.Errorf("a conditional block (#%s %s): the wrappers would not compile everywhere", kind, arg)
	}
	text := lineComment.ReplaceAllString(blockComment.ReplaceAllString(src, ""), "")
	var fns []function
	for _, m := range declaration.FindAllStringSubmatch(text, -1) {
		f := function{ret: strings.Join(strings.Fields(m[1]), " "), name: m[2]}
		raw := strings.Join(strings.Fields(m[3]), " ")
		if strings.ContainsAny(raw, "()[]") {
			return nil, fmt.Errorf("%s: a parameter this generator does not know: %s", f.name, raw)
		}
		if raw != "void" && raw != "" {
			for _, p := range strings.Split(raw, ",") {
				p = strings.TrimSpace(p)
				n := trailingName.FindStringSubmatch(p)
				if n == nil || n[1] == p {
					return nil, fmt.Errorf("%s: an unnamed parameter: %s", f.name, p)
				}
				f.params = append(f.params, param{decl: p, name: n[1]})
			}
		}
		fns = append(fns, f)
	}
	if len(fns) == 0 {
		return nil, fmt.Errorf("no function declarations")
	}
	return fns, nil
}

// The fields of the thread-local record (docs/c/README.md R9 and "The
// prefix rule"), by the suffix of their accessor `<prefix>last_error_<x>`,
// and where weida_go_core.h's weida_go_error keeps them.
var recordFields = map[string]struct {
	field string
	text  bool
}{
	"message":     {"message", true},
	"fingerprint": {"fingerprint", true},
	"condition":   {"condition", true},
	"errno":       {"errno_name", true},
	"loss_cause":  {"loss_cause", false},
	"reason":      {"reason", false},
	"os_code":     {"os_code", false},
	"max":         {"max", false},
}

// The names a wrapper adds; a parameter of the same name would clash.
const (
	errParam = "go_err"
	rcLocal  = "go_rc"
)

// generate writes the library's wrapper header from the functions of its
// header: the record function, which copies the thread-local record of a
// failure in the same cgo call, and one go_<name> wrapper per fallible
// function (every `int` function but the poll and the record's accessors),
// with `timeout_ms` pinned to 0 (R4: only try) except in a setter.
//
// The record of -EAGAIN, the ABI's "not yet" that the Go side retries, is
// not copied, except where the library records an errno name with it:
// libweida_zmq's own EAGAIN (an expired ZMQ_RCVTIMEO or ZMQ_SNDTIMEO, a
// ZMQ_DONTWAIT call that found nothing) is a failure (Record.again).
func generate(lib library, fns []function) (string, error) {
	upper := strings.ToUpper(lib.base())
	var record []string
	var texts []string
	hasMax, hasMessage := false, false
	copied := fmt.Sprintf("rc != -%s_EAGAIN", upper)
	var calls []string
	for _, f := range fns {
		if !strings.HasPrefix(f.name, lib.prefix) {
			return "", fmt.Errorf("%s does not carry the prefix %s", f.name, lib.prefix)
		}
		rest := strings.TrimPrefix(f.name, lib.prefix)
		if field, ok := strings.CutPrefix(rest, "last_error_"); ok {
			r, known := recordFields[field]
			if !known {
				return "", fmt.Errorf("%s: a record field this generator does not know", f.name)
			}
			hasMessage = hasMessage || field == "message"
			hasMax = hasMax || field == "max"
			if field == "errno" {
				copied += fmt.Sprintf(" || %s() != NULL", f.name)
			}
			if r.text {
				texts = append(texts, fmt.Sprintf("            weida_go_set(&e->%s, %s());", r.field, f.name))
			} else {
				record = append(record, fmt.Sprintf("        e->%s = %s();", r.field, f.name))
			}
			continue
		}
		if f.ret != "int" || rest == "poll" {
			continue
		}
		var params, args []string
		for _, p := range f.params {
			if p.name == errParam || p.name == rcLocal {
				return "", fmt.Errorf("%s: a parameter named %s", f.name, p.name)
			}
			if p.name == "timeout_ms" && !strings.Contains(rest, "_set_") {
				args = append(args, "0")
				continue
			}
			params = append(params, p.decl)
			args = append(args, p.name)
		}
		params = append(params, "weida_go_error *"+errParam)
		calls = append(calls, fmt.Sprintf("%s_GO_CALL(%s, (%s), (%s))", upper, rest, strings.Join(params, ", "), strings.Join(args, ", ")))
	}
	if !hasMessage {
		return "", fmt.Errorf("no %slast_error_message", lib.prefix)
	}
	if !hasMax {
		record = append([]string{"        e->max = -1;"}, record...)
	}
	slices.Sort(record)
	slices.Sort(texts)

	guard := upper + "_GO_H"
	var b strings.Builder
	fmt.Fprintf(&b, `/*
 * %s: the go_<name> wrappers of lib%s for the Go module.
 *
 * Generated by `+"`go run ./internal/gen`"+` (crates/go/weida) from %s.h; do not
 * edit. internal/README.md says what the wrappers are for.
 *
 * A goroutine may move to another OS thread between two cgo calls, and the
 * library keeps the record of a failure in thread-local storage (R9). So a
 * fallible function is called through its go_<name> wrapper, which calls
 * it and, when it fails, copies the record into the weida_go_error the Go
 * side passes, in the same cgo call. A wrapper passes timeout_ms = 0 (R4):
 * the Go side never blocks in C, it waits in Go's netpoller.
 */

#ifndef %s
#define %s

#include "weida_go_core.h"
#include "%s.h"

_Static_assert(%s_EAGAIN == WEIDA_GO_EAGAIN && %s_EINTR == WEIDA_GO_EINTR &&
                   %s_EINVAL == WEIDA_GO_EINVAL && %s_ECLOSED == WEIDA_GO_ECLOSED &&
                   %s_EPANIC == WEIDA_GO_EPANIC,
               "the ABI's own codes of lib%s are the shared ones");

/* Copies the record of the failure rc into e; returns rc. */
static inline int %s_go_record(int rc, weida_go_error *e) {
    if (rc < 0) {
        e->code = -rc;
%s
        if (%s) {
%s
        }
    }
    return rc;
}

/* go_%s<name>(params..., e) calls %s<name>(args) and records a failure. */
#define %s_GO_CALL(name, params, args) \
    static inline int go_%s##name params { \
        int %s = %s##name args; \
        return %s_go_record(%s, %s); \
    }

`, lib.wrappers(), lib.base(), lib.base(), guard, guard, lib.base(),
		upper, upper, upper, upper, upper, lib.base(),
		lib.base(), strings.Join(record, "\n"), copied, strings.Join(texts, "\n"),
		lib.short(), lib.prefix, upper, lib.short(), rcLocal, lib.prefix, lib.base(), rcLocal, errParam)
	for _, c := range calls {
		b.WriteString(c)
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "\n#endif /* %s */\n", guard)
	return b.String(), nil
}
