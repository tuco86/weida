package main

// The unit tier: the wrappers a header gives, from header text in memory.

import (
	"strings"
	"testing"
)

const header = `/* demo */
#ifndef WEIDA_DEMO_H
#define WEIDA_DEMO_H

#include <stdint.h>

#define WEIDA_DEMO_EAGAIN 100

typedef struct weida_demo_queue weida_demo_queue;

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Takes the next request (try R3a) within timeout_ms.
 */
int weida_demo_queue_recv(const weida_demo_queue *q,
                          int64_t timeout_ms,
                          weida_demo_request **out);

/** A setter whose timeout is a value, not a wait. */
int weida_demo_options_set_recv_timeout_ms(const weida_demo_options *o, int64_t timeout_ms);

const char *weida_demo_request_data(const weida_demo_request *r, size_t *len_out);
void weida_demo_queue_drop(weida_demo_queue *q);
int weida_demo_poll(weida_demo_poll_item *items, size_t n, int64_t timeout_ms);
int weida_demo_names(const char *const *names, size_t n);
int weida_demo_init(void);

const char *weida_demo_last_error_message(void);
int weida_demo_last_error_os_code(void);
const char *weida_demo_last_error_condition(void);

#ifdef __cplusplus
}
#endif
#endif
`

var demo = library{prefix: "weida_demo_", header: "crates/demo/include/weida_demo.h"}

func generated(t *testing.T, src string) string {
	t.Helper()
	fns, err := parse(src)
	if err != nil {
		t.Fatal(err)
	}
	out, err := generate(demo, fns)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestEveryFallibleFunctionGetsAWrapperThatOnlyTries(t *testing.T) {
	out := generated(t, header)
	for _, want := range []string{
		"WEIDA_DEMO_GO_CALL(queue_recv, (const weida_demo_queue *q, weida_demo_request **out, weida_go_error *go_err), (q, 0, out))",
		"WEIDA_DEMO_GO_CALL(options_set_recv_timeout_ms, (const weida_demo_options *o, int64_t timeout_ms, weida_go_error *go_err), (o, timeout_ms))",
		"WEIDA_DEMO_GO_CALL(names, (const char *const *names, size_t n, weida_go_error *go_err), (names, n))",
		"WEIDA_DEMO_GO_CALL(init, (weida_go_error *go_err), ())",
		"static inline int go_demo_##name params",
		`#include "weida_demo.h"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	for _, absent := range []string{"(poll,", "(request_data,", "(queue_drop,", "(last_error_"} {
		if strings.Contains(out, absent) {
			t.Errorf("a wrapper for %s in\n%s", absent, out)
		}
	}
}

func TestTheRecordCopiesTheFieldsTheLibraryHas(t *testing.T) {
	out := generated(t, header)
	for _, want := range []string{
		"e->max = -1;",
		"e->os_code = weida_demo_last_error_os_code();",
		"weida_go_set(&e->message, weida_demo_last_error_message());",
		"weida_go_set(&e->condition, weida_demo_last_error_condition());",
		"if (rc != -WEIDA_DEMO_EAGAIN) {",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "fingerprint") || strings.Contains(out, "loss_cause") {
		t.Errorf("the record copies a field the library does not have:\n%s", out)
	}
}

func TestTheLibrarysOwnEagainIsRecordedWhereItHasAnErrno(t *testing.T) {
	out := generated(t, strings.Replace(header, "const char *weida_demo_last_error_condition(void);",
		"const char *weida_demo_last_error_errno(void);", 1))
	for _, want := range []string{
		"if (rc != -WEIDA_DEMO_EAGAIN || weida_demo_last_error_errno() != NULL) {",
		"weida_go_set(&e->errno_name, weida_demo_last_error_errno());",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
}

func TestAHeaderTheWrappersCannotFollowIsRefused(t *testing.T) {
	for name, src := range map[string]string{
		"a platform block": strings.Replace(header, "int weida_demo_init(void);", "#if defined(_WIN32)\nint weida_demo_init(void);\n#endif", 1),
		"a callback":       strings.Replace(header, "int weida_demo_init(void);", "int weida_demo_init(void (*cb)(void));", 1),
	} {
		if _, err := parse(src); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
	for name, src := range map[string]string{
		"an unknown record field":  strings.Replace(header, "last_error_os_code", "last_error_mood", 1),
		"a parameter named go_err": strings.Replace(header, "int weida_demo_init(void);", "int weida_demo_init(int go_err);", 1),
		"a foreign prefix":         strings.Replace(header, "int weida_demo_init(void);", "int weida_other_init(void);", 1),
		"no message":               strings.Replace(header, "last_error_message", "last_error_condition", 1),
	} {
		fns, err := parse(src)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := generate(demo, fns); err == nil {
			t.Errorf("%s: generated", name)
		}
	}
}
