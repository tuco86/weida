/*
 * weida_go_core.h: the C every package of the Go module shares. Each
 * library's generated weida[_<p>]_go.h includes it; internal/ includes it
 * for the record's Go type (internal.Record). Hand-written: the one file of
 * include/ that `go run ./internal/gen` does not write.
 */

#ifndef WEIDA_GO_CORE_H
#define WEIDA_GO_CORE_H

#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* The ABI's own codes, the same values in every library (docs/c/README.md,
 * "The prefix rule"); every generated header asserts its library's are
 * these. */
#define WEIDA_GO_EAGAIN 100
#define WEIDA_GO_EINTR 101
#define WEIDA_GO_EINVAL 102
#define WEIDA_GO_ECLOSED 103
#define WEIDA_GO_EPANIC 104

/* The thread-local record of one failure, copied out by a library's
 * <lib>_go_record in the cgo call that failed. Each library fills the
 * fields it has (R9 and "The prefix rule"); max is -1 where it has none.
 * The strings are malloc'd copies internal.Record.Take frees; they are left
 * as they were for -EAGAIN, which the Go side retries, unless the library
 * records an errno name with it (libweida_zmq's own EAGAIN, a failure). */
typedef struct {
    int code;          /* the failure's code, positive */
    int loss_cause;    /* weida: ConnectionLost's cause */
    int reason;        /* mqtt, amqp, http: the protocol's reason or SASL code */
    int os_code;       /* weida, mqtt, amqp, nats, http: Io's raw OS error */
    int64_t max;       /* weida, nats, http: TooLarge's limit, else -1 */
    char *message;     /* every library: the Display text */
    char *fingerprint; /* weida: Untrusted's fingerprint */
    char *condition;   /* mqtt, amqp, nats, nng, http: what the failure names beyond its text */
    char *errno_name;  /* zmq: libzmq's errno name */
} weida_go_error;

/* Replaces *slot with a malloc'd copy of s, NULL for NULL. */
static inline void weida_go_set(char **slot, const char *s) {
    free(*slot);
    *slot = s == NULL ? NULL : strdup(s);
}

/* A close-on-exec duplicate of a readiness descriptor, for Go's netpoller
 * to own; -1 with errno on failure. */
static inline int weida_go_dup(int64_t fd) {
    return fcntl((int)fd, F_DUPFD_CLOEXEC, 0);
}

#endif /* WEIDA_GO_CORE_H */
