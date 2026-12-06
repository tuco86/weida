/*
 * weida_amqp_jni.c: the JNI glue of weida-amqp for the JVM and Android
 * (docs/libraries/amqp-jvm.md). Every static native method of
 * net.doodleshnookie.weida.amqp.Native is one function here, over one
 * function of weida_amqp.h (a few over two); the overrides of
 * weida-jvm-core's Library (load, drop, fd, the waiter's) are
 * crates/jvm/shared/src's. The same source builds against a JDK's jni.h
 * (crates/jvm/shared/build.sh) and the NDK's (crates/jvm/shared/android.sh).
 * It does not link libweida_amqp: glue.h includes the loader stub
 * weida_amqp_dyn.h, and every weida_amqp_ call goes through the table
 * `load` fills from libweida_amqp or libweida_full.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every op wait and
 * event take passes timeout_ms = 0, and the Java layer waits on the
 * readiness descriptors on its waiter thread. -WEIDA_AMQP_EAGAIN is
 * returned, not thrown: an op wait returning a handle returns 0, one
 * returning nothing 0 (again) or 1 (done); an event take returns 0 (again),
 * -1 (the end) or the event. An accessor of a link or a session answers
 * EAGAIN while an operation of the same object runs (docs/c/amqp.md,
 * "Decisions"), and returns its "again" value too: 0 for a handle (-1 for
 * none), -2 for a number (-1 for none), -1 for a flag. Any other failure
 * throws an AmqpException built from the thread-local record
 * (docs/c/README.md R9), read in the same native call that failed.
 *
 * The values the library hands out (a delivery, an outcome, a credit or
 * window snapshot, a state, an event, a terminus, the sections of a
 * message) are handles the Java layer reads field by field through the
 * getters below and drops through its kind, as the Python package does:
 * they are many and nested, and a getter per field keeps every conversion
 * a plain return value. The glue makes no Java object but the exception,
 * strings and arrays. A value the caller builds (options, a terminus, a
 * message, an outcome, the TLS terms) is a builder handle the Java layer
 * fills through the setters and drops once the call that needs it
 * returned.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first
 * (crates/jvm/shared/README.md, "A JNI library's C side").
 */
#include "glue.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define PENDING() ((*env)->ExceptionCheck(env))

/* What an accessor or an event take returns where it found nothing. */
#define NONE_HANDLE ((jlong)-1)
#define AGAIN_NUMBER ((jlong)-2)

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass exception_class;
static jmethodID exception_init;

static jclass global_class(JNIEnv *env, const char *name) {
    jclass local = (*env)->FindClass(env, name);
    if (!local)
        return NULL;
    jclass global = (*env)->NewGlobalRef(env, local);
    (*env)->DeleteLocalRef(env, local);
    return global;
}

/* Runs in JNI_OnLoad, before `load` opened the library. GetMethodID
 * initializes the class it is asked about, so AmqpException may not need
 * the library in its static initializer (its tables are plain Java). */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    if (!string_class)
        return false;
    exception_class = global_class(env, "net/doodleshnookie/weida/amqp/AmqpException");
    if (!exception_class)
        return false;
    /* (int errno, String message, int reason, String condition, int osCode) */
    exception_init = (*env)->GetMethodID(env, exception_class, "<init>",
                                         "(ILjava/lang/String;ILjava/lang/String;I)V");
    return exception_init != NULL;
}

/* ---- errors ---- */

/* The record of the call that just failed is read only for the library's
 * own codes: the ABI's codes (EAGAIN to EPANIC) record nothing, and their
 * record would show an earlier failure of this thread. */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *condition = NULL;
    int reason = -1, os_code = 0;
    if (!message && record && code < ABI_EAGAIN) {
        message = weida_amqp_last_error_message();
        condition = weida_amqp_last_error_condition();
        reason = weida_amqp_last_error_reason();
        os_code = weida_amqp_last_error_os_code();
    }
    if (!message)
        message = weida_amqp_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jcondition = cstring(env, condition);
    if (PENDING())
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage,
                                  (jint)reason, jcondition, (jint)os_code);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- values out ---- */

/* A getter's text, NULL where it is absent. */
static jstring text_out(JNIEnv *env, const char *s, size_t len) {
    return s ? string_of(env, s, len) : NULL;
}

/* A getter's bytes, NULL where they are absent (an empty run is an empty
 * array). */
static jbyteArray bytes_out(JNIEnv *env, const uint8_t *b, size_t len) {
    return b ? bytes_of(env, b, len) : NULL;
}

/* A uint64_t as a jlong, Long.MAX_VALUE for a larger one. */
static jlong u64_out(uint64_t v) {
    return v > (uint64_t)INT64_MAX ? (jlong)INT64_MAX : (jlong)v;
}

/* A condition as {name, description} (description null for none), the
 * handle dropped; NULL with an exception pending. */
static jobjectArray condition_pair(JNIEnv *env, weida_amqp_condition *c) {
    jobjectArray out = NULL;
    jstring description = NULL;
    size_t len = 0;
    const char *n = weida_amqp_condition_name(c, &len);
    jstring name = string_of(env, n ? n : "", n ? len : 0);
    if (!name)
        goto done;
    if (weida_amqp_condition_has_description(c) == 1) {
        const char *d = weida_amqp_condition_description(c, &len);
        description = string_of(env, d ? d : "", d ? len : 0);
        if (!description)
            goto done;
    }
    out = (*env)->NewObjectArray(env, 2, string_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    (*env)->SetObjectArrayElement(env, out, 0, name);
    (*env)->SetObjectArrayElement(env, out, 1, description);
done:
    weida_amqp_condition_drop(c);
    return out;
}

/* ---- function shapes ---- */

#define CONST(t, h) PTR(const weida_amqp_##t, h)

/* `<t>_<f>(h, &len) -> text | null` */
#define GET_TEXT(name, t, f)                                                                       \
    NATIVE(jstring, name)(ENV, jlong h) {                                                          \
        size_t len = 0;                                                                            \
        const char *s = weida_amqp_##t##_##f(CONST(t, h), &len);                                   \
        return text_out(env, s, len);                                                              \
    }

/* `<t>_<f>(h, &len) -> bytes | null` */
#define GET_BYTES(name, t, f)                                                                      \
    NATIVE(jbyteArray, name)(ENV, jlong h) {                                                       \
        size_t len = 0;                                                                            \
        const uint8_t *b = weida_amqp_##t##_##f(CONST(t, h), &len);                                \
        return bytes_out(env, b, len);                                                             \
    }

/* `<t>_<f>(h) -> number`, an unsigned 32-bit or smaller value, never a
 * failure. */
#define GET_LONG(name, t, f)                                                                       \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        return (jlong)weida_amqp_##t##_##f(CONST(t, h));                                           \
    }

/* `<t>_<f>(h) -> int`: an enumeration's constant, never a failure. */
#define GET_INT(name, t, f)                                                                        \
    NATIVE(jint, name)(ENV, jlong h) {                                                             \
        return (jint)weida_amqp_##t##_##f(CONST(t, h));                                            \
    }

/* `<t>_<f>(h) -> flag` (1 true, 0 false). */
#define GET_BOOL(name, t, f)                                                                       \
    NATIVE(jboolean, name)(ENV, jlong h) {                                                         \
        return (jboolean)(weida_amqp_##t##_##f(CONST(t, h)) == 1);                                 \
    }

/* `<t>_<item>_count`, `<t>_<item>_at` -> String[] */
#define GET_STRINGS(name, t, item)                                                                 \
    NATIVE(jobjectArray, name)(ENV, jlong h) {                                                     \
        const weida_amqp_##t *p = CONST(t, h);                                                     \
        size_t n = weida_amqp_##t##_##item##_count(p);                                             \
        jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, string_class, NULL);              \
        if (!out) {                                                                                \
            throw_oom(env);                                                                        \
            return NULL;                                                                           \
        }                                                                                          \
        for (size_t i = 0; i < n; i++) {                                                           \
            size_t len = 0;                                                                        \
            const char *s = weida_amqp_##t##_##item##_at(p, i, &len);                              \
            jstring item = string_of(env, s ? s : "", s ? len : 0);                                \
            if (!item)                                                                             \
                return NULL;                                                                       \
            (*env)->SetObjectArrayElement(env, out, (jsize)i, item);                               \
            (*env)->DeleteLocalRef(env, item);                                                     \
        }                                                                                          \
        return out;                                                                                \
    }

/* `<t>_<f>(h, &condition)` -> {name, description} | null */
#define GET_CONDITION(name, t, f)                                                                  \
    NATIVE(jobjectArray, name)(ENV, jlong h) {                                                     \
        weida_amqp_condition *c = NULL;                                                            \
        int rc = weida_amqp_##t##_##f(CONST(t, h), &c);                                            \
        if (!check(env, rc) || rc != 1 || !c)                                                      \
            return NULL;                                                                           \
        return condition_pair(env, c);                                                             \
    }

/* `<t>_<f>(h, &out) -> 1 | 0` writing a handle of `u`: the handle, 0 for
 * none. */
#define GET_HANDLE(name, t, f, u)                                                                  \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        weida_amqp_##u *out = NULL;                                                                \
        int rc = weida_amqp_##t##_##f(CONST(t, h), &out);                                          \
        if (!check(env, rc) || rc != 1)                                                            \
            return 0;                                                                              \
        return HANDLE(out);                                                                        \
    }

/* `<t>_new(&out) -> handle` */
#define NEW0(name, t)                                                                              \
    NATIVE(jlong, name)(ENV) {                                                                     \
        weida_amqp_##t *out = NULL;                                                                \
        int rc = weida_amqp_##t##_new(&out);                                                       \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }

/* `<t>_<f>(h)`: a call answering 0. */
#define CALL0(name, t, f)                                                                          \
    NATIVE(void, name)(ENV, jlong h) {                                                             \
        check(env, weida_amqp_##t##_##f(CONST(t, h)));                                             \
    }

/* `<t>_<f>(h, v)` of the C type `ctype`, which the Java layer checked to
 * hold `v`. */
#define SET_NUM(name, t, f, jtype, ctype)                                                          \
    NATIVE(void, name)(ENV, jlong h, jtype v) {                                                    \
        check(env, weida_amqp_##t##_##f(CONST(t, h), (ctype)v));                                   \
    }

/* `<t>_<f>(h, flag)` */
#define SET_FLAG(name, t, f)                                                                       \
    NATIVE(void, name)(ENV, jlong h, jboolean v) {                                                 \
        check(env, weida_amqp_##t##_##f(CONST(t, h), v ? 1 : 0));                                  \
    }

/* `<t>_<f>(h, string | NULL)` */
#define SET_TEXT(name, t, f)                                                                       \
    NATIVE(void, name)(ENV, jlong h, jstring v) {                                                  \
        char *s;                                                                                   \
        if (!utf8_of(env, v, &s))                                                                  \
            return;                                                                                \
        int rc = weida_amqp_##t##_##f(CONST(t, h), s);                                             \
        free(s);                                                                                   \
        check(env, rc);                                                                            \
    }

/* `<t>_<f>(h, bytes, len)`: bytes, or an encoded value, copied by C. */
#define SET_BYTES(name, t, f)                                                                      \
    NATIVE(void, name)(ENV, jlong h, jbyteArray v) {                                               \
        struct held hb = {0};                                                                      \
        int i = held_add(env, &hb, v);                                                             \
        if (!held_take(env, &hb))                                                                  \
            return;                                                                                \
        int rc = weida_amqp_##t##_##f(CONST(t, h), hb.data[i], (size_t)hb.len[i]);                 \
        held_release(env, &hb);                                                                    \
        check(env, rc);                                                                            \
    }

/* `<t>_<f>(h, other)`: a nested value, copied by C. */
#define SET_HANDLE(name, t, f, u)                                                                  \
    NATIVE(void, name)(ENV, jlong h, jlong p) {                                                    \
        check(env, weida_amqp_##t##_##f(CONST(t, h), CONST(u, p)));                                \
    }

/* `<t>_encode(h, &bytes) -> byte[]` */
#define ENCODE(name, t)                                                                            \
    NATIVE(jbyteArray, name)(ENV, jlong h) {                                                       \
        weida_amqp_bytes *out = NULL;                                                              \
        int rc = weida_amqp_##t##_encode(CONST(t, h), &out);                                       \
        if (!check(env, rc))                                                                       \
            return NULL;                                                                           \
        size_t len = 0;                                                                            \
        const uint8_t *data = weida_amqp_bytes_data(out, &len);                                    \
        jbyteArray v = bytes_of(env, data, data ? len : 0);                                        \
        weida_amqp_bytes_drop(out);                                                                \
        return v;                                                                                  \
    }

/* `<t>_decode(bytes, len, &out) -> handle` */
#define DECODE(name, t)                                                                            \
    NATIVE(jlong, name)(ENV, jbyteArray v) {                                                       \
        struct held hb = {0};                                                                      \
        int i = held_add(env, &hb, v);                                                             \
        if (!held_take(env, &hb))                                                                  \
            return 0;                                                                              \
        weida_amqp_##t *out = NULL;                                                                \
        int rc = weida_amqp_##t##_decode(hb.data[i], (size_t)hb.len[i], &out);                     \
        held_release(env, &hb);                                                                    \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }

/* `<t>_<f>(h, &op) -> op` */
#define START0(name, t, f)                                                                         \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        weida_amqp_##t##_##f##_op *out = NULL;                                                     \
        int rc = weida_amqp_##t##_##f(CONST(t, h), &out);                                          \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }

/* `<t>_<f>(h, n, &op) -> op`: a delivery-id or a credit, which the Java
 * layer checked to be an unsigned 32-bit value. */
#define START_U32(name, t, f)                                                                      \
    NATIVE(jlong, name)(ENV, jlong h, jlong n) {                                                   \
        weida_amqp_##t##_##f##_op *out = NULL;                                                     \
        int rc = weida_amqp_##t##_##f(CONST(t, h), (uint32_t)n, &out);                             \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }

/* `<op>_wait(op, 0) -> 1 | 0 (again)` */
#define WAIT0(name, op)                                                                            \
    NATIVE(jint, name)(ENV, jlong p) {                                                             \
        int rc = weida_amqp_##op##_wait(CONST(op, p), 0);                                          \
        return settled(env, rc) ? 1 : 0;                                                           \
    }

/* `<op>_wait(op, 0, &out) -> handle | 0 (again)` */
#define WAIT_HANDLE(name, op, u)                                                                   \
    NATIVE(jlong, name)(ENV, jlong p) {                                                            \
        weida_amqp_##u *out = NULL;                                                                \
        int rc = weida_amqp_##op##_wait(CONST(op, p), 0, &out);                                    \
        return settled(env, rc) ? HANDLE(out) : 0;                                                 \
    }

/* `<t>_<f>(h, &out)`, an accessor that answers EAGAIN while an operation
 * of the object runs: the handle, 0 for again, -1 for none. */
#define READ_HANDLE(name, t, f, u)                                                                 \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        weida_amqp_##u *out = NULL;                                                                \
        int rc = weida_amqp_##t##_##f(CONST(t, h), &out);                                          \
        if (!settled(env, rc))                                                                     \
            return 0;                                                                              \
        return out ? HANDLE(out) : NONE_HANDLE;                                                    \
    }

/* `<t>_<f>(h, &out) -> 1 | 0`, such an accessor of a number: the number,
 * -2 for again, -1 for none. */
#define READ_NUMBER(name, t, f, ctype)                                                             \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        ctype out = 0;                                                                             \
        int rc = weida_amqp_##t##_##f(CONST(t, h), &out);                                          \
        if (!settled(env, rc))                                                                     \
            return AGAIN_NUMBER;                                                                   \
        return rc == 1 ? (jlong)out : (jlong)-1;                                                   \
    }

/* `<t>_<f>(h) -> 1 | 0`, such an accessor of a flag: 1, 0, -1 for again. */
#define READ_BOOL(name, t, f)                                                                      \
    NATIVE(jint, name)(ENV, jlong h) {                                                             \
        int rc = weida_amqp_##t##_##f(CONST(t, h));                                                \
        if (!settled(env, rc))                                                                     \
            return -1;                                                                             \
        return rc == 1 ? 1 : 0;                                                                    \
    }

/* `<t>_<f>(h, 0, &out)`, an event take: the event, 0 for again, -1 once
 * the object has ended and every event was taken. */
#define NEXT(name, t, f, u)                                                                        \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        weida_amqp_##u *out = NULL;                                                                \
        int rc = weida_amqp_##t##_##f(CONST(t, h), 0, &out);                                       \
        if (!settled(env, rc))                                                                     \
            return 0;                                                                              \
        return out ? HANDLE(out) : NONE_HANDLE;                                                    \
    }

/* `<t>_<f>(h, condition | NULL, description | NULL, &op) -> op`: a close,
 * an end. */
#define START_CONDITION(name, t, f)                                                                \
    NATIVE(jlong, name)(ENV, jlong h, jstring condition, jstring description) {                    \
        char *c, *d;                                                                               \
        if (!utf8_of(env, condition, &c))                                                          \
            return 0;                                                                              \
        if (!utf8_of(env, description, &d)) {                                                      \
            free(c);                                                                               \
            return 0;                                                                              \
        }                                                                                          \
        weida_amqp_##t##_##f##_op *out = NULL;                                                     \
        int rc = weida_amqp_##t##_##f(CONST(t, h), c, d, &out);                                    \
        free(c);                                                                                   \
        free(d);                                                                                   \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }

/* ---- the library, its codes and constants --------------------------- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_amqp_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_amqp_strerror(code));
}

NATIVE(jstring, unmappedChannelCondition)(ENV) {
    return cstring(env, weida_amqp_unmapped_channel_condition());
}

#define CONSTANT(c) {"WEIDA_AMQP_" #c, (int64_t)(WEIDA_AMQP_##c)},

/* Every constant of weida_amqp.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(EIO) CONSTANT(ERUNTIME) CONSTANT(EDECODE) CONSTANT(EENCODE)
    CONSTANT(EBAD_PROTOCOL_HEADER) CONSTANT(ESECURITY_LAYER_REQUIRED) CONSTANT(EVERSION_MISMATCH)
    CONSTANT(ESASL) CONSTANT(ENO_SHARED_SASL_MECHANISM) CONSTANT(ETLS) CONSTANT(ECONNECTION_CLOSED)
    CONSTANT(ELOCAL) CONSTANT(EIDLE_TIMEOUT) CONSTANT(EWRITE_TIMEOUT) CONSTANT(EHANDSHAKE_TIMEOUT)
    CONSTANT(ECONNECTION_GONE) CONSTANT(ECONFIGURATION) CONSTANT(EAGAIN) CONSTANT(EINTR)
    CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN) CONSTANT(SOURCE_DESCRIPTOR)
    CONSTANT(TARGET_DESCRIPTOR) CONSTANT(TLS_VERIFY_PEER) CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(TLS_MODE_NONE) CONSTANT(TLS_MODE_LAYERED) CONSTANT(TLS_MODE_DIRECT) CONSTANT(ROLE_SENDER)
    CONSTANT(ROLE_RECEIVER) CONSTANT(SND_SETTLE_MODE_UNSETTLED) CONSTANT(SND_SETTLE_MODE_SETTLED)
    CONSTANT(SND_SETTLE_MODE_MIXED) CONSTANT(RCV_SETTLE_MODE_FIRST) CONSTANT(RCV_SETTLE_MODE_SECOND)
    CONSTANT(DURABILITY_NONE) CONSTANT(DURABILITY_CONFIGURATION) CONSTANT(DURABILITY_UNSETTLED_STATE)
    CONSTANT(EXPIRY_POLICY_LINK_DETACH) CONSTANT(EXPIRY_POLICY_SESSION_END)
    CONSTANT(EXPIRY_POLICY_CONNECTION_CLOSE) CONSTANT(EXPIRY_POLICY_NEVER)
    CONSTANT(DISTRIBUTION_MODE_MOVE) CONSTANT(DISTRIBUTION_MODE_COPY) CONSTANT(SASL_CODE_OK)
    CONSTANT(SASL_CODE_AUTH) CONSTANT(SASL_CODE_SYS) CONSTANT(SASL_CODE_SYS_PERM)
    CONSTANT(SASL_CODE_SYS_TEMP) CONSTANT(OUTCOME_ACCEPTED) CONSTANT(OUTCOME_REJECTED)
    CONSTANT(OUTCOME_RELEASED) CONSTANT(OUTCOME_MODIFIED) CONSTANT(SETTLEMENT_NOTHING)
    CONSTANT(SETTLEMENT_SETTLED) CONSTANT(SETTLEMENT_PROVISIONAL) CONSTANT(SETTLEMENT_PROGRESS)
    CONSTANT(CONNECTION_STATE_OPEN) CONSTANT(CONNECTION_STATE_CLOSING) CONSTANT(CONNECTION_STATE_CLOSED)
    CONSTANT(CONNECTION_STATE_FAILED) CONSTANT(SESSION_STATE_BEGINNING) CONSTANT(SESSION_STATE_BEGUN)
    CONSTANT(SESSION_STATE_ENDING) CONSTANT(SESSION_STATE_DISCARDING) CONSTANT(SESSION_STATE_ENDED)
    CONSTANT(LINK_STATE_ATTACHING) CONSTANT(LINK_STATE_ATTACHED) CONSTANT(LINK_STATE_DETACHING)
    CONSTANT(LINK_STATE_DETACHED) CONSTANT(LINK_EVENT_DELIVERY) CONSTANT(LINK_EVENT_OUTCOME)
    CONSTANT(LINK_EVENT_FLOW) CONSTANT(LINK_EVENT_DETACHED) CONSTANT(SESSION_EVENT_ENDED)
    CONSTANT(VALUE_NULL) CONSTANT(VALUE_BOOLEAN) CONSTANT(VALUE_UBYTE) CONSTANT(VALUE_USHORT)
    CONSTANT(VALUE_UINT) CONSTANT(VALUE_ULONG) CONSTANT(VALUE_BYTE) CONSTANT(VALUE_SHORT)
    CONSTANT(VALUE_INT) CONSTANT(VALUE_LONG) CONSTANT(VALUE_FLOAT) CONSTANT(VALUE_DOUBLE)
    CONSTANT(VALUE_DECIMAL32) CONSTANT(VALUE_DECIMAL64) CONSTANT(VALUE_DECIMAL128) CONSTANT(VALUE_CHAR)
    CONSTANT(VALUE_TIMESTAMP) CONSTANT(VALUE_UUID) CONSTANT(VALUE_BINARY) CONSTANT(VALUE_STRING)
    CONSTANT(VALUE_SYMBOL) CONSTANT(VALUE_LIST) CONSTANT(VALUE_MAP) CONSTANT(VALUE_ARRAY)
    CONSTANT(VALUE_DESCRIBED) CONSTANT(MESSAGE_ID_ULONG) CONSTANT(MESSAGE_ID_UUID)
    CONSTANT(MESSAGE_ID_BINARY) CONSTANT(MESSAGE_ID_STRING) CONSTANT(BODY_EMPTY) CONSTANT(BODY_DATA)
    CONSTANT(BODY_SEQUENCE) CONSTANT(BODY_VALUE) CONSTANT(DEFAULT_MAX_FRAME_SIZE)
    CONSTANT(DEFAULT_IDLE_TIME_OUT_MS) CONSTANT(DEFAULT_CHANNEL_MAX) CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS) CONSTANT(DEFAULT_WRITE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES) CONSTANT(MAX_TIMEOUT_MS) CONSTANT(PORT)
    CONSTANT(SECURE_PORT) CONSTANT(DEFAULT_HANDLE_MAX) CONSTANT(DEFAULT_WINDOW)
    CONSTANT(DEFAULT_MAX_MESSAGE_SIZE) CONSTANT(MAX_QUEUED_REPORTS) CONSTANT(DEFAULT_MAX_UNSETTLED)
    CONSTANT(OUTGOING_QUEUE) CONSTANT(MIN_KEEPALIVE_MS) CONSTANT(SASL_MAX_ROUNDS)
};

#undef CONSTANT
#define CONSTANT_COUNT (sizeof CONSTANTS / sizeof CONSTANTS[0])

NATIVE(jobjectArray, constantNames)(ENV) {
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)CONSTANT_COUNT, string_class, NULL);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < CONSTANT_COUNT; i++) {
        jstring name = cstring(env, CONSTANTS[i].name);
        if (!name)
            return NULL;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, name);
        (*env)->DeleteLocalRef(env, name);
    }
    return out;
}

NATIVE(jlongArray, constantValues)(ENV) {
    jlong values[CONSTANT_COUNT];
    for (size_t i = 0; i < CONSTANT_COUNT; i++)
        values[i] = (jlong)CONSTANTS[i].value;
    jlongArray out = (*env)->NewLongArray(env, (jsize)CONSTANT_COUNT);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    (*env)->SetLongArrayRegion(env, out, 0, (jsize)CONSTANT_COUNT, values);
    return out;
}

/* ---- TLS ---------------------------------------------------------------- */

NEW0(tlsClientNew, tls_client)
SET_BYTES(tlsClientAddAnchorsPem, tls_client, add_anchors_pem)
SET_TEXT(tlsClientAddAnchorsPath, tls_client, add_anchors_path)
SET_TEXT(tlsClientSetServerName, tls_client, set_server_name)

NATIVE(void, tlsClientSetVerify)(ENV, jlong b, jboolean verify) {
    check(env, weida_amqp_tls_client_set_verify(CONST(tls_client, b), verify ? WEIDA_AMQP_TLS_VERIFY_PEER
                                                                             : WEIDA_AMQP_TLS_VERIFY_NONE));
}

NATIVE(void, tlsClientSetIdentityPem)(ENV, jlong b, jbyteArray chain, jbyteArray key) {
    struct held hb = {0};
    int c = held_add(env, &hb, chain);
    int k = held_add(env, &hb, key);
    if (!held_take(env, &hb))
        return;
    int rc = weida_amqp_tls_client_set_identity_pem(CONST(tls_client, b), hb.data[c], (size_t)hb.len[c],
                                                    hb.data[k], (size_t)hb.len[k]);
    held_release(env, &hb);
    check(env, rc);
}

/* ---- connection options ------------------------------------------------- */

NATIVE(jlong, connectionOptionsNew)(ENV, jstring container_id) {
    char *id;
    if (!utf8_of(env, container_id, &id))
        return 0;
    weida_amqp_connection_options *out = NULL;
    int rc = weida_amqp_connection_options_new(id, &out);
    free(id);
    return check(env, rc) ? HANDLE(out) : 0;
}

SET_TEXT(connectionOptionsSetHostname, connection_options, set_hostname)
SET_NUM(connectionOptionsSetMaxFrameSize, connection_options, set_max_frame_size, jlong, uint32_t)
SET_NUM(connectionOptionsSetChannelMax, connection_options, set_channel_max, jint, uint16_t)
SET_NUM(connectionOptionsSetIdleTimeOutMs, connection_options, set_idle_time_out_ms, jlong, int64_t)
SET_NUM(connectionOptionsSetHandshakeTimeoutMs, connection_options, set_handshake_timeout_ms, jlong, uint64_t)
SET_NUM(connectionOptionsSetCloseBudgetMs, connection_options, set_close_budget_ms, jlong, uint64_t)
SET_NUM(connectionOptionsSetWriteTimeoutMs, connection_options, set_write_timeout_ms, jlong, uint64_t)
SET_NUM(connectionOptionsSetMaxResolvedAddresses, connection_options, set_max_resolved_addresses, jlong,
        uint64_t)
SET_TEXT(connectionOptionsAddOfferedCapability, connection_options, add_offered_capability)
SET_TEXT(connectionOptionsAddDesiredCapability, connection_options, add_desired_capability)
CALL0(connectionOptionsSetSaslAnonymous, connection_options, set_sasl_anonymous)
SET_TEXT(connectionOptionsSetSaslExternal, connection_options, set_sasl_external)
SET_HANDLE(connectionOptionsSetTls, connection_options, set_tls, tls_client)
SET_NUM(connectionOptionsSetTlsMode, connection_options, set_tls_mode, jint, int)
SET_TEXT(connectionOptionsSetTlsServerName, connection_options, set_tls_server_name)
CALL0(connectionOptionsValidate, connection_options, validate)

NATIVE(void, connectionOptionsSetSaslPlain)(ENV, jlong o, jstring user, jstring password) {
    char *u, *p;
    if (!utf8_of(env, user, &u))
        return;
    if (!utf8_of(env, password, &p)) {
        free(u);
        return;
    }
    int rc = weida_amqp_connection_options_set_sasl_plain(CONST(connection_options, o), u, p);
    free(u);
    if (p) {
        /* The password is a secret: not left in freed memory. */
        memset(p, 0, strlen(p));
        free(p);
    }
    check(env, rc);
}

GET_TEXT(connectionOptionsContainerId, connection_options, container_id)
GET_TEXT(connectionOptionsHostname, connection_options, hostname)
GET_LONG(connectionOptionsMaxFrameSize, connection_options, max_frame_size)
GET_INT(connectionOptionsChannelMax, connection_options, channel_max)
GET_STRINGS(connectionOptionsOfferedCapabilities, connection_options, offered_capability)
GET_STRINGS(connectionOptionsDesiredCapabilities, connection_options, desired_capability)
GET_INT(connectionOptionsTlsMode, connection_options, tls_mode)
GET_TEXT(connectionOptionsTlsServerName, connection_options, tls_server_name)
GET_TEXT(connectionOptionsSaslUsername, connection_options, sasl_username)
GET_TEXT(connectionOptionsSaslAuthzid, connection_options, sasl_authzid)
GET_BOOL(connectionOptionsHasTls, connection_options, has_tls)
GET_LONG(connectionOptionsMaxSessions, connection_options, max_sessions)

/* The idle-time-out in milliseconds, -1 for none. */
NATIVE(jlong, connectionOptionsIdleTimeOutMs)(ENV, jlong o) {
    int64_t v = weida_amqp_connection_options_idle_time_out_ms(CONST(connection_options, o));
    return v < 0 ? -1 : (jlong)v;
}

/* What the open advertises, -1 for none. */
NATIVE(jlong, connectionOptionsAdvertisedIdleTimeOutMs)(ENV, jlong o) {
    uint32_t v = 0;
    int rc = weida_amqp_connection_options_advertised_idle_time_out_ms(CONST(connection_options, o), &v);
    if (!check(env, rc) || rc != 1)
        return -1;
    return (jlong)v;
}

NATIVE(jstring, connectionOptionsSaslMechanism)(ENV, jlong o) {
    return cstring(env, weida_amqp_connection_options_sasl_mechanism(CONST(connection_options, o)));
}

#define GET_U64(name, t, f)                                                                        \
    NATIVE(jlong, name)(ENV, jlong h) {                                                            \
        return u64_out(weida_amqp_##t##_##f(CONST(t, h)));                                         \
    }
GET_U64(connectionOptionsHandshakeTimeoutMs, connection_options, handshake_timeout_ms)
GET_U64(connectionOptionsCloseBudgetMs, connection_options, close_budget_ms)
GET_U64(connectionOptionsWriteTimeoutMs, connection_options, write_timeout_ms)
GET_U64(connectionOptionsMaxResolvedAddresses, connection_options, max_resolved_addresses)

/* ---- connecting --------------------------------------------------------- */

/* Makes a context of `threads` worker threads, starts the connect on it,
 * and drops the context: the op and the connection keep its reactor (R13).
 * The op, or 0 with an exception pending. */
NATIVE(jlong, connect)(ENV, jlong threads, jstring host, jint port, jlong options) {
    char *h;
    if (!utf8_of(env, host, &h))
        return 0;
    weida_amqp_context *ctx = NULL;
    int rc = weida_amqp_context_owned((uint64_t)threads, &ctx);
    if (!check(env, rc)) {
        free(h);
        return 0;
    }
    weida_amqp_connection_connect_op *out = NULL;
    rc = weida_amqp_connection_connect(ctx, h, (uint16_t)port, CONST(connection_options, options), &out);
    /* The record is read before the drop, which could replace it. */
    bool ok = check(env, rc);
    weida_amqp_context_drop(ctx);
    free(h);
    return ok ? HANDLE(out) : 0;
}

WAIT_HANDLE(connectOpWait, connection_connect_op, connection)

/* ---- the connection ----------------------------------------------------- */

/* `options` 0 for the defaults. */
NATIVE(jlong, connectionBegin)(ENV, jlong c, jlong options) {
    weida_amqp_connection_begin_op *out = NULL;
    int rc = weida_amqp_connection_begin(CONST(connection, c), CONST(session_options, options), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

WAIT_HANDLE(beginOpWait, connection_begin_op, session)
START_CONDITION(connectionClose, connection, close)
WAIT0(closeOpWait, connection_close_op)
START0(connectionClosed, connection, closed)
WAIT_HANDLE(closedOpWait, connection_closed_op, state)

NATIVE(jlong, connectionRemote)(ENV, jlong c) {
    weida_amqp_remote_open *out = NULL;
    int rc = weida_amqp_connection_remote(CONST(connection, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, connectionGetOptions)(ENV, jlong c) {
    weida_amqp_connection_options *out = NULL;
    int rc = weida_amqp_connection_get_options(CONST(connection, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, connectionState)(ENV, jlong c) {
    weida_amqp_state *out = NULL;
    int rc = weida_amqp_connection_state(CONST(connection, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

GET_TEXT(remoteOpenContainerId, remote_open, container_id)
GET_TEXT(remoteOpenHostname, remote_open, hostname)
GET_LONG(remoteOpenMaxFrameSize, remote_open, max_frame_size)
GET_INT(remoteOpenChannelMax, remote_open, channel_max)
GET_LONG(remoteOpenOutgoingFrameSize, remote_open, outgoing_frame_size)
GET_STRINGS(remoteOpenOfferedCapabilities, remote_open, offered_capability)
GET_STRINGS(remoteOpenDesiredCapabilities, remote_open, desired_capability)

/* The peer's idle-time-out in milliseconds, -1 for none. */
NATIVE(jlong, remoteOpenIdleTimeOutMs)(ENV, jlong r) {
    int64_t v = weida_amqp_remote_open_idle_time_out_ms(CONST(remote_open, r));
    return v < 0 ? -1 : (jlong)v;
}

GET_INT(stateKind, state, kind)
GET_BOOL(stateIsUsable, state, is_usable)
GET_CONDITION(stateCondition, state, condition)
GET_TEXT(stateFailure, state, failure)

/* ---- session options ---------------------------------------------------- */

NEW0(sessionOptionsNew, session_options)
SET_NUM(sessionOptionsSetIncomingWindow, session_options, set_incoming_window, jlong, uint32_t)
SET_NUM(sessionOptionsSetOutgoingWindow, session_options, set_outgoing_window, jlong, uint32_t)
SET_NUM(sessionOptionsSetHandleMax, session_options, set_handle_max, jlong, uint32_t)
SET_TEXT(sessionOptionsAddOfferedCapability, session_options, add_offered_capability)
SET_TEXT(sessionOptionsAddDesiredCapability, session_options, add_desired_capability)

/* ---- termini ------------------------------------------------------------ */

NEW0(sourceNew, source)
SET_TEXT(sourceSetAddress, source, set_address)
SET_NUM(sourceSetDurable, source, set_durable, jint, int)
SET_NUM(sourceSetExpiryPolicy, source, set_expiry_policy, jint, int)
SET_NUM(sourceSetTimeout, source, set_timeout, jlong, uint32_t)
SET_FLAG(sourceSetDynamic, source, set_dynamic)
SET_BYTES(sourceSetDynamicNodeProperties, source, set_dynamic_node_properties)
SET_NUM(sourceSetDistributionMode, source, set_distribution_mode, jint, int)
SET_BYTES(sourceSetFilter, source, set_filter)
SET_BYTES(sourceSetDefaultOutcome, source, set_default_outcome)
SET_TEXT(sourceAddOutcome, source, add_outcome)
SET_TEXT(sourceAddCapability, source, add_capability)
ENCODE(sourceEncode, source)
DECODE(sourceDecode, source)
GET_TEXT(sourceAddress, source, address)
GET_INT(sourceDurable, source, durable)
GET_INT(sourceExpiryPolicy, source, expiry_policy)
GET_LONG(sourceTimeout, source, timeout)
GET_BOOL(sourceDynamic, source, dynamic)
GET_BYTES(sourceDynamicNodeProperties, source, dynamic_node_properties)
GET_INT(sourceDistributionMode, source, distribution_mode)
GET_BYTES(sourceFilter, source, filter)
GET_BYTES(sourceDefaultOutcome, source, default_outcome)
GET_STRINGS(sourceOutcomes, source, outcome)
GET_STRINGS(sourceCapabilities, source, capability)

NEW0(targetNew, target)
SET_TEXT(targetSetAddress, target, set_address)
SET_NUM(targetSetDurable, target, set_durable, jint, int)
SET_NUM(targetSetExpiryPolicy, target, set_expiry_policy, jint, int)
SET_NUM(targetSetTimeout, target, set_timeout, jlong, uint32_t)
SET_FLAG(targetSetDynamic, target, set_dynamic)
SET_BYTES(targetSetDynamicNodeProperties, target, set_dynamic_node_properties)
SET_TEXT(targetAddCapability, target, add_capability)
ENCODE(targetEncode, target)
DECODE(targetDecode, target)
GET_TEXT(targetAddress, target, address)
GET_INT(targetDurable, target, durable)
GET_INT(targetExpiryPolicy, target, expiry_policy)
GET_LONG(targetTimeout, target, timeout)
GET_BOOL(targetDynamic, target, dynamic)
GET_BYTES(targetDynamicNodeProperties, target, dynamic_node_properties)
GET_STRINGS(targetCapabilities, target, capability)

/* ---- link options ------------------------------------------------------- */

/* `terminus` 0 for the library's default. */
#define LINK_OPTIONS(name, f, u)                                                                   \
    NATIVE(jlong, name)(ENV, jstring link_name, jlong terminus) {                                  \
        char *n;                                                                                   \
        if (!utf8_of(env, link_name, &n))                                                          \
            return 0;                                                                              \
        weida_amqp_link_options *out = NULL;                                                       \
        int rc = weida_amqp_link_options_##f(n, CONST(u, terminus), &out);                         \
        free(n);                                                                                   \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }
LINK_OPTIONS(linkOptionsSender, sender, target)
LINK_OPTIONS(linkOptionsReceiver, receiver, source)

SET_HANDLE(linkOptionsSetSource, link_options, set_source, source)
SET_HANDLE(linkOptionsSetTarget, link_options, set_target, target)
SET_NUM(linkOptionsSetSndSettleMode, link_options, set_snd_settle_mode, jint, int)
SET_NUM(linkOptionsSetRcvSettleMode, link_options, set_rcv_settle_mode, jint, int)
SET_NUM(linkOptionsSetMaxMessageSize, link_options, set_max_message_size, jlong, int64_t)
SET_NUM(linkOptionsSetInitialDeliveryCount, link_options, set_initial_delivery_count, jlong, uint32_t)
SET_TEXT(linkOptionsAddOfferedCapability, link_options, add_offered_capability)
SET_TEXT(linkOptionsAddDesiredCapability, link_options, add_desired_capability)
CALL0(linkOptionsValidate, link_options, validate)
GET_TEXT(linkOptionsName, link_options, name)
GET_INT(linkOptionsRole, link_options, role)
GET_INT(linkOptionsSndSettleMode, link_options, snd_settle_mode)
GET_INT(linkOptionsRcvSettleMode, link_options, rcv_settle_mode)
GET_LONG(linkOptionsInitialDeliveryCount, link_options, initial_delivery_count)
GET_STRINGS(linkOptionsOfferedCapabilities, link_options, offered_capability)
GET_STRINGS(linkOptionsDesiredCapabilities, link_options, desired_capability)
GET_HANDLE(linkOptionsSource, link_options, source, source)
GET_HANDLE(linkOptionsTarget, link_options, target, target)

/* The maximum message size, -1 for none. */
NATIVE(jlong, linkOptionsMaxMessageSize)(ENV, jlong o) {
    int64_t v = weida_amqp_link_options_max_message_size(CONST(link_options, o));
    return v < 0 ? -1 : (jlong)v;
}

/* ---- the session -------------------------------------------------------- */

NATIVE(jlong, sessionAttach)(ENV, jlong s, jlong options) {
    weida_amqp_session_attach_op *out = NULL;
    int rc = weida_amqp_session_attach(CONST(session, s), CONST(link_options, options), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

WAIT_HANDLE(attachOpWait, session_attach_op, link)

NATIVE(jlong, sessionFlow)(ENV, jlong s, jboolean echo) {
    weida_amqp_session_flow_op *out = NULL;
    int rc = weida_amqp_session_flow(CONST(session, s), echo ? 1 : 0, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

WAIT0(flowOpWait, session_flow_op)
START_CONDITION(sessionEnd, session, end)
WAIT0(endOpWait, session_end_op)
GET_INT(sessionOutgoingChannel, session, outgoing_channel)
READ_NUMBER(sessionIncomingChannel, session, incoming_channel, uint16_t)
READ_HANDLE(sessionGetState, session, get_state, session_state)
READ_HANDLE(sessionWindows, session, windows, windows)
READ_BOOL(sessionMaySend, session, may_send)
NEXT(sessionNextEvent, session, next_event, session_event)

GET_INT(sessionStateKind, session_state, kind)
GET_BOOL(sessionStateIsUsable, session_state, is_usable)
GET_BOOL(sessionStateIsDiscarding, session_state, is_discarding)
GET_CONDITION(sessionStateCondition, session_state, condition)
GET_INT(sessionEventKind, session_event, kind)
GET_CONDITION(sessionEventCondition, session_event, condition)

GET_LONG(windowsNextIncomingId, windows, next_incoming_id)
GET_LONG(windowsIncomingWindow, windows, incoming_window)
GET_LONG(windowsNextOutgoingId, windows, next_outgoing_id)
GET_LONG(windowsOutgoingWindow, windows, outgoing_window)
GET_LONG(windowsRemoteIncomingWindow, windows, remote_incoming_window)
GET_LONG(windowsRemoteOutgoingWindow, windows, remote_outgoing_window)
GET_BOOL(windowsSeenRemoteBegin, windows, seen_remote_begin)
GET_BOOL(windowsMaySend, windows, may_send)

/* The next-incoming-id a flow may carry, -1 before the peer's begin. */
NATIVE(jlong, windowsWireNextIncomingId)(ENV, jlong w) {
    uint32_t v = 0;
    int rc = weida_amqp_windows_wire_next_incoming_id(CONST(windows, w), &v);
    if (!check(env, rc) || rc != 1)
        return -1;
    return (jlong)v;
}

/* ---- messages ----------------------------------------------------------- */

#define MESSAGE_NEW(name, f)                                                                       \
    NATIVE(jlong, name)(ENV, jbyteArray v) {                                                       \
        struct held hb = {0};                                                                      \
        int i = held_add(env, &hb, v);                                                             \
        if (!held_take(env, &hb))                                                                  \
            return 0;                                                                              \
        weida_amqp_message *out = NULL;                                                            \
        int rc = weida_amqp_message_##f(hb.data[i], (size_t)hb.len[i], &out);                      \
        held_release(env, &hb);                                                                    \
        return check(env, rc) ? HANDLE(out) : 0;                                                   \
    }
MESSAGE_NEW(messageNewData, new_data)
MESSAGE_NEW(messageNewValue, new_value)

SET_FLAG(messageSetDurable, message, set_durable)
SET_NUM(messageSetPriority, message, set_priority, jint, uint8_t)
SET_NUM(messageSetTtlMs, message, set_ttl_ms, jlong, int64_t)
SET_FLAG(messageSetFirstAcquirer, message, set_first_acquirer)
SET_NUM(messageSetDeliveryCount, message, set_delivery_count, jlong, uint32_t)
SET_TEXT(messageSetTo, message, set_to)
SET_TEXT(messageSetSubject, message, set_subject)
SET_TEXT(messageSetReplyTo, message, set_reply_to)
SET_TEXT(messageSetContentType, message, set_content_type)
SET_TEXT(messageSetContentEncoding, message, set_content_encoding)
SET_TEXT(messageSetGroupId, message, set_group_id)
SET_TEXT(messageSetReplyToGroupId, message, set_reply_to_group_id)
SET_BYTES(messageSetUserId, message, set_user_id)
SET_NUM(messageSetAbsoluteExpiryTime, message, set_absolute_expiry_time, jlong, int64_t)
SET_NUM(messageSetCreationTime, message, set_creation_time, jlong, int64_t)
SET_NUM(messageSetGroupSequence, message, set_group_sequence, jlong, uint32_t)
/* The ulong's 64 bits, as Java's long holds them. */
SET_NUM(messageSetMessageIdUlong, message, set_message_id_ulong, jlong, uint64_t)
SET_BYTES(messageSetMessageIdBinary, message, set_message_id_binary)
SET_TEXT(messageSetMessageIdString, message, set_message_id_string)
SET_NUM(messageSetCorrelationIdUlong, message, set_correlation_id_ulong, jlong, uint64_t)
SET_BYTES(messageSetCorrelationIdBinary, message, set_correlation_id_binary)
SET_TEXT(messageSetCorrelationIdString, message, set_correlation_id_string)
SET_BYTES(messageSetDeliveryAnnotations, message, set_delivery_annotations)
SET_BYTES(messageSetMessageAnnotations, message, set_message_annotations)
SET_BYTES(messageSetFooter, message, set_footer)
ENCODE(messageEncode, message)

/* `<id>`'s 16 octets; the Java layer passes exactly 16. */
#define SET_UUID(name, which)                                                                      \
    NATIVE(void, name)(ENV, jlong m, jbyteArray v) {                                               \
        if ((*env)->GetArrayLength(env, v) != 16) {                                                \
            throw_code(env, ABI_EINVAL, "a uuid is 16 octets");                                    \
            return;                                                                                \
        }                                                                                          \
        jbyte octets[16];                                                                          \
        (*env)->GetByteArrayRegion(env, v, 0, 16, octets);                                         \
        if (PENDING())                                                                             \
            return;                                                                                \
        check(env, weida_amqp_message_set_##which##_uuid(CONST(message, m), (const uint8_t *)octets)); \
    }
SET_UUID(messageSetMessageIdUuid, message_id)
SET_UUID(messageSetCorrelationIdUuid, correlation_id)

NATIVE(void, messageSetPropertyEncoded)(ENV, jlong m, jstring key, jbyteArray encoded) {
    char *k;
    if (!utf8_of(env, key, &k))
        return;
    struct held hb = {0};
    int i = held_add(env, &hb, encoded);
    if (!held_take(env, &hb)) {
        free(k);
        return;
    }
    int rc = weida_amqp_message_set_property_encoded(CONST(message, m), k, hb.data[i], (size_t)hb.len[i]);
    held_release(env, &hb);
    free(k);
    check(env, rc);
}

/* The message the octets encode, with where its bare message lies in them
 * (bare[0] its offset, bare[1] its length); 0 with an exception pending. */
NATIVE(jlong, messageDecode)(ENV, jbyteArray data, jlongArray bare) {
    struct held hb = {0};
    int i = held_add(env, &hb, data);
    if (!held_take(env, &hb))
        return 0;
    weida_amqp_message *out = NULL;
    size_t offset = 0, length = 0, used = 0;
    int rc = weida_amqp_message_decode(hb.data[i], (size_t)hb.len[i], &out, &offset, &length, &used);
    held_release(env, &hb);
    if (!check(env, rc))
        return 0;
    jlong where[2];
    where[0] = (jlong)offset;
    where[1] = (jlong)length;
    (*env)->SetLongArrayRegion(env, bare, 0, 2, where);
    if (PENDING()) {
        weida_amqp_message_drop(out);
        return 0;
    }
    return HANDLE(out);
}

GET_BOOL(messageHasHeader, message, has_header)
GET_BOOL(messageDurable, message, durable)
GET_INT(messagePriority, message, priority)
GET_BOOL(messageFirstAcquirer, message, first_acquirer)
GET_LONG(messageDeliveryCount, message, delivery_count)
GET_TEXT(messageTo, message, to)
GET_TEXT(messageSubject, message, subject)
GET_TEXT(messageReplyTo, message, reply_to)
GET_TEXT(messageContentType, message, content_type)
GET_TEXT(messageContentEncoding, message, content_encoding)
GET_TEXT(messageGroupId, message, group_id)
GET_TEXT(messageReplyToGroupId, message, reply_to_group_id)
GET_BYTES(messageUserId, message, user_id)
GET_BOOL(messageHasApplicationProperties, message, has_application_properties)
GET_BYTES(messageDeliveryAnnotations, message, delivery_annotations)
GET_BYTES(messageMessageAnnotations, message, message_annotations)
GET_BYTES(messageFooter, message, footer)
GET_INT(messageBodyKind, message, body_kind)

/* The time-to-live in milliseconds, -1 for none. */
NATIVE(jlong, messageTtlMs)(ENV, jlong m) {
    int64_t v = weida_amqp_message_ttl_ms(CONST(message, m));
    return v < 0 ? -1 : (jlong)v;
}

/* A timestamp property: true and its milliseconds in out[0], false for
 * none. */
#define STAMP(name, f)                                                                             \
    NATIVE(jboolean, name)(ENV, jlong m, jlongArray out) {                                         \
        int64_t v = 0;                                                                             \
        int rc = weida_amqp_message_##f(CONST(message, m), &v);                                    \
        if (!check(env, rc) || rc != 1)                                                            \
            return JNI_FALSE;                                                                      \
        jlong value = (jlong)v;                                                                    \
        (*env)->SetLongArrayRegion(env, out, 0, 1, &value);                                        \
        return JNI_TRUE;                                                                           \
    }
STAMP(messageAbsoluteExpiryTime, absolute_expiry_time)
STAMP(messageCreationTime, creation_time)

/* The group-sequence, -1 for none. */
NATIVE(jlong, messageGroupSequence)(ENV, jlong m) {
    uint32_t v = 0;
    int rc = weida_amqp_message_group_sequence(CONST(message, m), &v);
    if (!check(env, rc) || rc != 1)
        return -1;
    return (jlong)v;
}

/* A message-id or correlation-id: its kind (WEIDA_AMQP_MESSAGE_ID_*, -1
 * for none) and a getter per kind. */
#define IDENTIFIER(kind, ulong, uuid, binary, string, which)                                       \
    GET_INT(kind, message, which##_kind)                                                           \
    NATIVE(jlong, ulong)(ENV, jlong m) {                                                           \
        uint64_t v = 0;                                                                            \
        int rc = weida_amqp_message_##which##_ulong(CONST(message, m), &v);                        \
        return check(env, rc) ? (jlong)v : 0;                                                      \
    }                                                                                              \
    NATIVE(jbyteArray, uuid)(ENV, jlong m) {                                                       \
        uint8_t v[16];                                                                             \
        int rc = weida_amqp_message_##which##_uuid(CONST(message, m), v);                          \
        return check(env, rc) ? bytes_of(env, v, 16) : NULL;                                       \
    }                                                                                              \
    GET_BYTES(binary, message, which##_binary)                                                     \
    GET_TEXT(string, message, which##_string)
IDENTIFIER(messageIdKind, messageIdUlong, messageIdUuid, messageIdBinary, messageIdString, message_id)
IDENTIFIER(correlationIdKind, correlationIdUlong, correlationIdUuid, correlationIdBinary,
           correlationIdString, correlation_id)

NATIVE(jint, messagePropertyCount)(ENV, jlong m) {
    return (jint)weida_amqp_message_property_count(CONST(message, m));
}

NATIVE(jstring, messagePropertyKey)(ENV, jlong m, jint index) {
    size_t len = 0;
    const char *s = weida_amqp_message_property_key(CONST(message, m), (size_t)index, &len);
    return string_of(env, s ? s : "", s ? len : 0);
}

NATIVE(jbyteArray, messagePropertyEncoded)(ENV, jlong m, jint index) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_message_property_encoded(CONST(message, m), (size_t)index, &len);
    return bytes_out(env, b, len);
}

NATIVE(jint, messageBodyCount)(ENV, jlong m) {
    return (jint)weida_amqp_message_body_count(CONST(message, m));
}

NATIVE(jbyteArray, messageBodyData)(ENV, jlong m, jint index) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_message_body_data(CONST(message, m), (size_t)index, &len);
    return bytes_of(env, b, b ? len : 0);
}

NATIVE(jbyteArray, messageBodyEncoded)(ENV, jlong m, jint index) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_message_body_encoded(CONST(message, m), (size_t)index, &len);
    return bytes_out(env, b, len);
}

/* ---- outcomes ----------------------------------------------------------- */

NATIVE(jlong, outcomeNew)(ENV, jint kind) {
    weida_amqp_outcome *out = NULL;
    int rc = weida_amqp_outcome_new(kind, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, outcomeSetError)(ENV, jlong o, jstring name, jstring description) {
    char *n, *d;
    if (!utf8_of(env, name, &n))
        return;
    if (!utf8_of(env, description, &d)) {
        free(n);
        return;
    }
    int rc = weida_amqp_outcome_set_error(CONST(outcome, o), n, d);
    free(n);
    free(d);
    check(env, rc);
}

SET_NUM(outcomeSetDeliveryFailed, outcome, set_delivery_failed, jint, int)
SET_NUM(outcomeSetUndeliverableHere, outcome, set_undeliverable_here, jint, int)
SET_BYTES(outcomeSetMessageAnnotations, outcome, set_message_annotations)
GET_INT(outcomeKind, outcome, kind)
GET_BOOL(outcomeMayBeRedelivered, outcome, may_be_redelivered)
GET_BOOL(outcomeIncrementsDeliveryCount, outcome, increments_delivery_count)
GET_CONDITION(outcomeError, outcome, error)
/* 1, 0, or -1 where the peer left the flag unset. */
GET_INT(outcomeDeliveryFailed, outcome, delivery_failed)
GET_INT(outcomeUndeliverableHere, outcome, undeliverable_here)
GET_BYTES(outcomeMessageAnnotations, outcome, message_annotations)

NATIVE(jstring, outcomeName)(ENV, jlong o) {
    return cstring(env, weida_amqp_outcome_name(CONST(outcome, o)));
}

/* ---- the link: operations ----------------------------------------------- */

START_U32(linkGrantCredit, link, grant_credit)
WAIT0(grantCreditOpWait, link_grant_credit_op)
START0(linkDrain, link, drain)
WAIT0(drainOpWait, link_drain_op)
START0(linkStop, link, stop)
WAIT0(stopOpWait, link_stop_op)
START0(linkReplenishSessionWindow, link, replenish_session_window)
WAIT0(replenishSessionWindowOpWait, link_replenish_session_window_op)
START_U32(linkAccept, link, accept)
WAIT0(acceptOpWait, link_accept_op)
START_U32(linkRelease, link, release)
WAIT0(releaseOpWait, link_release_op)
START_U32(linkSettled, link, settled)
WAIT_HANDLE(settledOpWait, link_settled_op, outcome)
WAIT0(rejectOpWait, link_reject_op)
WAIT0(modifyOpWait, link_modify_op)
WAIT0(settleOpWait, link_settle_op)
WAIT_HANDLE(sendOpWait, link_send_op, sent)
WAIT_HANDLE(sendPayloadOpWait, link_send_payload_op, sent)
WAIT0(detachOpWait, link_detach_op)

NATIVE(jlong, linkReject)(ENV, jlong l, jlong id, jstring condition, jstring description) {
    char *c, *d;
    if (!utf8_of(env, condition, &c))
        return 0;
    if (!utf8_of(env, description, &d)) {
        free(c);
        return 0;
    }
    weida_amqp_link_reject_op *out = NULL;
    int rc = weida_amqp_link_reject(CONST(link, l), (uint32_t)id, c, d, &out);
    free(c);
    free(d);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Each flag 1, 0, or -1 for none. */
NATIVE(jlong, linkModify)(ENV, jlong l, jlong id, jint failed, jint undeliverable) {
    weida_amqp_link_modify_op *out = NULL;
    int rc = weida_amqp_link_modify(CONST(link, l), (uint32_t)id, failed, undeliverable, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, linkSettle)(ENV, jlong l, jlong first, jlong last, jlong outcome) {
    weida_amqp_link_settle_op *out = NULL;
    int rc = weida_amqp_link_settle(CONST(link, l), (uint32_t)first, (uint32_t)last, CONST(outcome, outcome),
                                    &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, linkSend)(ENV, jlong l, jlong message) {
    weida_amqp_link_send_op *out = NULL;
    int rc = weida_amqp_link_send(CONST(link, l), CONST(message, message), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, linkSendPayload)(ENV, jlong l, jbyteArray payload) {
    struct held hb = {0};
    int i = held_add(env, &hb, payload);
    if (!held_take(env, &hb))
        return 0;
    weida_amqp_link_send_payload_op *out = NULL;
    int rc = weida_amqp_link_send_payload(CONST(link, l), hb.data[i], (size_t)hb.len[i], &out);
    held_release(env, &hb);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, linkDetach)(ENV, jlong l, jboolean closed, jstring condition, jstring description) {
    char *c, *d;
    if (!utf8_of(env, condition, &c))
        return 0;
    if (!utf8_of(env, description, &d)) {
        free(c);
        return 0;
    }
    weida_amqp_link_detach_op *out = NULL;
    int rc = weida_amqp_link_detach(CONST(link, l), closed ? 1 : 0, c, d, &out);
    free(c);
    free(d);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- the link: accessors and the event take ----------------------------- */

GET_TEXT(linkName, link, name)
GET_INT(linkRole, link, role)
GET_LONG(linkOutputHandle, link, output_handle)
READ_NUMBER(linkInputHandle, link, input_handle, uint32_t)
READ_HANDLE(linkGetState, link, get_state, link_state)
READ_HANDLE(linkNegotiated, link, negotiated, negotiated)
READ_HANDLE(linkRemoteSource, link, remote_source, source)
READ_HANDLE(linkRemoteTarget, link, remote_target, target)
READ_HANDLE(linkCredit, link, credit, credit)
READ_BOOL(linkMaySend, link, may_send)
READ_HANDLE(linkUnsettled, link, unsettled, unsettled)
NEXT(linkNextEvent, link, next_event, link_event)
NEXT(linkNextDelivery, link, next_delivery, delivery)

GET_INT(linkStateKind, link_state, kind)
GET_BOOL(linkStateIsUsable, link_state, is_usable)
GET_CONDITION(linkStateCondition, link_state, condition)

GET_INT(negotiatedSndSettleMode, negotiated, snd_settle_mode)
GET_INT(negotiatedRcvSettleMode, negotiated, rcv_settle_mode)
GET_HANDLE(negotiatedRemoteSource, negotiated, remote_source, source)
GET_HANDLE(negotiatedRemoteTarget, negotiated, remote_target, target)
GET_STRINGS(negotiatedRemoteOfferedCapabilities, negotiated, remote_offered_capability)

/* The peer's maximum message size, -1 for none. */
NATIVE(jlong, negotiatedRemoteMaxMessageSize)(ENV, jlong n) {
    int64_t v = weida_amqp_negotiated_remote_max_message_size(CONST(negotiated, n));
    return v < 0 ? -1 : (jlong)v;
}

GET_INT(creditRole, credit, role)
GET_LONG(creditDeliveryCount, credit, delivery_count)
GET_LONG(creditLinkCredit, credit, link_credit)
GET_LONG(creditAvailable, credit, available)
GET_BOOL(creditDrain, credit, drain)
GET_LONG(creditDeliveryLimit, credit, delivery_limit)
GET_BOOL(creditMaySend, credit, may_send)

GET_LONG(deliveryId, delivery, id)
GET_LONG(deliveryMessageFormat, delivery, message_format)
GET_BOOL(deliverySettled, delivery, settled)
GET_LONG(deliveryHandle, delivery, handle)

/* The delivery tag, empty for none. */
NATIVE(jbyteArray, deliveryTag)(ENV, jlong d) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_delivery_tag(CONST(delivery, d), &len);
    return bytes_of(env, b, b ? len : 0);
}

/* The payload, every section as it arrived; empty for none. */
NATIVE(jbyteArray, deliveryPayload)(ENV, jlong d) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_delivery_payload(CONST(delivery, d), &len);
    return bytes_of(env, b, b ? len : 0);
}

GET_LONG(sentDeliveryId, sent, delivery_id)
GET_BOOL(sentSettled, sent, settled)

NATIVE(jlong, sentFrames)(ENV, jlong s) {
    return u64_out((uint64_t)weida_amqp_sent_frames(CONST(sent, s)));
}

NATIVE(jbyteArray, sentDeliveryTag)(ENV, jlong s) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_sent_delivery_tag(CONST(sent, s), &len);
    return bytes_of(env, b, b ? len : 0);
}

NATIVE(jint, unsettledLen)(ENV, jlong u) {
    return (jint)weida_amqp_unsettled_len(CONST(unsettled, u));
}

NATIVE(jlong, unsettledAt)(ENV, jlong u, jint index) {
    weida_amqp_pending *out = NULL;
    int rc = weida_amqp_unsettled_at(CONST(unsettled, u), (size_t)index, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

GET_LONG(pendingDeliveryId, pending, delivery_id)
GET_HANDLE(pendingOurs, pending, ours, outcome)
GET_HANDLE(pendingTheirs, pending, theirs, outcome)
GET_BOOL(pendingSettledHere, pending, settled_here)
GET_BOOL(pendingSettledThere, pending, settled_there)

NATIVE(jbyteArray, pendingDeliveryTag)(ENV, jlong p) {
    size_t len = 0;
    const uint8_t *b = weida_amqp_pending_delivery_tag(CONST(pending, p), &len);
    return bytes_of(env, b, b ? len : 0);
}

GET_INT(linkEventKind, link_event, kind)
GET_HANDLE(linkEventDelivery, link_event, delivery, delivery)
GET_HANDLE(linkEventCredit, link_event, credit, credit)
GET_CONDITION(linkEventCondition, link_event, condition)

/* An outcome event: the outcome, with the delivery-id in out[0] and
 * whether it is settled (1) in out[1]; 0 for an event of another kind. */
NATIVE(jlong, linkEventOutcome)(ENV, jlong e, jlongArray out) {
    uint32_t id = 0;
    weida_amqp_outcome *outcome = NULL;
    int was_settled = 0;
    int rc = weida_amqp_link_event_outcome(CONST(link_event, e), &id, &outcome, &was_settled);
    if (!check(env, rc) || rc != 1)
        return 0;
    jlong values[2];
    values[0] = (jlong)id;
    values[1] = was_settled == 1 ? 1 : 0;
    (*env)->SetLongArrayRegion(env, out, 0, 2, values);
    if (PENDING()) {
        weida_amqp_outcome_drop(outcome);
        return 0;
    }
    return HANDLE(outcome);
}
