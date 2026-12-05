/*
 * weida_nng_jni.c: the JNI glue of weida-nng for the JVM and Android
 * (docs/libraries/nng-jvm.md). Every static native method of
 * net.doodleshnookie.weida.nng.Native is one function here, over one or a
 * few functions of weida_nng.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida_nng:
 * glue.h includes the loader stub weida_nng_dyn.h, and every weida_nng_
 * call goes through the table `load` fills from libweida_nng or
 * libweida_full.
 *
 * The eleven socket types and the raw socket share one surface, which the C
 * ABI writes once per type (docs/c/nng.md, "Decisions this mapping took").
 * Here a native of that surface takes the type as its first argument: the
 * WEIDA_NNG_PROTOCOL_* constant of a cooked socket, RAW_TYPE for the raw
 * socket, and switches over the types that have the function, made by the
 * macros below from one list per capability. A context's natives take its
 * socket's type the same way.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_NNG_EAGAIN is returned, not
 * thrown: a native returning a handle returns 0, one returning an object
 * null, one returning a count -1, one returning a flag false. Any other
 * failure throws an NngException built from the thread-local record
 * (docs/c/README.md R9), read in the same native call that failed.
 *
 * What a call hands out and the package only reads (a message's bytes, a
 * pipe's facts, a dialler's URL, a subscriptions snapshot, the counts of a
 * broadcast) is copied into Java values in the same call and dropped; the
 * classes made here are named in glue_init and kept for R8 by
 * src/main/consumer-rules.pro. A value the caller builds (socket options,
 * endpoint options, TLS terms) is built by one call from its fields and
 * dropped by the Java layer through its kind once the call that needs it
 * returned; a raw message is built, used and dropped inside the call that
 * sends it.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first
 * (crates/jvm/shared/README.md, "A JNI library's C side").
 */
#include "glue.h"

#include <stdlib.h>
#include <string.h>

#define PENDING() ((*env)->ExceptionCheck(env))

/* ---- the socket types ---- */

/* What a native of the shared surface switches on: the protocol constant of
 * a cooked socket's type, and this for the raw socket, which has none of its
 * own (net.doodleshnookie.weida.nng.SocketType.RAW). */
#define TYPE_REQ WEIDA_NNG_PROTOCOL_REQ
#define TYPE_REP WEIDA_NNG_PROTOCOL_REP
#define TYPE_PUSH WEIDA_NNG_PROTOCOL_PUSH
#define TYPE_PULL WEIDA_NNG_PROTOCOL_PULL
#define TYPE_PUB WEIDA_NNG_PROTOCOL_PUB
#define TYPE_SUB WEIDA_NNG_PROTOCOL_SUB
#define TYPE_PAIR0 WEIDA_NNG_PROTOCOL_PAIR0
#define TYPE_PAIR1 WEIDA_NNG_PROTOCOL_PAIR1
#define TYPE_SURVEYOR WEIDA_NNG_PROTOCOL_SURVEYOR
#define TYPE_RESPONDENT WEIDA_NNG_PROTOCOL_RESPONDENT
#define TYPE_BUS WEIDA_NNG_PROTOCOL_BUS
#define TYPE_RAW (-1)

/* The eleven cooked types, and every type with the endpoint surface. */
#define SOCKETS(X) \
    X(req, REQ) X(rep, REP) X(push, PUSH) X(pull, PULL) X(pub, PUB) X(sub, SUB) X(pair0, PAIR0) \
        X(pair1, PAIR1) X(surveyor, SURVEYOR) X(respondent, RESPONDENT) X(bus, BUS)
#define ENDPOINTS(X) SOCKETS(X) X(raw, RAW)
/* The types that receive with a try, and those whose send is an op. */
#define RECEIVERS(X) \
    X(req, REQ) X(rep, REP) X(pull, PULL) X(sub, SUB) X(pair0, PAIR0) X(pair1, PAIR1) \
        X(surveyor, SURVEYOR) X(respondent, RESPONDENT) X(bus, BUS)
#define SENDERS(X) \
    X(req, REQ) X(rep, REP) X(push, PUSH) X(pair0, PAIR0) X(pair1, PAIR1) X(surveyor, SURVEYOR) \
        X(respondent, RESPONDENT)
/* The types with a try_send, the two that broadcast, the four with
 * contexts (named by their socket's type). */
#define TRY_SENDERS(X) X(push, PUSH) X(pair0, PAIR0) X(pair1, PAIR1)
#define BROADCASTERS(X) X(pub, PUB) X(bus, BUS)
#define CONTEXTS(X) X(req, REQ) X(rep, REP) X(surveyor, SURVEYOR) X(respondent, RESPONDENT)

/* A type the native does not have: the Java layer never passes one. */
static void unknown_type(JNIEnv *env, jint type) {
    (void)type;
    throw_code(env, ABI_EINVAL, "weida-nng-jvm: this socket type has no such function");
}

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass bytes_class;
static jclass exception_class;
static jmethodID exception_init;
static jclass pipe_info_class;
static jmethodID pipe_info_init;
static jclass received_class;
static jmethodID received_init;

static jclass global_class(JNIEnv *env, const char *name) {
    jclass local = (*env)->FindClass(env, name);
    if (!local)
        return NULL;
    jclass global = (*env)->NewGlobalRef(env, local);
    (*env)->DeleteLocalRef(env, local);
    return global;
}

static bool constructor(JNIEnv *env, jclass *cls, jmethodID *init, const char *name,
                        const char *signature) {
    *cls = global_class(env, name);
    if (!*cls)
        return false;
    *init = (*env)->GetMethodID(env, *cls, "<init>", signature);
    return *init != NULL;
}

/* Runs in JNI_OnLoad, before `load` opened the library. GetMethodID
 * initializes each class it is asked about, so none of these classes may
 * need the library in its static initializer (PipeInfo keeps its tables in
 * a holder class). */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    bytes_class = global_class(env, "[B");
    return string_class && bytes_class &&
           /* (int errno, String message, String condition) */
           constructor(env, &exception_class, &exception_init,
                       "net/doodleshnookie/weida/nng/NngException",
                       "(ILjava/lang/String;Ljava/lang/String;)V") &&
           /* (long id, int role, int peer, String url, String localAddr,
            *  String remoteAddr, long uid, long gid, long pid, int tlsVerified,
            *  String tlsCommonName, String[] tlsAltNames) */
           constructor(env, &pipe_info_class, &pipe_info_init,
                       "net/doodleshnookie/weida/nng/PipeInfo",
                       "(JIILjava/lang/String;Ljava/lang/String;Ljava/lang/String;JJJI"
                       "Ljava/lang/String;[Ljava/lang/String;)V") &&
           /* (long pipe, byte[] header, byte[] body) */
           constructor(env, &received_class, &received_init,
                       "net/doodleshnookie/weida/nng/Received", "(J[B[B)V");
}

/* ---- errors ---- */

/* The record of the call that just failed is read only for the library's
 * own codes: the ABI's codes (EAGAIN to EPANIC) record nothing, and their
 * record would show an earlier failure of this thread. */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *condition = NULL;
    if (!message && record && code < ABI_EAGAIN) {
        message = weida_nng_last_error_message();
        condition = weida_nng_last_error_condition();
    }
    if (!message)
        message = weida_nng_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jcondition = cstring(env, condition);
    if (PENDING())
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage,
                                  jcondition);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- values out ---- */

/* string_of of a text that may be NULL as the empty string. */
static jstring text_of(JNIEnv *env, const char *text, size_t len) {
    return string_of(env, text ? text : "", text ? len : 0);
}

/* The bytes the library handed out (NULL with 0 is empty here). */
static jbyteArray bytes_out(JNIEnv *env, const uint8_t *data, size_t len) {
    return bytes_of(env, data, data ? len : 0);
}

/* The body of a received message, copied out, and the message dropped;
 * NULL with an exception pending. */
static jbyteArray body_value(JNIEnv *env, weida_nng_message *m) {
    size_t len = 0;
    const uint8_t *body = weida_nng_message_body(m, &len);
    jbyteArray out = bytes_out(env, body, len);
    weida_nng_message_drop(m);
    return out;
}

/* The URL of a finished dial, and the dialler handle dropped (dropping it
 * does not stop the dialler). */
static jstring dialer_url_value(JNIEnv *env, weida_nng_dialer *d) {
    size_t len = 0;
    const char *url = weida_nng_dialer_url(d, &len);
    jstring out = text_of(env, url, len);
    weida_nng_dialer_drop(d);
    return out;
}

/* The endpoint a finished listen bound, the only way to learn the port
 * behind a `:0`, and the listener handle dropped. */
static jstring listener_url_value(JNIEnv *env, weida_nng_listener *l) {
    size_t len = 0;
    const char *url = weida_nng_listener_url(l, &len);
    jstring out = text_of(env, url, len);
    weida_nng_listener_drop(l);
    return out;
}

/* Copies a pipe's facts into a PipeInfo and drops the info; NULL with an
 * exception pending. Absent numbers are -1, an absent TLS verdict -1. */
static jobject pipe_info_value(JNIEnv *env, weida_nng_pipe_info *p) {
    jobject result = NULL;
    jstring url = NULL, local = NULL, remote = NULL, common = NULL;
    jobjectArray names = NULL;
    size_t len = 0;
    const char *s;

    jlong id = (jlong)weida_nng_pipe_info_id(p);
    jint role = (jint)weida_nng_pipe_info_role(p);
    int peer_protocol = 0;
    int has_peer = weida_nng_pipe_info_peer(p, &peer_protocol);
    jint peer = has_peer == 1 ? (jint)peer_protocol : -1;
    weida_nng_endpoint *e = NULL;
    int has_endpoint = weida_nng_pipe_info_endpoint(p, &e);
    if (has_endpoint == 0 && e) {
        s = weida_nng_endpoint_url(e, &len);
        url = string_of(env, s, len);
        weida_nng_endpoint_drop(e);
        if (PENDING())
            goto out;
    }
    s = weida_nng_pipe_info_local_addr(p, &len);
    local = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_nng_pipe_info_remote_addr(p, &len);
    remote = string_of(env, s, len);
    if (PENDING())
        goto out;
    uint32_t uid = 0, gid = 0, pid = 0;
    int has_credentials = weida_nng_pipe_info_credentials(p, &uid, &gid);
    jlong juid = has_credentials == 1 ? (jlong)uid : -1;
    jlong jgid = has_credentials == 1 ? (jlong)gid : -1;
    int has_pid = weida_nng_pipe_info_credentials_pid(p, &pid);
    jlong jpid = has_pid == 1 ? (jlong)pid : -1;
    int verified = 0;
    int is_tls = weida_nng_pipe_info_tls_verified(p, &verified);
    jint tls = is_tls == 1 ? (verified != 0 ? 1 : 0) : -1;
    s = weida_nng_pipe_info_tls_common_name(p, &len);
    common = string_of(env, s, len);
    if (PENDING())
        goto out;
    size_t n = weida_nng_pipe_info_tls_alt_name_count(p);
    names = (*env)->NewObjectArray(env, (jsize)n, string_class, NULL);
    if (!names) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        s = weida_nng_pipe_info_tls_alt_name(p, i, &len);
        jstring name = text_of(env, s, len);
        if (!name)
            goto out;
        (*env)->SetObjectArrayElement(env, names, (jsize)i, name);
        (*env)->DeleteLocalRef(env, name);
    }
    result = (*env)->NewObject(env, pipe_info_class, pipe_info_init, id, role, peer, url, local,
                               remote, juid, jgid, jpid, tls, common, names);
out:
    weida_nng_pipe_info_drop(p);
    if (url)
        (*env)->DeleteLocalRef(env, url);
    if (local)
        (*env)->DeleteLocalRef(env, local);
    if (remote)
        (*env)->DeleteLocalRef(env, remote);
    if (common)
        (*env)->DeleteLocalRef(env, common);
    if (names)
        (*env)->DeleteLocalRef(env, names);
    return result;
}

/* Copies a snapshot of a socket's pipes into a PipeInfo[], in id order, and
 * drops it; NULL with an exception pending. */
static jobjectArray pipe_infos_value(JNIEnv *env, weida_nng_pipe_infos *l) {
    size_t n = weida_nng_pipe_infos_len(l);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, pipe_info_class, NULL);
    if (!out) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        weida_nng_pipe_info *p = NULL;
        int rc = weida_nng_pipe_infos_at(l, i, &p);
        if (!check(env, rc))
            goto fail;
        jobject info = pipe_info_value(env, p);
        if (!info)
            goto fail;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, info);
        (*env)->DeleteLocalRef(env, info);
    }
    goto out;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
out:
    weida_nng_pipe_infos_drop(l);
    return out;
}

/* {queued, dropped} into `out`, a long[2]. */
static void counts_out(JNIEnv *env, jlongArray out, uint64_t first, uint64_t second) {
    jlong values[2];
    values[0] = (jlong)first;
    values[1] = (jlong)second;
    (*env)->SetLongArrayRegion(env, out, 0, 2, values);
}

/* ---- values in ---- */

/* A message of `header` and `body`, which go out in that order (null is
 * empty); NULL with an exception pending. The caller drops it. */
static weida_nng_message *message_of(JNIEnv *env, jbyteArray header, jbyteArray body) {
    struct held h = {0};
    int hi = held_add(env, &h, header);
    int bi = held_add(env, &h, body);
    if (!held_take(env, &h))
        return NULL;
    weida_nng_message *m = NULL;
    int rc = weida_nng_message_from_parts(h.data[hi], (size_t)h.len[hi], h.data[bi],
                                          (size_t)h.len[bi], &m);
    held_release(env, &h);
    return check(env, rc) ? m : NULL;
}

/* ---- the library, its codes, constants and tables ---- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_nng_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_nng_strerror(code));
}

#define CONSTANT(c) {"WEIDA_NNG_" #c, (int64_t)(WEIDA_NNG_##c)},

/* Every constant of weida_nng.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(ESTATE) CONSTANT(ETIMEDOUT) CONSTANT(EOBJECT_CLOSED) CONSTANT(EMSGSIZE)
    CONSTANT(ECONNREFUSED) CONSTANT(ECONNABORTED) CONSTANT(ECONNRESET) CONSTANT(EUNREACHABLE)
    CONSTANT(EADDRINUSE) CONSTANT(EADDRINVAL) CONSTANT(ENOTSUP) CONSTANT(EINVALID_VALUE)
    CONSTANT(EWOULD_BLOCK) CONSTANT(EPROTO) CONSTANT(EPEERAUTH) CONSTANT(EPERM) CONSTANT(ENOENT)
    CONSTANT(EREADONLY) CONSTANT(EWRITEONLY) CONSTANT(ECANCELED) CONSTANT(EINTERRUPTED)
    CONSTANT(ENOFILES) CONSTANT(ESYSERR) CONSTANT(EAGAIN) CONSTANT(EINTR) CONSTANT(EINVAL)
    CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN) CONSTANT(PIPE_QUEUE_CAPACITY)
    CONSTANT(PROTOCOL_PAIR0) CONSTANT(PROTOCOL_PAIR1) CONSTANT(PROTOCOL_PUB) CONSTANT(PROTOCOL_SUB)
    CONSTANT(PROTOCOL_REQ) CONSTANT(PROTOCOL_REP) CONSTANT(PROTOCOL_PUSH) CONSTANT(PROTOCOL_PULL)
    CONSTANT(PROTOCOL_SURVEYOR) CONSTANT(PROTOCOL_RESPONDENT) CONSTANT(PROTOCOL_BUS)
    CONSTANT(TLS_AUTH_MODE_NONE) CONSTANT(TLS_AUTH_MODE_OPTIONAL) CONSTANT(TLS_AUTH_MODE_REQUIRED)
    CONSTANT(ROLE_DIAL) CONSTANT(ROLE_LISTEN) CONSTANT(PIPE_EV_ADD_PRE) CONSTANT(PIPE_EV_ADD_POST)
    CONSTANT(PIPE_EV_REM_POST) CONSTANT(FULL_BLOCK) CONSTANT(FULL_DROP) CONSTANT(FULL_DROP_OLDEST)
    CONSTANT(FULL_REJECT_NEWEST) CONSTANT(TRANSPORT_TCP) CONSTANT(TRANSPORT_TLS_TCP)
    CONSTANT(TRANSPORT_IPC) CONSTANT(TRANSPORT_INPROC) CONSTANT(HOST_ANY) CONSTANT(HOST_IP)
    CONSTANT(HOST_NAME) CONSTANT(SCOPE_SOCKET) CONSTANT(SCOPE_DIALER) CONSTANT(SCOPE_LISTENER)
    CONSTANT(SCOPE_PIPE) CONSTANT(SCOPE_TRANSPORT) CONSTANT(REFUSAL_NO_SUCH_TRANSPORT)
    CONSTANT(REFUSAL_NOT_THIS_PROTOCOL) CONSTANT(REFUSAL_EXPERIMENTAL_UPSTREAM)
    CONSTANT(REFUSAL_REPLACED_BY_RUNTIME) CONSTANT(REFUSAL_ABSENT) CONSTANT(MAXADDRLEN)
    CONSTANT(MAX_LEGACY_IPC_PATH_BYTES) CONSTANT(MAX_INPROC_NAME_BYTES)
    CONSTANT(INPROC_BUFFER_BYTES) CONSTANT(DEFAULT_RECV_MAX_SIZE) CONSTANT(RECV_MAX_SIZE_UNLIMITED)
    CONSTANT(DEFAULT_RECONNECT_MIN_MS) CONSTANT(DEFAULT_RECONNECT_MAX_MS)
    CONSTANT(DEFAULT_MAX_PIPES) CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_ADDRESSES) CONSTANT(DEFAULT_MAX_PIPES_PER_PEER)
    CONSTANT(DEFAULT_MAX_TLS_HANDSHAKES) CONSTANT(DEFAULT_RESEND_TIME_MS) CONSTANT(DEFAULT_MAX_TTL)
    CONSTANT(SPEC_MAX_TTL) CONSTANT(NNG_MAX_TTL) CONSTANT(DEFAULT_SURVEY_TIME_MS)
    CONSTANT(RESEND_GRANULARITY_MS) CONSTANT(MAX_QUEUE_DEPTH) CONSTANT(DEFAULT_SEND_DEPTH)
    CONSTANT(DEFAULT_RECV_DEPTH) CONSTANT(DEFAULT_BROADCAST_SEND_DEPTH)
    CONSTANT(DEFAULT_QUEUE_BYTES) CONSTANT(DEFAULT_MAX_SOCKETS) CONSTANT(DEFAULT_CLOSE_BUDGET_MS)
    CONSTANT(TCP_KEEPALIVE_IDLE_S) CONSTANT(TCP_KEEPALIVE_INTERVAL_S)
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

/* The protocol table's constants, in its order. */
NATIVE(jintArray, protocols)(ENV) {
    size_t n = weida_nng_protocol_count();
    jintArray out = (*env)->NewIntArray(env, (jsize)n);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        jint protocol = (jint)weida_nng_protocol_at(i);
        (*env)->SetIntArrayRegion(env, out, (jsize)i, 1, &protocol);
    }
    return out;
}

NATIVE(jlong, optionCount)(ENV) {
    return (jlong)weida_nng_option_count();
}

NATIVE(jstring, optionName)(ENV, jlong i) {
    size_t len = 0;
    const char *s = weida_nng_option_name((size_t)i, &len);
    return text_of(env, s, len);
}

NATIVE(jint, optionScope)(ENV, jlong i) {
    return (jint)weida_nng_option_scope((size_t)i);
}

NATIVE(jboolean, optionIsHonoured)(ENV, jlong i) {
    return weida_nng_option_is_honoured((size_t)i) == 1;
}

NATIVE(jstring, optionNote)(ENV, jlong i) {
    size_t len = 0;
    const char *s = weida_nng_option_note((size_t)i, &len);
    return text_of(env, s, len);
}

/* The Rust item that honours the row, null for a refused one. */
NATIVE(jstring, optionHonouredBy)(ENV, jlong i) {
    size_t len = 0;
    const char *s = weida_nng_option_honoured_by((size_t)i, &len);
    return string_of(env, s, len);
}

/* Throws a refused row's refusal. */
NATIVE(void, optionCheck)(ENV, jlong i) {
    check(env, weida_nng_option_check((size_t)i));
}

/* ---- the context ---- */

/* Each value negative for the library's default. */
NATIVE(jlong, contextNew)(ENV, jlong max_sockets, jlong worker_threads, jlong close_budget_ms) {
    weida_nng_context_config *config = NULL;
    int rc = weida_nng_context_config_new(&config);
    if (!check(env, rc))
        return 0;
    if (max_sockets >= 0)
        rc = weida_nng_context_config_set_max_sockets(config, (uint64_t)max_sockets);
    if (rc >= 0 && worker_threads >= 0)
        rc = weida_nng_context_config_set_worker_threads(config, (uint64_t)worker_threads);
    if (rc >= 0 && close_budget_ms >= 0)
        rc = weida_nng_context_config_set_close_budget_ms(config, (uint64_t)close_budget_ms);
    weida_nng_context *out = NULL;
    if (rc >= 0)
        rc = weida_nng_context_owned_with(config, &out);
    weida_nng_context_config_drop(config);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, contextSocketCount)(ENV, jlong ctx) {
    return (jlong)weida_nng_context_socket_count(PTR(const weida_nng_context, ctx));
}

NATIVE(jboolean, contextIsClosed)(ENV, jlong ctx) {
    return weida_nng_context_is_closed(PTR(const weida_nng_context, ctx)) == 1;
}

NATIVE(jlong, contextMaxSockets)(ENV, jlong ctx) {
    return (jlong)weida_nng_context_max_sockets(PTR(const weida_nng_context, ctx));
}

NATIVE(jlong, contextWorkerThreads)(ENV, jlong ctx) {
    return (jlong)weida_nng_context_worker_threads(PTR(const weida_nng_context, ctx));
}

NATIVE(jlong, contextCloseBudgetUs)(ENV, jlong ctx) {
    return (jlong)weida_nng_context_close_budget_us(PTR(const weida_nng_context, ctx));
}

NATIVE(jlong, contextMaxInprocNameBytes)(ENV, jlong ctx) {
    return (jlong)weida_nng_context_max_inproc_name_bytes(PTR(const weida_nng_context, ctx));
}

/* Consumes the context (R6). */
NATIVE(jlong, contextShutdown)(ENV, jlong ctx) {
    weida_nng_context_shutdown_op *out = NULL;
    int rc = weida_nng_context_shutdown(PTR(weida_nng_context, ctx), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The sockets still open when the budget ran out; -1 for again. */
NATIVE(jlong, contextShutdownOpWait)(ENV, jlong op) {
    size_t outstanding = 0;
    int rc = weida_nng_context_shutdown_op_wait(PTR(const weida_nng_context_shutdown_op, op), 0,
                                                &outstanding);
    if (!settled(env, rc))
        return -1;
    return (jlong)outstanding;
}

/* ---- options ---- */

/* The slots of the values array of socketOptionsNew and socketOptionsRead
 * (SocketOptions.java names the same slots). */
enum {
    O_RECV_MAX_SIZE,
    O_SEND_DEPTH,
    O_RECV_DEPTH,
    O_SEND_TIMEOUT,
    O_RECV_TIMEOUT,
    O_RECONNECT_MIN,
    O_RECONNECT_MAX,
    O_MAX_PIPES,
    O_HANDSHAKE_TIMEOUT,
    O_MAX_ADDRESSES,
    O_MAX_PIPES_PER_PEER,
    O_MAX_TLS_HANDSHAKES,
    O_MESSAGE_TIMEOUT,
    O_IDLE_TIMEOUT,
    O_SUB_PREFER_NEW,
    O_RESEND_TIME,
    O_MAX_TTL,
    O_SURVEY_TIME,
    O_COUNT
};

/* Options from `values` (durations in milliseconds, each slot negative for
 * the library's default) and `tls` (0 for none). Validation is the
 * library's, by socketOptionsValidate and the socket's own `_new`. */
NATIVE(jlong, socketOptionsNew)(ENV, jlongArray values, jlong tls) {
    jlong v[O_COUNT];
    (*env)->GetLongArrayRegion(env, values, 0, O_COUNT, v);
    if (PENDING())
        return 0;
    weida_nng_socket_options *o = NULL;
    int rc = weida_nng_socket_options_new(&o);
    if (!check(env, rc))
        return 0;
#define U64(slot, setter) \
    if (rc >= 0 && v[slot] >= 0) \
        rc = weida_nng_socket_options_set_##setter(o, (uint64_t)v[slot]);
#define I64(slot, setter) \
    if (rc >= 0 && v[slot] >= 0) \
        rc = weida_nng_socket_options_set_##setter(o, (int64_t)v[slot]);
    U64(O_RECV_MAX_SIZE, recv_max_size)
    I64(O_SEND_DEPTH, send_depth)
    I64(O_RECV_DEPTH, recv_depth)
    I64(O_SEND_TIMEOUT, send_timeout_ms)
    I64(O_RECV_TIMEOUT, recv_timeout_ms)
    U64(O_RECONNECT_MIN, reconnect_min_ms)
    U64(O_RECONNECT_MAX, reconnect_max_ms)
    U64(O_MAX_PIPES, max_pipes)
    U64(O_HANDSHAKE_TIMEOUT, handshake_timeout_ms)
    U64(O_MAX_ADDRESSES, max_addresses)
    U64(O_MAX_PIPES_PER_PEER, max_pipes_per_peer)
    U64(O_MAX_TLS_HANDSHAKES, max_tls_handshakes)
    I64(O_MESSAGE_TIMEOUT, message_timeout_ms)
    I64(O_IDLE_TIMEOUT, idle_timeout_ms)
    U64(O_RESEND_TIME, resend_time_ms)
    U64(O_MAX_TTL, max_ttl)
    U64(O_SURVEY_TIME, survey_time_ms)
#undef U64
#undef I64
    if (rc >= 0 && v[O_SUB_PREFER_NEW] >= 0)
        rc = weida_nng_socket_options_set_sub_prefer_new(o, v[O_SUB_PREFER_NEW] ? 1 : 0);
    if (rc >= 0 && tls)
        rc = weida_nng_socket_options_set_tls(o, PTR(const weida_nng_tls_config, tls));
    if (!check(env, rc)) {
        weida_nng_socket_options_drop(o);
        return 0;
    }
    return HANDLE(o);
}

NATIVE(void, socketOptionsValidate)(ENV, jlong o) {
    check(env, weida_nng_socket_options_validate(PTR(const weida_nng_socket_options, o)));
}

/* A number the library holds as an unsigned 64-bit value, as a long: one
 * past Long.MAX_VALUE is capped there. */
static jlong capped(uint64_t v) {
    return v > (uint64_t)INT64_MAX ? (jlong)INT64_MAX : (jlong)v;
}

/* Every field as the library holds it into `out`, defaults included, in the
 * slots of socketOptionsNew: durations in microseconds, an unset optional
 * -1, the flag 0 or 1. */
NATIVE(void, socketOptionsRead)(ENV, jlong options, jlongArray out) {
    const weida_nng_socket_options *o = PTR(const weida_nng_socket_options, options);
    jlong v[O_COUNT];
    uint64_t x = 0;
    int has = 0;
#define FIELD(slot, getter) v[slot] = capped((uint64_t)weida_nng_socket_options_##getter(o));
#define MAYBE(slot, getter) \
    has = weida_nng_socket_options_##getter(o, &x); \
    v[slot] = has == 1 ? capped(x) : -1;
    FIELD(O_RECV_MAX_SIZE, recv_max_size)
    MAYBE(O_SEND_DEPTH, send_depth)
    MAYBE(O_RECV_DEPTH, recv_depth)
    MAYBE(O_SEND_TIMEOUT, send_timeout_us)
    MAYBE(O_RECV_TIMEOUT, recv_timeout_us)
    FIELD(O_RECONNECT_MIN, reconnect_min_us)
    FIELD(O_RECONNECT_MAX, reconnect_max_us)
    FIELD(O_MAX_PIPES, max_pipes)
    FIELD(O_HANDSHAKE_TIMEOUT, handshake_timeout_us)
    FIELD(O_MAX_ADDRESSES, max_addresses)
    FIELD(O_MAX_PIPES_PER_PEER, max_pipes_per_peer)
    FIELD(O_MAX_TLS_HANDSHAKES, max_tls_handshakes)
    MAYBE(O_MESSAGE_TIMEOUT, message_timeout_us)
    MAYBE(O_IDLE_TIMEOUT, idle_timeout_us)
    FIELD(O_RESEND_TIME, resend_time_us)
    FIELD(O_MAX_TTL, max_ttl)
    FIELD(O_SURVEY_TIME, survey_time_us)
#undef FIELD
#undef MAYBE
    v[O_SUB_PREFER_NEW] = weida_nng_socket_options_sub_prefer_new(o) == 1 ? 1 : 0;
    (*env)->SetLongArrayRegion(env, out, 0, O_COUNT, v);
}

/* `recv_max_size` negative for the socket's own. */
NATIVE(jlong, endpointOptionsNew)(ENV, jlong recv_max_size) {
    weida_nng_endpoint_options *o = NULL;
    int rc = weida_nng_endpoint_options_new(&o);
    if (!check(env, rc))
        return 0;
    if (recv_max_size >= 0)
        rc = weida_nng_endpoint_options_set_recv_max_size(o, (int64_t)recv_max_size);
    if (!check(env, rc)) {
        weida_nng_endpoint_options_drop(o);
        return 0;
    }
    return HANDLE(o);
}

/* The TLS terms: `ca`, `cert` and `key` PEM (null for none), `server_name`
 * null for none. A CA that holds no PEM certificate is refused here. */
NATIVE(jlong, tlsConfigNew)(ENV, jint auth_mode, jbyteArray ca, jbyteArray cert, jbyteArray key,
                            jstring server_name) {
    char *name = NULL;
    if (!utf8_of(env, server_name, &name))
        return 0;
    weida_nng_tls_config *c = NULL;
    int rc = weida_nng_tls_config_new(&c);
    if (!check(env, rc)) {
        free(name);
        return 0;
    }
    struct held h = {0};
    int ci = held_add(env, &h, ca);
    int ei = held_add(env, &h, cert);
    int ki = held_add(env, &h, key);
    if (!held_take(env, &h)) {
        free(name);
        weida_nng_tls_config_drop(c);
        return 0;
    }
    rc = weida_nng_tls_config_set_auth_mode(c, auth_mode);
    if (rc >= 0)
        rc = weida_nng_tls_config_set_ca_pem(c, h.data[ci], (size_t)h.len[ci]);
    if (rc >= 0)
        rc = weida_nng_tls_config_set_cert_pem(c, h.data[ei], (size_t)h.len[ei]);
    if (rc >= 0)
        rc = weida_nng_tls_config_set_key_pem(c, h.data[ki], (size_t)h.len[ki]);
    if (rc >= 0)
        rc = weida_nng_tls_config_set_server_name(c, name);
    held_release(env, &h);
    free(name);
    if (!check(env, rc)) {
        weida_nng_tls_config_drop(c);
        return 0;
    }
    return HANDLE(c);
}

/* ---- the surface of every socket ---- */

/* `options` 0 for the defaults. */
NATIVE(jlong, socketNew)(ENV, jint type, jlong ctx, jlong options) {
    const weida_nng_context *c = PTR(const weida_nng_context, ctx);
    const weida_nng_socket_options *o = PTR(const weida_nng_socket_options, options);
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define NEW(t, T) \
    case TYPE_##T: { \
        weida_nng_##t##_socket *s = NULL; \
        rc = weida_nng_##t##_socket_new(c, o, &s); \
        out = s; \
        break; \
    }
        SOCKETS(NEW)
#undef NEW
    default:
        unknown_type(env, type);
        return 0;
    }
    return check(env, rc) ? HANDLE(out) : 0;
}

/* A raw socket of the WEIDA_NNG_PROTOCOL_* `protocol`; `options` 0 for the
 * defaults. */
NATIVE(jlong, rawSocketOpen)(ENV, jlong ctx, jint protocol, jlong options) {
    weida_nng_raw_socket *out = NULL;
    int rc = weida_nng_raw_socket_open(PTR(const weida_nng_context, ctx), protocol,
                                       PTR(const weida_nng_socket_options, options), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* `options` 0 for the socket's own; the op. */
NATIVE(jlong, socketDial)(ENV, jint type, jlong h, jstring url, jlong options) {
    char *u;
    if (!utf8_of(env, url, &u))
        return 0;
    const weida_nng_endpoint_options *o = PTR(const weida_nng_endpoint_options, options);
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define DIAL(t, T) \
    case TYPE_##T: { \
        const weida_nng_##t##_socket *s = PTR(const weida_nng_##t##_socket, h); \
        weida_nng_##t##_socket_dial_op *op = NULL; \
        if (o) \
            rc = weida_nng_##t##_socket_dial_with(s, u, o, &op); \
        else \
            rc = weida_nng_##t##_socket_dial(s, u, &op); \
        out = op; \
        break; \
    }
        ENDPOINTS(DIAL)
#undef DIAL
    default:
        free(u);
        unknown_type(env, type);
        return 0;
    }
    free(u);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The URL dialled, null for again. */
NATIVE(jstring, socketDialOpWait)(ENV, jint type, jlong op) {
    weida_nng_dialer *d = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define WAIT(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_dial_op_wait(PTR(const weida_nng_##t##_socket_dial_op, op), 0, \
                                                 &d); \
        break;
        ENDPOINTS(WAIT)
#undef WAIT
    default:
        unknown_type(env, type);
        return NULL;
    }
    if (!settled(env, rc))
        return NULL;
    return dialer_url_value(env, d);
}

/* `options` 0 for the socket's own; the op. */
NATIVE(jlong, socketListen)(ENV, jint type, jlong h, jstring url, jlong options) {
    char *u;
    if (!utf8_of(env, url, &u))
        return 0;
    const weida_nng_endpoint_options *o = PTR(const weida_nng_endpoint_options, options);
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define LISTEN(t, T) \
    case TYPE_##T: { \
        const weida_nng_##t##_socket *s = PTR(const weida_nng_##t##_socket, h); \
        weida_nng_##t##_socket_listen_op *op = NULL; \
        if (o) \
            rc = weida_nng_##t##_socket_listen_with(s, u, o, &op); \
        else \
            rc = weida_nng_##t##_socket_listen(s, u, &op); \
        out = op; \
        break; \
    }
        ENDPOINTS(LISTEN)
#undef LISTEN
    default:
        free(u);
        unknown_type(env, type);
        return 0;
    }
    free(u);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The endpoint bound, null for again. */
NATIVE(jstring, socketListenOpWait)(ENV, jint type, jlong op) {
    weida_nng_listener *l = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define WAIT(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_listen_op_wait( \
            PTR(const weida_nng_##t##_socket_listen_op, op), 0, &l); \
        break;
        ENDPOINTS(WAIT)
#undef WAIT
    default:
        unknown_type(env, type);
        return NULL;
    }
    if (!settled(env, rc))
        return NULL;
    return listener_url_value(env, l);
}

/* NNG_FLAG_NONBLOCK: the URL. */
NATIVE(jstring, socketDialNonblocking)(ENV, jint type, jlong h, jstring url) {
    char *u;
    if (!utf8_of(env, url, &u))
        return NULL;
    weida_nng_dialer *d = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define DIAL(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_dial_nonblocking(PTR(const weida_nng_##t##_socket, h), u, &d); \
        break;
        ENDPOINTS(DIAL)
#undef DIAL
    default:
        free(u);
        unknown_type(env, type);
        return NULL;
    }
    free(u);
    if (!check(env, rc))
        return NULL;
    return dialer_url_value(env, d);
}

/* `queue` 0 removes the gate. */
NATIVE(void, socketNotify)(ENV, jint type, jlong h, jlong queue) {
    const weida_nng_pipe_queue *q = PTR(const weida_nng_pipe_queue, queue);
    int rc = -ABI_EINVAL;
    switch (type) {
#define NOTIFY(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_notify(PTR(const weida_nng_##t##_socket, h), q); \
        break;
        ENDPOINTS(NOTIFY)
#undef NOTIFY
    default:
        unknown_type(env, type);
        return;
    }
    check(env, rc);
}

NATIVE(jlong, socketPipeCount)(ENV, jint type, jlong h) {
    switch (type) {
#define COUNT(t, T) \
    case TYPE_##T: \
        return (jlong)weida_nng_##t##_socket_pipe_count(PTR(const weida_nng_##t##_socket, h));
        ENDPOINTS(COUNT)
#undef COUNT
    default:
        unknown_type(env, type);
        return 0;
    }
}

NATIVE(jobjectArray, socketPipeInfos)(ENV, jint type, jlong h) {
    weida_nng_pipe_infos *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define INFOS(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_pipe_infos(PTR(const weida_nng_##t##_socket, h), &out); \
        break;
        ENDPOINTS(INFOS)
#undef INFOS
    default:
        unknown_type(env, type);
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    return pipe_infos_value(env, out);
}

/* The WEIDA_NNG_PROTOCOL_* constant the socket speaks. */
NATIVE(jint, socketProtocol)(ENV, jint type, jlong h) {
    int rc = -ABI_EINVAL;
    switch (type) {
#define PROTOCOL(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_protocol(PTR(const weida_nng_##t##_socket, h)); \
        break;
        ENDPOINTS(PROTOCOL)
#undef PROTOCOL
    default:
        unknown_type(env, type);
        return 0;
    }
    return check(env, rc) ? (jint)rc : 0;
}

/* nng_close. */
NATIVE(void, socketClose)(ENV, jint type, jlong h) {
    int rc = -ABI_EINVAL;
    switch (type) {
#define CLOSE(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_close(PTR(const weida_nng_##t##_socket, h)); \
        break;
        ENDPOINTS(CLOSE)
#undef CLOSE
    default:
        unknown_type(env, type);
        return;
    }
    check(env, rc);
}

/* A try (R3a): the next message's body, null for again. */
NATIVE(jbyteArray, socketRecv)(ENV, jint type, jlong h) {
    weida_nng_message *m = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define RECV(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_recv(PTR(const weida_nng_##t##_socket, h), 0, &m); \
        break;
        RECEIVERS(RECV)
#undef RECV
    default:
        unknown_type(env, type);
        return NULL;
    }
    if (!settled(env, rc))
        return NULL;
    return body_value(env, m);
}

/* A send that waits for room: the op (the body is copied before this
 * returns). */
NATIVE(jlong, socketSend)(ENV, jint type, jlong h, jbyteArray body) {
    struct held held = {0};
    int b = held_add(env, &held, body);
    if (!held_take(env, &held))
        return 0;
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define SEND(t, T) \
    case TYPE_##T: { \
        weida_nng_##t##_socket_send_op *op = NULL; \
        rc = weida_nng_##t##_socket_send(PTR(const weida_nng_##t##_socket, h), held.data[b], \
                                         (size_t)held.len[b], &op); \
        out = op; \
        break; \
    }
        SENDERS(SEND)
#undef SEND
    default:
        held_release(env, &held);
        unknown_type(env, type);
        return 0;
    }
    held_release(env, &held);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* True once the message is queued, false for again. */
NATIVE(jboolean, socketSendOpWait)(ENV, jint type, jlong op) {
    int rc = -ABI_EINVAL;
    switch (type) {
#define WAIT(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_send_op_wait(PTR(const weida_nng_##t##_socket_send_op, op), 0); \
        break;
        SENDERS(WAIT)
#undef WAIT
    default:
        unknown_type(env, type);
        return JNI_FALSE;
    }
    return settled(env, rc) ? JNI_TRUE : JNI_FALSE;
}

/* Queued now, or ETIMEDOUT when no peer can take a message now. */
NATIVE(void, socketTrySend)(ENV, jint type, jlong h, jbyteArray body) {
    struct held held = {0};
    int b = held_add(env, &held, body);
    if (!held_take(env, &held))
        return;
    int rc = -ABI_EINVAL;
    switch (type) {
#define TRY(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_try_send(PTR(const weida_nng_##t##_socket, h), held.data[b], \
                                             (size_t)held.len[b]); \
        break;
        TRY_SENDERS(TRY)
#undef TRY
    default:
        held_release(env, &held);
        unknown_type(env, type);
        return;
    }
    held_release(env, &held);
    check(env, rc);
}

/* PUB and BUS: never waits; {queued, dropped} into `out`. */
NATIVE(void, socketBroadcast)(ENV, jint type, jlong h, jbyteArray body, jlongArray out) {
    struct held held = {0};
    int b = held_add(env, &held, body);
    if (!held_take(env, &held))
        return;
    size_t queued = 0, dropped = 0;
    int rc = -ABI_EINVAL;
    switch (type) {
#define BROADCAST(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_socket_send(PTR(const weida_nng_##t##_socket, h), held.data[b], \
                                         (size_t)held.len[b], &queued, &dropped); \
        break;
        BROADCASTERS(BROADCAST)
#undef BROADCAST
    default:
        held_release(env, &held);
        unknown_type(env, type);
        return;
    }
    held_release(env, &held);
    if (check(env, rc))
        counts_out(env, out, (uint64_t)queued, (uint64_t)dropped);
}

/* A context of its own (`implicit` false) or the one the socket's own send
 * and recv use. */
NATIVE(jlong, socketContext)(ENV, jint type, jlong h, jboolean implicit) {
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define CONTEXT(t, T) \
    case TYPE_##T: { \
        const weida_nng_##t##_socket *s = PTR(const weida_nng_##t##_socket, h); \
        weida_nng_##t##_ctx *c = NULL; \
        if (implicit) \
            rc = weida_nng_##t##_socket_implicit_context(s, &c); \
        else \
            rc = weida_nng_##t##_socket_context(s, &c); \
        out = c; \
        break; \
    }
        CONTEXTS(CONTEXT)
#undef CONTEXT
    default:
        unknown_type(env, type);
        return 0;
    }
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- what one socket type adds ---- */

NATIVE(jlong, reqResendTimeUs)(ENV, jlong h) {
    return capped(weida_nng_req_socket_resend_time_us(PTR(const weida_nng_req_socket, h)));
}

/* REP and RESPONDENT: the requests (surveys) received and discarded. */
NATIVE(jlong, socketDropped)(ENV, jint type, jlong h) {
    switch (type) {
    case TYPE_REP:
        return capped(weida_nng_rep_socket_dropped(PTR(const weida_nng_rep_socket, h)));
    case TYPE_RESPONDENT:
        return capped(weida_nng_respondent_socket_dropped(PTR(const weida_nng_respondent_socket, h)));
    default:
        unknown_type(env, type);
        return 0;
    }
}

NATIVE(jlong, surveyorSurveyTimeUs)(ENV, jlong h) {
    return capped(weida_nng_surveyor_socket_survey_time_us(PTR(const weida_nng_surveyor_socket, h)));
}

NATIVE(jlong, surveyorDiscardedLate)(ENV, jlong h) {
    return capped(
        weida_nng_surveyor_socket_discarded_late(PTR(const weida_nng_surveyor_socket, h)));
}

NATIVE(jlong, pair1DroppedOverTtl)(ENV, jlong h) {
    return capped(weida_nng_pair1_socket_dropped_over_ttl(PTR(const weida_nng_pair1_socket, h)));
}

NATIVE(jlong, pair1MaxTtl)(ENV, jlong h) {
    return (jlong)weida_nng_pair1_socket_max_ttl(PTR(const weida_nng_pair1_socket, h));
}

NATIVE(void, subSubscribe)(ENV, jlong h, jbyteArray prefix) {
    struct held held = {0};
    int p = held_add(env, &held, prefix);
    if (!held_take(env, &held))
        return;
    int rc = weida_nng_sub_socket_subscribe(PTR(const weida_nng_sub_socket, h), held.data[p],
                                            (size_t)held.len[p]);
    held_release(env, &held);
    check(env, rc);
}

NATIVE(void, subUnsubscribe)(ENV, jlong h, jbyteArray prefix) {
    struct held held = {0};
    int p = held_add(env, &held, prefix);
    if (!held_take(env, &held))
        return;
    int rc = weida_nng_sub_socket_unsubscribe(PTR(const weida_nng_sub_socket, h), held.data[p],
                                              (size_t)held.len[p]);
    held_release(env, &held);
    check(env, rc);
}

/* Every prefix held, a snapshot copied out and dropped. */
NATIVE(jobjectArray, subSubscriptions)(ENV, jlong h) {
    weida_nng_subscriptions *l = NULL;
    int rc = weida_nng_sub_socket_subscriptions(PTR(const weida_nng_sub_socket, h), &l);
    if (!check(env, rc))
        return NULL;
    size_t n = weida_nng_subscriptions_len(l);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, bytes_class, NULL);
    if (!out) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        size_t len = 0;
        const uint8_t *prefix = weida_nng_subscriptions_at(l, i, &len);
        jbyteArray item = bytes_out(env, prefix, len);
        if (!item) {
            (*env)->DeleteLocalRef(env, out);
            out = NULL;
            goto out;
        }
        (*env)->SetObjectArrayElement(env, out, (jsize)i, item);
        (*env)->DeleteLocalRef(env, item);
    }
out:
    weida_nng_subscriptions_drop(l);
    return out;
}

NATIVE(jlong, subDiscarded)(ENV, jlong h) {
    return capped(weida_nng_sub_socket_discarded(PTR(const weida_nng_sub_socket, h)));
}

/* ---- contexts (named by their socket's type) ---- */

NATIVE(jlong, ctxId)(ENV, jint type, jlong c) {
    switch (type) {
#define ID(t, T) \
    case TYPE_##T: \
        return capped(weida_nng_##t##_ctx_id(PTR(const weida_nng_##t##_ctx, c)));
        CONTEXTS(ID)
#undef ID
    default:
        unknown_type(env, type);
        return 0;
    }
}

/* The op (the body is copied before this returns). */
NATIVE(jlong, ctxSend)(ENV, jint type, jlong c, jbyteArray body) {
    struct held held = {0};
    int b = held_add(env, &held, body);
    if (!held_take(env, &held))
        return 0;
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define SEND(t, T) \
    case TYPE_##T: { \
        weida_nng_##t##_ctx_send_op *op = NULL; \
        rc = weida_nng_##t##_ctx_send(PTR(const weida_nng_##t##_ctx, c), held.data[b], \
                                      (size_t)held.len[b], &op); \
        out = op; \
        break; \
    }
        CONTEXTS(SEND)
#undef SEND
    default:
        held_release(env, &held);
        unknown_type(env, type);
        return 0;
    }
    held_release(env, &held);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* True once the message is queued, false for again. */
NATIVE(jboolean, ctxSendOpWait)(ENV, jint type, jlong op) {
    int rc = -ABI_EINVAL;
    switch (type) {
#define WAIT(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_ctx_send_op_wait(PTR(const weida_nng_##t##_ctx_send_op, op), 0); \
        break;
        CONTEXTS(WAIT)
#undef WAIT
    default:
        unknown_type(env, type);
        return JNI_FALSE;
    }
    return settled(env, rc) ? JNI_TRUE : JNI_FALSE;
}

/* A try: the next message's body, null for again. */
NATIVE(jbyteArray, ctxRecv)(ENV, jint type, jlong c) {
    weida_nng_message *m = NULL;
    int rc = -ABI_EINVAL;
    switch (type) {
#define RECV(t, T) \
    case TYPE_##T: \
        rc = weida_nng_##t##_ctx_recv(PTR(const weida_nng_##t##_ctx, c), 0, &m); \
        break;
        CONTEXTS(RECV)
#undef RECV
    default:
        unknown_type(env, type);
        return NULL;
    }
    if (!settled(env, rc))
        return NULL;
    return body_value(env, m);
}

/* ---- the raw socket ---- */

/* A try: the message exactly as it arrived and the pipe it came in on, as a
 * Received; null for again. */
NATIVE(jobject, rawSocketRecv)(ENV, jlong h) {
    uint32_t pipe = 0;
    weida_nng_message *m = NULL;
    int rc = weida_nng_raw_socket_recv(PTR(const weida_nng_raw_socket, h), 0, &pipe, &m);
    if (!settled(env, rc))
        return NULL;
    jobject result = NULL;
    size_t hlen = 0, blen = 0;
    const uint8_t *header = weida_nng_message_header(m, &hlen);
    jbyteArray jheader = bytes_out(env, header, hlen);
    if (jheader) {
        const uint8_t *body = weida_nng_message_body(m, &blen);
        jbyteArray jbody = bytes_out(env, body, blen);
        if (jbody)
            result = (*env)->NewObject(env, received_class, received_init, (jlong)pipe, jheader,
                                       jbody);
    }
    weida_nng_message_drop(m);
    return result;
}

/* To the pipe the protocol picks: the op. */
NATIVE(jlong, rawSocketSend)(ENV, jlong h, jbyteArray header, jbyteArray body) {
    weida_nng_message *m = message_of(env, header, body);
    if (!m)
        return 0;
    weida_nng_raw_socket_send_op *out = NULL;
    int rc = weida_nng_raw_socket_send(PTR(const weida_nng_raw_socket, h), m, &out);
    weida_nng_message_drop(m);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The pipe the message went to, -1 for again. */
NATIVE(jlong, rawSocketSendOpWait)(ENV, jlong op) {
    uint32_t pipe = 0;
    int rc = weida_nng_raw_socket_send_op_wait(PTR(const weida_nng_raw_socket_send_op, op), 0, &pipe);
    if (!settled(env, rc))
        return -1;
    return (jlong)pipe;
}

/* To the pipe `pipe`: the op. */
NATIVE(jlong, rawSocketSendTo)(ENV, jlong h, jlong pipe, jbyteArray header, jbyteArray body) {
    weida_nng_message *m = message_of(env, header, body);
    if (!m)
        return 0;
    weida_nng_raw_socket_send_to_op *out = NULL;
    int rc = weida_nng_raw_socket_send_to(PTR(const weida_nng_raw_socket, h), (uint32_t)pipe, m,
                                          &out);
    weida_nng_message_drop(m);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* True once the message is queued, false for again. */
NATIVE(jboolean, rawSocketSendToOpWait)(ENV, jlong op) {
    int rc = weida_nng_raw_socket_send_to_op_wait(PTR(const weida_nng_raw_socket_send_to_op, op),
                                                  0);
    return settled(env, rc) ? JNI_TRUE : JNI_FALSE;
}

/* To every pipe, or every pipe but `pipe` when `excluding`: never waits;
 * {queued, dropped} into `out`. */
NATIVE(void, rawSocketSendToAll)(ENV, jlong h, jboolean excluding, jlong pipe, jbyteArray header,
                                 jbyteArray body, jlongArray out) {
    weida_nng_message *m = message_of(env, header, body);
    if (!m)
        return;
    size_t queued = 0, dropped = 0;
    const weida_nng_raw_socket *s = PTR(const weida_nng_raw_socket, h);
    int rc = -ABI_EINVAL;
    if (excluding)
        rc = weida_nng_raw_socket_send_to_all_excluding(s, (uint32_t)pipe, m, &queued, &dropped);
    else
        rc = weida_nng_raw_socket_send_to_all(s, m, &queued, &dropped);
    weida_nng_message_drop(m);
    if (check(env, rc))
        counts_out(env, out, (uint64_t)queued, (uint64_t)dropped);
}

/* Forwards between two raw sockets until either is closed: the op. */
NATIVE(jlong, device)(ENV, jlong first, jlong second) {
    weida_nng_device_op *out = NULL;
    int rc = weida_nng_device(PTR(const weida_nng_raw_socket, first),
                              PTR(const weida_nng_raw_socket, second), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* True with {forwarded, dropped} in `out`, false for again. */
NATIVE(jboolean, deviceOpWait)(ENV, jlong op, jlongArray out) {
    uint64_t forwarded = 0, dropped = 0;
    int rc = weida_nng_device_op_wait(PTR(const weida_nng_device_op, op), 0, &forwarded, &dropped);
    if (!settled(env, rc))
        return JNI_FALSE;
    counts_out(env, out, forwarded, dropped);
    return JNI_TRUE;
}

/* ---- the pipe-event queue ---- */

NATIVE(jlong, pipeQueueNew)(ENV, jlong bound_ms) {
    weida_nng_pipe_queue *out = NULL;
    int rc = weida_nng_pipe_queue_new((uint64_t)bound_ms, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The next event's handle, 0 for again. */
NATIVE(jlong, pipeQueueRecv)(ENV, jlong q) {
    weida_nng_pipe_event *out = NULL;
    int rc = weida_nng_pipe_queue_recv(PTR(const weida_nng_pipe_queue, q), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, pipeQueueDropped)(ENV, jlong q) {
    return capped(weida_nng_pipe_queue_dropped(PTR(const weida_nng_pipe_queue, q)));
}

NATIVE(jint, pipeEventKind)(ENV, jlong e) {
    return (jint)weida_nng_pipe_event_kind(PTR(const weida_nng_pipe_event, e));
}

NATIVE(jobject, pipeEventInfo)(ENV, jlong e) {
    weida_nng_pipe_info *p = NULL;
    int rc = weida_nng_pipe_event_info(PTR(const weida_nng_pipe_event, e), &p);
    if (!check(env, rc))
        return NULL;
    return pipe_info_value(env, p);
}

NATIVE(void, pipeEventAccept)(ENV, jlong e) {
    check(env, weida_nng_pipe_event_accept(PTR(const weida_nng_pipe_event, e)));
}

/* `cause` null for none. */
NATIVE(void, pipeEventReject)(ENV, jlong e, jstring cause) {
    char *c;
    if (!utf8_of(env, cause, &c))
        return;
    int rc = weida_nng_pipe_event_reject(PTR(const weida_nng_pipe_event, e), c);
    free(c);
    check(env, rc);
}
