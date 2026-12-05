/*
 * weida_nats_jni.c: the JNI glue of weida-nats for the JVM and Android
 * (docs/libraries/nats-jvm.md). Every static native method of
 * net.doodleshnookie.weida.nats.Native is one function here, over one or a
 * few functions of weida_nats.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida_nats:
 * glue.h includes the loader stub weida_nats_dyn.h, and every weida_nats_
 * call goes through the table `load` fills from libweida_nats or
 * libweida_full.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_NATS_EAGAIN is returned, not
 * thrown: a native returning a handle returns 0, one returning an object
 * null, one returning a status 0 (again) and a positive value when done.
 * Any other failure throws a NatsException built from the thread-local
 * record (docs/c/README.md R9), read in the same native call that failed.
 *
 * What a call hands out and the package only reads (a message, the replies
 * of a scatter-gather, the server's INFO, a state, a refusal) is copied
 * into a Java object in the same call and dropped; the classes made here are
 * named in glue_init and kept for R8 by src/main/consumer-rules.pro. A value
 * the caller builds (the connection options, a header block, the TLS terms)
 * is built by one call from its fields and dropped by the Java layer through
 * its kind once the call that needs it returned. A byte[] goes into a call
 * without a copy (the shared `struct held`).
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

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass exception_class;
static jmethodID exception_init;
static jclass message_class;
static jmethodID message_init;
static jclass info_class;
static jmethodID info_init;
static jclass state_class;
static jmethodID state_init;
static jclass refusal_class;
static jmethodID refusal_init;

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
 * need the library in its static initializer (State and Refusal map the
 * library's constants in holder classes). */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    return string_class &&
           /* (int errno, String message, String condition, long max, int osCode) */
           constructor(env, &exception_class, &exception_init,
                       "net/doodleshnookie/weida/nats/NatsException",
                       "(ILjava/lang/String;Ljava/lang/String;JI)V") &&
           /* (byte[] subject, long sid, byte[] replyTo, byte[] payload,
            *  String[] headers, int status, boolean noResponders) */
           constructor(env, &message_class, &message_init, "net/doodleshnookie/weida/nats/Message",
                       "([BJ[B[B[Ljava/lang/String;IZ)V") &&
           /* (String serverId, String serverName, String version, long proto,
            *  String host, long port, long maxPayload, boolean headers,
            *  boolean authRequired, boolean tlsRequired, boolean tlsAvailable,
            *  boolean tlsVerify, String nonce, String[] connectUrls,
            *  boolean lameDuck) */
           constructor(env, &info_class, &info_init, "net/doodleshnookie/weida/nats/RemoteInfo",
                       "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;JLjava/lang/String;"
                       "JJZZZZZLjava/lang/String;[Ljava/lang/String;Z)V") &&
           /* (int kind, String why) */
           constructor(env, &state_class, &state_init, "net/doodleshnookie/weida/nats/State",
                       "(ILjava/lang/String;)V") &&
           /* (int kind, String subject, String reason) */
           constructor(env, &refusal_class, &refusal_init, "net/doodleshnookie/weida/nats/Refusal",
                       "(ILjava/lang/String;Ljava/lang/String;)V");
}

/* ---- errors ---- */

/* The record of the call that just failed is read only for the library's
 * own codes: the ABI's codes (EAGAIN to EPANIC) record nothing, and their
 * record would show an earlier failure of this thread. */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *condition = NULL;
    int64_t max = -1;
    int os_code = 0;
    if (!message && record && code < ABI_EAGAIN) {
        message = weida_nats_last_error_message();
        condition = weida_nats_last_error_condition();
        max = weida_nats_last_error_max();
        os_code = weida_nats_last_error_os_code();
    }
    if (!message)
        message = weida_nats_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jcondition = cstring(env, condition);
    if (PENDING())
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage,
                                  jcondition, (jlong)max, (jint)os_code);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- values out ---- */

/* An unsigned 64-bit count as a jlong, capped at the largest one. */
static jlong u64_long(uint64_t value) {
    return value > (uint64_t)INT64_MAX ? (jlong)INT64_MAX : (jlong)value;
}

/* string_of of a text that may be NULL as the empty string. */
static jstring text_of(JNIEnv *env, const char *text, size_t len) {
    return string_of(env, text ? text : "", text ? len : 0);
}

/* The header block of a message as name, value, name, value, in order and
 * with repeats; NULL with an exception pending. */
static jobjectArray header_pairs(JNIEnv *env, const weida_nats_header_block *block) {
    size_t n = weida_nats_header_block_len(block);
    if (n > (size_t)(INT32_MAX / 2)) {
        throw_oom(env);
        return NULL;
    }
    jobjectArray pairs = (*env)->NewObjectArray(env, (jsize)(2 * n), string_class, NULL);
    if (!pairs) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        for (int half = 0; half < 2; half++) {
            size_t len = 0;
            const char *t = half ? weida_nats_header_block_value_at(block, i, &len)
                                 : weida_nats_header_block_name_at(block, i, &len);
            jstring item = text_of(env, t, len);
            if (!item)
                return NULL;
            (*env)->SetObjectArrayElement(env, pairs, (jsize)(2 * i + (size_t)half), item);
            (*env)->DeleteLocalRef(env, item);
        }
    }
    return pairs;
}

/* Copies a message into a Message and drops it; NULL with an exception
 * pending. The subject and the reply subject are the exact octets. */
static jobject message_value(JNIEnv *env, weida_nats_message *m) {
    jobject result = NULL;
    jbyteArray subject = NULL, reply = NULL, payload = NULL;
    jobjectArray headers = NULL;
    weida_nats_header_block *block = NULL;
    size_t len = 0;
    uint64_t sid = 0;
    int rc = weida_nats_message_sid(m, &sid);
    if (!check(env, rc))
        goto out;
    const char *s = weida_nats_message_subject(m, &len);
    subject = bytes_of(env, (const uint8_t *)(s ? s : ""), s ? len : 0);
    if (!subject)
        goto out;
    s = weida_nats_message_reply_to(m, &len);
    if (s) {
        reply = bytes_of(env, (const uint8_t *)s, len);
        if (!reply)
            goto out;
    }
    const uint8_t *p = weida_nats_message_payload(m, &len);
    payload = bytes_of(env, p, p ? len : 0);
    if (!payload)
        goto out;
    rc = weida_nats_message_headers(m, &block);
    if (!check(env, rc))
        goto out;
    if (rc == 1) {
        headers = header_pairs(env, block);
        if (!headers)
            goto out;
    }
    int status = weida_nats_message_status(m);
    int no_responders = weida_nats_message_is_no_responders(m);
    result = (*env)->NewObject(env, message_class, message_init, subject, u64_long(sid), reply,
                               payload, headers, (jint)status, (jboolean)(no_responders == 1));
out:
    if (block)
        weida_nats_header_block_drop(block);
    weida_nats_message_drop(m);
    return result;
}

/* Copies the replies of a scatter-gather into a Message[], in the order
 * they arrived, and drops the list; NULL with an exception pending. */
static jobjectArray replies_value(JNIEnv *env, weida_nats_replies *r) {
    size_t n = weida_nats_replies_len(r);
    jobjectArray out = NULL;
    if (n > (size_t)INT32_MAX) {
        throw_oom(env);
        goto out;
    }
    out = (*env)->NewObjectArray(env, (jsize)n, message_class, NULL);
    if (!out) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        weida_nats_message *m = NULL;
        int rc = weida_nats_replies_at(r, i, &m);
        if (!check(env, rc))
            goto fail;
        jobject message = message_value(env, m);
        if (!message)
            goto fail;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, message);
        (*env)->DeleteLocalRef(env, message);
    }
    goto out;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
out:
    weida_nats_replies_drop(r);
    return out;
}

/* Copies the server's INFO into a RemoteInfo and drops it; NULL with an
 * exception pending. */
static jobject info_value(JNIEnv *env, weida_nats_info *i) {
    jobject result = NULL;
    jstring server_id = NULL, server_name = NULL, version = NULL, host = NULL, nonce = NULL;
    jobjectArray urls = NULL;
    size_t len = 0;
    const char *s = weida_nats_info_server_id(i, &len);
    server_id = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_nats_info_server_name(i, &len);
    server_name = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_nats_info_version(i, &len);
    version = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_nats_info_host(i, &len);
    host = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_nats_info_nonce(i, &len);
    nonce = string_of(env, s, len);
    if (PENDING())
        goto out;
    uint64_t port = 0;
    int has_port = weida_nats_info_port(i, &port);
    jlong jport = has_port == 1 ? u64_long(port) : -1;
    size_t n = weida_nats_info_connect_url_count(i);
    if (n > (size_t)INT32_MAX) {
        throw_oom(env);
        goto out;
    }
    urls = (*env)->NewObjectArray(env, (jsize)n, string_class, NULL);
    if (!urls) {
        throw_oom(env);
        goto out;
    }
    for (size_t k = 0; k < n; k++) {
        s = weida_nats_info_connect_url_at(i, k, &len);
        jstring url = text_of(env, s, len);
        if (!url)
            goto out;
        (*env)->SetObjectArrayElement(env, urls, (jsize)k, url);
        (*env)->DeleteLocalRef(env, url);
    }
    result = (*env)->NewObject(
        env, info_class, info_init, server_id, server_name, version,
        u64_long(weida_nats_info_proto(i)), host, jport, u64_long(weida_nats_info_max_payload(i)),
        (jboolean)(weida_nats_info_headers(i) == 1), (jboolean)(weida_nats_info_auth_required(i) == 1),
        (jboolean)(weida_nats_info_tls_required(i) == 1),
        (jboolean)(weida_nats_info_tls_available(i) == 1),
        (jboolean)(weida_nats_info_tls_verify(i) == 1), nonce, urls,
        (jboolean)(weida_nats_info_lame_duck(i) == 1));
out:
    weida_nats_info_drop(i);
    return result;
}

/* Copies a state into a State and drops it; NULL with an exception
 * pending. */
static jobject state_value(JNIEnv *env, weida_nats_state *s) {
    jobject result = NULL;
    size_t len = 0;
    const char *why = weida_nats_state_message(s, &len);
    jstring jwhy = string_of(env, why, len);
    if (!PENDING())
        result = (*env)->NewObject(env, state_class, state_init, (jint)weida_nats_state_kind(s), jwhy);
    weida_nats_state_drop(s);
    return result;
}

/* Copies a refusal into a Refusal and drops it; NULL with an exception
 * pending. */
static jobject refusal_value(JNIEnv *env, weida_nats_refusal *r) {
    jobject result = NULL;
    size_t len = 0;
    const char *t = weida_nats_refusal_subject(r, &len);
    jstring subject = string_of(env, t, len);
    if (PENDING())
        goto out;
    t = weida_nats_refusal_reason(r, &len);
    jstring reason = text_of(env, t, len);
    if (!reason)
        goto out;
    result = (*env)->NewObject(env, refusal_class, refusal_init, (jint)weida_nats_refusal_kind(r),
                               subject, reason);
out:
    weida_nats_refusal_drop(r);
    return result;
}

/* ---- the library, its codes and constants --------------------------- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_nats_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_nats_strerror(code));
}

#define CONSTANT(c) {"WEIDA_NATS_" #c, (int64_t)(WEIDA_NATS_##c)},

/* Every constant of weida_nats.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(EIO) CONSTANT(ERUNTIME) CONSTANT(EDECODE) CONSTANT(EENCODE) CONSTANT(EPROTOCOL)
    CONSTANT(ESERVER) CONSTANT(EAUTHENTICATION_REQUIRED) CONSTANT(ENONCE_MISSING)
    CONSTANT(ESIGNATURE) CONSTANT(ETLS_REQUIRED) CONSTANT(ETLS_UNSUPPORTED) CONSTANT(ETLS)
    CONSTANT(EPAYLOAD_TOO_LARGE) CONSTANT(ECONTROL_LINE_TOO_LONG) CONSTANT(EHEADERS_UNSUPPORTED)
    CONSTANT(ENO_RESPONDERS) CONSTANT(EREQUEST_TIMEOUT) CONSTANT(ESTALE_CONNECTION)
    CONSTANT(EHANDSHAKE_TIMEOUT) CONSTANT(EWRITE_TIMEOUT) CONSTANT(ECONNECTION_GONE)
    CONSTANT(ETOO_MANY_SUBSCRIPTIONS) CONSTANT(ETOO_MANY_PENDING_REQUESTS)
    CONSTANT(EINVALID_SUBJECT) CONSTANT(ECONFIGURATION) CONSTANT(EAGAIN) CONSTANT(EINTR)
    CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN)
    CONSTANT(SUBJECT_SEPARATOR) CONSTANT(SUBJECT_MATCH_ONE) CONSTANT(SUBJECT_MATCH_MANY)
    CONSTANT(TLS_VERIFY_PEER) CONSTANT(TLS_VERIFY_NONE) CONSTANT(PORT)
    CONSTANT(NO_RESPONDERS_STATUS) CONSTANT(DEFAULT_PING_INTERVAL_MS)
    CONSTANT(DEFAULT_MAX_PINGS_OUT) CONSTANT(DEFAULT_MAX_SUBSCRIPTIONS)
    CONSTANT(DEFAULT_MAX_PENDING_REQUESTS) CONSTANT(DEFAULT_SUBSCRIPTION_QUEUE)
    CONSTANT(DEFAULT_MAX_QUEUED_BYTES) CONSTANT(DEFAULT_OUTGOING_QUEUE)
    CONSTANT(DEFAULT_REFUSAL_QUEUE) CONSTANT(MAX_REFUSAL_QUEUE) CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_WRITE_TIMEOUT_MS) CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES)
    CONSTANT(DEFAULT_MAX_CONNECT_URLS) CONSTANT(DEFAULT_MAX_HEADER_ENTRIES)
    CONSTANT(DEFAULT_MAX_INBOUND_PAYLOAD) CONSTANT(DEFAULT_MAX_INFO_LINE)
    CONSTANT(DEFAULT_MAX_INBOUND_CONTROL_LINE) CONSTANT(DEFAULT_MAX_CONTROL_LINE)
    CONSTANT(STATE_CONNECTED) CONSTANT(STATE_CLOSED) CONSTANT(STATE_FAILED)
    CONSTANT(REFUSAL_PERMISSION_VIOLATION) CONSTANT(REFUSAL_INVALID_SUBJECT)
    CONSTANT(REFUSAL_SUBSCRIPTION_LIMIT) CONSTANT(REFUSAL_UNKNOWN) CONSTANT(CREDENTIALS_NONE)
    CONSTANT(CREDENTIALS_TOKEN) CONSTANT(CREDENTIALS_USER_PASSWORD) CONSTANT(CREDENTIALS_JWT)
    CONSTANT(CREDENTIALS_NKEY)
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

/* ---- the context ----------------------------------------------------- */

NATIVE(jlong, contextOwned)(ENV, jlong threads) {
    weida_nats_context *out = NULL;
    int rc = weida_nats_context_owned((uint64_t)threads, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- the nonce queue ------------------------------------------------- */

NATIVE(jlong, nonceQueueNew)(ENV, jlong bound_ms) {
    weida_nats_nonce_queue *out = NULL;
    int rc = weida_nats_nonce_queue_new((uint64_t)bound_ms, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The next request, 0 for again. */
NATIVE(jlong, nonceQueueRecv)(ENV, jlong q) {
    weida_nats_nonce_request *out = NULL;
    int rc = weida_nats_nonce_queue_recv(PTR(const weida_nats_nonce_queue, q), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* The nonce exactly as INFO carried it: the octets the signature is made
 * over. */
NATIVE(jbyteArray, nonceRequestNonce)(ENV, jlong r) {
    size_t len = 0;
    const char *nonce = weida_nats_nonce_request_nonce(PTR(const weida_nats_nonce_request, r), &len);
    return bytes_of(env, (const uint8_t *)(nonce ? nonce : ""), nonce ? len : 0);
}

/* `public_key` null where the identity travels in a JWT. */
NATIVE(void, nonceRequestAnswer)(ENV, jlong r, jstring signature, jstring public_key) {
    char *sig;
    if (!utf8_of(env, signature, &sig))
        return;
    char *key;
    if (!utf8_of(env, public_key, &key)) {
        free(sig);
        return;
    }
    int rc = weida_nats_nonce_request_answer(PTR(const weida_nats_nonce_request, r), sig, key);
    free(sig);
    free(key);
    check(env, rc);
}

NATIVE(void, nonceRequestRefuse)(ENV, jlong r) {
    check(env, weida_nats_nonce_request_refuse(PTR(const weida_nats_nonce_request, r)));
}

/* ---- connection options ---------------------------------------------- */

/* The order of `values` in connectionOptionsNew, each -1 for the
 * library's default (unset): the flags as 0 or 1, the durations in
 * milliseconds, the counts. ConnectOptions.java holds the same order. */
enum {
    O_VERBOSE,
    O_PEDANTIC,
    O_HEADERS,
    O_NO_RESPONDERS,
    O_ECHO,
    O_REQUIRE_TLS,
    O_PING_INTERVAL_MS,
    O_MAX_PINGS_OUT,
    O_MAX_SUBSCRIPTIONS,
    O_MAX_PENDING_REQUESTS,
    O_SUBSCRIPTION_QUEUE,
    O_MAX_QUEUED_BYTES,
    O_OUTGOING_QUEUE,
    O_REFUSAL_QUEUE,
    O_MAX_CONNECT_URLS,
    O_MAX_HEADER_ENTRIES,
    O_MAX_CONTROL_LINE,
    O_MAX_INBOUND_CONTROL_LINE,
    O_MAX_INFO_LINE,
    O_MAX_INBOUND_PAYLOAD,
    O_HANDSHAKE_TIMEOUT_MS,
    O_WRITE_TIMEOUT_MS,
    O_MAX_RESOLVED_ADDRESSES,
    O_COUNT
};

/* Sets one option of `o` where `v` is set (not negative); `rc` the status
 * so far. */
#define SET_FLAG(rc, o, setter, v) \
    if ((rc) >= 0 && (v) >= 0) \
    (rc) = weida_nats_connection_options_set_##setter((o), (v) ? 1 : 0)
#define SET_U32(rc, o, setter, v) \
    if ((rc) >= 0 && (v) >= 0) \
    (rc) = weida_nats_connection_options_set_##setter((o), (uint32_t)(v))
#define SET_U64(rc, o, setter, v) \
    if ((rc) >= 0 && (v) >= 0) \
    (rc) = weida_nats_connection_options_set_##setter((o), (uint64_t)(v))

/* The C options of `values` (O_COUNT of them, the order above), the
 * strings (null for the library's default) and the credential form, a
 * WEIDA_NATS_CREDENTIALS_* constant: TOKEN takes `first`, USER_PASSWORD
 * `first` and `second`, JWT `first` and `signed_nonce`, NKEY nothing. */
NATIVE(jlong, connectionOptionsNew)(ENV, jlongArray values, jstring name, jstring tls_server_name,
                                    jstring inbox_prefix, jint credentials, jstring first,
                                    jstring second, jboolean signed_nonce) {
    jlong v[O_COUNT];
    (*env)->GetLongArrayRegion(env, values, 0, O_COUNT, v);
    if (PENDING())
        return 0;
    char *n = NULL, *server = NULL, *prefix = NULL, *a = NULL, *b = NULL;
    weida_nats_connection_options *o = NULL;
    jlong result = 0;
    if (!utf8_of(env, name, &n) || !utf8_of(env, tls_server_name, &server) ||
        !utf8_of(env, inbox_prefix, &prefix) || !utf8_of(env, first, &a) ||
        !utf8_of(env, second, &b))
        goto out;
    int rc = weida_nats_connection_options_new(&o);
    if (!check(env, rc))
        goto out;
    if (n)
        rc = weida_nats_connection_options_set_name(o, n);
    SET_FLAG(rc, o, verbose, v[O_VERBOSE]);
    SET_FLAG(rc, o, pedantic, v[O_PEDANTIC]);
    SET_FLAG(rc, o, headers, v[O_HEADERS]);
    SET_FLAG(rc, o, no_responders, v[O_NO_RESPONDERS]);
    SET_FLAG(rc, o, echo, v[O_ECHO]);
    SET_FLAG(rc, o, require_tls, v[O_REQUIRE_TLS]);
    if (rc >= 0 && server)
        rc = weida_nats_connection_options_set_tls_server_name(o, server);
    SET_U64(rc, o, ping_interval_ms, v[O_PING_INTERVAL_MS]);
    SET_U32(rc, o, max_pings_out, v[O_MAX_PINGS_OUT]);
    if (rc >= 0 && prefix)
        rc = weida_nats_connection_options_set_inbox_prefix(o, prefix);
    SET_U64(rc, o, max_subscriptions, v[O_MAX_SUBSCRIPTIONS]);
    SET_U64(rc, o, max_pending_requests, v[O_MAX_PENDING_REQUESTS]);
    SET_U64(rc, o, subscription_queue, v[O_SUBSCRIPTION_QUEUE]);
    SET_U64(rc, o, max_queued_bytes, v[O_MAX_QUEUED_BYTES]);
    SET_U64(rc, o, outgoing_queue, v[O_OUTGOING_QUEUE]);
    SET_U64(rc, o, refusal_queue, v[O_REFUSAL_QUEUE]);
    SET_U32(rc, o, max_connect_urls, v[O_MAX_CONNECT_URLS]);
    SET_U32(rc, o, max_header_entries, v[O_MAX_HEADER_ENTRIES]);
    SET_U64(rc, o, max_control_line, v[O_MAX_CONTROL_LINE]);
    SET_U64(rc, o, max_inbound_control_line, v[O_MAX_INBOUND_CONTROL_LINE]);
    SET_U64(rc, o, max_info_line, v[O_MAX_INFO_LINE]);
    SET_U64(rc, o, max_inbound_payload, v[O_MAX_INBOUND_PAYLOAD]);
    SET_U64(rc, o, handshake_timeout_ms, v[O_HANDSHAKE_TIMEOUT_MS]);
    SET_U64(rc, o, write_timeout_ms, v[O_WRITE_TIMEOUT_MS]);
    SET_U64(rc, o, max_resolved_addresses, v[O_MAX_RESOLVED_ADDRESSES]);
    if (rc >= 0) {
        switch (credentials) {
        case WEIDA_NATS_CREDENTIALS_NONE:
            break;
        case WEIDA_NATS_CREDENTIALS_TOKEN:
            rc = weida_nats_connection_options_set_credentials_token(o, a);
            break;
        case WEIDA_NATS_CREDENTIALS_USER_PASSWORD:
            rc = weida_nats_connection_options_set_credentials_user_password(o, a, b);
            break;
        case WEIDA_NATS_CREDENTIALS_JWT:
            rc = weida_nats_connection_options_set_credentials_jwt(o, a, signed_nonce ? 1 : 0);
            break;
        case WEIDA_NATS_CREDENTIALS_NKEY:
            rc = weida_nats_connection_options_set_credentials_nkey(o);
            break;
        default:
            rc = -WEIDA_NATS_EINVAL;
        }
    }
    if (check(env, rc)) {
        result = HANDLE(o);
        o = NULL;
    }
out:
    if (o)
        weida_nats_connection_options_drop(o);
    free(n);
    free(server);
    free(prefix);
    free(a);
    free(b);
    return result;
}

#undef SET_FLAG
#undef SET_U32
#undef SET_U64

NATIVE(void, connectionOptionsValidate)(ENV, jlong o) {
    check(env,
          weida_nats_connection_options_validate(PTR(const weida_nats_connection_options, o)));
}

/* The form the options hold, a WEIDA_NATS_CREDENTIALS_* constant. */
NATIVE(jint, connectionOptionsCredentialsKind)(ENV, jlong o) {
    int kind =
        weida_nats_connection_options_credentials_kind(PTR(const weida_nats_connection_options, o));
    return check(env, kind) ? kind : -1;
}

/* ---- connecting ------------------------------------------------------ */

/* weida_nats_connection_connect, or _connect_tls with `tls`; `tls` and
 * `queue` 0 for none. */
NATIVE(jlong, connectionConnect)(ENV, jlong ctx, jstring host, jint port, jlong options, jlong tls,
                                 jlong queue) {
    char *h;
    if (!utf8_of(env, host, &h))
        return 0;
    weida_nats_connection_connect_op *out = NULL;
    int rc;
    if (tls)
        rc = weida_nats_connection_connect_tls(
            PTR(const weida_nats_context, ctx), h, (uint16_t)port,
            PTR(const weida_nats_connection_options, options),
            PTR(const weida_nats_tls_client, tls), PTR(const weida_nats_nonce_queue, queue), &out);
    else
        rc = weida_nats_connection_connect(PTR(const weida_nats_context, ctx), h, (uint16_t)port,
                                           PTR(const weida_nats_connection_options, options),
                                           PTR(const weida_nats_nonce_queue, queue), &out);
    free(h);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The connection, 0 for again. */
NATIVE(jlong, connectionConnectOpWait)(ENV, jlong op) {
    weida_nats_connection *out = NULL;
    int rc =
        weida_nats_connection_connect_op_wait(PTR(const weida_nats_connection_connect_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* ---- the connection's getters ---------------------------------------- */

NATIVE(jobject, connectionInfo)(ENV, jlong c) {
    weida_nats_info *out = NULL;
    int rc = weida_nats_connection_info(PTR(const weida_nats_connection, c), &out);
    return check(env, rc) ? info_value(env, out) : NULL;
}

NATIVE(jlong, connectionRefusals)(ENV, jlong c) {
    weida_nats_refusals *out = NULL;
    int rc = weida_nats_connection_refusals(PTR(const weida_nats_connection, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, connectionMaxPayload)(ENV, jlong c) {
    uint64_t out = 0;
    int rc = weida_nats_connection_max_payload(PTR(const weida_nats_connection, c), &out);
    return check(env, rc) ? u64_long(out) : -1;
}

NATIVE(jboolean, connectionHeadersSupported)(ENV, jlong c) {
    int rc = weida_nats_connection_headers_supported(PTR(const weida_nats_connection, c));
    return check(env, rc) && rc == 1;
}

NATIVE(jboolean, connectionIsLameDuck)(ENV, jlong c) {
    int rc = weida_nats_connection_is_lame_duck(PTR(const weida_nats_connection, c));
    return check(env, rc) && rc == 1;
}

NATIVE(jobject, connectionState)(ENV, jlong c) {
    weida_nats_state *out = NULL;
    int rc = weida_nats_connection_state(PTR(const weida_nats_connection, c), &out);
    return check(env, rc) ? state_value(env, out) : NULL;
}

/* ---- the connection's operations ------------------------------------- */

/* weida_nats_connection_publish_with, which with neither a reply subject
 * nor a block (`reply_to` null, `headers` 0) is
 * weida_nats_connection_publish. */
NATIVE(jlong, connectionPublish)(ENV, jlong c, jstring subject, jstring reply_to, jlong headers,
                                 jbyteArray payload) {
    char *s;
    if (!utf8_of(env, subject, &s))
        return 0;
    char *r;
    if (!utf8_of(env, reply_to, &r)) {
        free(s);
        return 0;
    }
    weida_nats_connection_publish_op *out = NULL;
    struct held h = {0};
    int p = held_add(env, &h, payload);
    int rc = 0;
    if (!held_take(env, &h))
        goto out;
    if (r || headers)
        rc = weida_nats_connection_publish_with(PTR(const weida_nats_connection, c), s, r,
                                                PTR(const weida_nats_headers, headers), h.data[p],
                                                (size_t)h.len[p], &out);
    else
        rc = weida_nats_connection_publish(PTR(const weida_nats_connection, c), s, h.data[p],
                                           (size_t)h.len[p], &out);
    held_release(env, &h);
    check(env, rc);
out:
    free(s);
    free(r);
    return rc >= 0 && out ? HANDLE(out) : 0;
}

/* 1 once published, 0 for again. */
NATIVE(jint, connectionPublishOpWait)(ENV, jlong op) {
    int rc = weida_nats_connection_publish_op_wait(PTR(const weida_nats_connection_publish_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

/* weida_nats_connection_subscribe, or _subscribe_with_queue_group with
 * `group`. */
NATIVE(jlong, connectionSubscribe)(ENV, jlong c, jstring subject, jstring group) {
    char *s;
    if (!utf8_of(env, subject, &s))
        return 0;
    char *g;
    if (!utf8_of(env, group, &g)) {
        free(s);
        return 0;
    }
    weida_nats_connection_subscribe_op *out = NULL;
    int rc;
    if (g)
        rc = weida_nats_connection_subscribe_with_queue_group(PTR(const weida_nats_connection, c), s,
                                                              g, &out);
    else
        rc = weida_nats_connection_subscribe(PTR(const weida_nats_connection, c), s, &out);
    free(s);
    free(g);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The subscription, 0 for again. */
NATIVE(jlong, connectionSubscribeOpWait)(ENV, jlong op) {
    weida_nats_subscription *out = NULL;
    int rc = weida_nats_connection_subscribe_op_wait(
        PTR(const weida_nats_connection_subscribe_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, connectionRequest)(ENV, jlong c, jstring subject, jbyteArray payload, jlong window_ms) {
    char *s;
    if (!utf8_of(env, subject, &s))
        return 0;
    weida_nats_connection_request_op *out = NULL;
    struct held h = {0};
    int p = held_add(env, &h, payload);
    int rc = 0;
    if (!held_take(env, &h))
        goto out;
    rc = weida_nats_connection_request(PTR(const weida_nats_connection, c), s, h.data[p],
                                       (size_t)h.len[p], (uint64_t)window_ms, &out);
    held_release(env, &h);
    check(env, rc);
out:
    free(s);
    return rc >= 0 && out ? HANDLE(out) : 0;
}

/* The reply, null for again. */
NATIVE(jobject, connectionRequestOpWait)(ENV, jlong op) {
    weida_nats_message *out = NULL;
    int rc =
        weida_nats_connection_request_op_wait(PTR(const weida_nats_connection_request_op, op), 0, &out);
    return settled(env, rc) ? message_value(env, out) : NULL;
}

NATIVE(jlong, connectionRequestMany)(ENV, jlong c, jstring subject, jbyteArray payload,
                                     jlong window_ms, jlong max_responses) {
    char *s;
    if (!utf8_of(env, subject, &s))
        return 0;
    weida_nats_connection_request_many_op *out = NULL;
    struct held h = {0};
    int p = held_add(env, &h, payload);
    int rc = 0;
    if (!held_take(env, &h))
        goto out;
    rc = weida_nats_connection_request_many(PTR(const weida_nats_connection, c), s, h.data[p],
                                            (size_t)h.len[p], (uint64_t)window_ms,
                                            (uint64_t)max_responses, &out);
    held_release(env, &h);
    check(env, rc);
out:
    free(s);
    return rc >= 0 && out ? HANDLE(out) : 0;
}

/* The replies in arrival order, null for again. */
NATIVE(jobjectArray, connectionRequestManyOpWait)(ENV, jlong op) {
    weida_nats_replies *out = NULL;
    int rc = weida_nats_connection_request_many_op_wait(
        PTR(const weida_nats_connection_request_many_op, op), 0, &out);
    return settled(env, rc) ? replies_value(env, out) : NULL;
}

/* `<f>(c) -> op` for the operations that take nothing but the connection,
 * and their waits when they yield nothing: 1 once done, 0 for again. */
#define START0(js, f) \
    NATIVE(jlong, js)(ENV, jlong c) { \
        weida_nats_connection_##f##_op *out = NULL; \
        int rc = weida_nats_connection_##f(PTR(const weida_nats_connection, c), &out); \
        return check(env, rc) ? HANDLE(out) : 0; \
    }
#define WAIT0(js, f) \
    NATIVE(jint, js)(ENV, jlong op) { \
        int rc = weida_nats_connection_##f##_op_wait(PTR(const weida_nats_connection_##f##_op, op), 0); \
        return settled(env, rc) ? 1 : 0; \
    }

START0(connectionFlush, flush)
WAIT0(connectionFlushOpWait, flush)
START0(connectionClose, close)
WAIT0(connectionCloseOpWait, close)
START0(connectionLameDuckNotice, lame_duck_notice)
START0(connectionClosed, closed)

#undef START0
#undef WAIT0

/* 1 when the notice came, 0 when the connection ended first, -1 for
 * again. */
NATIVE(jint, connectionLameDuckNoticeOpWait)(ENV, jlong op) {
    int notified = 0;
    int rc = weida_nats_connection_lame_duck_notice_op_wait(
        PTR(const weida_nats_connection_lame_duck_notice_op, op), 0, &notified);
    if (!settled(env, rc))
        return -1;
    return notified == 1 ? 1 : 0;
}

/* The state the connection left to, null for again. */
NATIVE(jobject, connectionClosedOpWait)(ENV, jlong op) {
    weida_nats_state *out = NULL;
    int rc =
        weida_nats_connection_closed_op_wait(PTR(const weida_nats_connection_closed_op, op), 0, &out);
    return settled(env, rc) ? state_value(env, out) : NULL;
}

/* ---- headers to publish ---------------------------------------------- */

/* A block of the pairs `flat` (name, value, name, value), in order. */
NATIVE(jlong, headersNew)(ENV, jobjectArray flat) {
    char **pairs;
    jsize n;
    if (!utf8_array(env, flat, &pairs, &n))
        return 0;
    weida_nats_headers *h = NULL;
    int rc = weida_nats_headers_new(&h);
    for (jsize i = 0; rc >= 0 && i + 1 < n; i += 2)
        rc = weida_nats_headers_push(h, pairs[i], pairs[i + 1]);
    free_strings(pairs, n);
    if (!check(env, rc)) {
        weida_nats_headers_drop(h);
        return 0;
    }
    return HANDLE(h);
}

NATIVE(jlong, headersLen)(ENV, jlong h) {
    return u64_long(weida_nats_headers_len(PTR(const weida_nats_headers, h)));
}

/* ---- subscriptions --------------------------------------------------- */

/* 1 with the next message in out[0] (null once the subscription has ended
 * and every message was taken), 0 for again. */
NATIVE(jint, subscriptionNext)(ENV, jlong s, jobjectArray out) {
    weida_nats_message *m = NULL;
    int rc = weida_nats_subscription_next(PTR(const weida_nats_subscription, s), 0, &m);
    if (!settled(env, rc))
        return 0;
    jobject message = NULL;
    if (m) {
        message = message_value(env, m);
        if (!message)
            return 0;
    }
    (*env)->SetObjectArrayElement(env, out, 0, message);
    return 1;
}

/* 1 once done, 0 for again. */
NATIVE(jint, subscriptionUnsubscribe)(ENV, jlong s) {
    int rc = weida_nats_subscription_unsubscribe(PTR(const weida_nats_subscription, s), 0);
    return settled(env, rc) ? 1 : 0;
}

/* 1 once done, 0 for again. */
NATIVE(jint, subscriptionUnsubscribeAfter)(ENV, jlong s, jlong max_msgs) {
    int rc = weida_nats_subscription_unsubscribe_after(PTR(const weida_nats_subscription, s),
                                                       (uint64_t)max_msgs, 0);
    return settled(env, rc) ? 1 : 0;
}

NATIVE(jlong, subscriptionSid)(ENV, jlong s) {
    uint64_t out = 0;
    int rc = weida_nats_subscription_sid(PTR(const weida_nats_subscription, s), &out);
    return check(env, rc) ? u64_long(out) : -1;
}

NATIVE(jbyteArray, subscriptionSubject)(ENV, jlong s) {
    size_t len = 0;
    const char *t = weida_nats_subscription_subject(PTR(const weida_nats_subscription, s), &len);
    return bytes_of(env, (const uint8_t *)(t ? t : ""), t ? len : 0);
}

/* The queue group's octets, null for none. */
NATIVE(jbyteArray, subscriptionQueueGroup)(ENV, jlong s) {
    size_t len = 0;
    const char *t = weida_nats_subscription_queue_group(PTR(const weida_nats_subscription, s), &len);
    return t ? bytes_of(env, (const uint8_t *)t, len) : NULL;
}

NATIVE(jlong, subscriptionDropped)(ENV, jlong s) {
    uint64_t out = 0;
    int rc = weida_nats_subscription_dropped(PTR(const weida_nats_subscription, s), &out);
    return check(env, rc) ? u64_long(out) : -1;
}

/* The refusal that ended the subscription, null for none. */
NATIVE(jobject, subscriptionRefusal)(ENV, jlong s) {
    weida_nats_refusal *out = NULL;
    int rc = weida_nats_subscription_refusal(PTR(const weida_nats_subscription, s), &out);
    if (!check(env, rc) || rc == 0)
        return NULL;
    return refusal_value(env, out);
}

/* ---- refusals -------------------------------------------------------- */

/* 1 with the next refusal in out[0] (null once the connection has ended
 * and every refusal was taken), 0 for again. */
NATIVE(jint, refusalsNext)(ENV, jlong r, jobjectArray out) {
    weida_nats_refusal *taken = NULL;
    int rc = weida_nats_refusals_next(PTR(const weida_nats_refusals, r), 0, &taken);
    if (!settled(env, rc))
        return 0;
    jobject refusal = NULL;
    if (taken) {
        refusal = refusal_value(env, taken);
        if (!refusal)
            return 0;
    }
    (*env)->SetObjectArrayElement(env, out, 0, refusal);
    return 1;
}

NATIVE(jlong, refusalsLost)(ENV, jlong r) {
    uint64_t out = 0;
    int rc = weida_nats_refusals_lost(PTR(const weida_nats_refusals, r), &out);
    return check(env, rc) ? u64_long(out) : -1;
}

/* ---- the TLS terms --------------------------------------------------- */

/* The anchors in order: anchor i is the file paths[i] where that is not
 * null, else the PEM bytes pems[i]. `chain` and `key` null for no identity,
 * `server_name` null for none (the options' tls_server_name, else the
 * host). */
NATIVE(jlong, tlsClientNew)(ENV, jobjectArray pems, jobjectArray paths, jbyteArray chain,
                            jbyteArray key, jstring server_name, jboolean verify) {
    weida_nats_tls_client *b = NULL;
    int rc = weida_nats_tls_client_new(&b);
    if (!check(env, rc))
        return 0;
    jsize n = (*env)->GetArrayLength(env, paths);
    for (jsize i = 0; rc >= 0 && i < n; i++) {
        jstring path = (jstring)(*env)->GetObjectArrayElement(env, paths, i);
        if (PENDING())
            goto pending;
        if (path) {
            char *p;
            bool ok = utf8_of(env, path, &p);
            (*env)->DeleteLocalRef(env, path);
            if (!ok)
                goto pending;
            rc = weida_nats_tls_client_add_anchors_path(b, p);
            free(p);
            continue;
        }
        jbyteArray pem = (jbyteArray)(*env)->GetObjectArrayElement(env, pems, i);
        if (PENDING())
            goto pending;
        struct held h = {0};
        int k = held_add(env, &h, pem);
        if (!held_take(env, &h)) {
            (*env)->DeleteLocalRef(env, pem);
            goto pending;
        }
        rc = weida_nats_tls_client_add_anchors_pem(b, h.data[k], (size_t)h.len[k]);
        held_release(env, &h);
        (*env)->DeleteLocalRef(env, pem);
    }
    if (rc >= 0 && chain) {
        struct held h = {0};
        int c = held_add(env, &h, chain);
        int k = held_add(env, &h, key);
        if (!held_take(env, &h))
            goto pending;
        rc = weida_nats_tls_client_set_identity_pem(b, h.data[c], (size_t)h.len[c], h.data[k],
                                                    (size_t)h.len[k]);
        held_release(env, &h);
    }
    if (rc >= 0 && server_name) {
        char *s;
        if (!utf8_of(env, server_name, &s))
            goto pending;
        rc = weida_nats_tls_client_set_server_name(b, s);
        free(s);
    }
    if (rc >= 0)
        rc = weida_nats_tls_client_set_verify(b, verify ? WEIDA_NATS_TLS_VERIFY_PEER
                                                        : WEIDA_NATS_TLS_VERIFY_NONE);
    if (!check(env, rc)) {
        weida_nats_tls_client_drop(b);
        return 0;
    }
    return HANDLE(b);
pending:
    weida_nats_tls_client_drop(b);
    return 0;
}

/* ---- subjects -------------------------------------------------------- */

NATIVE(jboolean, subjectMatches)(ENV, jstring pattern, jstring subject) {
    char *p;
    if (!utf8_of(env, pattern, &p))
        return JNI_FALSE;
    char *s;
    if (!utf8_of(env, subject, &s)) {
        free(p);
        return JNI_FALSE;
    }
    int rc = weida_nats_subject_matches(p, s);
    free(p);
    free(s);
    return check(env, rc) && rc == 1;
}

/* `<f>(text)`: throws the rule `text` breaks. */
#define CHECK(js, f) \
    NATIVE(void, js)(ENV, jstring text) { \
        char *t; \
        if (!utf8_of(env, text, &t)) \
            return; \
        int rc = weida_nats_##f(t); \
        free(t); \
        check(env, rc); \
    }

CHECK(checkPublishSubject, check_publish_subject)
CHECK(checkSubscribeSubject, check_subscribe_subject)
CHECK(checkQueueGroup, check_queue_group)

#undef CHECK
