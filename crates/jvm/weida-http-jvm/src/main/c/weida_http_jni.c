/*
 * weida_http_jni.c: the JNI glue of weida-http for the JVM and Android
 * (docs/libraries/http-jvm.md). Every static native method of
 * net.doodleshnookie.weida.http.Native is one function here, over one or a
 * few functions of weida_http.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida_http:
 * glue.h includes the loader stub weida_http_dyn.h, and every weida_http_
 * call goes through the table `load` fills from libweida_http or
 * libweida_full.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_HTTP_EAGAIN is returned, not
 * thrown: a native returning a handle returns 0, one returning an object
 * null, one returning whether it is done false, one returning a port -1,
 * and bodyReaderChunk 0. Any other failure throws an HttpException built
 * from the thread-local record (docs/c/README.md R9), read in the same
 * native call that failed.
 *
 * What a call hands out and the package only reads (a chunk, a received
 * field list, a parsed URL, a bound address) is copied into Java values in
 * the same call and dropped, as primitives, strings, byte arrays and
 * Object[] pairs, so the glue makes no object of the package's but its
 * exception. A value the caller builds (fields, limits, TLS terms, options)
 * is built by one call from its fields and dropped by the Java layer
 * through its kind once the call that needs it returned. An exchange's
 * responder is taken, used and dropped inside the one call that answers:
 * the op holds what it answers with.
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

/* What bodyReaderChunk answers (Body.java). */
#define CHUNK_AGAIN 0
#define CHUNK_TAKEN 1
#define CHUNK_END 2

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass object_class;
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
 * initializes HttpException, so its static initializer needs nothing of
 * the library. */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    if (!string_class)
        return false;
    object_class = global_class(env, "java/lang/Object");
    if (!object_class)
        return false;
    exception_class = global_class(env, "net/doodleshnookie/weida/http/HttpException");
    if (!exception_class)
        return false;
    /* (int errno, String message, String condition, int osCode, int reason, long max) */
    exception_init = (*env)->GetMethodID(env, exception_class, "<init>",
                                         "(ILjava/lang/String;Ljava/lang/String;IIJ)V");
    return exception_init != NULL;
}

/* ---- errors ---- */

/* The record of the call that just failed is read only for the library's
 * own codes: the ABI's codes (EAGAIN to EPANIC) record nothing, and their
 * record would show an earlier failure of this thread. */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *condition = NULL;
    int os_code = 0, reason = -1;
    int64_t max = -1;
    if (!message && record && code < ABI_EAGAIN) {
        message = weida_http_last_error_message();
        condition = weida_http_last_error_condition();
        os_code = weida_http_last_error_os_code();
        reason = weida_http_last_error_reason();
        max = weida_http_last_error_max();
    }
    if (!message)
        message = weida_http_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jcondition = cstring(env, condition);
    if (PENDING())
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage,
                                  jcondition, (jint)os_code, (jint)reason, (jlong)max);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- values out ---- */

/* string_of of a text that may be NULL, as the empty string. */
static jstring text_of(JNIEnv *env, const char *text, size_t len) {
    return string_of(env, text ? text : "", text ? len : 0);
}

/* Sets element `i` of `array` to `value` and drops the local reference;
 * false with an exception pending when `value` is NULL. */
static bool put(JNIEnv *env, jobjectArray array, jsize i, jobject value) {
    if (!value)
        return false;
    (*env)->SetObjectArrayElement(env, array, i, value);
    (*env)->DeleteLocalRef(env, value);
    return !PENDING();
}

/* Copies a received field list into an Object[] of name, value, name,
 * value (String, byte[]) in the order the fields arrived, and drops it;
 * NULL with an exception pending. */
static jobjectArray field_list_value(JNIEnv *env, weida_http_field_list *l) {
    jobjectArray out = NULL;
    size_t n = weida_http_field_list_len(l);
    if (n > (size_t)(INT32_MAX / 2)) {
        throw_oom(env);
        goto done;
    }
    out = (*env)->NewObjectArray(env, (jsize)(2 * n), object_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    for (size_t i = 0; i < n; i++) {
        size_t name_len = 0, value_len = 0;
        const char *name = weida_http_field_list_name_at(l, i, &name_len);
        if (!put(env, out, (jsize)(2 * i), text_of(env, name, name_len)))
            goto fail;
        const uint8_t *value = weida_http_field_list_value_at(l, i, &value_len);
        if (!put(env, out, (jsize)(2 * i + 1), bytes_of(env, value, value ? value_len : 0)))
            goto fail;
    }
    goto done;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
done:
    weida_http_field_list_drop(l);
    return out;
}

/* Copies a chunk into a byte[] and drops it; NULL with an exception
 * pending. */
static jbyteArray chunk_value(JNIEnv *env, weida_http_chunk *c) {
    size_t len = 0;
    const uint8_t *data = weida_http_chunk_data(c, &len);
    jbyteArray out = bytes_of(env, data, data ? len : 0);
    weida_http_chunk_drop(c);
    return out;
}

/* ---- the library, its codes and constants ---- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_http_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_http_strerror(code));
}

#define CONSTANT(c) {"WEIDA_HTTP_" #c, (int64_t)(WEIDA_HTTP_##c)},

/* Every constant of weida_http.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(EIO) CONSTANT(ERUNTIME) CONSTANT(EDECODE) CONSTANT(EENCODE) CONSTANT(ETLS)
    CONSTANT(ETIMEOUT) CONSTANT(EPROTOCOL) CONSTANT(ERESET) CONSTANT(EGOING_AWAY)
    CONSTANT(ECONNECTION_CLOSED) CONSTANT(ETOO_LARGE) CONSTANT(EUNSUPPORTED)
    CONSTANT(ECONFIGURATION) CONSTANT(EINVALID_URL) CONSTANT(EAGAIN) CONSTANT(EINTR)
    CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN)
    CONSTANT(TLS_VERIFY_PEER) CONSTANT(TLS_VERIFY_NONE) CONSTANT(CLIENT_AUTH_NONE)
    CONSTANT(CLIENT_AUTH_OPTIONAL) CONSTANT(CLIENT_AUTH_REQUIRED) CONSTANT(PROTOCOL_AUTO)
    CONSTANT(PROTOCOL_HTTP1) CONSTANT(PROTOCOL_HTTP2) CONSTANT(PROTOCOL_HTTP3)
    CONSTANT(VERSION_HTTP11) CONSTANT(VERSION_HTTP2) CONSTANT(VERSION_HTTP3)
    CONSTANT(SCHEME_HTTP) CONSTANT(SCHEME_HTTPS) CONSTANT(STATUS_OK) CONSTANT(STATUS_NO_CONTENT)
    CONSTANT(STATUS_BAD_REQUEST) CONSTANT(STATUS_NOT_FOUND) CONSTANT(STATUS_INTERNAL_SERVER_ERROR)
    CONSTANT(STATUS_NOT_IMPLEMENTED) CONSTANT(DEFAULT_MAX_HEAD_BYTES) CONSTANT(DEFAULT_MAX_FIELDS)
    CONSTANT(DEFAULT_MAX_CHUNK_LINE) CONSTANT(DEFAULT_MAX_FRAME_SIZE)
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
        if (!put(env, out, (jsize)i, cstring(env, CONSTANTS[i].name)))
            return NULL;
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

/* ---- statuses and URLs ---- */

/* `code` is 0 to 65535 (Status.java checks it first). */
#define STATUS_IS(name, f) \
    NATIVE(jboolean, name)(ENV, jint code) { \
        int rc = weida_http_status_is_##f((uint16_t)code); \
        return check(env, rc) && rc == 1; \
    }
STATUS_IS(statusIsInformational, informational)
STATUS_IS(statusIsSuccess, success)
STATUS_IS(statusIsRedirection, redirection)

/* {host, pathAndQuery, authority}, the scheme in numbers[0] and the port
 * in numbers[1]; the parsed URL is dropped. */
NATIVE(jobjectArray, urlParse)(ENV, jstring input, jintArray numbers) {
    char *text;
    if (!utf8_of(env, input, &text))
        return NULL;
    weida_http_url *u = NULL;
    int rc = weida_http_url_parse(text, &u);
    free(text);
    if (!check(env, rc))
        return NULL;
    size_t len = 0;
    jint ints[2];
    ints[0] = (jint)weida_http_url_scheme(u);
    ints[1] = (jint)weida_http_url_port(u);
    jobjectArray out = (*env)->NewObjectArray(env, 3, string_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    const char *s = weida_http_url_host(u, &len);
    if (!put(env, out, 0, text_of(env, s, len)))
        goto fail;
    s = weida_http_url_path_and_query(u, &len);
    if (!put(env, out, 1, text_of(env, s, len)))
        goto fail;
    s = weida_http_url_authority(u, &len);
    if (!put(env, out, 2, text_of(env, s, len)))
        goto fail;
    (*env)->SetIntArrayRegion(env, numbers, 0, 2, ints);
    goto done;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
done:
    weida_http_url_drop(u);
    return out;
}

/* ---- fields ---- */

/* The library's verdict on one field, on a scratch list: EENCODE for a
 * name that is not a token or a value the wire cannot carry. */
NATIVE(void, fieldsCheck)(ENV, jstring name, jbyteArray value) {
    weida_http_fields *f = NULL;
    int rc = weida_http_fields_new(&f);
    if (!check(env, rc))
        return;
    char *n;
    if (!utf8_of(env, name, &n))
        goto out;
    struct held h = {0};
    int v = held_add(env, &h, value);
    if (!held_take(env, &h)) {
        free(n);
        goto out;
    }
    rc = weida_http_fields_append(f, n, h.data[v], (size_t)h.len[v]);
    held_release(env, &h);
    free(n);
    check(env, rc);
out:
    weida_http_fields_drop(f);
}

/* A list of `names[i]`, `values[i]`, each appended sensitive where
 * `sensitive[i]`. */
NATIVE(jlong, fieldsBuild)(ENV, jobjectArray names, jobjectArray values, jbooleanArray sensitive) {
    weida_http_fields *f = NULL;
    int rc = weida_http_fields_new(&f);
    if (!check(env, rc))
        return 0;
    jsize n = (*env)->GetArrayLength(env, names);
    for (jsize i = 0; i < n; i++) {
        jboolean secret = JNI_FALSE;
        (*env)->GetBooleanArrayRegion(env, sensitive, i, 1, &secret);
        jstring name = (jstring)(*env)->GetObjectArrayElement(env, names, i);
        if (PENDING())
            goto fail;
        char *cname;
        bool ok = utf8_of(env, name, &cname);
        if (name)
            (*env)->DeleteLocalRef(env, name);
        if (!ok)
            goto fail;
        jbyteArray value = (jbyteArray)(*env)->GetObjectArrayElement(env, values, i);
        if (PENDING()) {
            free(cname);
            goto fail;
        }
        struct held h = {0};
        int v = held_add(env, &h, value);
        if (!held_take(env, &h)) {
            free(cname);
            if (value)
                (*env)->DeleteLocalRef(env, value);
            goto fail;
        }
        if (secret)
            rc = weida_http_fields_append_sensitive(f, cname, h.data[v], (size_t)h.len[v]);
        else
            rc = weida_http_fields_append(f, cname, h.data[v], (size_t)h.len[v]);
        held_release(env, &h);
        if (value)
            (*env)->DeleteLocalRef(env, value);
        free(cname);
        if (!check(env, rc))
            goto fail;
    }
    return HANDLE(f);
fail:
    weida_http_fields_drop(f);
    return 0;
}

/* ---- limits, TLS and options ---- */

/* The four limits of Limits.java, -1 for the library's default each. */
NATIVE(jlong, limitsNew)(ENV, jlongArray values) {
    jlong v[4];
    (*env)->GetLongArrayRegion(env, values, 0, 4, v);
    if (PENDING())
        return 0;
    weida_http_limits *l = NULL;
    int rc = weida_http_limits_new(&l);
    if (rc >= 0 && v[0] >= 0)
        rc = weida_http_limits_set_max_head_bytes(l, (uint64_t)v[0]);
    if (rc >= 0 && v[1] >= 0)
        rc = weida_http_limits_set_max_fields(l, (uint64_t)v[1]);
    if (rc >= 0 && v[2] >= 0)
        rc = weida_http_limits_set_max_chunk_line(l, (uint64_t)v[2]);
    if (rc >= 0 && v[3] >= 0)
        rc = weida_http_limits_set_max_frame_size(l, (uint32_t)v[3]);
    if (!check(env, rc)) {
        weida_http_limits_drop(l);
        return 0;
    }
    return HANDLE(l);
}

/* The anchors in order: anchor i is the file paths[i] where that is not
 * null, else the PEM bytes pems[i]. `chain` and `key` null for no
 * identity. */
NATIVE(jlong, tlsClientNew)(ENV, jobjectArray pems, jobjectArray paths, jbyteArray chain,
                            jbyteArray key, jboolean verify) {
    weida_http_tls_client *b = NULL;
    int rc = weida_http_tls_client_new(&b);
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
            rc = weida_http_tls_client_add_anchors_path(b, p);
            free(p);
            continue;
        }
        jbyteArray pem = (jbyteArray)(*env)->GetObjectArrayElement(env, pems, i);
        if (PENDING())
            goto pending;
        struct held h = {0};
        int k = held_add(env, &h, pem);
        if (!held_take(env, &h)) {
            if (pem)
                (*env)->DeleteLocalRef(env, pem);
            goto pending;
        }
        rc = weida_http_tls_client_add_anchors_pem(b, h.data[k], (size_t)h.len[k]);
        held_release(env, &h);
        if (pem)
            (*env)->DeleteLocalRef(env, pem);
    }
    if (rc >= 0 && chain) {
        struct held h = {0};
        int c = held_add(env, &h, chain);
        int k = held_add(env, &h, key);
        if (!held_take(env, &h))
            goto pending;
        rc = weida_http_tls_client_set_identity_pem(b, h.data[c], (size_t)h.len[c], h.data[k],
                                                    (size_t)h.len[k]);
        held_release(env, &h);
    }
    if (rc >= 0)
        rc = weida_http_tls_client_set_verify(b, verify ? WEIDA_HTTP_TLS_VERIFY_PEER
                                                        : WEIDA_HTTP_TLS_VERIFY_NONE);
    if (!check(env, rc))
        goto pending;
    return HANDLE(b);
pending:
    weida_http_tls_client_drop(b);
    return 0;
}

/* The identity as PEM, the client anchors as PEM texts, a
 * WEIDA_HTTP_CLIENT_AUTH_* constant. */
NATIVE(jlong, tlsServerNew)(ENV, jbyteArray chain, jbyteArray key, jobjectArray client_ca,
                            jint client_auth) {
    weida_http_tls_server *b = NULL;
    int rc = weida_http_tls_server_new(&b);
    if (!check(env, rc))
        return 0;
    struct held id = {0};
    int c = held_add(env, &id, chain);
    int k = held_add(env, &id, key);
    if (!held_take(env, &id))
        goto pending;
    rc = weida_http_tls_server_set_identity_pem(b, id.data[c], (size_t)id.len[c], id.data[k],
                                                (size_t)id.len[k]);
    held_release(env, &id);
    jsize n = (*env)->GetArrayLength(env, client_ca);
    for (jsize i = 0; rc >= 0 && i < n; i++) {
        jbyteArray pem = (jbyteArray)(*env)->GetObjectArrayElement(env, client_ca, i);
        if (PENDING())
            goto pending;
        struct held h = {0};
        int a = held_add(env, &h, pem);
        if (!held_take(env, &h)) {
            if (pem)
                (*env)->DeleteLocalRef(env, pem);
            goto pending;
        }
        rc = weida_http_tls_server_add_client_anchors_pem(b, h.data[a], (size_t)h.len[a]);
        held_release(env, &h);
        if (pem)
            (*env)->DeleteLocalRef(env, pem);
    }
    if (rc >= 0)
        rc = weida_http_tls_server_set_client_auth(b, client_auth);
    if (!check(env, rc))
        goto pending;
    return HANDLE(b);
pending:
    weida_http_tls_server_drop(b);
    return 0;
}

/* `tls` and `limits` 0 for none, `protocol` -1 for the default; `values`
 * the connect and idle timeouts in milliseconds, the idle connections per
 * origin, the resolved addresses, the stream and the connection window,
 * -1 for the library's default each. Setting the TLS terms builds them. */
NATIVE(jlong, clientOptionsNew)(ENV, jlong tls, jint protocol, jlongArray values, jlong limits) {
    jlong v[6];
    (*env)->GetLongArrayRegion(env, values, 0, 6, v);
    if (PENDING())
        return 0;
    weida_http_client_options *o = NULL;
    int rc = weida_http_client_options_new(&o);
    if (rc >= 0 && tls)
        rc = weida_http_client_options_set_tls(o, PTR(const weida_http_tls_client, tls));
    if (rc >= 0 && protocol >= 0)
        rc = weida_http_client_options_set_protocol(o, protocol);
    if (rc >= 0 && v[0] >= 0)
        rc = weida_http_client_options_set_connect_timeout_ms(o, (uint64_t)v[0]);
    if (rc >= 0 && v[1] >= 0)
        rc = weida_http_client_options_set_idle_timeout_ms(o, (uint64_t)v[1]);
    if (rc >= 0 && v[2] >= 0)
        rc = weida_http_client_options_set_max_idle_per_origin(o, (uint64_t)v[2]);
    if (rc >= 0 && v[3] >= 0)
        rc = weida_http_client_options_set_max_resolved_addresses(o, (uint64_t)v[3]);
    if (rc >= 0 && v[4] >= 0)
        rc = weida_http_client_options_set_stream_window(o, (uint32_t)v[4]);
    if (rc >= 0 && v[5] >= 0)
        rc = weida_http_client_options_set_connection_window(o, (uint32_t)v[5]);
    if (rc >= 0 && limits)
        rc = weida_http_client_options_set_limits(o, PTR(const weida_http_limits, limits));
    if (!check(env, rc)) {
        weida_http_client_options_drop(o);
        return 0;
    }
    return HANDLE(o);
}

NATIVE(void, clientOptionsValidate)(ENV, jlong o) {
    int rc = weida_http_client_options_validate(PTR(const weida_http_client_options, o));
    check(env, rc);
}

/* `limits` 0 for none; `values` the connections, the accept queue, the
 * concurrent streams, the header, idle and close timeouts in milliseconds,
 * the stream and the connection window, -1 for the library's default
 * each. */
NATIVE(jlong, serverOptionsNew)(ENV, jlongArray values, jlong limits) {
    jlong v[8];
    (*env)->GetLongArrayRegion(env, values, 0, 8, v);
    if (PENDING())
        return 0;
    weida_http_server_options *o = NULL;
    int rc = weida_http_server_options_new(&o);
    if (rc >= 0 && v[0] >= 0)
        rc = weida_http_server_options_set_max_connections(o, (uint64_t)v[0]);
    if (rc >= 0 && v[1] >= 0)
        rc = weida_http_server_options_set_accept_queue(o, (uint64_t)v[1]);
    if (rc >= 0 && v[2] >= 0)
        rc = weida_http_server_options_set_max_concurrent_streams(o, (uint32_t)v[2]);
    if (rc >= 0 && v[3] >= 0)
        rc = weida_http_server_options_set_header_timeout_ms(o, (uint64_t)v[3]);
    if (rc >= 0 && v[4] >= 0)
        rc = weida_http_server_options_set_idle_timeout_ms(o, (uint64_t)v[4]);
    if (rc >= 0 && v[5] >= 0)
        rc = weida_http_server_options_set_close_timeout_ms(o, (uint64_t)v[5]);
    if (rc >= 0 && v[6] >= 0)
        rc = weida_http_server_options_set_stream_window(o, (uint32_t)v[6]);
    if (rc >= 0 && v[7] >= 0)
        rc = weida_http_server_options_set_connection_window(o, (uint32_t)v[7]);
    if (rc >= 0 && limits)
        rc = weida_http_server_options_set_limits(o, PTR(const weida_http_limits, limits));
    if (!check(env, rc)) {
        weida_http_server_options_drop(o);
        return 0;
    }
    return HANDLE(o);
}

NATIVE(void, serverOptionsValidate)(ENV, jlong o) {
    int rc = weida_http_server_options_validate(PTR(const weida_http_server_options, o));
    check(env, rc);
}

/* ---- context ---- */

NATIVE(jlong, contextOwned)(ENV, jlong threads) {
    weida_http_context *out = NULL;
    int rc = weida_http_context_owned((uint64_t)threads, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- the client ---- */

/* `options` 0 for the defaults. */
NATIVE(jlong, clientNew)(ENV, jlong ctx, jlong options) {
    weida_http_client *out = NULL;
    int rc = weida_http_client_new(PTR(const weida_http_context, ctx),
                                   PTR(const weida_http_client_options, options), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* `fields` 0 for none, `body` null for none. */
NATIVE(jlong, clientRequest)(ENV, jlong c, jstring method, jstring url, jlong fields,
                             jbyteArray body) {
    char *m = NULL, *u = NULL;
    jlong result = 0;
    if (!utf8_of(env, method, &m) || !utf8_of(env, url, &u))
        goto out;
    struct held h = {0};
    int b = held_add(env, &h, body);
    if (!held_take(env, &h))
        goto out;
    weida_http_client_request_op *op = NULL;
    int rc = weida_http_client_request(PTR(const weida_http_client, c), m, u,
                                       PTR(const weida_http_fields, fields), h.data[b],
                                       (size_t)h.len[b], &op);
    held_release(env, &h);
    if (check(env, rc))
        result = HANDLE(op);
out:
    free(m);
    free(u);
    return result;
}

/* The response, 0 for again. */
NATIVE(jlong, clientRequestOpWait)(ENV, jlong op) {
    weida_http_response *out = NULL;
    int rc = weida_http_client_request_op_wait(PTR(const weida_http_client_request_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* `fields` 0 for none. */
NATIVE(jlong, clientOpen)(ENV, jlong c, jstring method, jstring url, jlong fields) {
    char *m = NULL, *u = NULL;
    jlong result = 0;
    if (!utf8_of(env, method, &m) || !utf8_of(env, url, &u))
        goto out;
    weida_http_client_open_op *op = NULL;
    int rc = weida_http_client_open(PTR(const weida_http_client, c), m, u,
                                    PTR(const weida_http_fields, fields), &op);
    if (check(env, rc))
        result = HANDLE(op);
out:
    free(m);
    free(u);
    return result;
}

/* The open request, 0 for again. */
NATIVE(jlong, clientOpenOpWait)(ENV, jlong op) {
    weida_http_open_request *out = NULL;
    int rc = weida_http_client_open_op_wait(PTR(const weida_http_client_open_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* ---- requests whose body the caller writes ---- */

NATIVE(jlong, openRequestWrite)(ENV, jlong o, jbyteArray data) {
    struct held h = {0};
    int d = held_add(env, &h, data);
    if (!held_take(env, &h))
        return 0;
    weida_http_open_request_write_op *out = NULL;
    int rc = weida_http_open_request_write(PTR(const weida_http_open_request, o), h.data[d],
                                           (size_t)h.len[d], &out);
    held_release(env, &h);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Whether the write is done; false for again. */
NATIVE(jboolean, openRequestWriteOpWait)(ENV, jlong op) {
    int rc = weida_http_open_request_write_op_wait(PTR(const weida_http_open_request_write_op, op), 0);
    return settled(env, rc);
}

/* `trailers` 0 for none: _finish, else _finish_with_trailers. */
NATIVE(jlong, openRequestFinish)(ENV, jlong o, jlong trailers) {
    weida_http_open_request_finish_op *out = NULL;
    int rc;
    if (trailers)
        rc = weida_http_open_request_finish_with_trailers(
            PTR(const weida_http_open_request, o), PTR(const weida_http_fields, trailers), &out);
    else
        rc = weida_http_open_request_finish(PTR(const weida_http_open_request, o), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The response, 0 for again. */
NATIVE(jlong, openRequestFinishOpWait)(ENV, jlong op) {
    weida_http_response *out = NULL;
    int rc = weida_http_open_request_finish_op_wait(PTR(const weida_http_open_request_finish_op, op),
                                                    0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* ---- responses ---- */

NATIVE(jint, responseStatus)(ENV, jlong r) {
    return (jint)weida_http_response_status(PTR(const weida_http_response, r));
}

NATIVE(jint, responseVersion)(ENV, jlong r) {
    return (jint)weida_http_response_version(PTR(const weida_http_response, r));
}

NATIVE(jobjectArray, responseFields)(ENV, jlong r) {
    weida_http_field_list *out = NULL;
    int rc = weida_http_response_fields(PTR(const weida_http_response, r), &out);
    return check(env, rc) ? field_list_value(env, out) : NULL;
}

NATIVE(jlong, responseTakeBody)(ENV, jlong r) {
    weida_http_body_reader *out = NULL;
    int rc = weida_http_response_take_body(PTR(const weida_http_response, r), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- bodies that arrive ---- */

/* CHUNK_TAKEN with the chunk in out[0], CHUNK_END at the end of the body,
 * CHUNK_AGAIN for again. */
NATIVE(jint, bodyReaderChunk)(ENV, jlong r, jobjectArray out) {
    weida_http_chunk *chunk = NULL;
    int rc = weida_http_body_reader_chunk(PTR(const weida_http_body_reader, r), 0, &chunk);
    if (!settled(env, rc))
        return CHUNK_AGAIN;
    if (!chunk)
        return CHUNK_END;
    return put(env, out, 0, chunk_value(env, chunk)) ? CHUNK_TAKEN : CHUNK_AGAIN;
}

/* The declared length, -1 for none; one past Long.MAX_VALUE is that. */
NATIVE(jlong, bodyReaderContentLength)(ENV, jlong r) {
    uint64_t n = 0;
    int rc = weida_http_body_reader_content_length(PTR(const weida_http_body_reader, r), &n);
    if (!check(env, rc) || rc == 0)
        return -1;
    return n > (uint64_t)INT64_MAX ? (jlong)INT64_MAX : (jlong)n;
}

/* The trailers as field_list_value's pairs, null before the body ended. */
NATIVE(jobjectArray, bodyReaderTrailers)(ENV, jlong r) {
    weida_http_field_list *out = NULL;
    int rc = weida_http_body_reader_trailers(PTR(const weida_http_body_reader, r), &out);
    if (!check(env, rc) || rc == 0)
        return NULL;
    return field_list_value(env, out);
}

NATIVE(jlong, bodyReaderCollect)(ENV, jlong r, jlong max) {
    weida_http_body_reader_collect_op *out = NULL;
    int rc = weida_http_body_reader_collect(PTR(const weida_http_body_reader, r), (uint64_t)max, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The whole body, null for again. */
NATIVE(jbyteArray, bodyReaderCollectOpWait)(ENV, jlong op) {
    weida_http_chunk *out = NULL;
    int rc = weida_http_body_reader_collect_op_wait(PTR(const weida_http_body_reader_collect_op, op),
                                                    0, &out);
    if (!settled(env, rc))
        return NULL;
    return chunk_value(env, out);
}

/* ---- the server ---- */

/* `options` 0 for the defaults. */
NATIVE(jlong, serverNew)(ENV, jlong ctx, jlong options) {
    weida_http_server *out = NULL;
    int rc = weida_http_server_new(PTR(const weida_http_context, ctx),
                                   PTR(const weida_http_server_options, options), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The next exchange, 0 for again. */
NATIVE(jlong, serverAccept)(ENV, jlong s) {
    weida_http_exchange *out = NULL;
    int rc = weida_http_server_accept(PTR(const weida_http_server, s), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, serverBindTcp)(ENV, jlong s, jstring address) {
    char *a;
    if (!utf8_of(env, address, &a))
        return 0;
    weida_http_server_bind_tcp_op *out = NULL;
    int rc = weida_http_server_bind_tcp(PTR(const weida_http_server, s), a, &out);
    free(a);
    return check(env, rc) ? HANDLE(out) : 0;
}

#define BIND_SECURED(name, x) \
    NATIVE(jlong, name)(ENV, jlong s, jstring address, jlong tls) { \
        char *a; \
        if (!utf8_of(env, address, &a)) \
            return 0; \
        weida_http_server_bind_##x##_op *out = NULL; \
        int rc = weida_http_server_bind_##x(PTR(const weida_http_server, s), a, \
                                            PTR(const weida_http_tls_server, tls), &out); \
        free(a); \
        return check(env, rc) ? HANDLE(out) : 0; \
    }
BIND_SECURED(serverBindTls, tls)
BIND_SECURED(serverBindQuic, quic)

/* The port bound with the address text in address[0] (null where the
 * library gave none), -1 for again. */
#define BIND_WAIT(name, x) \
    NATIVE(jint, name)(ENV, jlong op, jobjectArray address) { \
        uint16_t port = 0; \
        weida_http_text *text = NULL; \
        int rc = weida_http_server_bind_##x##_op_wait( \
            PTR(const weida_http_server_bind_##x##_op, op), 0, &port, &text); \
        if (!settled(env, rc)) \
            return -1; \
        size_t len = 0; \
        const char *s = text ? weida_http_text_data(text, &len) : NULL; \
        jstring where = s ? string_of(env, s, len) : NULL; \
        weida_http_text_drop(text); \
        if (PENDING()) \
            return -1; \
        if (where) { \
            (*env)->SetObjectArrayElement(env, address, 0, where); \
            (*env)->DeleteLocalRef(env, where); \
        } \
        return (jint)port; \
    }
BIND_WAIT(serverBindTcpOpWait, tcp)
BIND_WAIT(serverBindTlsOpWait, tls)
BIND_WAIT(serverBindQuicOpWait, quic)

NATIVE(jlong, serverClose)(ENV, jlong s) {
    weida_http_server_close_op *out = NULL;
    int rc = weida_http_server_close(PTR(const weida_http_server, s), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Whether the close is done; false for again. */
NATIVE(jboolean, serverCloseOpWait)(ENV, jlong op) {
    int rc = weida_http_server_close_op_wait(PTR(const weida_http_server_close_op, op), 0);
    return settled(env, rc);
}

/* ---- exchanges ---- */

#define EXCHANGE_TEXT(name, x) \
    NATIVE(jstring, name)(ENV, jlong e) { \
        size_t len = 0; \
        const char *s = weida_http_exchange_##x(PTR(const weida_http_exchange, e), &len); \
        return text_of(env, s, len); \
    }
EXCHANGE_TEXT(exchangeMethod, method)
EXCHANGE_TEXT(exchangeAuthority, authority)
EXCHANGE_TEXT(exchangePath, path)
EXCHANGE_TEXT(exchangePeer, peer)

NATIVE(jint, exchangeScheme)(ENV, jlong e) {
    return (jint)weida_http_exchange_scheme(PTR(const weida_http_exchange, e));
}

NATIVE(jint, exchangeVersion)(ENV, jlong e) {
    return (jint)weida_http_exchange_version(PTR(const weida_http_exchange, e));
}

NATIVE(jobjectArray, exchangeFields)(ENV, jlong e) {
    weida_http_field_list *out = NULL;
    int rc = weida_http_exchange_fields(PTR(const weida_http_exchange, e), &out);
    return check(env, rc) ? field_list_value(env, out) : NULL;
}

NATIVE(jlong, exchangeTakeBody)(ENV, jlong e) {
    weida_http_body_reader *out = NULL;
    int rc = weida_http_exchange_take_body(PTR(const weida_http_exchange, e), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The exchange's responder, taken once: ECLOSED the second time. */
static weida_http_responder *responder_of(JNIEnv *env, jlong e) {
    weida_http_responder *r = NULL;
    int rc = weida_http_exchange_take_responder(PTR(const weida_http_exchange, e), &r);
    return check(env, rc) ? r : NULL;
}

/* Takes the responder and starts `respond`, dropping the responder (the op
 * holds what it answers with). `status` is 0 to 65535 (Exchange.java
 * checks it), `fields` 0 for none. */
NATIVE(jlong, exchangeRespond)(ENV, jlong e, jint status, jlong fields) {
    weida_http_responder *r = responder_of(env, e);
    if (!r)
        return 0;
    weida_http_responder_respond_op *out = NULL;
    int rc = weida_http_responder_respond(r, (uint16_t)status, PTR(const weida_http_fields, fields),
                                          &out);
    bool ok = check(env, rc);
    weida_http_responder_drop(r);
    return ok ? HANDLE(out) : 0;
}

/* As exchangeRespond, with `respond_bytes` and `body` (null for none). */
NATIVE(jlong, exchangeRespondBytes)(ENV, jlong e, jint status, jlong fields, jbyteArray body) {
    weida_http_responder *r = responder_of(env, e);
    if (!r)
        return 0;
    struct held h = {0};
    int b = held_add(env, &h, body);
    if (!held_take(env, &h)) {
        weida_http_responder_drop(r);
        return 0;
    }
    weida_http_responder_respond_bytes_op *out = NULL;
    int rc = weida_http_responder_respond_bytes(r, (uint16_t)status,
                                                PTR(const weida_http_fields, fields), h.data[b],
                                                (size_t)h.len[b], &out);
    held_release(env, &h);
    bool ok = check(env, rc);
    weida_http_responder_drop(r);
    return ok ? HANDLE(out) : 0;
}

/* The body writer, 0 for again. */
NATIVE(jlong, responderRespondOpWait)(ENV, jlong op) {
    weida_http_body_writer *out = NULL;
    int rc = weida_http_responder_respond_op_wait(PTR(const weida_http_responder_respond_op, op), 0,
                                                  &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* Whether the response reached the connection; false for again. */
NATIVE(jboolean, responderRespondBytesOpWait)(ENV, jlong op) {
    int rc = weida_http_responder_respond_bytes_op_wait(
        PTR(const weida_http_responder_respond_bytes_op, op), 0);
    return settled(env, rc);
}

/* ---- bodies that are sent ---- */

NATIVE(jlong, bodyWriterWrite)(ENV, jlong w, jbyteArray data) {
    struct held h = {0};
    int d = held_add(env, &h, data);
    if (!held_take(env, &h))
        return 0;
    weida_http_body_writer_write_op *out = NULL;
    int rc = weida_http_body_writer_write(PTR(const weida_http_body_writer, w), h.data[d],
                                          (size_t)h.len[d], &out);
    held_release(env, &h);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Whether the write is done; false for again. */
NATIVE(jboolean, bodyWriterWriteOpWait)(ENV, jlong op) {
    int rc = weida_http_body_writer_write_op_wait(PTR(const weida_http_body_writer_write_op, op), 0);
    return settled(env, rc);
}

/* `trailers` 0 for none: _finish, else _finish_with_trailers. */
NATIVE(jlong, bodyWriterFinish)(ENV, jlong w, jlong trailers) {
    weida_http_body_writer_finish_op *out = NULL;
    int rc;
    if (trailers)
        rc = weida_http_body_writer_finish_with_trailers(
            PTR(const weida_http_body_writer, w), PTR(const weida_http_fields, trailers), &out);
    else
        rc = weida_http_body_writer_finish(PTR(const weida_http_body_writer, w), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Whether the end of the body is done; false for again. */
NATIVE(jboolean, bodyWriterFinishOpWait)(ENV, jlong op) {
    int rc = weida_http_body_writer_finish_op_wait(PTR(const weida_http_body_writer_finish_op, op), 0);
    return settled(env, rc);
}
