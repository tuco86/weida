/*
 * The Node-API module over libweida_nats (docs/libraries/nats-js.md): one JS
 * function per weida_nats.h function the package uses, named camelCase
 * without the `weida_nats_` prefix.
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter. Any
 * other failure throws an instance of the class registered with
 * setErrorClass (NatsError), carrying the thread-local record read in the
 * same call (R9) and the kind of failure it is, the name of the Python
 * package's exception class (kind_name below).
 *
 * What a call hands out and the package only reads (a message, the replies
 * of a scatter-gather, the server's INFO, a state, a refusal) is copied out
 * into plain JS values at once and dropped. A subject, reply subject or queue
 * group goes in as a string or as bytes (the ABI takes UTF-8 only and refuses
 * other octets itself) and comes out as the exact octets. The handle wrapper,
 * the error object, the value conversions and the exports every addon has
 * are crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(t) \
    static void drop_##t(void *p) { weida_nats_##t##_drop(p); }
DROP(context)
DROP(connection)
DROP(connection_connect_op)
DROP(connection_publish_op)
DROP(connection_subscribe_op)
DROP(connection_request_op)
DROP(connection_request_many_op)
DROP(connection_flush_op)
DROP(connection_close_op)
DROP(connection_lame_duck_notice_op)
DROP(connection_closed_op)
DROP(connection_options)
DROP(headers)
DROP(nonce_queue)
DROP(nonce_request)
DROP(refusals)
DROP(subscription)
DROP(tls_client)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_NATS_##c: \
        return "WEIDA_NATS_" #c;
        NAME(EIO)
        NAME(ERUNTIME)
        NAME(EDECODE)
        NAME(EENCODE)
        NAME(EPROTOCOL)
        NAME(ESERVER)
        NAME(EAUTHENTICATION_REQUIRED)
        NAME(ENONCE_MISSING)
        NAME(ESIGNATURE)
        NAME(ETLS_REQUIRED)
        NAME(ETLS_UNSUPPORTED)
        NAME(ETLS)
        NAME(EPAYLOAD_TOO_LARGE)
        NAME(ECONTROL_LINE_TOO_LONG)
        NAME(EHEADERS_UNSUPPORTED)
        NAME(ENO_RESPONDERS)
        NAME(EREQUEST_TIMEOUT)
        NAME(ESTALE_CONNECTION)
        NAME(EHANDSHAKE_TIMEOUT)
        NAME(EWRITE_TIMEOUT)
        NAME(ECONNECTION_GONE)
        NAME(ETOO_MANY_SUBSCRIPTIONS)
        NAME(ETOO_MANY_PENDING_REQUESTS)
        NAME(EINVALID_SUBJECT)
        NAME(ECONFIGURATION)
        NAME(EAGAIN)
        NAME(EINTR)
        NAME(EINVAL)
        NAME(ECLOSED)
        NAME(EPANIC)
#undef NAME
    default:
        return NULL;
    }
}

/* What a failure is: the name of the Python package's exception class for
 * the code (weida_nats/_errors.py), the CamelCase of the constant's name for
 * the library's own codes; "NatsError" for a code this package does not
 * know. */
static const char *kind_name(int code) {
    switch (code) {
#define KIND(c, n) \
    case WEIDA_NATS_##c: \
        return n;
        KIND(EIO, "Io")
        KIND(ERUNTIME, "Runtime")
        KIND(EDECODE, "Decode")
        KIND(EENCODE, "Encode")
        KIND(EPROTOCOL, "Protocol")
        KIND(ESERVER, "Server")
        KIND(EAUTHENTICATION_REQUIRED, "AuthenticationRequired")
        KIND(ENONCE_MISSING, "NonceMissing")
        KIND(ESIGNATURE, "Signature")
        KIND(ETLS_REQUIRED, "TlsRequired")
        KIND(ETLS_UNSUPPORTED, "TlsUnsupported")
        KIND(ETLS, "Tls")
        KIND(EPAYLOAD_TOO_LARGE, "PayloadTooLarge")
        KIND(ECONTROL_LINE_TOO_LONG, "ControlLineTooLong")
        KIND(EHEADERS_UNSUPPORTED, "HeadersUnsupported")
        KIND(ENO_RESPONDERS, "NoResponders")
        KIND(EREQUEST_TIMEOUT, "RequestTimeout")
        KIND(ESTALE_CONNECTION, "StaleConnection")
        KIND(EHANDSHAKE_TIMEOUT, "HandshakeTimeout")
        KIND(EWRITE_TIMEOUT, "WriteTimeout")
        KIND(ECONNECTION_GONE, "ConnectionGone")
        KIND(ETOO_MANY_SUBSCRIPTIONS, "TooManySubscriptions")
        KIND(ETOO_MANY_PENDING_REQUESTS, "TooManyPendingRequests")
        KIND(EINVALID_SUBJECT, "InvalidSubject")
        KIND(ECONFIGURATION, "Configuration")
        /* The caller's own wait giving up is what a receive that ran out of
         * time means to its caller (Python's blocking next_msg). */
        KIND(EAGAIN, "RequestTimeout")
        KIND(EINTR, "Interrupted")
        KIND(EINVAL, "InvalidArgument")
        KIND(ECLOSED, "Closed")
        KIND(EPANIC, "Panic")
#undef KIND
    default:
        return "NatsError";
    }
}

/* A u64 as a number when it is a safe integer, else a BigInt. */
static napi_value u64_value(napi_env env, uint64_t n) {
    napi_value v;
    if (n <= 9007199254740991ULL)
        return js_int64(env, (int64_t)n);
    if (napi_create_bigint_uint64(env, n, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

/* The error of `code` with what its record said: `message`, `condition` (a
 * string or null), `max` (negative for none) and the OS error (0 for
 * none). */
static napi_value build(napi_env env, int code, napi_value message, napi_value condition, int64_t max,
                        int os_code) {
    struct field fields[] = {
        {"kind", js_string(env, kind_name(code), NAPI_AUTO_LENGTH)},
        {"condition", condition},
        {"max", max < 0 ? js_null(env) : u64_value(env, (uint64_t)max)},
        {"osCode", code == WEIDA_NATS_EIO && os_code != 0 ? js_int64(env, os_code) : js_null(env)},
    };
    return error_new(env, code, code_name(code), message, fields, sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_nats's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). The
 * ABI's own codes record nothing, so their record is not read: it would show
 * an earlier failure of this thread. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *condition = NULL;
    int64_t max = -1;
    int os_code = 0;
    if (record && code < ABI_EAGAIN) {
        message = weida_nats_last_error_message();
        condition = weida_nats_last_error_condition();
        max = weida_nats_last_error_max();
        os_code = weida_nats_last_error_os_code();
    }
    if (!message)
        message = weida_nats_strerror(code);
    return build(env, code, js_string(env, message, NAPI_AUTO_LENGTH),
                 js_string(env, condition, NAPI_AUTO_LENGTH), max, os_code);
}

/* `errorWith(code, message, condition, max, osCode)`: the error of a failure
 * recorded as these values (the Python package's `_errors.build`):
 * `condition` a string or null, `max` a non-negative integer or null. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(5);
    int32_t code = 0, os_code = 0;
    int64_t max = -1;
    napi_valuetype type;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    if (napi_typeof(env, argv[1], &type) != napi_ok || type != napi_string)
        return throw_type(env, "expected a message");
    napi_value condition = argv[2];
    if (napi_typeof(env, condition, &type) != napi_ok)
        return throw_napi(env);
    if (type == napi_undefined)
        condition = js_null(env);
    else if (type != napi_null && type != napi_string)
        return throw_type(env, "expected a condition or null");
    if (napi_typeof(env, argv[3], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_null && type != napi_undefined && !get_i64(env, argv[3], &max))
        return NULL;
    if (napi_typeof(env, argv[4], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_undefined && !get_i32(env, argv[4], &os_code))
        return NULL;
    return build(env, code < 0 ? -code : code, argv[1], condition, max, os_code);
}

/* ---- values in ---- */

/* A subject, reply subject or queue group: a string, or bytes (a Uint8Array)
 * passed as they are for the library to judge (it takes UTF-8 only). A
 * NUL-terminated copy the caller frees, or NULL with an error thrown. */
static char *get_subject(napi_env env, napi_value v) {
    napi_valuetype type;
    const uint8_t *data = NULL;
    size_t len = 0;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return NULL;
    }
    if (type == napi_string)
        return get_string(env, v);
    if (!get_bytes(env, v, &data, &len))
        return NULL;
    if (memchr(data, 0, len)) {
        throw_code(env, ABI_EINVAL);
        return NULL;
    }
    char *s = malloc(len + 1);
    if (!s) {
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    memcpy(s, data, len);
    s[len] = 0;
    return s;
}

/* A subject or null (R7 none) the caller frees; false with an error thrown. */
static bool get_optional_subject(napi_env env, napi_value v, char **out) {
    napi_valuetype type;
    *out = NULL;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined)
        return true;
    *out = get_subject(env, v);
    return *out != NULL;
}

/* A string or null (R7 none) the caller frees; false with an error thrown. */
static bool get_optional_string(napi_env env, napi_value v, char **out) {
    napi_valuetype type;
    *out = NULL;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined)
        return true;
    *out = get_string(env, v);
    return *out != NULL;
}

/* ---- values out ---- */

/* A new array of length `n`, filled with push. */
static napi_value new_array(napi_env env, size_t n) {
    napi_value arr;
    if (napi_create_array_with_length(env, n, &arr) != napi_ok)
        return throw_napi(env);
    return arr;
}

static bool push(napi_env env, napi_value arr, size_t i, napi_value v) {
    if (!v || napi_set_element(env, arr, (uint32_t)i, v) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return true;
}

/* Exact octets of a getter's result as a Uint8Array, null for NULL. */
static napi_value octets(napi_env env, const char *s, size_t len) {
    return s ? bytes_value(env, (const uint8_t *)s, len) : js_null(env);
}

/* A string getter's result (R7) as text, "" for NULL. */
static napi_value text_or_empty(napi_env env, const char *s, size_t len) {
    return js_string(env, s ? s : "", s ? len : 0);
}

/* Copies a message out into a plain object and drops it: `subject`,
 * `replyTo` and `payload` as bytes, `sid`, `headers` (an array of
 * `[name, value]` pairs in order, or null for a message with no block),
 * `status` (a number or null) and `isNoResponders`. */
static napi_value message_value(napi_env env, void *ptr) {
    weida_nats_message *m = ptr;
    napi_value obj = NULL, headers = NULL;
    weida_nats_header_block *block = NULL;
    size_t len = 0;
    uint64_t sid = 0;
    bool ok = napi_create_object(env, &obj) == napi_ok;
    const char *s = weida_nats_message_subject(m, &len);
    ok = ok && set(env, obj, "subject", bytes_value(env, (const uint8_t *)(s ? s : ""), s ? len : 0));
    int rc = weida_nats_message_sid(m, &sid);
    if (ok && rc < 0) {
        throw_rc(env, rc);
        ok = false;
    }
    ok = ok && set(env, obj, "sid", u64_value(env, sid));
    s = weida_nats_message_reply_to(m, &len);
    ok = ok && set(env, obj, "replyTo", octets(env, s, len));
    const uint8_t *p = weida_nats_message_payload(m, &len);
    ok = ok && set(env, obj, "payload", bytes_value(env, p, p ? len : 0));
    int status = weida_nats_message_status(m);
    ok = ok && set(env, obj, "status", status < 0 ? js_null(env) : js_int64(env, status));
    ok = ok && set(env, obj, "isNoResponders", js_bool(env, weida_nats_message_is_no_responders(m) == 1));
    int has = ok ? weida_nats_message_headers(m, &block) : 0;
    if (has == 1) {
        size_t n = weida_nats_header_block_len(block);
        headers = new_array(env, n);
        ok = headers != NULL;
        for (size_t i = 0; ok && i < n; i++) {
            size_t nlen = 0, vlen = 0;
            const char *name = weida_nats_header_block_name_at(block, i, &nlen);
            const char *value = weida_nats_header_block_value_at(block, i, &vlen);
            napi_value pair = new_array(env, 2);
            ok = pair && push(env, pair, 0, text_or_empty(env, name, nlen)) &&
                 push(env, pair, 1, text_or_empty(env, value, vlen)) && push(env, headers, i, pair);
        }
        weida_nats_header_block_drop(block);
    } else if (has < 0) {
        throw_rc(env, has);
        ok = false;
    } else {
        headers = js_null(env);
    }
    ok = ok && set(env, obj, "headers", headers);
    weida_nats_message_drop(m);
    return ok ? obj : NULL;
}

/* Copies the replies of a scatter-gather out into an array of messages, in
 * the order they arrived, and drops the list. */
static napi_value replies_value(napi_env env, void *ptr) {
    weida_nats_replies *r = ptr;
    size_t n = weida_nats_replies_len(r);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        weida_nats_message *m = NULL;
        int rc = weida_nats_replies_at(r, i, &m);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
        } else {
            ok = push(env, arr, i, message_value(env, m));
        }
    }
    weida_nats_replies_drop(r);
    return ok ? arr : NULL;
}

/* Copies the server's INFO out into a plain object and drops it. */
static napi_value info_value(napi_env env, weida_nats_info *i) {
    napi_value obj = NULL, urls = NULL;
    uint64_t port = 0;
    size_t len = 0;
    const char *s;
    bool ok = napi_create_object(env, &obj) == napi_ok;
    s = weida_nats_info_server_id(i, &len);
    ok = ok && set(env, obj, "serverId", js_string(env, s, len));
    s = weida_nats_info_server_name(i, &len);
    ok = ok && set(env, obj, "serverName", js_string(env, s, len));
    s = weida_nats_info_version(i, &len);
    ok = ok && set(env, obj, "version", js_string(env, s, len));
    ok = ok && set(env, obj, "proto", u64_value(env, weida_nats_info_proto(i)));
    s = weida_nats_info_host(i, &len);
    ok = ok && set(env, obj, "host", js_string(env, s, len));
    int has_port = weida_nats_info_port(i, &port);
    ok = ok && set(env, obj, "port", has_port == 1 ? u64_value(env, port) : js_null(env));
    ok = ok && set(env, obj, "maxPayload", u64_value(env, weida_nats_info_max_payload(i)));
    ok = ok && set(env, obj, "headers", js_bool(env, weida_nats_info_headers(i) == 1));
    ok = ok && set(env, obj, "authRequired", js_bool(env, weida_nats_info_auth_required(i) == 1));
    ok = ok && set(env, obj, "tlsRequired", js_bool(env, weida_nats_info_tls_required(i) == 1));
    ok = ok && set(env, obj, "tlsAvailable", js_bool(env, weida_nats_info_tls_available(i) == 1));
    ok = ok && set(env, obj, "tlsVerify", js_bool(env, weida_nats_info_tls_verify(i) == 1));
    s = weida_nats_info_nonce(i, &len);
    ok = ok && set(env, obj, "nonce", js_string(env, s, len));
    ok = ok && set(env, obj, "lameDuck", js_bool(env, weida_nats_info_lame_duck(i) == 1));
    size_t n = weida_nats_info_connect_url_count(i);
    urls = ok ? new_array(env, n) : NULL;
    ok = ok && urls;
    for (size_t k = 0; ok && k < n; k++) {
        s = weida_nats_info_connect_url_at(i, k, &len);
        ok = push(env, urls, k, text_or_empty(env, s, len));
    }
    ok = ok && set(env, obj, "connectUrls", urls);
    weida_nats_info_drop(i);
    return ok ? obj : NULL;
}

/* Copies a state out into `{ kind, message }` and drops it. */
static napi_value state_value(napi_env env, void *ptr) {
    weida_nats_state *s = ptr;
    napi_value obj = NULL;
    size_t len = 0;
    const char *message = weida_nats_state_message(s, &len);
    bool ok = napi_create_object(env, &obj) == napi_ok &&
              set(env, obj, "kind", js_int64(env, weida_nats_state_kind(s))) &&
              set(env, obj, "message", js_string(env, message, len));
    weida_nats_state_drop(s);
    return ok ? obj : NULL;
}

/* Copies a refusal out into `{ kind, subject, reason }` and drops it. */
static napi_value refusal_value(napi_env env, void *ptr) {
    weida_nats_refusal *r = ptr;
    napi_value obj = NULL;
    size_t slen = 0, rlen = 0;
    const char *subject = weida_nats_refusal_subject(r, &slen);
    const char *reason = weida_nats_refusal_reason(r, &rlen);
    bool ok = napi_create_object(env, &obj) == napi_ok &&
              set(env, obj, "kind", js_int64(env, weida_nats_refusal_kind(r))) &&
              set(env, obj, "subject", js_string(env, subject, slen)) &&
              set(env, obj, "reason", text_or_empty(env, reason, rlen));
    weida_nats_refusal_drop(r);
    return ok ? obj : NULL;
}

/* ---- function shapes ---- */

/* `<t>_new() -> handle` */
#define NEW0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        (void)info; \
        weida_nats_##t *out = NULL; \
        int rc = weida_nats_##t##_new(&out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t); \
    }

/* `<t>_<f>(h) -> undefined`: a call answering 0. */
#define CALL0(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_nats_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: an integer up to `max`. */
#define SET_U64(js, t, x, ctype, max) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        uint64_t v = 0; \
        if (!h || !get_u64(env, argv[1], max, &v)) \
            return NULL; \
        int rc = weida_nats_##t##_set_##x(h, (ctype)v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: an `int`, range-checked by C. */
#define SET_INT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        int32_t v = 0; \
        if (!h || !get_i32(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_nats_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, bool)` (R7 flags) */
#define SET_FLAG(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        int v = 0; \
        if (!h || !get_flag(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_nats_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, string)` */
#define TEXT_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        char *s = get_string(env, argv[1]); \
        if (!s) \
            return NULL; \
        int rc = weida_nats_##t##_##f(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, string | null)`: null is none (R7). */
#define SET_TEXT_OPT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        char *s = NULL; \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_optional_string(env, argv[1], &s)) \
            return NULL; \
        int rc = weida_nats_##t##_set_##x(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h) -> boolean`: a getter answering 1 or 0. */
#define BOOL_OUT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_nats_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_bool(env, rc == 1); \
    }

/* `<t>_<f>(h) -> number`: a u64 written to an out-parameter. */
#define U64_OUT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        uint64_t out = 0; \
        const weida_nats_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_nats_##t##_##f(h, &out); \
        return rc < 0 ? throw_rc(env, rc) : u64_value(env, out); \
    }

/* `<t>_fd(h) -> number` */
#define FD(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_nats_##t *p = live(env, argv[0], drop_##t); \
        int64_t fd = -1; \
        if (!p) \
            return NULL; \
        int rc = weida_nats_##t##_fd(p, &fd); \
        return rc < 0 ? throw_rc(env, rc) : js_int64(env, fd); \
    }

/* `<op>_wait(op) -> true | AGAIN` */
#define WAIT0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_nats_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        return outcome(env, weida_nats_##t##_wait(p, 0), NULL, NULL); \
    }

/* `<op>_wait(op) -> value | AGAIN`: the wait writes one out-parameter of
 * type `otype *`, which `value` turns into a JS value (and releases). */
#define WAIT1(js, t, otype, value) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        otype out = 0; \
        const weida_nats_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        int rc = weida_nats_##t##_wait(p, 0, &out); \
        return outcome(env, rc, value, &out); \
    }

/* ---- the functions ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_nats_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_nats_strerror(code), NAPI_AUTO_LENGTH);
}

/* the context */

static napi_value context_owned(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t threads = 0;
    weida_nats_context *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &threads))
        return NULL;
    int rc = weida_nats_context_owned(threads, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context);
}

/* the nonce queue */

static napi_value nonce_queue_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t bound = 0;
    weida_nats_nonce_queue *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &bound))
        return NULL;
    int rc = weida_nats_nonce_queue_new(bound, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_nonce_queue);
}

FD(nonce_queue_fd, nonce_queue)

/* `nonceQueueRecv(q) -> request | AGAIN` */
static napi_value nonce_queue_recv(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_nonce_request *out = NULL;
    const weida_nats_nonce_queue *q = live(env, argv[0], drop_nonce_queue);
    if (!q)
        return NULL;
    int rc = weida_nats_nonce_queue_recv(q, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_nonce_request);
}

/* `nonceRequestNonce(r) -> Uint8Array`: the octets INFO carried. */
static napi_value nonce_request_nonce(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_nats_nonce_request *r = live(env, argv[0], drop_nonce_request);
    if (!r)
        return NULL;
    const char *nonce = weida_nats_nonce_request_nonce(r, &len);
    return bytes_value(env, (const uint8_t *)(nonce ? nonce : ""), nonce ? len : 0);
}

/* `nonceRequestAnswer(r, signature, publicKey | null)` */
static napi_value nonce_request_answer(napi_env env, napi_callback_info info) {
    ARGS(3);
    char *key = NULL;
    const weida_nats_nonce_request *r = live(env, argv[0], drop_nonce_request);
    if (!r || !get_optional_string(env, argv[2], &key))
        return NULL;
    char *signature = get_string(env, argv[1]);
    if (!signature) {
        free(key);
        return NULL;
    }
    int rc = weida_nats_nonce_request_answer(r, signature, key);
    free(signature);
    free(key);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

CALL0(nonce_request_refuse, nonce_request, refuse)

/* connection options */

NEW0(connection_options_new, connection_options)
SET_TEXT_OPT(connection_options_set_name, connection_options, name)
SET_FLAG(connection_options_set_verbose, connection_options, verbose)
SET_FLAG(connection_options_set_pedantic, connection_options, pedantic)
SET_FLAG(connection_options_set_headers, connection_options, headers)
SET_FLAG(connection_options_set_no_responders, connection_options, no_responders)
SET_INT(connection_options_set_echo, connection_options, echo)
SET_FLAG(connection_options_set_require_tls, connection_options, require_tls)
SET_TEXT_OPT(connection_options_set_tls_server_name, connection_options, tls_server_name)
SET_U64(connection_options_set_ping_interval_ms, connection_options, ping_interval_ms, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_max_pings_out, connection_options, max_pings_out, uint32_t, UINT32_MAX)
TEXT_ARG(connection_options_set_inbox_prefix, connection_options, set_inbox_prefix)
SET_U64(connection_options_set_max_subscriptions, connection_options, max_subscriptions, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_max_pending_requests, connection_options, max_pending_requests,
        uint64_t, UINT64_MAX)
SET_U64(connection_options_set_subscription_queue, connection_options, subscription_queue, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_max_queued_bytes, connection_options, max_queued_bytes, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_outgoing_queue, connection_options, outgoing_queue, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_refusal_queue, connection_options, refusal_queue, uint64_t, UINT64_MAX)
SET_U64(connection_options_set_max_connect_urls, connection_options, max_connect_urls, uint32_t,
        UINT32_MAX)
SET_U64(connection_options_set_max_header_entries, connection_options, max_header_entries, uint32_t,
        UINT32_MAX)
SET_U64(connection_options_set_max_control_line, connection_options, max_control_line, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_max_inbound_control_line, connection_options,
        max_inbound_control_line, uint64_t, UINT64_MAX)
SET_U64(connection_options_set_max_info_line, connection_options, max_info_line, uint64_t, UINT64_MAX)
SET_U64(connection_options_set_max_inbound_payload, connection_options, max_inbound_payload,
        uint64_t, UINT64_MAX)
SET_U64(connection_options_set_handshake_timeout_ms, connection_options, handshake_timeout_ms,
        uint64_t, UINT64_MAX)
SET_U64(connection_options_set_write_timeout_ms, connection_options, write_timeout_ms, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_max_resolved_addresses, connection_options, max_resolved_addresses,
        uint64_t, UINT64_MAX)
TEXT_ARG(connection_options_set_credentials_token, connection_options, set_credentials_token)
CALL0(connection_options_set_credentials_nkey, connection_options, set_credentials_nkey)
CALL0(connection_options_validate, connection_options, validate)

/* `connectionOptionsSetCredentialsUserPassword(o, user, password)` */
static napi_value connection_options_set_credentials_user_password(napi_env env,
                                                                   napi_callback_info info) {
    ARGS(3);
    const weida_nats_connection_options *o = live(env, argv[0], drop_connection_options);
    if (!o)
        return NULL;
    char *user = get_string(env, argv[1]);
    if (!user)
        return NULL;
    char *password = get_string(env, argv[2]);
    if (!password) {
        free(user);
        return NULL;
    }
    int rc = weida_nats_connection_options_set_credentials_user_password(o, user, password);
    free(user);
    free(password);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `connectionOptionsSetCredentialsJwt(o, jwt, signedNonce)` */
static napi_value connection_options_set_credentials_jwt(napi_env env, napi_callback_info info) {
    ARGS(3);
    int signed_nonce = 0;
    const weida_nats_connection_options *o = live(env, argv[0], drop_connection_options);
    if (!o || !get_flag(env, argv[2], &signed_nonce))
        return NULL;
    char *jwt = get_string(env, argv[1]);
    if (!jwt)
        return NULL;
    int rc = weida_nats_connection_options_set_credentials_jwt(o, jwt, signed_nonce);
    free(jwt);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

static napi_value connection_options_credentials_kind(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_nats_connection_options *o = live(env, argv[0], drop_connection_options);
    if (!o)
        return NULL;
    int kind = weida_nats_connection_options_credentials_kind(o);
    return kind < 0 ? throw_rc(env, kind) : js_int64(env, kind);
}

/* connecting */

/* `connectionConnect(ctx, host, port, options, tls | null, nonce | null) ->
 * op`: weida_nats_connection_connect without terms, _connect_tls with
 * them. */
static napi_value connection_connect(napi_env env, napi_callback_info info) {
    ARGS(6);
    uint64_t port = 0;
    void *tls = NULL, *nonce = NULL;
    weida_nats_connection_connect_op *out = NULL;
    const weida_nats_context *ctx = live(env, argv[0], drop_context);
    if (!ctx || !get_u64(env, argv[2], UINT16_MAX, &port))
        return NULL;
    const weida_nats_connection_options *options = live(env, argv[3], drop_connection_options);
    if (!options || !optional(env, argv[4], drop_tls_client, &tls) ||
        !optional(env, argv[5], drop_nonce_queue, &nonce))
        return NULL;
    char *host = get_string(env, argv[1]);
    if (!host)
        return NULL;
    int rc = tls ? weida_nats_connection_connect_tls(ctx, host, (uint16_t)port, options, tls, nonce, &out)
                 : weida_nats_connection_connect(ctx, host, (uint16_t)port, options, nonce, &out);
    free(host);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_connect_op);
}

FD(connection_connect_op_fd, connection_connect_op)

static napi_value connection_of(napi_env env, void *out) {
    return wrap(env, *(weida_nats_connection **)out, drop_connection);
}

WAIT1(connection_connect_op_wait, connection_connect_op, weida_nats_connection *, connection_of)

/* the connection */

static napi_value connection_info(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_info *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_nats_connection_info(c, &out);
    return rc < 0 ? throw_rc(env, rc) : info_value(env, out);
}

static napi_value connection_refusals(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_refusals *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_nats_connection_refusals(c, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_refusals);
}

U64_OUT(connection_max_payload, connection, max_payload)
BOOL_OUT(connection_headers_supported, connection, headers_supported)
BOOL_OUT(connection_is_lame_duck, connection, is_lame_duck)

static napi_value connection_state(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_state *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_nats_connection_state(c, &out);
    return rc < 0 ? throw_rc(env, rc) : state_value(env, out);
}

/* operations */

/* `connectionPublishWith(c, subject, replyTo | null, headers | null, data)
 * -> op`: weida_nats_connection_publish_with, which with neither a reply
 * subject nor a block is weida_nats_connection_publish. */
static napi_value connection_publish_with(napi_env env, napi_callback_info info) {
    ARGS(5);
    char *reply_to = NULL;
    void *headers = NULL;
    const uint8_t *data = NULL;
    size_t len = 0;
    weida_nats_connection_publish_op *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c || !optional(env, argv[3], drop_headers, &headers) || !get_bytes(env, argv[4], &data, &len))
        return NULL;
    char *subject = get_subject(env, argv[1]);
    if (!subject)
        return NULL;
    if (!get_optional_subject(env, argv[2], &reply_to)) {
        free(subject);
        return NULL;
    }
    int rc = reply_to || headers
                 ? weida_nats_connection_publish_with(c, subject, reply_to, headers, data, len, &out)
                 : weida_nats_connection_publish(c, subject, data, len, &out);
    free(subject);
    free(reply_to);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_publish_op);
}

FD(connection_publish_op_fd, connection_publish_op)
WAIT0(connection_publish_op_wait, connection_publish_op)

/* `connectionSubscribe(c, subject, queueGroup | null) -> op` */
static napi_value connection_subscribe(napi_env env, napi_callback_info info) {
    ARGS(3);
    char *group = NULL;
    weida_nats_connection_subscribe_op *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    char *subject = get_subject(env, argv[1]);
    if (!subject)
        return NULL;
    if (!get_optional_subject(env, argv[2], &group)) {
        free(subject);
        return NULL;
    }
    int rc = group ? weida_nats_connection_subscribe_with_queue_group(c, subject, group, &out)
                   : weida_nats_connection_subscribe(c, subject, &out);
    free(subject);
    free(group);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_subscribe_op);
}

FD(connection_subscribe_op_fd, connection_subscribe_op)

static napi_value subscription_of(napi_env env, void *out) {
    return wrap(env, *(weida_nats_subscription **)out, drop_subscription);
}

WAIT1(connection_subscribe_op_wait, connection_subscribe_op, weida_nats_subscription *,
      subscription_of)

/* `connectionRequest(c, subject, data, windowMs) -> op` */
static napi_value connection_request(napi_env env, napi_callback_info info) {
    ARGS(4);
    const uint8_t *data = NULL;
    size_t len = 0;
    uint64_t window = 0;
    weida_nats_connection_request_op *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c || !get_bytes(env, argv[2], &data, &len) || !get_u64(env, argv[3], UINT64_MAX, &window))
        return NULL;
    char *subject = get_subject(env, argv[1]);
    if (!subject)
        return NULL;
    int rc = weida_nats_connection_request(c, subject, data, len, window, &out);
    free(subject);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_request_op);
}

FD(connection_request_op_fd, connection_request_op)

static napi_value message_of(napi_env env, void *out) {
    return message_value(env, *(weida_nats_message **)out);
}

WAIT1(connection_request_op_wait, connection_request_op, weida_nats_message *, message_of)

/* `connectionRequestMany(c, subject, data, windowMs, maxResponses) -> op` */
static napi_value connection_request_many(napi_env env, napi_callback_info info) {
    ARGS(5);
    const uint8_t *data = NULL;
    size_t len = 0;
    uint64_t window = 0, most = 0;
    weida_nats_connection_request_many_op *out = NULL;
    const weida_nats_connection *c = live(env, argv[0], drop_connection);
    if (!c || !get_bytes(env, argv[2], &data, &len) || !get_u64(env, argv[3], UINT64_MAX, &window) ||
        !get_u64(env, argv[4], UINT64_MAX, &most))
        return NULL;
    char *subject = get_subject(env, argv[1]);
    if (!subject)
        return NULL;
    int rc = weida_nats_connection_request_many(c, subject, data, len, window, most, &out);
    free(subject);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_request_many_op);
}

FD(connection_request_many_op_fd, connection_request_many_op)

static napi_value replies_of(napi_env env, void *out) {
    return replies_value(env, *(weida_nats_replies **)out);
}

WAIT1(connection_request_many_op_wait, connection_request_many_op, weida_nats_replies *, replies_of)

/* `<f>(c) -> op` for the operations that take nothing but the connection. */
#define START0(js, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nats_connection_##f##_op *out = NULL; \
        const weida_nats_connection *c = live(env, argv[0], drop_connection); \
        if (!c) \
            return NULL; \
        int rc = weida_nats_connection_##f(c, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_##f##_op); \
    }

START0(connection_flush, flush)
FD(connection_flush_op_fd, connection_flush_op)
WAIT0(connection_flush_op_wait, connection_flush_op)

START0(connection_close, close)
FD(connection_close_op_fd, connection_close_op)
WAIT0(connection_close_op_wait, connection_close_op)

START0(connection_lame_duck_notice, lame_duck_notice)
FD(connection_lame_duck_notice_op_fd, connection_lame_duck_notice_op)

static napi_value notified_of(napi_env env, void *out) {
    return js_bool(env, *(int *)out == 1);
}

WAIT1(connection_lame_duck_notice_op_wait, connection_lame_duck_notice_op, int, notified_of)

START0(connection_closed, closed)
FD(connection_closed_op_fd, connection_closed_op)

static napi_value state_of(napi_env env, void *out) {
    return state_value(env, *(weida_nats_state **)out);
}

WAIT1(connection_closed_op_wait, connection_closed_op, weida_nats_state *, state_of)

/* headers to publish */

NEW0(headers_new, headers)

/* `headersPush(h, name, value)` */
static napi_value headers_push(napi_env env, napi_callback_info info) {
    ARGS(3);
    const weida_nats_headers *h = live(env, argv[0], drop_headers);
    if (!h)
        return NULL;
    char *name = get_string(env, argv[1]);
    if (!name)
        return NULL;
    char *value = get_string(env, argv[2]);
    if (!value) {
        free(name);
        return NULL;
    }
    int rc = weida_nats_headers_push(h, name, value);
    free(name);
    free(value);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

static napi_value headers_len(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_nats_headers *h = live(env, argv[0], drop_headers);
    if (!h)
        return NULL;
    return u64_value(env, weida_nats_headers_len(h));
}

/* subscriptions */

FD(subscription_fd, subscription)

/* `subscriptionNext(s) -> message | null | AGAIN`: null once the
 * subscription has ended and every message was taken. */
static napi_value subscription_next(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_message *out = NULL;
    const weida_nats_subscription *s = live(env, argv[0], drop_subscription);
    if (!s)
        return NULL;
    int rc = weida_nats_subscription_next(s, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return out ? message_value(env, out) : js_null(env);
}

/* `subscriptionUnsubscribe(s, maxMsgs | null) -> true | AGAIN`:
 * _unsubscribe_after with a count, _unsubscribe without. */
static napi_value subscription_unsubscribe(napi_env env, napi_callback_info info) {
    ARGS(2);
    uint64_t max = 0;
    napi_valuetype type;
    const weida_nats_subscription *s = live(env, argv[0], drop_subscription);
    if (!s)
        return NULL;
    if (napi_typeof(env, argv[1], &type) != napi_ok)
        return throw_napi(env);
    if (type == napi_null || type == napi_undefined) {
        int rc = weida_nats_subscription_unsubscribe(s, 0);
        return outcome(env, rc, NULL, NULL);
    }
    if (!get_u64(env, argv[1], UINT64_MAX, &max))
        return NULL;
    int rc = weida_nats_subscription_unsubscribe_after(s, max, 0);
    return outcome(env, rc, NULL, NULL);
}

U64_OUT(subscription_sid, subscription, sid)
U64_OUT(subscription_dropped, subscription, dropped)

static napi_value subscription_subject(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_nats_subscription *s = live(env, argv[0], drop_subscription);
    if (!s)
        return NULL;
    const char *subject = weida_nats_subscription_subject(s, &len);
    return bytes_value(env, (const uint8_t *)(subject ? subject : ""), subject ? len : 0);
}

static napi_value subscription_queue_group(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_nats_subscription *s = live(env, argv[0], drop_subscription);
    if (!s)
        return NULL;
    const char *group = weida_nats_subscription_queue_group(s, &len);
    return octets(env, group, len);
}

/* `subscriptionRefusal(s) -> refusal | null` */
static napi_value subscription_refusal(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_refusal *out = NULL;
    const weida_nats_subscription *s = live(env, argv[0], drop_subscription);
    if (!s)
        return NULL;
    int rc = weida_nats_subscription_refusal(s, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return rc == 1 ? refusal_value(env, out) : js_null(env);
}

/* refusals */

FD(refusals_fd, refusals)

/* `refusalsNext(r) -> refusal | null | AGAIN`: null once the connection has
 * ended and every refusal was taken. */
static napi_value refusals_next(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nats_refusal *out = NULL;
    const weida_nats_refusals *r = live(env, argv[0], drop_refusals);
    if (!r)
        return NULL;
    int rc = weida_nats_refusals_next(r, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return out ? refusal_value(env, out) : js_null(env);
}

U64_OUT(refusals_lost, refusals, lost)

/* TLS */

NEW0(tls_client_new, tls_client)
TEXT_ARG(tls_client_add_anchors_path, tls_client, add_anchors_path)
TEXT_ARG(tls_client_set_server_name, tls_client, set_server_name)
SET_INT(tls_client_set_verify, tls_client, verify)

/* `tlsClientAddAnchorsPem(b, pem)` */
static napi_value tls_client_add_anchors_pem(napi_env env, napi_callback_info info) {
    ARGS(2);
    const uint8_t *pem = NULL;
    size_t len = 0;
    const weida_nats_tls_client *b = live(env, argv[0], drop_tls_client);
    if (!b || !get_bytes(env, argv[1], &pem, &len))
        return NULL;
    int rc = weida_nats_tls_client_add_anchors_pem(b, pem, len);
    return rc < 0 ? throw_rc(env, rc) : js_int64(env, rc);
}

/* `tlsClientSetIdentityPem(b, chain, key)` */
static napi_value tls_client_set_identity_pem(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *chain = NULL, *key = NULL;
    size_t chain_len = 0, key_len = 0;
    const weida_nats_tls_client *b = live(env, argv[0], drop_tls_client);
    if (!b || !get_bytes(env, argv[1], &chain, &chain_len) ||
        !get_bytes(env, argv[2], &key, &key_len))
        return NULL;
    int rc = weida_nats_tls_client_set_identity_pem(b, chain, chain_len, key, key_len);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* subjects */

/* `subjectMatches(pattern, subject) -> boolean` */
static napi_value subject_matches(napi_env env, napi_callback_info info) {
    ARGS(2);
    char *pattern = get_string(env, argv[0]);
    if (!pattern)
        return NULL;
    char *subject = get_string(env, argv[1]);
    if (!subject) {
        free(pattern);
        return NULL;
    }
    int rc = weida_nats_subject_matches(pattern, subject);
    free(pattern);
    free(subject);
    return rc < 0 ? throw_rc(env, rc) : js_bool(env, rc == 1);
}

/* `<f>(text)`: throws the rule `text` breaks. */
#define CHECK(js, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        char *s = get_string(env, argv[0]); \
        if (!s) \
            return NULL; \
        int rc = weida_nats_##f(s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

CHECK(check_publish_subject, check_publish_subject)
CHECK(check_subscribe_subject, check_subscribe_subject)
CHECK(check_queue_group, check_queue_group)

/* `CONSTANTS`: the constants of weida_nats.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_NATS_" #c, js_int64(env, WEIDA_NATS_##c))) \
        return NULL;
    CONSTANT(EIO)
    CONSTANT(ERUNTIME)
    CONSTANT(EDECODE)
    CONSTANT(EENCODE)
    CONSTANT(EPROTOCOL)
    CONSTANT(ESERVER)
    CONSTANT(EAUTHENTICATION_REQUIRED)
    CONSTANT(ENONCE_MISSING)
    CONSTANT(ESIGNATURE)
    CONSTANT(ETLS_REQUIRED)
    CONSTANT(ETLS_UNSUPPORTED)
    CONSTANT(ETLS)
    CONSTANT(EPAYLOAD_TOO_LARGE)
    CONSTANT(ECONTROL_LINE_TOO_LONG)
    CONSTANT(EHEADERS_UNSUPPORTED)
    CONSTANT(ENO_RESPONDERS)
    CONSTANT(EREQUEST_TIMEOUT)
    CONSTANT(ESTALE_CONNECTION)
    CONSTANT(EHANDSHAKE_TIMEOUT)
    CONSTANT(EWRITE_TIMEOUT)
    CONSTANT(ECONNECTION_GONE)
    CONSTANT(ETOO_MANY_SUBSCRIPTIONS)
    CONSTANT(ETOO_MANY_PENDING_REQUESTS)
    CONSTANT(EINVALID_SUBJECT)
    CONSTANT(ECONFIGURATION)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(SUBJECT_SEPARATOR)
    CONSTANT(SUBJECT_MATCH_ONE)
    CONSTANT(SUBJECT_MATCH_MANY)
    CONSTANT(TLS_VERIFY_PEER)
    CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(PORT)
    CONSTANT(NO_RESPONDERS_STATUS)
    CONSTANT(DEFAULT_PING_INTERVAL_MS)
    CONSTANT(DEFAULT_MAX_PINGS_OUT)
    CONSTANT(DEFAULT_MAX_SUBSCRIPTIONS)
    CONSTANT(DEFAULT_MAX_PENDING_REQUESTS)
    CONSTANT(DEFAULT_SUBSCRIPTION_QUEUE)
    CONSTANT(DEFAULT_MAX_QUEUED_BYTES)
    CONSTANT(DEFAULT_OUTGOING_QUEUE)
    CONSTANT(DEFAULT_REFUSAL_QUEUE)
    CONSTANT(MAX_REFUSAL_QUEUE)
    CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_WRITE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES)
    CONSTANT(DEFAULT_MAX_CONNECT_URLS)
    CONSTANT(DEFAULT_MAX_HEADER_ENTRIES)
    CONSTANT(DEFAULT_MAX_INBOUND_PAYLOAD)
    CONSTANT(DEFAULT_MAX_INFO_LINE)
    CONSTANT(DEFAULT_MAX_INBOUND_CONTROL_LINE)
    CONSTANT(DEFAULT_MAX_CONTROL_LINE)
    CONSTANT(STATE_CONNECTED)
    CONSTANT(STATE_CLOSED)
    CONSTANT(STATE_FAILED)
    CONSTANT(REFUSAL_PERMISSION_VIOLATION)
    CONSTANT(REFUSAL_INVALID_SUBJECT)
    CONSTANT(REFUSAL_SUBSCRIPTION_LIMIT)
    CONSTANT(REFUSAL_UNKNOWN)
    CONSTANT(CREDENTIALS_NONE)
    CONSTANT(CREDENTIALS_TOKEN)
    CONSTANT(CREDENTIALS_USER_PASSWORD)
    CONSTANT(CREDENTIALS_JWT)
    CONSTANT(CREDENTIALS_NKEY)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* Loading the module calls nothing of libweida_nats: lib/native.js calls
 * `load` first (load.c). */
NAPI_MODULE_INIT() {
    napi_value constants_obj;
    if (!addon_init(env, exports))
        return NULL;
    constants_obj = constants(env);
    if (!constants_obj)
        return NULL;

    napi_property_descriptor props[] = {
        {"CONSTANTS", NULL, NULL, NULL, NULL, constants_obj, napi_enumerable, NULL},
        FN("version", version),
        FN("strerror", strerror_),
        FN("errorWith", error_with),
        FN("contextOwned", context_owned),
        FN("nonceQueueNew", nonce_queue_new),
        FN("nonceQueueFd", nonce_queue_fd),
        FN("nonceQueueRecv", nonce_queue_recv),
        FN("nonceRequestNonce", nonce_request_nonce),
        FN("nonceRequestAnswer", nonce_request_answer),
        FN("nonceRequestRefuse", nonce_request_refuse),
        FN("connectionOptionsNew", connection_options_new),
        FN("connectionOptionsSetName", connection_options_set_name),
        FN("connectionOptionsSetVerbose", connection_options_set_verbose),
        FN("connectionOptionsSetPedantic", connection_options_set_pedantic),
        FN("connectionOptionsSetHeaders", connection_options_set_headers),
        FN("connectionOptionsSetNoResponders", connection_options_set_no_responders),
        FN("connectionOptionsSetEcho", connection_options_set_echo),
        FN("connectionOptionsSetRequireTls", connection_options_set_require_tls),
        FN("connectionOptionsSetTlsServerName", connection_options_set_tls_server_name),
        FN("connectionOptionsSetPingIntervalMs", connection_options_set_ping_interval_ms),
        FN("connectionOptionsSetMaxPingsOut", connection_options_set_max_pings_out),
        FN("connectionOptionsSetInboxPrefix", connection_options_set_inbox_prefix),
        FN("connectionOptionsSetMaxSubscriptions", connection_options_set_max_subscriptions),
        FN("connectionOptionsSetMaxPendingRequests", connection_options_set_max_pending_requests),
        FN("connectionOptionsSetSubscriptionQueue", connection_options_set_subscription_queue),
        FN("connectionOptionsSetMaxQueuedBytes", connection_options_set_max_queued_bytes),
        FN("connectionOptionsSetOutgoingQueue", connection_options_set_outgoing_queue),
        FN("connectionOptionsSetRefusalQueue", connection_options_set_refusal_queue),
        FN("connectionOptionsSetMaxConnectUrls", connection_options_set_max_connect_urls),
        FN("connectionOptionsSetMaxHeaderEntries", connection_options_set_max_header_entries),
        FN("connectionOptionsSetMaxControlLine", connection_options_set_max_control_line),
        FN("connectionOptionsSetMaxInboundControlLine",
           connection_options_set_max_inbound_control_line),
        FN("connectionOptionsSetMaxInfoLine", connection_options_set_max_info_line),
        FN("connectionOptionsSetMaxInboundPayload", connection_options_set_max_inbound_payload),
        FN("connectionOptionsSetHandshakeTimeoutMs", connection_options_set_handshake_timeout_ms),
        FN("connectionOptionsSetWriteTimeoutMs", connection_options_set_write_timeout_ms),
        FN("connectionOptionsSetMaxResolvedAddresses",
           connection_options_set_max_resolved_addresses),
        FN("connectionOptionsSetCredentialsToken", connection_options_set_credentials_token),
        FN("connectionOptionsSetCredentialsUserPassword",
           connection_options_set_credentials_user_password),
        FN("connectionOptionsSetCredentialsJwt", connection_options_set_credentials_jwt),
        FN("connectionOptionsSetCredentialsNkey", connection_options_set_credentials_nkey),
        FN("connectionOptionsCredentialsKind", connection_options_credentials_kind),
        FN("connectionOptionsValidate", connection_options_validate),
        FN("connectionConnect", connection_connect),
        FN("connectionConnectOpFd", connection_connect_op_fd),
        FN("connectionConnectOpWait", connection_connect_op_wait),
        FN("connectionInfo", connection_info),
        FN("connectionRefusals", connection_refusals),
        FN("connectionMaxPayload", connection_max_payload),
        FN("connectionHeadersSupported", connection_headers_supported),
        FN("connectionIsLameDuck", connection_is_lame_duck),
        FN("connectionState", connection_state),
        FN("connectionPublishWith", connection_publish_with),
        FN("connectionPublishOpFd", connection_publish_op_fd),
        FN("connectionPublishOpWait", connection_publish_op_wait),
        FN("connectionSubscribe", connection_subscribe),
        FN("connectionSubscribeOpFd", connection_subscribe_op_fd),
        FN("connectionSubscribeOpWait", connection_subscribe_op_wait),
        FN("connectionRequest", connection_request),
        FN("connectionRequestOpFd", connection_request_op_fd),
        FN("connectionRequestOpWait", connection_request_op_wait),
        FN("connectionRequestMany", connection_request_many),
        FN("connectionRequestManyOpFd", connection_request_many_op_fd),
        FN("connectionRequestManyOpWait", connection_request_many_op_wait),
        FN("connectionFlush", connection_flush),
        FN("connectionFlushOpFd", connection_flush_op_fd),
        FN("connectionFlushOpWait", connection_flush_op_wait),
        FN("connectionClose", connection_close),
        FN("connectionCloseOpFd", connection_close_op_fd),
        FN("connectionCloseOpWait", connection_close_op_wait),
        FN("connectionLameDuckNotice", connection_lame_duck_notice),
        FN("connectionLameDuckNoticeOpFd", connection_lame_duck_notice_op_fd),
        FN("connectionLameDuckNoticeOpWait", connection_lame_duck_notice_op_wait),
        FN("connectionClosed", connection_closed),
        FN("connectionClosedOpFd", connection_closed_op_fd),
        FN("connectionClosedOpWait", connection_closed_op_wait),
        FN("headersNew", headers_new),
        FN("headersPush", headers_push),
        FN("headersLen", headers_len),
        FN("subscriptionFd", subscription_fd),
        FN("subscriptionNext", subscription_next),
        FN("subscriptionUnsubscribe", subscription_unsubscribe),
        FN("subscriptionSid", subscription_sid),
        FN("subscriptionSubject", subscription_subject),
        FN("subscriptionQueueGroup", subscription_queue_group),
        FN("subscriptionDropped", subscription_dropped),
        FN("subscriptionRefusal", subscription_refusal),
        FN("refusalsFd", refusals_fd),
        FN("refusalsNext", refusals_next),
        FN("refusalsLost", refusals_lost),
        FN("tlsClientNew", tls_client_new),
        FN("tlsClientAddAnchorsPem", tls_client_add_anchors_pem),
        FN("tlsClientAddAnchorsPath", tls_client_add_anchors_path),
        FN("tlsClientSetIdentityPem", tls_client_set_identity_pem),
        FN("tlsClientSetServerName", tls_client_set_server_name),
        FN("tlsClientSetVerify", tls_client_set_verify),
        FN("subjectMatches", subject_matches),
        FN("checkPublishSubject", check_publish_subject),
        FN("checkSubscribeSubject", check_subscribe_subject),
        FN("checkQueueGroup", check_queue_group),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
