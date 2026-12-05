/*
 * The Node-API module over libweida_http (docs/libraries/http-js.md): one JS
 * function per weida_http.h function the package uses, named camelCase
 * without the `weida_http_` prefix.
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter. Any
 * other failure throws an instance of the class registered with
 * setErrorClass (HttpError), carrying the thread-local record read in the
 * same call (R9) and the kind of failure it is, the name of the Python
 * package's exception class (kind_of below).
 *
 * What a call hands out and the package only reads (a chunk, a received
 * field list, a parsed URL, a bound address) is copied out into plain JS
 * values at once and dropped. A wait's out-parameter is read only after the
 * wait returned: never in the same argument list as the call that writes it,
 * whose evaluation order C leaves open. The handle wrapper, the error object,
 * the value conversions and the exports every addon has are
 * crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(t) \
    static void drop_##t(void *p) { weida_http_##t##_drop(p); }
DROP(context)
DROP(limits)
DROP(tls_client)
DROP(tls_server)
DROP(client_options)
DROP(server_options)
DROP(fields)
DROP(client)
DROP(client_request_op)
DROP(client_open_op)
DROP(response)
DROP(body_reader)
DROP(body_reader_collect_op)
DROP(open_request)
DROP(open_request_write_op)
DROP(open_request_finish_op)
DROP(server)
DROP(server_bind_tcp_op)
DROP(server_bind_tls_op)
DROP(server_bind_quic_op)
DROP(server_close_op)
DROP(exchange)
DROP(responder)
DROP(responder_respond_op)
DROP(responder_respond_bytes_op)
DROP(body_writer)
DROP(body_writer_write_op)
DROP(body_writer_finish_op)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_HTTP_##c: \
        return "WEIDA_HTTP_" #c;
        NAME(EIO)
        NAME(ERUNTIME)
        NAME(EDECODE)
        NAME(EENCODE)
        NAME(ETLS)
        NAME(ETIMEOUT)
        NAME(EPROTOCOL)
        NAME(ERESET)
        NAME(EGOING_AWAY)
        NAME(ECONNECTION_CLOSED)
        NAME(ETOO_LARGE)
        NAME(EUNSUPPORTED)
        NAME(ECONFIGURATION)
        NAME(EINVALID_URL)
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
 * it (weida_http/_errors.py), "HttpError" for a code it has no class for. */
static const char *kind_of(int code) {
    switch (code) {
#define KIND(c, n) \
    case WEIDA_HTTP_##c: \
        return n;
        KIND(EIO, "Io")
        KIND(ERUNTIME, "Runtime")
        KIND(EDECODE, "DecodeError")
        KIND(EENCODE, "EncodeError")
        KIND(ETLS, "Tls")
        KIND(ETIMEOUT, "Timeout")
        KIND(EPROTOCOL, "ProtocolError")
        KIND(ERESET, "Reset")
        KIND(EGOING_AWAY, "GoingAway")
        KIND(ECONNECTION_CLOSED, "ConnectionClosed")
        KIND(ETOO_LARGE, "TooLarge")
        KIND(EUNSUPPORTED, "Unsupported")
        KIND(ECONFIGURATION, "Configuration")
        KIND(EINVALID_URL, "InvalidUrl")
        /* The caller's own wait giving up is what Timeout means to the
         * caller of a wait with a deadline. */
        KIND(EAGAIN, "Timeout")
        KIND(EINTR, "Interrupted")
        KIND(EINVAL, "InvalidArgument")
        KIND(ECLOSED, "Closed")
        KIND(EPANIC, "Panic")
#undef KIND
    default:
        return "HttpError";
    }
}

/* A count as a number while it is a safe integer, else as a BigInt. */
static napi_value count_value(napi_env env, uint64_t n) {
    napi_value v;
    if (n <= 9007199254740991ULL)
        return js_int64(env, (int64_t)n);
    if (napi_create_bigint_uint64(env, n, &v) != napi_ok)
        return throw_napi(env);
    return v;
}

/* The error of `code` with what its record said: `message`, `condition` (a
 * string or null), the OS error (0 for none), the reset code (-1 for none)
 * and the cap (-1 for none). Each field is set only on the kind that
 * carries it, as the Python package's `_errors.build`. */
static napi_value build(napi_env env, int code, napi_value message, napi_value condition,
                        int os_code, int reason, int64_t max) {
    struct field fields[] = {
        {"kind", js_string(env, kind_of(code), NAPI_AUTO_LENGTH)},
        {"condition", condition},
        {"osCode", code == WEIDA_HTTP_EIO && os_code != 0 ? js_int64(env, os_code) : js_null(env)},
        {"reasonCode", code == WEIDA_HTTP_ERESET && reason >= 0 ? js_int64(env, reason) : js_null(env)},
        {"max", code == WEIDA_HTTP_ETOO_LARGE && max >= 0 ? count_value(env, (uint64_t)max)
                                                         : js_null(env)},
    };
    return error_new(env, code, code_name(code), message, fields, sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_http's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). The
 * ABI's own codes record nothing, so their record is not read: it would show
 * an earlier failure of this thread. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *condition = NULL;
    int os_code = 0, reason = -1;
    int64_t max = -1;
    if (record && code < ABI_EAGAIN) {
        message = weida_http_last_error_message();
        condition = weida_http_last_error_condition();
        os_code = weida_http_last_error_os_code();
        reason = weida_http_last_error_reason();
        max = weida_http_last_error_max();
    }
    if (!message)
        message = weida_http_strerror(code);
    napi_value v_message = js_string(env, message, NAPI_AUTO_LENGTH);
    napi_value v_condition = js_string(env, condition, NAPI_AUTO_LENGTH);
    return build(env, code, v_message, v_condition, os_code, reason, max);
}

/* An optional integer argument: null and undefined are `none`. */
static bool optional_i64(napi_env env, napi_value v, int64_t none, int64_t *out) {
    napi_valuetype type;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined) {
        *out = none;
        return true;
    }
    return get_i64(env, v, out);
}

/* `errorWith(code, message, condition?, osCode?, reason?, max?)`: the error
 * of a failure recorded as these values (the Python package's
 * `_errors.build`); null or undefined for each optional one. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(6);
    int32_t code = 0;
    int64_t os_code = 0, reason = -1, max = -1;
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
    if (!optional_i64(env, argv[3], 0, &os_code) || !optional_i64(env, argv[4], -1, &reason) ||
        !optional_i64(env, argv[5], -1, &max))
        return NULL;
    if (os_code < INT32_MIN || os_code > INT32_MAX || reason > INT32_MAX)
        return throw_range(env, "expected a 32-bit integer");
    return build(env, code < 0 ? -code : code, argv[1], condition, (int)os_code,
                 reason < 0 ? -1 : (int)reason, max);
}

/* ---- values in ---- */

/* Bytes or null (R7 none: NULL and 0); false with an error thrown. */
static bool get_optional_bytes(napi_env env, napi_value v, const uint8_t **data, size_t *len) {
    napi_valuetype type;
    *data = NULL;
    *len = 0;
    if (napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    if (type == napi_null || type == napi_undefined)
        return true;
    return get_bytes(env, v, data, len);
}

/* ---- values out ---- */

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

/* Copies a received field list out into `[[name, Uint8Array], ...]`, in
 * the order the fields arrived, and drops it. */
static napi_value field_list_value(napi_env env, weida_http_field_list *l) {
    size_t n = weida_http_field_list_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        size_t name_len = 0, value_len = 0;
        const char *name = weida_http_field_list_name_at(l, i, &name_len);
        const uint8_t *value = weida_http_field_list_value_at(l, i, &value_len);
        napi_value pair = new_array(env, 2);
        ok = pair && push(env, pair, 0, js_string(env, name ? name : "", name ? name_len : 0)) &&
             push(env, pair, 1, bytes_value(env, value, value ? value_len : 0)) &&
             push(env, arr, i, pair);
    }
    weida_http_field_list_drop(l);
    return ok ? arr : NULL;
}

/* Copies a chunk out into a Uint8Array and drops it (an `outcome` value). */
static napi_value chunk_value(napi_env env, void *p) {
    weida_http_chunk *c = p;
    size_t len = 0;
    const uint8_t *data = weida_http_chunk_data(c, &len);
    napi_value v = bytes_value(env, data, data ? len : 0);
    weida_http_chunk_drop(c);
    return v;
}

/* `<t>_<x>(h, &len) -> string | null` (R7 strings out) */
#define STRING_OUT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        size_t len = 0; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const char *s = weida_http_##t##_##x(h, &len); \
        return js_string(env, s, len); \
    }

/* `<t>_<x>(h) -> number`: a code that is never a failure. */
#define NUMBER_OUT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        return js_int64(env, weida_http_##t##_##x(h)); \
    }

/* ---- function shapes ---- */

/* `<t>_new() -> handle` */
#define NEW0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        (void)info; \
        weida_http_##t *out = NULL; \
        int rc = weida_http_##t##_new(&out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t); \
    }

/* `<t>_<f>(h) -> undefined`: a call answering 0. */
#define CALL0(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_http_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: an integer up to `max` (a number or a BigInt). */
#define SET_U64(js, t, x, ctype, max) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t v = 0; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_u64(env, argv[1], max, &v)) \
            return NULL; \
        int rc = weida_http_##t##_set_##x(h, (ctype)v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: a constant, range-checked by C. */
#define SET_INT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        int32_t v = 0; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_i32(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_http_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, u)`: a nested value, copied by C. */
#define SET_HANDLE(js, t, x, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const weida_http_##u *p = live(env, argv[1], drop_##u); \
        if (!p) \
            return NULL; \
        int rc = weida_http_##t##_set_##x(h, p); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, Uint8Array)`: bytes, copied by C. */
#define BYTES_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_http_##t##_##f(h, data, len); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, chain, key)`: an identity as PEM, copied by C. */
#define IDENTITY_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        const uint8_t *chain = NULL, *key = NULL; \
        size_t chain_len = 0, key_len = 0; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_bytes(env, argv[1], &chain, &chain_len) || \
            !get_bytes(env, argv[2], &key, &key_len)) \
            return NULL; \
        int rc = weida_http_##t##_##f(h, chain, chain_len, key, key_len); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_fd(h) -> number` */
#define FD(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        int64_t fd = -1; \
        const weida_http_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        int rc = weida_http_##t##_fd(p, &fd); \
        return rc < 0 ? throw_rc(env, rc) : js_int64(env, fd); \
    }

/* `<op>_wait(op) -> true | AGAIN` */
#define WAIT0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_http_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        int rc = weida_http_##t##_wait(p, 0); \
        return outcome(env, rc, NULL, NULL); \
    }

/* `<op>_wait(op) -> handle | AGAIN`: the handle the op yields, of the kind
 * `u`. */
#define WAIT_HANDLE(js, t, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_http_##u *out = NULL; \
        const weida_http_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        int rc = weida_http_##t##_wait(p, 0, &out); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##u); \
    }

/* ---- the functions ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_http_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_http_strerror(code), NAPI_AUTO_LENGTH);
}

/* context */

static napi_value context_owned(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t threads = 0;
    weida_http_context *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &threads))
        return NULL;
    int rc = weida_http_context_owned(threads, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context);
}

/* statuses */

#define STATUS_IS(js, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        uint64_t code = 0; \
        if (!get_u64(env, argv[0], UINT16_MAX, &code)) \
            return NULL; \
        return js_bool(env, weida_http_status_is_##f((uint16_t)code) == 1); \
    }
STATUS_IS(status_is_informational, informational)
STATUS_IS(status_is_success, success)
STATUS_IS(status_is_redirection, redirection)

/* URLs */

/* `urlParse(text) -> { scheme, host, port, pathAndQuery, authority }`,
 * copied out of the parsed URL, which is dropped. */
static napi_value url_parse(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_url *u = NULL;
    napi_value obj;
    size_t len = 0;
    char *text = get_string(env, argv[0]);
    if (!text)
        return NULL;
    int rc = weida_http_url_parse(text, &u);
    free(text);
    if (rc < 0)
        return throw_rc(env, rc);
    bool ok = napi_create_object(env, &obj) == napi_ok;
    ok = ok && set(env, obj, "scheme", js_int64(env, weida_http_url_scheme(u)));
    const char *s = weida_http_url_host(u, &len);
    ok = ok && set(env, obj, "host", js_string(env, s ? s : "", s ? len : 0));
    ok = ok && set(env, obj, "port", js_int64(env, weida_http_url_port(u)));
    s = weida_http_url_path_and_query(u, &len);
    ok = ok && set(env, obj, "pathAndQuery", js_string(env, s ? s : "", s ? len : 0));
    s = weida_http_url_authority(u, &len);
    ok = ok && set(env, obj, "authority", js_string(env, s ? s : "", s ? len : 0));
    weida_http_url_drop(u);
    return ok ? obj : throw_napi(env);
}

/* fields */

NEW0(fields_new, fields)

/* `fieldsAppend(h, name, value)` and `fieldsAppendSensitive(...)`: the
 * value's bytes, copied by C. */
#define APPEND(js, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_http_fields *h = live(env, argv[0], drop_fields); \
        if (!h || !get_bytes(env, argv[2], &data, &len)) \
            return NULL; \
        char *name = get_string(env, argv[1]); \
        if (!name) \
            return NULL; \
        int rc = weida_http_fields_##f(h, name, data, len); \
        free(name); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }
APPEND(fields_append, append)
APPEND(fields_append_sensitive, append_sensitive)

/* limits */

NEW0(limits_new, limits)
SET_U64(limits_set_max_head_bytes, limits, max_head_bytes, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_fields, limits, max_fields, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_chunk_line, limits, max_chunk_line, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_frame_size, limits, max_frame_size, uint32_t, UINT32_MAX)

/* TLS */

NEW0(tls_client_new, tls_client)
BYTES_ARG(tls_client_add_anchors_pem, tls_client, add_anchors_pem)
IDENTITY_ARG(tls_client_set_identity_pem, tls_client, set_identity_pem)
SET_INT(tls_client_set_verify, tls_client, verify)

/* `tlsClientAddAnchorsPath(b, path)` */
static napi_value tls_client_add_anchors_path(napi_env env, napi_callback_info info) {
    ARGS(2);
    const weida_http_tls_client *b = live(env, argv[0], drop_tls_client);
    if (!b)
        return NULL;
    char *path = get_string(env, argv[1]);
    if (!path)
        return NULL;
    int rc = weida_http_tls_client_add_anchors_path(b, path);
    free(path);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

NEW0(tls_server_new, tls_server)
IDENTITY_ARG(tls_server_set_identity_pem, tls_server, set_identity_pem)
BYTES_ARG(tls_server_add_client_anchors_pem, tls_server, add_client_anchors_pem)
SET_INT(tls_server_set_client_auth, tls_server, client_auth)

/* client options */

NEW0(client_options_new, client_options)
SET_HANDLE(client_options_set_tls, client_options, tls, tls_client)
SET_INT(client_options_set_protocol, client_options, protocol)
SET_U64(client_options_set_connect_timeout_ms, client_options, connect_timeout_ms, uint64_t,
        UINT64_MAX)
SET_U64(client_options_set_idle_timeout_ms, client_options, idle_timeout_ms, uint64_t, UINT64_MAX)
SET_U64(client_options_set_max_idle_per_origin, client_options, max_idle_per_origin, uint64_t,
        UINT64_MAX)
SET_U64(client_options_set_max_resolved_addresses, client_options, max_resolved_addresses,
        uint64_t, UINT64_MAX)
SET_U64(client_options_set_stream_window, client_options, stream_window, uint32_t, UINT32_MAX)
SET_U64(client_options_set_connection_window, client_options, connection_window, uint32_t,
        UINT32_MAX)
SET_HANDLE(client_options_set_limits, client_options, limits, limits)
CALL0(client_options_validate, client_options, validate)

/* server options */

NEW0(server_options_new, server_options)
SET_U64(server_options_set_max_connections, server_options, max_connections, uint64_t,
        UINT64_MAX)
SET_U64(server_options_set_accept_queue, server_options, accept_queue, uint64_t, UINT64_MAX)
SET_U64(server_options_set_max_concurrent_streams, server_options, max_concurrent_streams,
        uint32_t, UINT32_MAX)
SET_U64(server_options_set_header_timeout_ms, server_options, header_timeout_ms, uint64_t,
        UINT64_MAX)
SET_U64(server_options_set_idle_timeout_ms, server_options, idle_timeout_ms, uint64_t, UINT64_MAX)
SET_U64(server_options_set_close_timeout_ms, server_options, close_timeout_ms, uint64_t,
        UINT64_MAX)
SET_U64(server_options_set_stream_window, server_options, stream_window, uint32_t, UINT32_MAX)
SET_U64(server_options_set_connection_window, server_options, connection_window, uint32_t,
        UINT32_MAX)
SET_HANDLE(server_options_set_limits, server_options, limits, limits)
CALL0(server_options_validate, server_options, validate)

/* the client */

/* `clientNew(ctx, options | null) -> handle` */
static napi_value client_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    void *options = NULL;
    weida_http_client *out = NULL;
    const weida_http_context *ctx = live(env, argv[0], drop_context);
    if (!ctx || !optional(env, argv[1], drop_client_options, &options))
        return NULL;
    int rc = weida_http_client_new(ctx, options, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client);
}

/* `clientRequest(c, method, url, fields | null, body | null) -> op` */
static napi_value client_request(napi_env env, napi_callback_info info) {
    ARGS(5);
    void *fields = NULL;
    const uint8_t *body = NULL;
    size_t len = 0;
    weida_http_client_request_op *out = NULL;
    const weida_http_client *c = live(env, argv[0], drop_client);
    if (!c || !optional(env, argv[3], drop_fields, &fields) ||
        !get_optional_bytes(env, argv[4], &body, &len))
        return NULL;
    char *method = get_string(env, argv[1]);
    if (!method)
        return NULL;
    char *url = get_string(env, argv[2]);
    if (!url) {
        free(method);
        return NULL;
    }
    int rc = weida_http_client_request(c, method, url, fields, body, len, &out);
    free(method);
    free(url);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_request_op);
}

FD(client_request_op_fd, client_request_op)
WAIT_HANDLE(client_request_op_wait, client_request_op, response)

/* `clientOpen(c, method, url, fields | null) -> op` */
static napi_value client_open(napi_env env, napi_callback_info info) {
    ARGS(4);
    void *fields = NULL;
    weida_http_client_open_op *out = NULL;
    const weida_http_client *c = live(env, argv[0], drop_client);
    if (!c || !optional(env, argv[3], drop_fields, &fields))
        return NULL;
    char *method = get_string(env, argv[1]);
    if (!method)
        return NULL;
    char *url = get_string(env, argv[2]);
    if (!url) {
        free(method);
        return NULL;
    }
    int rc = weida_http_client_open(c, method, url, fields, &out);
    free(method);
    free(url);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_open_op);
}

FD(client_open_op_fd, client_open_op)
WAIT_HANDLE(client_open_op_wait, client_open_op, open_request)

/* responses */

NUMBER_OUT(response_status, response, status)
NUMBER_OUT(response_version, response, version)

/* `responseFields(r) -> [[name, Uint8Array], ...]` */
static napi_value response_fields(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_field_list *out = NULL;
    const weida_http_response *r = live(env, argv[0], drop_response);
    if (!r)
        return NULL;
    int rc = weida_http_response_fields(r, &out);
    return rc < 0 ? throw_rc(env, rc) : field_list_value(env, out);
}

/* `responseTakeBody(r) -> handle`: once; ECLOSED the second time. */
static napi_value response_take_body(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_body_reader *out = NULL;
    const weida_http_response *r = live(env, argv[0], drop_response);
    if (!r)
        return NULL;
    int rc = weida_http_response_take_body(r, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_body_reader);
}

/* bodies that arrive */

FD(body_reader_fd, body_reader)

/* `bodyReaderChunk(r) -> Uint8Array | null | AGAIN`: null at the end of the
 * body. */
static napi_value body_reader_chunk(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_chunk *out = NULL;
    const weida_http_body_reader *r = live(env, argv[0], drop_body_reader);
    if (!r)
        return NULL;
    int rc = weida_http_body_reader_chunk(r, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return out ? chunk_value(env, out) : js_null(env);
}

/* `bodyReaderContentLength(r) -> number | bigint | null` */
static napi_value body_reader_content_length(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t n = 0;
    const weida_http_body_reader *r = live(env, argv[0], drop_body_reader);
    if (!r)
        return NULL;
    int rc = weida_http_body_reader_content_length(r, &n);
    if (rc < 0)
        return throw_rc(env, rc);
    return rc == 1 ? count_value(env, n) : js_null(env);
}

/* `bodyReaderTrailers(r) -> [[name, Uint8Array], ...] | null` */
static napi_value body_reader_trailers(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_field_list *out = NULL;
    const weida_http_body_reader *r = live(env, argv[0], drop_body_reader);
    if (!r)
        return NULL;
    int rc = weida_http_body_reader_trailers(r, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return rc == 1 ? field_list_value(env, out) : js_null(env);
}

/* `bodyReaderCollect(r, max) -> op` */
static napi_value body_reader_collect(napi_env env, napi_callback_info info) {
    ARGS(2);
    uint64_t max = 0;
    weida_http_body_reader_collect_op *out = NULL;
    const weida_http_body_reader *r = live(env, argv[0], drop_body_reader);
    if (!r || !get_u64(env, argv[1], UINT64_MAX, &max))
        return NULL;
    int rc = weida_http_body_reader_collect(r, max, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_body_reader_collect_op);
}

FD(body_reader_collect_op_fd, body_reader_collect_op)

/* `bodyReaderCollectOpWait(op) -> Uint8Array | AGAIN` */
static napi_value body_reader_collect_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_chunk *out = NULL;
    const weida_http_body_reader_collect_op *op = live(env, argv[0], drop_body_reader_collect_op);
    if (!op)
        return NULL;
    int rc = weida_http_body_reader_collect_op_wait(op, 0, &out);
    return outcome(env, rc, chunk_value, out);
}

/* requests whose body the caller writes */

/* `<t>_write(h, Uint8Array) -> op` */
#define WRITE(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        weida_http_##t##_write_op *out = NULL; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_http_##t##_write(h, data, len, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_write_op); \
    }

/* `<t>_finish(h) -> op` */
#define FINISH(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_http_##t##_finish_op *out = NULL; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_http_##t##_finish(h, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_finish_op); \
    }

/* `<t>_finish_with_trailers(h, fields) -> op` */
#define FINISH_TRAILERS(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_http_##t##_finish_op *out = NULL; \
        const weida_http_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const weida_http_fields *f = live(env, argv[1], drop_fields); \
        if (!f) \
            return NULL; \
        int rc = weida_http_##t##_finish_with_trailers(h, f, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_finish_op); \
    }

WRITE(open_request_write, open_request)
FD(open_request_write_op_fd, open_request_write_op)
WAIT0(open_request_write_op_wait, open_request_write_op)
FINISH(open_request_finish, open_request)
FINISH_TRAILERS(open_request_finish_with_trailers, open_request)
FD(open_request_finish_op_fd, open_request_finish_op)
WAIT_HANDLE(open_request_finish_op_wait, open_request_finish_op, response)

/* the server */

/* `serverNew(ctx, options | null) -> handle` */
static napi_value server_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    void *options = NULL;
    weida_http_server *out = NULL;
    const weida_http_context *ctx = live(env, argv[0], drop_context);
    if (!ctx || !optional(env, argv[1], drop_server_options, &options))
        return NULL;
    int rc = weida_http_server_new(ctx, options, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_server);
}

FD(server_fd, server)

/* `serverAccept(s) -> exchange | AGAIN` */
static napi_value server_accept(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_exchange *out = NULL;
    const weida_http_server *s = live(env, argv[0], drop_server);
    if (!s)
        return NULL;
    int rc = weida_http_server_accept(s, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_exchange);
}

/* `serverBindTcp(s, address) -> op` */
static napi_value server_bind_tcp(napi_env env, napi_callback_info info) {
    ARGS(2);
    weida_http_server_bind_tcp_op *out = NULL;
    const weida_http_server *s = live(env, argv[0], drop_server);
    if (!s)
        return NULL;
    char *address = get_string(env, argv[1]);
    if (!address)
        return NULL;
    int rc = weida_http_server_bind_tcp(s, address, &out);
    free(address);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_server_bind_tcp_op);
}

/* `serverBind<Tls|Quic>(s, address, tls) -> op` */
#define BIND_TLS(js, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        weida_http_server_bind_##x##_op *out = NULL; \
        const weida_http_server *s = live(env, argv[0], drop_server); \
        if (!s) \
            return NULL; \
        const weida_http_tls_server *tls = live(env, argv[2], drop_tls_server); \
        if (!tls) \
            return NULL; \
        char *address = get_string(env, argv[1]); \
        if (!address) \
            return NULL; \
        int rc = weida_http_server_bind_##x(s, address, tls, &out); \
        free(address); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_server_bind_##x##_op); \
    }
BIND_TLS(server_bind_tls, tls)
BIND_TLS(server_bind_quic, quic)

/* `serverBind<x>OpWait(op) -> { port, address } | AGAIN`: the address the
 * `ip:port` text of the bound socket, or null where the library gave none. */
#define BIND_WAIT(js, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        uint16_t port = 0; \
        weida_http_text *text = NULL; \
        napi_value obj; \
        size_t len = 0; \
        const weida_http_server_bind_##x##_op *op = live(env, argv[0], drop_server_bind_##x##_op); \
        if (!op) \
            return NULL; \
        int rc = weida_http_server_bind_##x##_op_wait(op, 0, &port, &text); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        const char *s = text ? weida_http_text_data(text, &len) : NULL; \
        bool ok = napi_create_object(env, &obj) == napi_ok && \
                  set(env, obj, "port", js_int64(env, port)) && \
                  set(env, obj, "address", js_string(env, s, len)); \
        weida_http_text_drop(text); \
        return ok ? obj : throw_napi(env); \
    }
FD(server_bind_tcp_op_fd, server_bind_tcp_op)
BIND_WAIT(server_bind_tcp_op_wait, tcp)
FD(server_bind_tls_op_fd, server_bind_tls_op)
BIND_WAIT(server_bind_tls_op_wait, tls)
FD(server_bind_quic_op_fd, server_bind_quic_op)
BIND_WAIT(server_bind_quic_op_wait, quic)

/* `serverClose(s) -> op` */
static napi_value server_close(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_server_close_op *out = NULL;
    const weida_http_server *s = live(env, argv[0], drop_server);
    if (!s)
        return NULL;
    int rc = weida_http_server_close(s, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_server_close_op);
}

FD(server_close_op_fd, server_close_op)
WAIT0(server_close_op_wait, server_close_op)

/* exchanges */

STRING_OUT(exchange_method, exchange, method)
NUMBER_OUT(exchange_scheme, exchange, scheme)
STRING_OUT(exchange_authority, exchange, authority)
STRING_OUT(exchange_path, exchange, path)
NUMBER_OUT(exchange_version, exchange, version)
STRING_OUT(exchange_peer, exchange, peer)

/* `exchangeFields(e) -> [[name, Uint8Array], ...]` */
static napi_value exchange_fields(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_field_list *out = NULL;
    const weida_http_exchange *e = live(env, argv[0], drop_exchange);
    if (!e)
        return NULL;
    int rc = weida_http_exchange_fields(e, &out);
    return rc < 0 ? throw_rc(env, rc) : field_list_value(env, out);
}

/* `exchangeTakeBody(e) -> handle`: once; ECLOSED the second time. */
static napi_value exchange_take_body(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_body_reader *out = NULL;
    const weida_http_exchange *e = live(env, argv[0], drop_exchange);
    if (!e)
        return NULL;
    int rc = weida_http_exchange_take_body(e, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_body_reader);
}

/* `exchangeTakeResponder(e) -> handle`: once; ECLOSED the second time. */
static napi_value exchange_take_responder(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_http_responder *out = NULL;
    const weida_http_exchange *e = live(env, argv[0], drop_exchange);
    if (!e)
        return NULL;
    int rc = weida_http_exchange_take_responder(e, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_responder);
}

/* `responderRespond(r, status, fields | null) -> op` */
static napi_value responder_respond(napi_env env, napi_callback_info info) {
    ARGS(3);
    uint64_t status = 0;
    void *fields = NULL;
    weida_http_responder_respond_op *out = NULL;
    const weida_http_responder *r = live(env, argv[0], drop_responder);
    if (!r || !get_u64(env, argv[1], UINT16_MAX, &status) ||
        !optional(env, argv[2], drop_fields, &fields))
        return NULL;
    int rc = weida_http_responder_respond(r, (uint16_t)status, fields, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_responder_respond_op);
}

FD(responder_respond_op_fd, responder_respond_op)
WAIT_HANDLE(responder_respond_op_wait, responder_respond_op, body_writer)

/* `responderRespondBytes(r, status, fields | null, body | null) -> op` */
static napi_value responder_respond_bytes(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t status = 0;
    void *fields = NULL;
    const uint8_t *body = NULL;
    size_t len = 0;
    weida_http_responder_respond_bytes_op *out = NULL;
    const weida_http_responder *r = live(env, argv[0], drop_responder);
    if (!r || !get_u64(env, argv[1], UINT16_MAX, &status) ||
        !optional(env, argv[2], drop_fields, &fields) ||
        !get_optional_bytes(env, argv[3], &body, &len))
        return NULL;
    int rc = weida_http_responder_respond_bytes(r, (uint16_t)status, fields, body, len, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_responder_respond_bytes_op);
}

FD(responder_respond_bytes_op_fd, responder_respond_bytes_op)
WAIT0(responder_respond_bytes_op_wait, responder_respond_bytes_op)

/* bodies that are sent */

WRITE(body_writer_write, body_writer)
FD(body_writer_write_op_fd, body_writer_write_op)
WAIT0(body_writer_write_op_wait, body_writer_write_op)
FINISH(body_writer_finish, body_writer)
FINISH_TRAILERS(body_writer_finish_with_trailers, body_writer)
FD(body_writer_finish_op_fd, body_writer_finish_op)
WAIT0(body_writer_finish_op_wait, body_writer_finish_op)

/* `CONSTANTS`: the constants of weida_http.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_HTTP_" #c, js_int64(env, WEIDA_HTTP_##c))) \
        return NULL;
    CONSTANT(EIO)
    CONSTANT(ERUNTIME)
    CONSTANT(EDECODE)
    CONSTANT(EENCODE)
    CONSTANT(ETLS)
    CONSTANT(ETIMEOUT)
    CONSTANT(EPROTOCOL)
    CONSTANT(ERESET)
    CONSTANT(EGOING_AWAY)
    CONSTANT(ECONNECTION_CLOSED)
    CONSTANT(ETOO_LARGE)
    CONSTANT(EUNSUPPORTED)
    CONSTANT(ECONFIGURATION)
    CONSTANT(EINVALID_URL)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(TLS_VERIFY_PEER)
    CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(CLIENT_AUTH_NONE)
    CONSTANT(CLIENT_AUTH_OPTIONAL)
    CONSTANT(CLIENT_AUTH_REQUIRED)
    CONSTANT(PROTOCOL_AUTO)
    CONSTANT(PROTOCOL_HTTP1)
    CONSTANT(PROTOCOL_HTTP2)
    CONSTANT(PROTOCOL_HTTP3)
    CONSTANT(VERSION_HTTP11)
    CONSTANT(VERSION_HTTP2)
    CONSTANT(VERSION_HTTP3)
    CONSTANT(SCHEME_HTTP)
    CONSTANT(SCHEME_HTTPS)
    CONSTANT(STATUS_OK)
    CONSTANT(STATUS_NO_CONTENT)
    CONSTANT(STATUS_BAD_REQUEST)
    CONSTANT(STATUS_NOT_FOUND)
    CONSTANT(STATUS_INTERNAL_SERVER_ERROR)
    CONSTANT(STATUS_NOT_IMPLEMENTED)
    CONSTANT(DEFAULT_MAX_HEAD_BYTES)
    CONSTANT(DEFAULT_MAX_FIELDS)
    CONSTANT(DEFAULT_MAX_CHUNK_LINE)
    CONSTANT(DEFAULT_MAX_FRAME_SIZE)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* Loading the module calls nothing of libweida_http: lib/native.js calls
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
        FN("statusIsInformational", status_is_informational),
        FN("statusIsSuccess", status_is_success),
        FN("statusIsRedirection", status_is_redirection),
        FN("urlParse", url_parse),
        FN("fieldsNew", fields_new),
        FN("fieldsAppend", fields_append),
        FN("fieldsAppendSensitive", fields_append_sensitive),
        FN("limitsNew", limits_new),
        FN("limitsSetMaxHeadBytes", limits_set_max_head_bytes),
        FN("limitsSetMaxFields", limits_set_max_fields),
        FN("limitsSetMaxChunkLine", limits_set_max_chunk_line),
        FN("limitsSetMaxFrameSize", limits_set_max_frame_size),
        FN("tlsClientNew", tls_client_new),
        FN("tlsClientAddAnchorsPem", tls_client_add_anchors_pem),
        FN("tlsClientAddAnchorsPath", tls_client_add_anchors_path),
        FN("tlsClientSetIdentityPem", tls_client_set_identity_pem),
        FN("tlsClientSetVerify", tls_client_set_verify),
        FN("tlsServerNew", tls_server_new),
        FN("tlsServerSetIdentityPem", tls_server_set_identity_pem),
        FN("tlsServerAddClientAnchorsPem", tls_server_add_client_anchors_pem),
        FN("tlsServerSetClientAuth", tls_server_set_client_auth),
        FN("clientOptionsNew", client_options_new),
        FN("clientOptionsSetTls", client_options_set_tls),
        FN("clientOptionsSetProtocol", client_options_set_protocol),
        FN("clientOptionsSetConnectTimeoutMs", client_options_set_connect_timeout_ms),
        FN("clientOptionsSetIdleTimeoutMs", client_options_set_idle_timeout_ms),
        FN("clientOptionsSetMaxIdlePerOrigin", client_options_set_max_idle_per_origin),
        FN("clientOptionsSetMaxResolvedAddresses", client_options_set_max_resolved_addresses),
        FN("clientOptionsSetStreamWindow", client_options_set_stream_window),
        FN("clientOptionsSetConnectionWindow", client_options_set_connection_window),
        FN("clientOptionsSetLimits", client_options_set_limits),
        FN("clientOptionsValidate", client_options_validate),
        FN("serverOptionsNew", server_options_new),
        FN("serverOptionsSetMaxConnections", server_options_set_max_connections),
        FN("serverOptionsSetAcceptQueue", server_options_set_accept_queue),
        FN("serverOptionsSetMaxConcurrentStreams", server_options_set_max_concurrent_streams),
        FN("serverOptionsSetHeaderTimeoutMs", server_options_set_header_timeout_ms),
        FN("serverOptionsSetIdleTimeoutMs", server_options_set_idle_timeout_ms),
        FN("serverOptionsSetCloseTimeoutMs", server_options_set_close_timeout_ms),
        FN("serverOptionsSetStreamWindow", server_options_set_stream_window),
        FN("serverOptionsSetConnectionWindow", server_options_set_connection_window),
        FN("serverOptionsSetLimits", server_options_set_limits),
        FN("serverOptionsValidate", server_options_validate),
        FN("clientNew", client_new),
        FN("clientRequest", client_request),
        FN("clientRequestOpFd", client_request_op_fd),
        FN("clientRequestOpWait", client_request_op_wait),
        FN("clientOpen", client_open),
        FN("clientOpenOpFd", client_open_op_fd),
        FN("clientOpenOpWait", client_open_op_wait),
        FN("responseStatus", response_status),
        FN("responseVersion", response_version),
        FN("responseFields", response_fields),
        FN("responseTakeBody", response_take_body),
        FN("bodyReaderFd", body_reader_fd),
        FN("bodyReaderChunk", body_reader_chunk),
        FN("bodyReaderContentLength", body_reader_content_length),
        FN("bodyReaderTrailers", body_reader_trailers),
        FN("bodyReaderCollect", body_reader_collect),
        FN("bodyReaderCollectOpFd", body_reader_collect_op_fd),
        FN("bodyReaderCollectOpWait", body_reader_collect_op_wait),
        FN("openRequestWrite", open_request_write),
        FN("openRequestWriteOpFd", open_request_write_op_fd),
        FN("openRequestWriteOpWait", open_request_write_op_wait),
        FN("openRequestFinish", open_request_finish),
        FN("openRequestFinishWithTrailers", open_request_finish_with_trailers),
        FN("openRequestFinishOpFd", open_request_finish_op_fd),
        FN("openRequestFinishOpWait", open_request_finish_op_wait),
        FN("serverNew", server_new),
        FN("serverFd", server_fd),
        FN("serverAccept", server_accept),
        FN("serverBindTcp", server_bind_tcp),
        FN("serverBindTcpOpFd", server_bind_tcp_op_fd),
        FN("serverBindTcpOpWait", server_bind_tcp_op_wait),
        FN("serverBindTls", server_bind_tls),
        FN("serverBindTlsOpFd", server_bind_tls_op_fd),
        FN("serverBindTlsOpWait", server_bind_tls_op_wait),
        FN("serverBindQuic", server_bind_quic),
        FN("serverBindQuicOpFd", server_bind_quic_op_fd),
        FN("serverBindQuicOpWait", server_bind_quic_op_wait),
        FN("serverClose", server_close),
        FN("serverCloseOpFd", server_close_op_fd),
        FN("serverCloseOpWait", server_close_op_wait),
        FN("exchangeMethod", exchange_method),
        FN("exchangeScheme", exchange_scheme),
        FN("exchangeAuthority", exchange_authority),
        FN("exchangePath", exchange_path),
        FN("exchangeVersion", exchange_version),
        FN("exchangePeer", exchange_peer),
        FN("exchangeFields", exchange_fields),
        FN("exchangeTakeBody", exchange_take_body),
        FN("exchangeTakeResponder", exchange_take_responder),
        FN("responderRespond", responder_respond),
        FN("responderRespondOpFd", responder_respond_op_fd),
        FN("responderRespondOpWait", responder_respond_op_wait),
        FN("responderRespondBytes", responder_respond_bytes),
        FN("responderRespondBytesOpFd", responder_respond_bytes_op_fd),
        FN("responderRespondBytesOpWait", responder_respond_bytes_op_wait),
        FN("bodyWriterWrite", body_writer_write),
        FN("bodyWriterWriteOpFd", body_writer_write_op_fd),
        FN("bodyWriterWriteOpWait", body_writer_write_op_wait),
        FN("bodyWriterFinish", body_writer_finish),
        FN("bodyWriterFinishWithTrailers", body_writer_finish_with_trailers),
        FN("bodyWriterFinishOpFd", body_writer_finish_op_fd),
        FN("bodyWriterFinishOpWait", body_writer_finish_op_wait),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
