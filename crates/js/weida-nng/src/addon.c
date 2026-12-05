/*
 * The Node-API module over libweida_nng (docs/libraries/nng-js.md): one JS
 * function per weida_nng.h function the package uses, named camelCase
 * without the `weida_nng_` prefix. The eleven socket types and the raw socket
 * share one surface, written once per type in the C ABI (docs/c/nng.md,
 * "Decisions this mapping took"); here each type is one object of the
 * exports, `req`, `rep`, ..., `raw`, holding its functions without the type's
 * prefix (`req.dial` is weida_nng_req_socket_dial, `req.ctxSend`
 * weida_nng_req_ctx_send), made by the macros below from one list per type.
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter. Any
 * other failure throws an instance of the class registered with
 * setErrorClass (NngError), carrying the thread-local record read in the
 * same call (R9) and the kind of failure it is, the name of the Python
 * package's exception class.
 *
 * A call that writes an out-parameter runs in a statement of its own, and
 * the value is read after it: C leaves the order of a call's arguments
 * unspecified, so `f(g(&x), x)` may read x before g writes it.
 *
 * What a call hands out and the package only reads (a message's bytes, a
 * pipe's facts, a dialler's URL, a subscriptions snapshot, the counts of a
 * broadcast) is copied out into plain JS values at once and dropped. The
 * handle wrapper, the error object, the value conversions and the exports
 * every addon has are crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(name, f) \
    static void drop_##name(void *p) { f(p); }
DROP(context, weida_nng_context_drop)
DROP(context_config, weida_nng_context_config_drop)
DROP(context_shutdown_op, weida_nng_context_shutdown_op_drop)
DROP(socket_options, weida_nng_socket_options_drop)
DROP(endpoint_options, weida_nng_endpoint_options_drop)
DROP(tls_config, weida_nng_tls_config_drop)
DROP(pipe_queue, weida_nng_pipe_queue_drop)
DROP(pipe_event, weida_nng_pipe_event_drop)
DROP(device_op, weida_nng_device_op_drop)
DROP(raw_send_op, weida_nng_raw_socket_send_op_drop)
DROP(raw_send_to_op, weida_nng_raw_socket_send_to_op_drop)

/* Every type's socket, dial op and listen op. */
#define SOCKET_DROPS(t) \
    DROP(t##_socket, weida_nng_##t##_socket_drop) \
    DROP(t##_dial_op, weida_nng_##t##_socket_dial_op_drop) \
    DROP(t##_listen_op, weida_nng_##t##_socket_listen_op_drop)
SOCKET_DROPS(req)
SOCKET_DROPS(rep)
SOCKET_DROPS(push)
SOCKET_DROPS(pull)
SOCKET_DROPS(pub)
SOCKET_DROPS(sub)
SOCKET_DROPS(pair0)
SOCKET_DROPS(pair1)
SOCKET_DROPS(surveyor)
SOCKET_DROPS(respondent)
SOCKET_DROPS(bus)
SOCKET_DROPS(raw)

/* The send op of a type whose send waits for room. */
#define SEND_DROP(t) DROP(t##_send_op, weida_nng_##t##_socket_send_op_drop)
SEND_DROP(req)
SEND_DROP(rep)
SEND_DROP(push)
SEND_DROP(pair0)
SEND_DROP(pair1)
SEND_DROP(surveyor)
SEND_DROP(respondent)

/* A context of the four types that have them, and its send op. */
#define CTX_DROPS(t) \
    DROP(t##_ctx, weida_nng_##t##_ctx_drop) \
    DROP(t##_ctx_send_op, weida_nng_##t##_ctx_send_op_drop)
CTX_DROPS(req)
CTX_DROPS(rep)
CTX_DROPS(surveyor)
CTX_DROPS(respondent)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_NNG_##c: \
        return "WEIDA_NNG_" #c;
        NAME(ESTATE)
        NAME(ETIMEDOUT)
        NAME(EOBJECT_CLOSED)
        NAME(EMSGSIZE)
        NAME(ECONNREFUSED)
        NAME(ECONNABORTED)
        NAME(ECONNRESET)
        NAME(EUNREACHABLE)
        NAME(EADDRINUSE)
        NAME(EADDRINVAL)
        NAME(ENOTSUP)
        NAME(EINVALID_VALUE)
        NAME(EWOULD_BLOCK)
        NAME(EPROTO)
        NAME(EPEERAUTH)
        NAME(EPERM)
        NAME(ENOENT)
        NAME(EREADONLY)
        NAME(EWRITEONLY)
        NAME(ECANCELED)
        NAME(EINTERRUPTED)
        NAME(ENOFILES)
        NAME(ESYSERR)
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
 * it (weida_nng/_errors.py). The classes are named for NNG, so the four
 * library codes named like an ABI code are NNG's names (docs/c/nng.md,
 * "Errors"), and the ABI's own codes are Python's: the caller's wait giving
 * up is ETIMEDOUT, a signal EINTR, and the three that are only the ABI's are
 * InvalidArgument, Closed and Panic. */
static const char *kind_of(int code) {
    switch (code) {
#define SAME(c) \
    case WEIDA_NNG_##c: \
        return #c;
        SAME(ESTATE)
        SAME(ETIMEDOUT)
        SAME(EMSGSIZE)
        SAME(ECONNREFUSED)
        SAME(ECONNABORTED)
        SAME(ECONNRESET)
        SAME(EUNREACHABLE)
        SAME(EADDRINUSE)
        SAME(EADDRINVAL)
        SAME(ENOTSUP)
        SAME(EPROTO)
        SAME(EPEERAUTH)
        SAME(EPERM)
        SAME(ENOENT)
        SAME(EREADONLY)
        SAME(EWRITEONLY)
        SAME(ECANCELED)
        SAME(ENOFILES)
        SAME(ESYSERR)
#undef SAME
    case WEIDA_NNG_EOBJECT_CLOSED:
        return "ECLOSED";
    case WEIDA_NNG_EINVALID_VALUE:
        return "EINVAL";
    case WEIDA_NNG_EWOULD_BLOCK:
        return "EAGAIN";
    case WEIDA_NNG_EINTERRUPTED:
        return "EINTR";
    case WEIDA_NNG_EAGAIN:
        return "ETIMEDOUT";
    case WEIDA_NNG_EINTR:
        return "EINTR";
    case WEIDA_NNG_EINVAL:
        return "InvalidArgument";
    case WEIDA_NNG_ECLOSED:
        return "Closed";
    case WEIDA_NNG_EPANIC:
        return "Panic";
    default:
        return "NngError";
    }
}

/* The error of `code` with the library's text `message` (`len` bytes) and
 * NNG's name for the failure, `condition` (NULL for none). The library's
 * text starts with the condition (`NNG_ESTATE: ...`); the message is what
 * follows it, as Python's `cause`. */
static napi_value build(napi_env env, int code, const char *message, size_t len,
                        const char *condition) {
    if (condition) {
        size_t c = strlen(condition);
        if (len >= c + 2 && strncmp(message, condition, c) == 0 && message[c] == ':' &&
            message[c + 1] == ' ') {
            message += c + 2;
            len -= c + 2;
        }
    }
    struct field fields[] = {
        {"kind", js_string(env, kind_of(code), NAPI_AUTO_LENGTH)},
        {"condition", js_string(env, condition, NAPI_AUTO_LENGTH)},
    };
    return error_new(env, code, code_name(code), js_string(env, message, len), fields,
                     sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_nng's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). The
 * ABI's own codes record nothing, so their record is not read: it would show
 * an earlier failure of this thread. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *condition = NULL;
    if (record && code < ABI_EAGAIN) {
        message = weida_nng_last_error_message();
        condition = weida_nng_last_error_condition();
    }
    if (!message)
        message = weida_nng_strerror(code);
    if (!message)
        message = "";
    return build(env, code, message, strlen(message), condition);
}

/* `errorWith(code, message, condition)`: the error of a failure recorded as
 * these values (the Python package's `_errors.build`): `condition` a string
 * or null. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(3);
    int32_t code = 0;
    napi_valuetype type;
    char *condition = NULL;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    if (napi_typeof(env, argv[2], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_null && type != napi_undefined) {
        condition = get_string(env, argv[2]);
        if (!condition)
            return NULL;
    }
    char *message = get_string(env, argv[1]);
    if (!message) {
        free(condition);
        return NULL;
    }
    napi_value err = build(env, code < 0 ? -code : code, message, strlen(message), condition);
    free(message);
    free(condition);
    return err;
}

/* ---- values out ---- */

/* An unsigned count or size: a number up to Number.MAX_SAFE_INTEGER, a
 * BigInt past it. */
static napi_value u64_value(napi_env env, uint64_t v) {
    napi_value out;
    if (v <= 9007199254740991ULL)
        return js_int64(env, (int64_t)v);
    if (napi_create_bigint_uint64(env, v, &out) != napi_ok)
        return throw_napi(env);
    return out;
}

/* Bytes the library handed out (NULL with 0 is empty here). */
static napi_value bytes_of(napi_env env, const uint8_t *data, size_t len) {
    static const uint8_t none[1];
    return bytes_value(env, data ? data : none, data ? len : 0);
}

/* A string the library handed out, "" for NULL. */
static napi_value text_of(napi_env env, const char *s, size_t len) {
    return js_string(env, s ? s : "", s ? len : 0);
}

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

static napi_value new_object(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* The body of a received message, copied out, and the message dropped. */
static napi_value body_value(napi_env env, void *ptr) {
    weida_nng_message *m = ptr;
    size_t len = 0;
    const uint8_t *body = weida_nng_message_body(m, &len);
    napi_value v = bytes_of(env, body, len);
    weida_nng_message_drop(m);
    return v;
}

/* The URL of a finished dial, and the dialler handle dropped (dropping it
 * does not stop the dialler). */
static napi_value dialer_url_value(napi_env env, void *ptr) {
    weida_nng_dialer *d = ptr;
    size_t len = 0;
    const char *url = weida_nng_dialer_url(d, &len);
    napi_value v = text_of(env, url, len);
    weida_nng_dialer_drop(d);
    return v;
}

/* The endpoint a finished listen bound, the only way to learn the port
 * behind a `:0`, and the listener handle dropped. */
static napi_value listener_url_value(napi_env env, void *ptr) {
    weida_nng_listener *l = ptr;
    size_t len = 0;
    const char *url = weida_nng_listener_url(l, &len);
    napi_value v = text_of(env, url, len);
    weida_nng_listener_drop(l);
    return v;
}

/* Copies a pipe's facts out into a plain object and drops the info:
 * `{ id, role, peer, url, localAddr, remoteAddr, uid, gid, pid, tlsVerified,
 * tlsCommonName, tlsAltNames }`, `role` and `peer` as the library's
 * constants (null where the handshake did not tell the peer). */
static napi_value pipe_info_value(napi_env env, weida_nng_pipe_info *p) {
    size_t len = 0;
    int peer = 0, verified = 0;
    uint32_t uid = 0, gid = 0, pid = 0;
    weida_nng_endpoint *e = NULL;
    const char *s;
    napi_value obj = new_object(env), v;
    bool ok = obj != NULL;

    ok = ok && set(env, obj, "id", js_int64(env, weida_nng_pipe_info_id(p)));
    ok = ok && set(env, obj, "role", js_int64(env, weida_nng_pipe_info_role(p)));
    int has_peer = weida_nng_pipe_info_peer(p, &peer);
    ok = ok && set(env, obj, "peer", has_peer == 1 ? js_int64(env, peer) : js_null(env));
    v = js_null(env);
    int has_endpoint = weida_nng_pipe_info_endpoint(p, &e);
    if (has_endpoint == 0 && e) {
        s = weida_nng_endpoint_url(e, &len);
        v = js_string(env, s, len);
        weida_nng_endpoint_drop(e);
    }
    ok = ok && set(env, obj, "url", v);
    s = weida_nng_pipe_info_local_addr(p, &len);
    ok = ok && set(env, obj, "localAddr", js_string(env, s, len));
    s = weida_nng_pipe_info_remote_addr(p, &len);
    ok = ok && set(env, obj, "remoteAddr", js_string(env, s, len));
    int has_credentials = weida_nng_pipe_info_credentials(p, &uid, &gid);
    ok = ok && set(env, obj, "uid", has_credentials == 1 ? js_int64(env, uid) : js_null(env));
    ok = ok && set(env, obj, "gid", has_credentials == 1 ? js_int64(env, gid) : js_null(env));
    int has_pid = weida_nng_pipe_info_credentials_pid(p, &pid);
    ok = ok && set(env, obj, "pid", has_pid == 1 ? js_int64(env, pid) : js_null(env));
    int is_tls = weida_nng_pipe_info_tls_verified(p, &verified);
    ok = ok && set(env, obj, "tlsVerified", is_tls == 1 ? js_bool(env, verified != 0) : js_null(env));
    s = weida_nng_pipe_info_tls_common_name(p, &len);
    ok = ok && set(env, obj, "tlsCommonName", js_string(env, s, len));
    size_t n = weida_nng_pipe_info_tls_alt_name_count(p);
    napi_value names = ok ? new_array(env, n) : NULL;
    ok = ok && names;
    for (size_t i = 0; ok && i < n; i++) {
        s = weida_nng_pipe_info_tls_alt_name(p, i, &len);
        ok = push(env, names, i, text_of(env, s, len));
    }
    ok = ok && set(env, obj, "tlsAltNames", names);
    weida_nng_pipe_info_drop(p);
    return ok ? obj : NULL;
}

/* Copies a snapshot of a socket's pipes out, in id order, and drops it. */
static napi_value pipe_infos_value(napi_env env, weida_nng_pipe_infos *l) {
    size_t n = weida_nng_pipe_infos_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        weida_nng_pipe_info *p = NULL;
        int rc = weida_nng_pipe_infos_at(l, i, &p);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
        } else {
            ok = push(env, arr, i, pipe_info_value(env, p));
        }
    }
    weida_nng_pipe_infos_drop(l);
    return ok ? arr : NULL;
}

/* `{ queued, dropped }`: what a broadcast became. */
static napi_value broadcast_value(napi_env env, size_t queued, size_t dropped) {
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "queued", u64_value(env, queued)) ||
        !set(env, obj, "dropped", u64_value(env, dropped)))
        return NULL;
    return obj;
}

/* ---- values in ---- */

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

/* A message made of `header` and `body` (both Uint8Arrays), which go out in
 * that order; NULL with an error thrown. The caller drops it. */
static weida_nng_message *message_of(napi_env env, napi_value header, napi_value body) {
    const uint8_t *h = NULL, *b = NULL;
    size_t hlen = 0, blen = 0;
    weida_nng_message *m = NULL;
    if (!get_bytes(env, header, &h, &hlen) || !get_bytes(env, body, &b, &blen))
        return NULL;
    int rc = weida_nng_message_from_parts(h, hlen, b, blen, &m);
    if (rc < 0) {
        throw_rc(env, rc);
        return NULL;
    }
    return m;
}

/* ---- function shapes ---- */

/* `js(h) -> fd`: a readiness descriptor (R11). */
#define FD(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        int64_t fd = -1; \
        const ctype *p = live(env, argv[0], dropfn); \
        if (!p) \
            return NULL; \
        int rc = f(p, &fd); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return js_int64(env, fd); \
    }

/* `js(h) -> undefined`: a call answering 0. */
#define CALL0(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const ctype *h = live(env, argv[0], dropfn); \
        if (!h) \
            return NULL; \
        int rc = f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `js(h) -> number`: a count, a size or an id, never a failure. */
#define COUNT(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const ctype *h = live(env, argv[0], dropfn); \
        if (!h) \
            return NULL; \
        uint64_t n = (uint64_t)f(h); \
        return u64_value(env, n); \
    }

/* `js(h, n)`: an unsigned integer setter. */
#define SET_U64(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t v = 0; \
        const ctype *h = live(env, argv[0], dropfn); \
        if (!h || !get_u64(env, argv[1], UINT64_MAX, &v)) \
            return NULL; \
        int rc = f(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `js(h, n)`: a signed setter, negative for none (R7). */
#define SET_I64(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        int64_t v = 0; \
        const ctype *h = live(env, argv[0], dropfn); \
        if (!h || !get_i64(env, argv[1], &v)) \
            return NULL; \
        int rc = f(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `js(h, Uint8Array)`: bytes, copied by C. */
#define SET_BYTES(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const ctype *h = live(env, argv[0], dropfn); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = f(h, data, len); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `js(op) -> true | AGAIN`: the wait of an op that yields nothing. */
#define WAIT0(js, f, ctype, dropfn) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const ctype *op = live(env, argv[0], dropfn); \
        if (!op) \
            return NULL; \
        int rc = f(op, 0); \
        return outcome(env, rc, NULL, NULL); \
    }

/* ---- the surface of every socket type ---- */

/* `new(ctx, options | null) -> socket` */
#define NEW_SOCKET(t) \
    static napi_value t##_new(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        void *options = NULL; \
        weida_nng_##t##_socket *out = NULL; \
        const weida_nng_context *ctx = live(env, argv[0], drop_context); \
        if (!ctx || !optional(env, argv[1], drop_socket_options, &options)) \
            return NULL; \
        int rc = weida_nng_##t##_socket_new(ctx, options, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_socket); \
    }

/* `dial(h, url, endpointOptions | null) -> op`, `listen(...)`, their fds
 * and waits (the URL), `dialNonblocking(h, url) -> url`, `notify(h, queue |
 * null)`, `pipeCount`, `pipeInfos`, `protocol` and `close`. */
#define ENDPOINT(t) \
    static napi_value t##_dial(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        void *options = NULL; \
        weida_nng_##t##_socket_dial_op *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h || !optional(env, argv[2], drop_endpoint_options, &options)) \
            return NULL; \
        char *url = get_string(env, argv[1]); \
        if (!url) \
            return NULL; \
        int rc = options ? weida_nng_##t##_socket_dial_with(h, url, options, &out) \
                         : weida_nng_##t##_socket_dial(h, url, &out); \
        free(url); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_dial_op); \
    } \
    FD(t##_dial_op_fd, weida_nng_##t##_socket_dial_op_fd, weida_nng_##t##_socket_dial_op, \
       drop_##t##_dial_op) \
    static napi_value t##_dial_op_wait(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_dialer *d = NULL; \
        const weida_nng_##t##_socket_dial_op *op = live(env, argv[0], drop_##t##_dial_op); \
        if (!op) \
            return NULL; \
        int rc = weida_nng_##t##_socket_dial_op_wait(op, 0, &d); \
        return outcome(env, rc, dialer_url_value, d); \
    } \
    static napi_value t##_listen(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        void *options = NULL; \
        weida_nng_##t##_socket_listen_op *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h || !optional(env, argv[2], drop_endpoint_options, &options)) \
            return NULL; \
        char *url = get_string(env, argv[1]); \
        if (!url) \
            return NULL; \
        int rc = options ? weida_nng_##t##_socket_listen_with(h, url, options, &out) \
                         : weida_nng_##t##_socket_listen(h, url, &out); \
        free(url); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_listen_op); \
    } \
    FD(t##_listen_op_fd, weida_nng_##t##_socket_listen_op_fd, weida_nng_##t##_socket_listen_op, \
       drop_##t##_listen_op) \
    static napi_value t##_listen_op_wait(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_listener *l = NULL; \
        const weida_nng_##t##_socket_listen_op *op = live(env, argv[0], drop_##t##_listen_op); \
        if (!op) \
            return NULL; \
        int rc = weida_nng_##t##_socket_listen_op_wait(op, 0, &l); \
        return outcome(env, rc, listener_url_value, l); \
    } \
    static napi_value t##_dial_nonblocking(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_nng_dialer *d = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        char *url = get_string(env, argv[1]); \
        if (!url) \
            return NULL; \
        int rc = weida_nng_##t##_socket_dial_nonblocking(h, url, &d); \
        free(url); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return dialer_url_value(env, d); \
    } \
    static napi_value t##_notify(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        void *queue = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h || !optional(env, argv[1], drop_pipe_queue, &queue)) \
            return NULL; \
        int rc = weida_nng_##t##_socket_notify(h, queue); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    } \
    COUNT(t##_pipe_count, weida_nng_##t##_socket_pipe_count, weida_nng_##t##_socket, \
          drop_##t##_socket) \
    static napi_value t##_pipe_infos(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_pipe_infos *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        int rc = weida_nng_##t##_socket_pipe_infos(h, &out); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return pipe_infos_value(env, out); \
    } \
    static napi_value t##_protocol(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        int protocol = weida_nng_##t##_socket_protocol(h); \
        return protocol < 0 ? throw_rc(env, protocol) : js_int64(env, protocol); \
    } \
    CALL0(t##_close, weida_nng_##t##_socket_close, weida_nng_##t##_socket, drop_##t##_socket)

#define ENDPOINT_PROPS(t) \
    FN("dial", t##_dial), FN("dialOpFd", t##_dial_op_fd), FN("dialOpWait", t##_dial_op_wait), \
        FN("listen", t##_listen), FN("listenOpFd", t##_listen_op_fd), \
        FN("listenOpWait", t##_listen_op_wait), FN("dialNonblocking", t##_dial_nonblocking), \
        FN("notify", t##_notify), FN("pipeCount", t##_pipe_count), \
        FN("pipeInfos", t##_pipe_infos), FN("protocol", t##_protocol), FN("close", t##_close)

/* `recv(h) -> Uint8Array | AGAIN` (a try, R3a), `recvFd(h)`. */
#define RECEIVES(t) \
    static napi_value t##_recv(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_message *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        int rc = weida_nng_##t##_socket_recv(h, 0, &out); \
        return outcome(env, rc, body_value, out); \
    } \
    FD(t##_recv_fd, weida_nng_##t##_socket_recv_fd, weida_nng_##t##_socket, drop_##t##_socket)

#define RECEIVES_PROPS(t) FN("recv", t##_recv), FN("recvFd", t##_recv_fd)

/* `send(h, body) -> op`, its fd and wait: a send that waits for room. */
#define SENDS(t) \
    static napi_value t##_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        weida_nng_##t##_socket_send_op *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_nng_##t##_socket_send(h, data, len, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_send_op); \
    } \
    FD(t##_send_op_fd, weida_nng_##t##_socket_send_op_fd, weida_nng_##t##_socket_send_op, \
       drop_##t##_send_op) \
    WAIT0(t##_send_op_wait, weida_nng_##t##_socket_send_op_wait, weida_nng_##t##_socket_send_op, \
          drop_##t##_send_op)

#define SENDS_PROPS(t) \
    FN("send", t##_send), FN("sendOpFd", t##_send_op_fd), FN("sendOpWait", t##_send_op_wait)

/* `trySend(h, body)`: queued now, or ETIMEDOUT when no peer can take it. */
#define TRY_SENDS(t) \
    SET_BYTES(t##_try_send, weida_nng_##t##_socket_try_send, weida_nng_##t##_socket, \
              drop_##t##_socket)

/* `send(h, body) -> { queued, dropped }`: PUB and BUS never wait. */
#define BROADCASTS(t) \
    static napi_value t##_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0, queued = 0, dropped = 0; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_nng_##t##_socket_send(h, data, len, &queued, &dropped); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return broadcast_value(env, queued, dropped); \
    }

/* `context(h)`, `implicitContext(h)` and the context's own functions:
 * `ctxId`, `ctxSend` (an op) with its fd and wait, `ctxRecv` (a try) and
 * `ctxRecvFd`. */
#define CONTEXTS(t) \
    static napi_value t##_context(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_##t##_ctx *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        int rc = weida_nng_##t##_socket_context(h, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_ctx); \
    } \
    static napi_value t##_implicit_context(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_##t##_ctx *out = NULL; \
        const weida_nng_##t##_socket *h = live(env, argv[0], drop_##t##_socket); \
        if (!h) \
            return NULL; \
        int rc = weida_nng_##t##_socket_implicit_context(h, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_ctx); \
    } \
    COUNT(t##_ctx_id, weida_nng_##t##_ctx_id, weida_nng_##t##_ctx, drop_##t##_ctx) \
    static napi_value t##_ctx_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        weida_nng_##t##_ctx_send_op *out = NULL; \
        const weida_nng_##t##_ctx *c = live(env, argv[0], drop_##t##_ctx); \
        if (!c || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_nng_##t##_ctx_send(c, data, len, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_ctx_send_op); \
    } \
    FD(t##_ctx_send_op_fd, weida_nng_##t##_ctx_send_op_fd, weida_nng_##t##_ctx_send_op, \
       drop_##t##_ctx_send_op) \
    WAIT0(t##_ctx_send_op_wait, weida_nng_##t##_ctx_send_op_wait, weida_nng_##t##_ctx_send_op, \
          drop_##t##_ctx_send_op) \
    static napi_value t##_ctx_recv(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_nng_message *out = NULL; \
        const weida_nng_##t##_ctx *c = live(env, argv[0], drop_##t##_ctx); \
        if (!c) \
            return NULL; \
        int rc = weida_nng_##t##_ctx_recv(c, 0, &out); \
        return outcome(env, rc, body_value, out); \
    } \
    FD(t##_ctx_recv_fd, weida_nng_##t##_ctx_recv_fd, weida_nng_##t##_ctx, drop_##t##_ctx)

#define CONTEXTS_PROPS(t) \
    FN("context", t##_context), FN("implicitContext", t##_implicit_context), \
        FN("ctxId", t##_ctx_id), FN("ctxSend", t##_ctx_send), \
        FN("ctxSendOpFd", t##_ctx_send_op_fd), FN("ctxSendOpWait", t##_ctx_send_op_wait), \
        FN("ctxRecv", t##_ctx_recv), FN("ctxRecvFd", t##_ctx_recv_fd)

/* A counter or a reading of one socket type. */
#define SOCKET_COUNT(js, t, f) \
    COUNT(js, weida_nng_##t##_socket_##f, weida_nng_##t##_socket, drop_##t##_socket)

/* REQ */
NEW_SOCKET(req)
ENDPOINT(req)
RECEIVES(req)
SENDS(req)
CONTEXTS(req)
SOCKET_COUNT(req_resend_time_us, req, resend_time_us)

/* REP */
NEW_SOCKET(rep)
ENDPOINT(rep)
RECEIVES(rep)
SENDS(rep)
CONTEXTS(rep)
SOCKET_COUNT(rep_dropped, rep, dropped)

/* PUSH */
NEW_SOCKET(push)
ENDPOINT(push)
SENDS(push)
TRY_SENDS(push)

/* PULL */
NEW_SOCKET(pull)
ENDPOINT(pull)
RECEIVES(pull)

/* PUB */
NEW_SOCKET(pub)
ENDPOINT(pub)
BROADCASTS(pub)

/* SUB */
NEW_SOCKET(sub)
ENDPOINT(sub)
RECEIVES(sub)
SET_BYTES(sub_subscribe, weida_nng_sub_socket_subscribe, weida_nng_sub_socket, drop_sub_socket)
SET_BYTES(sub_unsubscribe, weida_nng_sub_socket_unsubscribe, weida_nng_sub_socket,
          drop_sub_socket)
SOCKET_COUNT(sub_discarded, sub, discarded)

/* `subscriptions(h) -> Uint8Array[]`: a snapshot, copied out and dropped. */
static napi_value sub_subscriptions(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nng_subscriptions *l = NULL;
    const weida_nng_sub_socket *h = live(env, argv[0], drop_sub_socket);
    if (!h)
        return NULL;
    int rc = weida_nng_sub_socket_subscriptions(h, &l);
    if (rc < 0)
        return throw_rc(env, rc);
    size_t n = weida_nng_subscriptions_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        size_t len = 0;
        const uint8_t *prefix = weida_nng_subscriptions_at(l, i, &len);
        ok = push(env, arr, i, bytes_of(env, prefix, len));
    }
    weida_nng_subscriptions_drop(l);
    return ok ? arr : NULL;
}

/* PAIR v0 */
NEW_SOCKET(pair0)
ENDPOINT(pair0)
RECEIVES(pair0)
SENDS(pair0)
TRY_SENDS(pair0)

/* PAIR v1 */
NEW_SOCKET(pair1)
ENDPOINT(pair1)
RECEIVES(pair1)
SENDS(pair1)
TRY_SENDS(pair1)
SOCKET_COUNT(pair1_dropped_over_ttl, pair1, dropped_over_ttl)
SOCKET_COUNT(pair1_max_ttl, pair1, max_ttl)

/* SURVEYOR */
NEW_SOCKET(surveyor)
ENDPOINT(surveyor)
RECEIVES(surveyor)
SENDS(surveyor)
CONTEXTS(surveyor)
SOCKET_COUNT(surveyor_survey_time_us, surveyor, survey_time_us)
SOCKET_COUNT(surveyor_discarded_late, surveyor, discarded_late)

/* RESPONDENT */
NEW_SOCKET(respondent)
ENDPOINT(respondent)
RECEIVES(respondent)
SENDS(respondent)
CONTEXTS(respondent)
SOCKET_COUNT(respondent_dropped, respondent, dropped)

/* BUS */
NEW_SOCKET(bus)
ENDPOINT(bus)
RECEIVES(bus)
BROADCASTS(bus)

/* ---- the raw socket ---- */

ENDPOINT(raw)

/* `open(ctx, protocol, options | null) -> socket` */
static napi_value raw_open(napi_env env, napi_callback_info info) {
    ARGS(3);
    int32_t protocol = 0;
    void *options = NULL;
    weida_nng_raw_socket *out = NULL;
    const weida_nng_context *ctx = live(env, argv[0], drop_context);
    if (!ctx || !get_i32(env, argv[1], &protocol) ||
        !optional(env, argv[2], drop_socket_options, &options))
        return NULL;
    int rc = weida_nng_raw_socket_open(ctx, protocol, options, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_raw_socket);
}

/* `recv(h) -> { pipe, header, body } | AGAIN`: the message exactly as it
 * arrived and the pipe it came in on. */
static napi_value raw_recv(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint32_t pipe = 0;
    weida_nng_message *m = NULL;
    const weida_nng_raw_socket *h = live(env, argv[0], drop_raw_socket);
    if (!h)
        return NULL;
    int rc = weida_nng_raw_socket_recv(h, 0, &pipe, &m);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    size_t hlen = 0, blen = 0;
    const uint8_t *header = weida_nng_message_header(m, &hlen);
    const uint8_t *body = weida_nng_message_body(m, &blen);
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "pipe", js_int64(env, pipe)) &&
              set(env, obj, "header", bytes_of(env, header, hlen)) &&
              set(env, obj, "body", bytes_of(env, body, blen));
    weida_nng_message_drop(m);
    return ok ? obj : NULL;
}

FD(raw_recv_fd, weida_nng_raw_socket_recv_fd, weida_nng_raw_socket, drop_raw_socket)

/* `send(h, header, body) -> op`: to the pipe the protocol picks. */
static napi_value raw_send(napi_env env, napi_callback_info info) {
    ARGS(3);
    weida_nng_raw_socket_send_op *out = NULL;
    const weida_nng_raw_socket *h = live(env, argv[0], drop_raw_socket);
    if (!h)
        return NULL;
    weida_nng_message *m = message_of(env, argv[1], argv[2]);
    if (!m)
        return NULL;
    int rc = weida_nng_raw_socket_send(h, m, &out);
    weida_nng_message_drop(m);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_raw_send_op);
}

FD(raw_send_op_fd, weida_nng_raw_socket_send_op_fd, weida_nng_raw_socket_send_op,
   drop_raw_send_op)

/* `sendOpWait(op) -> pipe | AGAIN` */
static napi_value raw_send_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint32_t pipe = 0;
    const weida_nng_raw_socket_send_op *op = live(env, argv[0], drop_raw_send_op);
    if (!op)
        return NULL;
    int rc = weida_nng_raw_socket_send_op_wait(op, 0, &pipe);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return js_int64(env, pipe);
}

/* `sendTo(h, pipe, header, body) -> op` */
static napi_value raw_send_to(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t pipe = 0;
    weida_nng_raw_socket_send_to_op *out = NULL;
    const weida_nng_raw_socket *h = live(env, argv[0], drop_raw_socket);
    if (!h || !get_u64(env, argv[1], UINT32_MAX, &pipe))
        return NULL;
    weida_nng_message *m = message_of(env, argv[2], argv[3]);
    if (!m)
        return NULL;
    int rc = weida_nng_raw_socket_send_to(h, (uint32_t)pipe, m, &out);
    weida_nng_message_drop(m);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_raw_send_to_op);
}

FD(raw_send_to_op_fd, weida_nng_raw_socket_send_to_op_fd, weida_nng_raw_socket_send_to_op,
   drop_raw_send_to_op)
WAIT0(raw_send_to_op_wait, weida_nng_raw_socket_send_to_op_wait, weida_nng_raw_socket_send_to_op,
      drop_raw_send_to_op)

/* `sendToAll(h, header, body) -> { queued, dropped }` */
static napi_value raw_send_to_all(napi_env env, napi_callback_info info) {
    ARGS(3);
    size_t queued = 0, dropped = 0;
    const weida_nng_raw_socket *h = live(env, argv[0], drop_raw_socket);
    if (!h)
        return NULL;
    weida_nng_message *m = message_of(env, argv[1], argv[2]);
    if (!m)
        return NULL;
    int rc = weida_nng_raw_socket_send_to_all(h, m, &queued, &dropped);
    weida_nng_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    return broadcast_value(env, queued, dropped);
}

/* `sendToAllExcluding(h, pipe, header, body) -> { queued, dropped }` */
static napi_value raw_send_to_all_excluding(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t pipe = 0;
    size_t queued = 0, dropped = 0;
    const weida_nng_raw_socket *h = live(env, argv[0], drop_raw_socket);
    if (!h || !get_u64(env, argv[1], UINT32_MAX, &pipe))
        return NULL;
    weida_nng_message *m = message_of(env, argv[2], argv[3]);
    if (!m)
        return NULL;
    int rc = weida_nng_raw_socket_send_to_all_excluding(h, (uint32_t)pipe, m, &queued, &dropped);
    weida_nng_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    return broadcast_value(env, queued, dropped);
}

/* `device(first, second) -> op` */
static napi_value device(napi_env env, napi_callback_info info) {
    ARGS(2);
    weida_nng_device_op *out = NULL;
    const weida_nng_raw_socket *first = live(env, argv[0], drop_raw_socket);
    if (!first)
        return NULL;
    const weida_nng_raw_socket *second = live(env, argv[1], drop_raw_socket);
    if (!second)
        return NULL;
    int rc = weida_nng_device(first, second, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_device_op);
}

FD(device_op_fd, weida_nng_device_op_fd, weida_nng_device_op, drop_device_op)

/* `deviceOpWait(op) -> { forwarded, dropped } | AGAIN` */
static napi_value device_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t forwarded = 0, dropped = 0;
    const weida_nng_device_op *op = live(env, argv[0], drop_device_op);
    if (!op)
        return NULL;
    int rc = weida_nng_device_op_wait(op, 0, &forwarded, &dropped);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "forwarded", u64_value(env, forwarded)) ||
        !set(env, obj, "dropped", u64_value(env, dropped)))
        return NULL;
    return obj;
}

/* ---- the context ---- */

static napi_value context_config_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_nng_context_config *out = NULL;
    int rc = weida_nng_context_config_new(&out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context_config);
}

SET_U64(context_config_set_max_sockets, weida_nng_context_config_set_max_sockets,
        weida_nng_context_config, drop_context_config)
SET_U64(context_config_set_worker_threads, weida_nng_context_config_set_worker_threads,
        weida_nng_context_config, drop_context_config)
SET_U64(context_config_set_close_budget_ms, weida_nng_context_config_set_close_budget_ms,
        weida_nng_context_config, drop_context_config)

/* `contextOwnedWith(config) -> context` */
static napi_value context_owned_with(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nng_context *out = NULL;
    const weida_nng_context_config *config = live(env, argv[0], drop_context_config);
    if (!config)
        return NULL;
    int rc = weida_nng_context_owned_with(config, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context);
}

COUNT(context_socket_count, weida_nng_context_socket_count, weida_nng_context, drop_context)
COUNT(context_max_sockets, weida_nng_context_max_sockets, weida_nng_context, drop_context)
COUNT(context_worker_threads, weida_nng_context_worker_threads, weida_nng_context, drop_context)
COUNT(context_close_budget_us, weida_nng_context_close_budget_us, weida_nng_context, drop_context)
COUNT(context_max_inproc_name_bytes, weida_nng_context_max_inproc_name_bytes, weida_nng_context,
      drop_context)

static napi_value context_is_closed(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_nng_context *ctx = live(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    int closed = weida_nng_context_is_closed(ctx);
    return js_bool(env, closed == 1);
}

/* `contextShutdown(ctx) -> op`: consumes the context (R6). */
static napi_value context_shutdown(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nng_context_shutdown_op *out = NULL;
    weida_nng_context *ctx = take(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    int rc = weida_nng_context_shutdown(ctx, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context_shutdown_op);
}

FD(context_shutdown_op_fd, weida_nng_context_shutdown_op_fd, weida_nng_context_shutdown_op,
   drop_context_shutdown_op)

/* `contextShutdownOpWait(op) -> outstanding | AGAIN` */
static napi_value context_shutdown_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t outstanding = 0;
    const weida_nng_context_shutdown_op *op = live(env, argv[0], drop_context_shutdown_op);
    if (!op)
        return NULL;
    int rc = weida_nng_context_shutdown_op_wait(op, 0, &outstanding);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return u64_value(env, outstanding);
}

/* ---- options ---- */

static napi_value socket_options_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_nng_socket_options *out = NULL;
    int rc = weida_nng_socket_options_new(&out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_socket_options);
}

#define OPTION_U64(js, x) \
    SET_U64(js, weida_nng_socket_options_set_##x, weida_nng_socket_options, drop_socket_options)
#define OPTION_I64(js, x) \
    SET_I64(js, weida_nng_socket_options_set_##x, weida_nng_socket_options, drop_socket_options)
OPTION_U64(socket_options_set_recv_max_size, recv_max_size)
OPTION_I64(socket_options_set_send_depth, send_depth)
OPTION_I64(socket_options_set_recv_depth, recv_depth)
OPTION_I64(socket_options_set_send_timeout_ms, send_timeout_ms)
OPTION_I64(socket_options_set_recv_timeout_ms, recv_timeout_ms)
OPTION_U64(socket_options_set_reconnect_min_ms, reconnect_min_ms)
OPTION_U64(socket_options_set_reconnect_max_ms, reconnect_max_ms)
OPTION_U64(socket_options_set_max_pipes, max_pipes)
OPTION_U64(socket_options_set_handshake_timeout_ms, handshake_timeout_ms)
OPTION_U64(socket_options_set_max_addresses, max_addresses)
OPTION_U64(socket_options_set_max_pipes_per_peer, max_pipes_per_peer)
OPTION_U64(socket_options_set_max_tls_handshakes, max_tls_handshakes)
OPTION_I64(socket_options_set_message_timeout_ms, message_timeout_ms)
OPTION_I64(socket_options_set_idle_timeout_ms, idle_timeout_ms)
OPTION_U64(socket_options_set_resend_time_ms, resend_time_ms)
OPTION_U64(socket_options_set_max_ttl, max_ttl)
OPTION_U64(socket_options_set_survey_time_ms, survey_time_ms)

static napi_value socket_options_set_sub_prefer_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    int flag = 0;
    const weida_nng_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o || !get_flag(env, argv[1], &flag))
        return NULL;
    int rc = weida_nng_socket_options_set_sub_prefer_new(o, flag);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

static napi_value socket_options_set_tls(napi_env env, napi_callback_info info) {
    ARGS(2);
    const weida_nng_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o)
        return NULL;
    const weida_nng_tls_config *tls = live(env, argv[1], drop_tls_config);
    if (!tls)
        return NULL;
    int rc = weida_nng_socket_options_set_tls(o, tls);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

CALL0(socket_options_validate, weida_nng_socket_options_validate, weida_nng_socket_options,
      drop_socket_options)

/* `socketOptionsRead(o) -> { ... }`: every field as the library holds it,
 * defaults included; durations in microseconds, an unset optional null. */
static napi_value socket_options_read(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t v = 0;
    int has = 0;
    const weida_nng_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o)
        return NULL;
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
/* FIELD a plain getter, MAYBE_FIELD one answering 1 (set) or 0. (The
 * Windows headers define OPTIONAL.) */
#define FIELD(key, f) \
    v = (uint64_t)f(o); \
    if (!set(env, obj, key, u64_value(env, v))) \
        return NULL;
#define MAYBE_FIELD(key, f) \
    has = f(o, &v); \
    if (!set(env, obj, key, has == 1 ? u64_value(env, v) : js_null(env))) \
        return NULL;
    FIELD("recvMaxSize", weida_nng_socket_options_recv_max_size)
    MAYBE_FIELD("sendDepth", weida_nng_socket_options_send_depth)
    MAYBE_FIELD("recvDepth", weida_nng_socket_options_recv_depth)
    MAYBE_FIELD("sendTimeoutUs", weida_nng_socket_options_send_timeout_us)
    MAYBE_FIELD("recvTimeoutUs", weida_nng_socket_options_recv_timeout_us)
    FIELD("reconnectMinUs", weida_nng_socket_options_reconnect_min_us)
    FIELD("reconnectMaxUs", weida_nng_socket_options_reconnect_max_us)
    FIELD("maxPipes", weida_nng_socket_options_max_pipes)
    FIELD("handshakeTimeoutUs", weida_nng_socket_options_handshake_timeout_us)
    FIELD("maxAddresses", weida_nng_socket_options_max_addresses)
    FIELD("maxPipesPerPeer", weida_nng_socket_options_max_pipes_per_peer)
    FIELD("maxTlsHandshakes", weida_nng_socket_options_max_tls_handshakes)
    MAYBE_FIELD("messageTimeoutUs", weida_nng_socket_options_message_timeout_us)
    MAYBE_FIELD("idleTimeoutUs", weida_nng_socket_options_idle_timeout_us)
    FIELD("resendTimeUs", weida_nng_socket_options_resend_time_us)
    FIELD("maxTtl", weida_nng_socket_options_max_ttl)
    FIELD("surveyTimeUs", weida_nng_socket_options_survey_time_us)
#undef FIELD
#undef MAYBE_FIELD
    int prefer_new = weida_nng_socket_options_sub_prefer_new(o);
    if (!set(env, obj, "subPreferNew", js_bool(env, prefer_new == 1)))
        return NULL;
    return obj;
}

static napi_value endpoint_options_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_nng_endpoint_options *out = NULL;
    int rc = weida_nng_endpoint_options_new(&out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_endpoint_options);
}

SET_I64(endpoint_options_set_recv_max_size, weida_nng_endpoint_options_set_recv_max_size,
        weida_nng_endpoint_options, drop_endpoint_options)

/* ---- TLS ---- */

static napi_value tls_config_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_nng_tls_config *out = NULL;
    int rc = weida_nng_tls_config_new(&out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_tls_config);
}

static napi_value tls_config_set_auth_mode(napi_env env, napi_callback_info info) {
    ARGS(2);
    int32_t mode = 0;
    const weida_nng_tls_config *c = live(env, argv[0], drop_tls_config);
    if (!c || !get_i32(env, argv[1], &mode))
        return NULL;
    int rc = weida_nng_tls_config_set_auth_mode(c, mode);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

SET_BYTES(tls_config_set_ca_pem, weida_nng_tls_config_set_ca_pem, weida_nng_tls_config,
          drop_tls_config)
SET_BYTES(tls_config_set_cert_pem, weida_nng_tls_config_set_cert_pem, weida_nng_tls_config,
          drop_tls_config)
SET_BYTES(tls_config_set_key_pem, weida_nng_tls_config_set_key_pem, weida_nng_tls_config,
          drop_tls_config)

static napi_value tls_config_set_server_name(napi_env env, napi_callback_info info) {
    ARGS(2);
    char *name = NULL;
    const weida_nng_tls_config *c = live(env, argv[0], drop_tls_config);
    if (!c || !get_optional_string(env, argv[1], &name))
        return NULL;
    int rc = weida_nng_tls_config_set_server_name(c, name);
    free(name);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* ---- the pipe-event queue ---- */

static napi_value pipe_queue_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t bound = 0;
    weida_nng_pipe_queue *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &bound))
        return NULL;
    int rc = weida_nng_pipe_queue_new(bound, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_pipe_queue);
}

FD(pipe_queue_fd, weida_nng_pipe_queue_fd, weida_nng_pipe_queue, drop_pipe_queue)
COUNT(pipe_queue_dropped, weida_nng_pipe_queue_dropped, weida_nng_pipe_queue, drop_pipe_queue)

/* `pipeQueueRecv(q) -> { kind, pipe, event } | AGAIN`: the event's kind (a
 * WEIDA_NNG_PIPE_EV_* constant) and pipe copied out; an `AddPre` event,
 * the question, is kept as `event`, which answers it, and the others are
 * told and dropped here (`event` null). */
static napi_value pipe_queue_recv(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_nng_pipe_event *e = NULL;
    weida_nng_pipe_info *p = NULL;
    const weida_nng_pipe_queue *q = live(env, argv[0], drop_pipe_queue);
    if (!q)
        return NULL;
    int rc = weida_nng_pipe_queue_recv(q, 0, &e);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    int kind = weida_nng_pipe_event_kind(e);
    rc = weida_nng_pipe_event_info(e, &p);
    if (rc < 0) {
        throw_rc(env, rc);
        weida_nng_pipe_event_drop(e);
        return NULL;
    }
    napi_value pipe = pipe_info_value(env, p);
    if (!pipe) {
        weida_nng_pipe_event_drop(e);
        return NULL;
    }
    napi_value event;
    if (kind == WEIDA_NNG_PIPE_EV_ADD_PRE) {
        event = wrap(env, e, drop_pipe_event);
        if (!event)
            return NULL;
    } else {
        weida_nng_pipe_event_drop(e);
        event = js_null(env);
    }
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "kind", js_int64(env, kind)) || !set(env, obj, "pipe", pipe) ||
        !set(env, obj, "event", event))
        return NULL;
    return obj;
}

CALL0(pipe_event_accept, weida_nng_pipe_event_accept, weida_nng_pipe_event, drop_pipe_event)

/* `pipeEventReject(e, cause | null)` */
static napi_value pipe_event_reject(napi_env env, napi_callback_info info) {
    ARGS(2);
    char *cause = NULL;
    const weida_nng_pipe_event *e = live(env, argv[0], drop_pipe_event);
    if (!e || !get_optional_string(env, argv[1], &cause))
        return NULL;
    int rc = weida_nng_pipe_event_reject(e, cause);
    free(cause);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* ---- the tables of the library ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_nng_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_nng_strerror(code), NAPI_AUTO_LENGTH);
}

/* `protocols() -> number[]`: the protocol table's constants, in its order. */
static napi_value protocols(napi_env env, napi_callback_info info) {
    (void)info;
    size_t n = weida_nng_protocol_count();
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        int protocol = weida_nng_protocol_at(i);
        ok = push(env, arr, i, js_int64(env, protocol));
    }
    return ok ? arr : NULL;
}

/* `optionRows() -> { name, scope, honoured, note, honouredBy }[]`: the 50
 * rows of nng_options(5) as the library answers them; `optionCheck(i)`
 * throws a refused row's refusal. */
static napi_value option_rows(napi_env env, napi_callback_info info) {
    (void)info;
    size_t n = weida_nng_option_count();
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        size_t len = 0;
        napi_value row = new_object(env);
        const char *s = weida_nng_option_name(i, &len);
        ok = row && set(env, row, "name", text_of(env, s, len));
        int scope = weida_nng_option_scope(i);
        ok = ok && set(env, row, "scope", js_int64(env, scope));
        int honoured = weida_nng_option_is_honoured(i);
        ok = ok && set(env, row, "honoured", js_bool(env, honoured == 1));
        s = weida_nng_option_note(i, &len);
        ok = ok && set(env, row, "note", text_of(env, s, len));
        s = weida_nng_option_honoured_by(i, &len);
        ok = ok && set(env, row, "honouredBy", js_string(env, s, len));
        ok = ok && push(env, arr, i, row);
    }
    return ok ? arr : NULL;
}

static napi_value option_check(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t i = 0;
    if (!get_u64(env, argv[0], SIZE_MAX, &i))
        return NULL;
    int rc = weida_nng_option_check((size_t)i);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `CONSTANTS`: the constants of weida_nng.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_NNG_" #c, js_int64(env, WEIDA_NNG_##c))) \
        return NULL;
    CONSTANT(ESTATE)
    CONSTANT(ETIMEDOUT)
    CONSTANT(EOBJECT_CLOSED)
    CONSTANT(EMSGSIZE)
    CONSTANT(ECONNREFUSED)
    CONSTANT(ECONNABORTED)
    CONSTANT(ECONNRESET)
    CONSTANT(EUNREACHABLE)
    CONSTANT(EADDRINUSE)
    CONSTANT(EADDRINVAL)
    CONSTANT(ENOTSUP)
    CONSTANT(EINVALID_VALUE)
    CONSTANT(EWOULD_BLOCK)
    CONSTANT(EPROTO)
    CONSTANT(EPEERAUTH)
    CONSTANT(EPERM)
    CONSTANT(ENOENT)
    CONSTANT(EREADONLY)
    CONSTANT(EWRITEONLY)
    CONSTANT(ECANCELED)
    CONSTANT(EINTERRUPTED)
    CONSTANT(ENOFILES)
    CONSTANT(ESYSERR)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(PIPE_QUEUE_CAPACITY)
    CONSTANT(PROTOCOL_PAIR0)
    CONSTANT(PROTOCOL_PAIR1)
    CONSTANT(PROTOCOL_PUB)
    CONSTANT(PROTOCOL_SUB)
    CONSTANT(PROTOCOL_REQ)
    CONSTANT(PROTOCOL_REP)
    CONSTANT(PROTOCOL_PUSH)
    CONSTANT(PROTOCOL_PULL)
    CONSTANT(PROTOCOL_SURVEYOR)
    CONSTANT(PROTOCOL_RESPONDENT)
    CONSTANT(PROTOCOL_BUS)
    CONSTANT(TLS_AUTH_MODE_NONE)
    CONSTANT(TLS_AUTH_MODE_OPTIONAL)
    CONSTANT(TLS_AUTH_MODE_REQUIRED)
    CONSTANT(ROLE_DIAL)
    CONSTANT(ROLE_LISTEN)
    CONSTANT(PIPE_EV_ADD_PRE)
    CONSTANT(PIPE_EV_ADD_POST)
    CONSTANT(PIPE_EV_REM_POST)
    CONSTANT(FULL_BLOCK)
    CONSTANT(FULL_DROP)
    CONSTANT(FULL_DROP_OLDEST)
    CONSTANT(FULL_REJECT_NEWEST)
    CONSTANT(TRANSPORT_TCP)
    CONSTANT(TRANSPORT_TLS_TCP)
    CONSTANT(TRANSPORT_IPC)
    CONSTANT(TRANSPORT_INPROC)
    CONSTANT(HOST_ANY)
    CONSTANT(HOST_IP)
    CONSTANT(HOST_NAME)
    CONSTANT(SCOPE_SOCKET)
    CONSTANT(SCOPE_DIALER)
    CONSTANT(SCOPE_LISTENER)
    CONSTANT(SCOPE_PIPE)
    CONSTANT(SCOPE_TRANSPORT)
    CONSTANT(REFUSAL_NO_SUCH_TRANSPORT)
    CONSTANT(REFUSAL_NOT_THIS_PROTOCOL)
    CONSTANT(REFUSAL_EXPERIMENTAL_UPSTREAM)
    CONSTANT(REFUSAL_REPLACED_BY_RUNTIME)
    CONSTANT(REFUSAL_ABSENT)
    CONSTANT(MAXADDRLEN)
    CONSTANT(MAX_LEGACY_IPC_PATH_BYTES)
    CONSTANT(MAX_INPROC_NAME_BYTES)
    CONSTANT(INPROC_BUFFER_BYTES)
    CONSTANT(DEFAULT_RECV_MAX_SIZE)
    CONSTANT(RECV_MAX_SIZE_UNLIMITED)
    CONSTANT(DEFAULT_RECONNECT_MIN_MS)
    CONSTANT(DEFAULT_RECONNECT_MAX_MS)
    CONSTANT(DEFAULT_MAX_PIPES)
    CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_ADDRESSES)
    CONSTANT(DEFAULT_MAX_PIPES_PER_PEER)
    CONSTANT(DEFAULT_MAX_TLS_HANDSHAKES)
    CONSTANT(DEFAULT_RESEND_TIME_MS)
    CONSTANT(DEFAULT_MAX_TTL)
    CONSTANT(SPEC_MAX_TTL)
    CONSTANT(NNG_MAX_TTL)
    CONSTANT(DEFAULT_SURVEY_TIME_MS)
    CONSTANT(RESEND_GRANULARITY_MS)
    CONSTANT(MAX_QUEUE_DEPTH)
    CONSTANT(DEFAULT_SEND_DEPTH)
    CONSTANT(DEFAULT_RECV_DEPTH)
    CONSTANT(DEFAULT_BROADCAST_SEND_DEPTH)
    CONSTANT(DEFAULT_QUEUE_BYTES)
    CONSTANT(DEFAULT_MAX_SOCKETS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS)
    CONSTANT(TCP_KEEPALIVE_IDLE_S)
    CONSTANT(TCP_KEEPALIVE_INTERVAL_S)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* Defines `exports[name]`, a frozen object of the functions `props`. */
static bool define_type(napi_env env, napi_value exports, const char *name,
                        const napi_property_descriptor *props, size_t n) {
    napi_value obj = new_object(env);
    if (!obj)
        return false;
    if (napi_define_properties(env, obj, n, props) != napi_ok ||
        napi_object_freeze(env, obj) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return set(env, exports, name, obj) != NULL;
}

#define TYPE(name, ...) \
    do { \
        const napi_property_descriptor props[] = {__VA_ARGS__}; \
        if (!define_type(env, exports, name, props, sizeof props / sizeof props[0])) \
            return NULL; \
    } while (0)

/* Loading the module calls nothing of libweida_nng: lib/native.js calls
 * `load` first (load.c). */
NAPI_MODULE_INIT() {
    if (!addon_init(env, exports))
        return NULL;
    napi_value constants_obj = constants(env);
    if (!constants_obj)
        return NULL;

    TYPE("req", FN("new", req_new), ENDPOINT_PROPS(req), RECEIVES_PROPS(req), SENDS_PROPS(req),
         CONTEXTS_PROPS(req), FN("resendTimeUs", req_resend_time_us));
    TYPE("rep", FN("new", rep_new), ENDPOINT_PROPS(rep), RECEIVES_PROPS(rep), SENDS_PROPS(rep),
         CONTEXTS_PROPS(rep), FN("dropped", rep_dropped));
    TYPE("push", FN("new", push_new), ENDPOINT_PROPS(push), SENDS_PROPS(push),
         FN("trySend", push_try_send));
    TYPE("pull", FN("new", pull_new), ENDPOINT_PROPS(pull), RECEIVES_PROPS(pull));
    TYPE("pub", FN("new", pub_new), ENDPOINT_PROPS(pub), FN("send", pub_send));
    TYPE("sub", FN("new", sub_new), ENDPOINT_PROPS(sub), RECEIVES_PROPS(sub),
         FN("subscribe", sub_subscribe), FN("unsubscribe", sub_unsubscribe),
         FN("subscriptions", sub_subscriptions), FN("discarded", sub_discarded));
    TYPE("pair0", FN("new", pair0_new), ENDPOINT_PROPS(pair0), RECEIVES_PROPS(pair0),
         SENDS_PROPS(pair0), FN("trySend", pair0_try_send));
    TYPE("pair1", FN("new", pair1_new), ENDPOINT_PROPS(pair1), RECEIVES_PROPS(pair1),
         SENDS_PROPS(pair1), FN("trySend", pair1_try_send),
         FN("droppedOverTtl", pair1_dropped_over_ttl), FN("maxTtl", pair1_max_ttl));
    TYPE("surveyor", FN("new", surveyor_new), ENDPOINT_PROPS(surveyor), RECEIVES_PROPS(surveyor),
         SENDS_PROPS(surveyor), CONTEXTS_PROPS(surveyor),
         FN("surveyTimeUs", surveyor_survey_time_us),
         FN("discardedLate", surveyor_discarded_late));
    TYPE("respondent", FN("new", respondent_new), ENDPOINT_PROPS(respondent),
         RECEIVES_PROPS(respondent), SENDS_PROPS(respondent), CONTEXTS_PROPS(respondent),
         FN("dropped", respondent_dropped));
    TYPE("bus", FN("new", bus_new), ENDPOINT_PROPS(bus), RECEIVES_PROPS(bus), FN("send", bus_send));
    TYPE("raw", FN("open", raw_open), ENDPOINT_PROPS(raw), FN("recv", raw_recv),
         FN("recvFd", raw_recv_fd), FN("send", raw_send), FN("sendOpFd", raw_send_op_fd),
         FN("sendOpWait", raw_send_op_wait), FN("sendTo", raw_send_to),
         FN("sendToOpFd", raw_send_to_op_fd), FN("sendToOpWait", raw_send_to_op_wait),
         FN("sendToAll", raw_send_to_all), FN("sendToAllExcluding", raw_send_to_all_excluding));

    napi_property_descriptor props[] = {
        {"CONSTANTS", NULL, NULL, NULL, NULL, constants_obj, napi_enumerable, NULL},
        FN("version", version),
        FN("strerror", strerror_),
        FN("errorWith", error_with),
        FN("protocols", protocols),
        FN("optionRows", option_rows),
        FN("optionCheck", option_check),
        FN("contextConfigNew", context_config_new),
        FN("contextConfigSetMaxSockets", context_config_set_max_sockets),
        FN("contextConfigSetWorkerThreads", context_config_set_worker_threads),
        FN("contextConfigSetCloseBudgetMs", context_config_set_close_budget_ms),
        FN("contextOwnedWith", context_owned_with),
        FN("contextSocketCount", context_socket_count),
        FN("contextIsClosed", context_is_closed),
        FN("contextMaxSockets", context_max_sockets),
        FN("contextWorkerThreads", context_worker_threads),
        FN("contextCloseBudgetUs", context_close_budget_us),
        FN("contextMaxInprocNameBytes", context_max_inproc_name_bytes),
        FN("contextShutdown", context_shutdown),
        FN("contextShutdownOpFd", context_shutdown_op_fd),
        FN("contextShutdownOpWait", context_shutdown_op_wait),
        FN("socketOptionsNew", socket_options_new),
        FN("socketOptionsSetRecvMaxSize", socket_options_set_recv_max_size),
        FN("socketOptionsSetSendDepth", socket_options_set_send_depth),
        FN("socketOptionsSetRecvDepth", socket_options_set_recv_depth),
        FN("socketOptionsSetSendTimeoutMs", socket_options_set_send_timeout_ms),
        FN("socketOptionsSetRecvTimeoutMs", socket_options_set_recv_timeout_ms),
        FN("socketOptionsSetReconnectMinMs", socket_options_set_reconnect_min_ms),
        FN("socketOptionsSetReconnectMaxMs", socket_options_set_reconnect_max_ms),
        FN("socketOptionsSetMaxPipes", socket_options_set_max_pipes),
        FN("socketOptionsSetHandshakeTimeoutMs", socket_options_set_handshake_timeout_ms),
        FN("socketOptionsSetMaxAddresses", socket_options_set_max_addresses),
        FN("socketOptionsSetMaxPipesPerPeer", socket_options_set_max_pipes_per_peer),
        FN("socketOptionsSetMaxTlsHandshakes", socket_options_set_max_tls_handshakes),
        FN("socketOptionsSetMessageTimeoutMs", socket_options_set_message_timeout_ms),
        FN("socketOptionsSetIdleTimeoutMs", socket_options_set_idle_timeout_ms),
        FN("socketOptionsSetSubPreferNew", socket_options_set_sub_prefer_new),
        FN("socketOptionsSetResendTimeMs", socket_options_set_resend_time_ms),
        FN("socketOptionsSetMaxTtl", socket_options_set_max_ttl),
        FN("socketOptionsSetSurveyTimeMs", socket_options_set_survey_time_ms),
        FN("socketOptionsSetTls", socket_options_set_tls),
        FN("socketOptionsValidate", socket_options_validate),
        FN("socketOptionsRead", socket_options_read),
        FN("endpointOptionsNew", endpoint_options_new),
        FN("endpointOptionsSetRecvMaxSize", endpoint_options_set_recv_max_size),
        FN("tlsConfigNew", tls_config_new),
        FN("tlsConfigSetAuthMode", tls_config_set_auth_mode),
        FN("tlsConfigSetCaPem", tls_config_set_ca_pem),
        FN("tlsConfigSetCertPem", tls_config_set_cert_pem),
        FN("tlsConfigSetKeyPem", tls_config_set_key_pem),
        FN("tlsConfigSetServerName", tls_config_set_server_name),
        FN("pipeQueueNew", pipe_queue_new),
        FN("pipeQueueFd", pipe_queue_fd),
        FN("pipeQueueRecv", pipe_queue_recv),
        FN("pipeQueueDropped", pipe_queue_dropped),
        FN("pipeEventAccept", pipe_event_accept),
        FN("pipeEventReject", pipe_event_reject),
        FN("device", device),
        FN("deviceOpFd", device_op_fd),
        FN("deviceOpWait", device_op_wait),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
