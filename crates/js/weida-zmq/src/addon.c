/*
 * The Node-API module over libweida_zmq (docs/libraries/zmq-js.md): one JS
 * function per weida_zmq.h function the package uses, named camelCase
 * without the `weida_zmq_` prefix (`reqSocketRecv` is
 * weida_zmq_req_socket_recv). The eleven socket types and the ten halves
 * share their shapes, so their functions are written once per shape, as
 * macros over the type's stem.
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter. A
 * plain call that finds its socket held by an op in flight returns `AGAIN`
 * too (-WEIDA_ZMQ_EAGAIN with no errno name, docs/c/zmq.md "Sockets and
 * threads"), and the JS layer calls it again. The library's own EAGAIN (an
 * expired ZMQ_RCVTIMEO or ZMQ_SNDTIMEO, a full queue under ZMQ_DONTWAIT,
 * a monitor that dropped events) carries the errno name "EAGAIN" and is
 * thrown, never mistaken for "not ready". Any other failure throws an
 * instance of the class registered with setErrorClass (ZmqError), carrying
 * the thread-local record read in the same call (R9) and the kind of
 * failure it is, the name of the Python package's exception class.
 *
 * One call blocks in the library: a split waits for an op in flight on the
 * socket, so it runs as async work on the runtime's thread pool and returns
 * a promise.
 *
 * What a call hands out and the package only reads (a message, an endpoint,
 * a peer list, an event, the counters of a send or a device) is copied out
 * into plain JS values at once and dropped. The handle wrapper, the error
 * object, the value conversions and the exports every addon has are
 * crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(t) \
    static void drop_##t(void *p) { weida_zmq_##t##_drop(p); }
DROP(context_config)
DROP(context)
DROP(context_shutdown_op)
DROP(socket_options)
DROP(monitor)
DROP(monitor_serve_pair_op)
DROP(device)
DROP(proxy_op)
DROP(req_socket)
DROP(rep_socket)
DROP(dealer_socket)
DROP(router_socket)
DROP(pub_socket)
DROP(sub_socket)
DROP(xpub_socket)
DROP(xsub_socket)
DROP(push_socket)
DROP(pull_socket)
DROP(pair_socket)
DROP(req_socket_bind_op)
DROP(rep_socket_bind_op)
DROP(dealer_socket_bind_op)
DROP(router_socket_bind_op)
DROP(pub_socket_bind_op)
DROP(sub_socket_bind_op)
DROP(xpub_socket_bind_op)
DROP(xsub_socket_bind_op)
DROP(push_socket_bind_op)
DROP(pull_socket_bind_op)
DROP(pair_socket_bind_op)
DROP(req_socket_send_op)
DROP(rep_socket_send_op)
DROP(dealer_socket_send_op)
DROP(router_socket_send_op)
DROP(push_socket_send_op)
DROP(pair_socket_send_op)
DROP(dealer_send_send_op)
DROP(router_send_send_op)
DROP(pair_send_send_op)
DROP(dealer_send)
DROP(dealer_recv)
DROP(router_send)
DROP(router_recv)
DROP(pair_send)
DROP(pair_recv)
DROP(xpub_publish)
DROP(xpub_recv)
DROP(xsub_send)
DROP(xsub_recv)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_ZMQ_##c: \
        return "WEIDA_ZMQ_" #c;
        NAME(EFSM)
        NAME(ETERM)
        NAME(EHOSTUNREACH)
        NAME(EMFILE)
        NAME(EINVALID_VALUE)
        NAME(EPROTONOSUPPORT)
        NAME(ENOCOMPATPROTO)
        NAME(EACCES)
        NAME(EADDRINUSE)
        NAME(EADDRNOTAVAIL)
        NAME(ENOTSOCK)
        NAME(EINTERRUPTED)
        NAME(EMTHREAD)
        NAME(EMSGSIZE)
        NAME(ENOTSUP)
        NAME(ETIMEDOUT)
        NAME(ENOENT)
        NAME(EIO)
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
 * it (weida_zmq/_errors.py). The library's codes are libzmq's errno names,
 * two of them under the name libzmq gives them (EINVALID_VALUE is EINVAL,
 * EINTERRUPTED is EINTR); the ABI's own four have names of their own. */
static const char *kind_of(int code) {
    switch (code) {
#define KIND(c, n) \
    case WEIDA_ZMQ_##c: \
        return n;
        KIND(EAGAIN, "EAGAIN")
        KIND(EFSM, "EFSM")
        KIND(ETERM, "ETERM")
        KIND(EHOSTUNREACH, "EHOSTUNREACH")
        KIND(EMFILE, "EMFILE")
        KIND(EINVALID_VALUE, "EINVAL")
        KIND(EPROTONOSUPPORT, "EPROTONOSUPPORT")
        KIND(ENOCOMPATPROTO, "ENOCOMPATPROTO")
        KIND(EACCES, "EACCES")
        KIND(EADDRINUSE, "EADDRINUSE")
        KIND(EADDRNOTAVAIL, "EADDRNOTAVAIL")
        KIND(ENOTSOCK, "ENOTSOCK")
        KIND(EINTERRUPTED, "EINTR")
        KIND(EMTHREAD, "EMTHREAD")
        KIND(EMSGSIZE, "EMSGSIZE")
        KIND(ENOTSUP, "ENOTSUP")
        KIND(ETIMEDOUT, "ETIMEDOUT")
        KIND(ENOENT, "ENOENT")
        KIND(EIO, "EIO")
        KIND(EINTR, "Interrupted")
        KIND(EINVAL, "InvalidArgument")
        KIND(ECLOSED, "Closed")
        KIND(EPANIC, "Panic")
#undef KIND
    default:
        return "ZmqError";
    }
}

/* The error of `code` (positive) with what its record said: `message`, the
 * library's text, and `zmq_errno`, libzmq's errno name of the failure (NULL
 * for a failure of the ABI's own, and for an EAGAIN that is a caller's wait
 * giving up). The text loses its leading errno name (`EFSM: a REQ socket
 * must ...`), which `kind` carries already; `expired` tells the caller's own
 * wait giving up from the library's EAGAIN. */
static napi_value build(napi_env env, int code, const char *message, const char *zmq_errno) {
    size_t n = zmq_errno ? strlen(zmq_errno) : 0;
    if (message && n && strncmp(message, zmq_errno, n) == 0 && message[n] == ':' &&
        message[n + 1] == ' ')
        message += n + 2;
    struct field fields[] = {
        {"kind", js_string(env, kind_of(code), NAPI_AUTO_LENGTH)},
        {"zmqErrno", js_string(env, zmq_errno, NAPI_AUTO_LENGTH)},
        {"expired", js_bool(env, code == WEIDA_ZMQ_EAGAIN && zmq_errno == NULL)},
    };
    return error_new(env, code, code_name(code), js_string(env, message, NAPI_AUTO_LENGTH),
                     fields, sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_zmq's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). Every
 * failure of this library records, the ABI's own codes included, so the
 * record is the call's. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *zmq_errno = NULL;
    if (record) {
        message = weida_zmq_last_error_message();
        zmq_errno = weida_zmq_last_error_errno();
    }
    if (!message)
        message = weida_zmq_strerror(code);
    return build(env, code, message, zmq_errno);
}

/* What a failed call (`rc` negative) answers: `AGAIN` for -WEIDA_ZMQ_EAGAIN
 * with no errno name (not ready yet, or the socket is held by an op in
 * flight), else the error thrown. */
static napi_value failed(napi_env env, int rc) {
    if (rc == -WEIDA_ZMQ_EAGAIN && weida_zmq_last_error_errno() == NULL)
        return again(env);
    return throw_rc(env, rc);
}

/* `errorWith(code, message, zmqErrno)`: the error of a failure the package
 * found itself (the Python package's `_errors.build`): `zmqErrno` a string
 * or null. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(3);
    int32_t code = 0;
    napi_valuetype type;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    char *message = get_string(env, argv[1]);
    if (!message)
        return NULL;
    char *zmq_errno = NULL;
    if (napi_typeof(env, argv[2], &type) != napi_ok) {
        free(message);
        return throw_napi(env);
    }
    if (type != napi_null && type != napi_undefined) {
        zmq_errno = get_string(env, argv[2]);
        if (!zmq_errno) {
            free(message);
            return NULL;
        }
    }
    napi_value err = build(env, code < 0 ? -code : code, message, zmq_errno);
    free(message);
    free(zmq_errno);
    return err;
}

/* ---- values in ---- */

/* A JS array as its length, or false with a TypeError thrown. */
static bool array_length(napi_env env, napi_value v, uint32_t *n, const char *what) {
    bool is = false;
    if (napi_is_array(env, v, &is) != napi_ok || !is) {
        throw_type(env, what);
        return false;
    }
    if (napi_get_array_length(env, v, n) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return true;
}

/* A message handle of the frames in the JS array `v` (Uint8Arrays), which
 * the caller drops; NULL with an error thrown. A send copies it. */
static weida_zmq_message *message_of(napi_env env, napi_value v) {
    uint32_t n = 0;
    const uint8_t *data = NULL;
    size_t len = 0;
    napi_value item;
    weida_zmq_message *m = NULL;
    int rc;
    if (!array_length(env, v, &n, "expected an array of frames"))
        return NULL;
    if (n == 1) {
        if (napi_get_element(env, v, 0, &item) != napi_ok) {
            throw_napi(env);
            return NULL;
        }
        if (!get_bytes(env, item, &data, &len))
            return NULL;
        rc = weida_zmq_message_single(data, len, &m);
        if (rc < 0) {
            throw_rc(env, rc);
            return NULL;
        }
        return m;
    }
    rc = weida_zmq_message_new(&m);
    if (rc < 0) {
        throw_rc(env, rc);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        if (napi_get_element(env, v, i, &item) != napi_ok) {
            weida_zmq_message_drop(m);
            throw_napi(env);
            return NULL;
        }
        if (!get_bytes(env, item, &data, &len)) {
            weida_zmq_message_drop(m);
            return NULL;
        }
        rc = weida_zmq_message_add_frame(m, data, len);
        if (rc < 0) {
            weida_zmq_message_drop(m);
            throw_rc(env, rc);
            return NULL;
        }
    }
    return m;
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

static napi_value new_object(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* A text getter's answer (R7: the exact length, NULL as null). */
static napi_value text_value(napi_env env, const char *s, size_t len) {
    return s ? js_string(env, s, len) : js_null(env);
}

/* Copies a message out into an array of Uint8Arrays and drops it. */
static napi_value frames_value(napi_env env, void *ptr) {
    weida_zmq_message *m = ptr;
    size_t n = weida_zmq_message_len(m);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_message_frame_data(m, i, &len);
        ok = push(env, arr, i, bytes_value(env, data, data ? len : 0));
    }
    weida_zmq_message_drop(m);
    return ok ? arr : NULL;
}

/* Copies an endpoint out into its text and drops it. */
static napi_value endpoint_value(napi_env env, void *ptr) {
    weida_zmq_endpoint *e = ptr;
    size_t len = 0;
    const char *s = weida_zmq_endpoint_text(e, &len);
    napi_value v = js_string(env, s ? s : "", s ? len : 0);
    weida_zmq_endpoint_drop(e);
    return v;
}

/* One peer as a plain object; the peer is the caller's to drop. */
static napi_value peer_value(napi_env env, const weida_zmq_peer *p) {
    napi_value obj = new_object(env), endpoint, credentials;
    weida_zmq_endpoint *e = NULL;
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    size_t len = 0;
    if (!obj)
        return NULL;
    uint64_t id = weida_zmq_peer_id(p);
    int connected = weida_zmq_peer_connected(p);
    int announced = weida_zmq_peer_announced(p);
    uint64_t attempts = weida_zmq_peer_attempts(p);
    bool ok = set(env, obj, "id", js_int64(env, (int64_t)id)) &&
              set(env, obj, "connected", js_bool(env, connected == 1)) &&
              set(env, obj, "announced", js_bool(env, announced == 1)) &&
              set(env, obj, "attempts", js_int64(env, (int64_t)attempts));
    if (!ok)
        return NULL;
    int rc = weida_zmq_peer_endpoint(p, &e);
    if (rc < 0)
        return throw_rc(env, rc);
    endpoint = rc == 1 ? endpoint_value(env, e) : js_null(env);
    if (!set(env, obj, "endpoint", endpoint))
        return NULL;
    const uint8_t *identity = weida_zmq_peer_identity(p, &len);
    if (!set(env, obj, "identity", identity ? bytes_value(env, identity, len) : js_null(env)))
        return NULL;
    const char *user = weida_zmq_peer_user_id(p, &len);
    if (!set(env, obj, "userId", text_value(env, user, len)))
        return NULL;
    rc = weida_zmq_peer_credentials(p, &uid, &gid, &pid);
    if (rc < 0)
        return throw_rc(env, rc);
    if (rc == 1) {
        credentials = new_object(env);
        ok = credentials && set(env, credentials, "uid", js_int64(env, uid)) &&
             set(env, credentials, "gid", js_int64(env, gid)) &&
             set(env, credentials, "pid", pid < 0 ? js_null(env) : js_int64(env, pid));
        if (!ok)
            return NULL;
    } else {
        credentials = js_null(env);
    }
    return set(env, obj, "credentials", credentials);
}

/* Copies a peer list out into an array of plain objects and drops it. */
static napi_value peers_value(napi_env env, void *ptr) {
    weida_zmq_peers *l = ptr;
    size_t n = weida_zmq_peers_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        weida_zmq_peer *p = NULL;
        int rc = weida_zmq_peers_at(l, i, &p);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
            break;
        }
        ok = push(env, arr, i, peer_value(env, p));
        weida_zmq_peer_drop(p);
    }
    weida_zmq_peers_drop(l);
    return ok ? arr : NULL;
}

/* Copies a routing key list out into `{ key, generated }` objects and drops
 * it. */
static napi_value routing_keys_value(napi_env env, void *ptr) {
    weida_zmq_routing_keys *l = ptr;
    size_t n = weida_zmq_routing_keys_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        weida_zmq_routing_key *k = NULL;
        size_t len = 0;
        int rc = weida_zmq_routing_keys_at(l, i, &k);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
            break;
        }
        const uint8_t *data = weida_zmq_routing_key_data(k, &len);
        int generated = weida_zmq_routing_key_is_generated(k);
        napi_value entry = new_object(env);
        ok = entry && set(env, entry, "key", bytes_value(env, data, data ? len : 0)) &&
             set(env, entry, "generated", js_bool(env, generated == 1)) && push(env, arr, i, entry);
        weida_zmq_routing_key_drop(k);
    }
    weida_zmq_routing_keys_drop(l);
    return ok ? arr : NULL;
}

/* Copies a byte list out into an array of Uint8Arrays and drops it. */
static napi_value byte_list_value(napi_env env, void *ptr) {
    weida_zmq_byte_list *l = ptr;
    size_t n = weida_zmq_byte_list_len(l);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_byte_list_at(l, i, &len);
        ok = push(env, arr, i, bytes_value(env, data, data ? len : 0));
    }
    weida_zmq_byte_list_drop(l);
    return ok ? arr : NULL;
}

/* Copies a monitor event out into `{ id, endpoint, reason, value }` and
 * drops it. */
static napi_value event_value(napi_env env, void *ptr) {
    weida_zmq_monitor_event *e = ptr;
    size_t endpoint_len = 0, reason_len = 0;
    uint16_t id = weida_zmq_monitor_event_id(e);
    uint32_t value = weida_zmq_monitor_event_value(e);
    const char *endpoint = weida_zmq_monitor_event_endpoint(e, &endpoint_len);
    const char *reason = weida_zmq_monitor_event_reason(e, &reason_len);
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "id", js_int64(env, id)) &&
              set(env, obj, "endpoint",
                  js_string(env, endpoint ? endpoint : "", endpoint ? endpoint_len : 0)) &&
              set(env, obj, "reason", js_string(env, reason ? reason : "", reason ? reason_len : 0)) &&
              set(env, obj, "value", js_int64(env, value));
    weida_zmq_monitor_event_drop(e);
    return ok ? obj : NULL;
}

static napi_value published_value(napi_env env, const weida_zmq_published *p) {
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "delivered", js_int64(env, (int64_t)p->delivered)) ||
        !set(env, obj, "dropped", js_int64(env, (int64_t)p->dropped)) ||
        !set(env, obj, "unmatched", js_int64(env, (int64_t)p->unmatched)))
        return NULL;
    return obj;
}

static napi_value discarded_value(napi_env env, const weida_zmq_discarded *d) {
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "outgoing", js_int64(env, (int64_t)d->outgoing)) ||
        !set(env, obj, "incoming", js_int64(env, (int64_t)d->incoming)))
        return NULL;
    return obj;
}

static napi_value statistics_value(napi_env env, const weida_zmq_proxy_statistics *s) {
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
#define COUNTER(js, c) \
    if (!set(env, obj, js, js_int64(env, (int64_t)s->c))) \
        return NULL;
    COUNTER("frontendMessagesIn", frontend_in_messages)
    COUNTER("frontendBytesIn", frontend_in_bytes)
    COUNTER("frontendMessagesOut", frontend_out_messages)
    COUNTER("frontendBytesOut", frontend_out_bytes)
    COUNTER("backendMessagesIn", backend_in_messages)
    COUNTER("backendBytesIn", backend_in_bytes)
    COUNTER("backendMessagesOut", backend_out_messages)
    COUNTER("backendBytesOut", backend_out_bytes)
    COUNTER("refused", refused)
#undef COUNTER
    return obj;
}

/* ---- function shapes ---- */

/* `<t>Fd(h) -> number` */
#define FD(t) \
    static napi_value t##_fd(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        int64_t fd = -1; \
        const weida_zmq_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_zmq_##t##_fd(h, &fd); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return js_int64(env, fd); \
    }

/* `<t>(h, string) -> undefined | AGAIN` */
#define TEXT_CALL(t, f) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        char *text = get_string(env, argv[1]); \
        if (!text) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, text); \
        free(text); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_undefined(env); \
    }

/* `<t>(h, Uint8Array) -> undefined | AGAIN` */
#define BYTES_CALL(t, f) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, data, len); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_undefined(env); \
    }

/* `<t>(h) -> number | AGAIN`: a count written to a uint64_t. */
#define COUNT_OUT(t, f) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        uint64_t n = 0; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, &n); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_int64(env, (int64_t)n); \
    }

/* `<t>(h) -> boolean | AGAIN`: a flag written to an int. */
#define FLAG_OUT(t, f) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        int flag = 0; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, &flag); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_bool(env, flag == 1); \
    }

/* `<t>(h) -> value | AGAIN`: a handle written to `out`, copied out by
 * `value` and dropped. */
#define LIST_OUT(t, f, out_t, value) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_##out_t *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return value(env, out); \
    }

/* Every socket type's endpoint surface: new, bind (an op), connect, unbind,
 * disconnect, last endpoint, peer count, connections, socket type, monitor
 * and close. */
#define SOCKET(t) \
    static napi_value t##_new(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        void *options = NULL; \
        weida_zmq_##t *out = NULL; \
        const weida_zmq_context *ctx = live(env, argv[0], drop_context); \
        if (!ctx || !optional(env, argv[1], drop_socket_options, &options)) \
            return NULL; \
        int rc = weida_zmq_##t##_new(ctx, options, &out); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return wrap(env, out, drop_##t); \
    } \
    static napi_value t##_bind(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_zmq_##t##_bind_op *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        char *endpoint = get_string(env, argv[1]); \
        if (!endpoint) \
            return NULL; \
        int rc = weida_zmq_##t##_bind(s, endpoint, &out); \
        free(endpoint); \
        if (rc < 0) \
            return failed(env, rc); \
        return wrap(env, out, drop_##t##_bind_op); \
    } \
    FD(t##_bind_op) \
    static napi_value t##_bind_op_wait(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_endpoint *out = NULL; \
        const weida_zmq_##t##_bind_op *op = live(env, argv[0], drop_##t##_bind_op); \
        if (!op) \
            return NULL; \
        int rc = weida_zmq_##t##_bind_op_wait(op, 0, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return endpoint_value(env, out); \
    } \
    TEXT_CALL(t, connect) \
    TEXT_CALL(t, unbind) \
    static napi_value t##_disconnect(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_zmq_discarded out = {0, 0}; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        char *endpoint = get_string(env, argv[1]); \
        if (!endpoint) \
            return NULL; \
        int rc = weida_zmq_##t##_disconnect(s, endpoint, &out); \
        free(endpoint); \
        if (rc < 0) \
            return failed(env, rc); \
        return discarded_value(env, &out); \
    } \
    static napi_value t##_last_endpoint(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_endpoint *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_last_endpoint(s, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        if (rc == 0) \
            return js_null(env); \
        return endpoint_value(env, out); \
    } \
    COUNT_OUT(t, peer_count) \
    LIST_OUT(t, connections, peers, peers_value) \
    static napi_value t##_socket_type(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        return js_int64(env, weida_zmq_##t##_socket_type(s)); \
    } \
    static napi_value t##_monitor(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t events = 0; \
        weida_zmq_monitor *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s || !get_u64(env, argv[1], UINT16_MAX, &events)) \
            return NULL; \
        int rc = weida_zmq_##t##_monitor(s, (uint16_t)events, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return wrap(env, out, drop_monitor); \
    } \
    static napi_value t##_close(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_close(s); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_undefined(env); \
    }

/* A socket or half that receives: its descriptor and the receive try. */
#define RECEIVES(t) \
    FD(t) \
    static napi_value t##_recv(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_message *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_recv(s, 0, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return frames_value(env, out); \
    }

/* The send of a socket or half that blocks rather than discards: the op,
 * its descriptor and wait, and ZMQ_DONTWAIT's try. */
#define TRANSMITS(t) \
    static napi_value t##_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_zmq_##t##_send_op *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        weida_zmq_message *m = message_of(env, argv[1]); \
        if (!m) \
            return NULL; \
        int rc = weida_zmq_##t##_send(s, m, &out); \
        weida_zmq_message_drop(m); \
        if (rc < 0) \
            return failed(env, rc); \
        return wrap(env, out, drop_##t##_send_op); \
    } \
    FD(t##_send_op) \
    static napi_value t##_send_op_wait(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_zmq_##t##_send_op *op = live(env, argv[0], drop_##t##_send_op); \
        if (!op) \
            return NULL; \
        int rc = weida_zmq_##t##_send_op_wait(op, 0); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_bool(env, true); \
    } \
    static napi_value t##_try_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        weida_zmq_message *m = message_of(env, argv[1]); \
        if (!m) \
            return NULL; \
        int rc = weida_zmq_##t##_try_send(s, m); \
        weida_zmq_message_drop(m); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_undefined(env); \
    }

/* The send of a socket or half that drops and says so: the op's wait
 * answers whether the message was queued. */
#define REPORTS(t) \
    static napi_value t##_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_zmq_##t##_send_op *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        weida_zmq_message *m = message_of(env, argv[1]); \
        if (!m) \
            return NULL; \
        int rc = weida_zmq_##t##_send(s, m, &out); \
        weida_zmq_message_drop(m); \
        if (rc < 0) \
            return failed(env, rc); \
        return wrap(env, out, drop_##t##_send_op); \
    } \
    FD(t##_send_op) \
    static napi_value t##_send_op_wait(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        int sent = WEIDA_ZMQ_SENT_DROPPED; \
        const weida_zmq_##t##_send_op *op = live(env, argv[0], drop_##t##_send_op); \
        if (!op) \
            return NULL; \
        int rc = weida_zmq_##t##_send_op_wait(op, 0, &sent); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_bool(env, sent == WEIDA_ZMQ_SENT_QUEUED); \
    }

/* ZMQ_DONTWAIT's form of a reporting send: whether it was queued. */
#define REPORTS_NOW(t) \
    static napi_value t##_try_send(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        int sent = WEIDA_ZMQ_SENT_DROPPED; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        weida_zmq_message *m = message_of(env, argv[1]); \
        if (!m) \
            return NULL; \
        int rc = weida_zmq_##t##_try_send(s, m, &sent); \
        weida_zmq_message_drop(m); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_bool(env, sent == WEIDA_ZMQ_SENT_QUEUED); \
    }

/* A publish (`f` is publish, or send for XSUB's upstream messages), which
 * never waits for room: the counters of what it reached. */
#define PUBLISHES(t, f) \
    static napi_value t##_##f(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_zmq_published out = {0, 0, 0}; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        weida_zmq_message *m = message_of(env, argv[1]); \
        if (!m) \
            return NULL; \
        int rc = weida_zmq_##t##_##f(s, m, &out); \
        weida_zmq_message_drop(m); \
        if (rc < 0) \
            return failed(env, rc); \
        return published_value(env, &out); \
    }

/* A publisher's view of its subscribers. */
#define SUBSCRIBERS(t) \
    COUNT_OUT(t, subscriber_count) \
    static napi_value t##_anybody_wants(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        int wants = 0; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_zmq_##t##_anybody_wants(s, data, len, &wants); \
        if (rc < 0) \
            return failed(env, rc); \
        return js_bool(env, wants == 1); \
    }

#define SUBSCRIBES(t) \
    BYTES_CALL(t, subscribe) \
    BYTES_CALL(t, unsubscribe)

/* A device end of a socket. */
#define DEVICE(t) \
    static napi_value t##_as_device(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_device *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_as_device(s, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return wrap(env, out, drop_device); \
    }

/* XPUB's extras: the receive a forwarding device uses, and the refusal of
 * the subscription that arrived last. */
#define FORWARDS(t) \
    static napi_value t##_recv_forwarded(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_zmq_message *out = NULL; \
        const weida_zmq_##t *s = live(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        int rc = weida_zmq_##t##_recv_forwarded(s, 0, &out); \
        if (rc < 0) \
            return failed(env, rc); \
        return frames_value(env, out); \
    } \
    TEXT_CALL(t, refuse)

/* ---- the split: async work, since it waits for an op in flight ---- */

struct split {
    napi_async_work work;
    napi_deferred deferred;
    void *socket;
    void *first, *second;
    drop_fn drop_first, drop_second;
    int rc;
    /* The record of a failed split, copied on the thread that read it. */
    char *message, *zmq_errno;
};

static char *copy_text(const char *s) {
    if (!s)
        return NULL;
    size_t n = strlen(s) + 1;
    char *c = malloc(n);
    if (c)
        memcpy(c, s, n);
    return c;
}

/* Runs on the pool thread: the record is that thread's, so it is copied
 * there. */
static void split_failed(struct split *w) {
    w->message = copy_text(weida_zmq_last_error_message());
    w->zmq_errno = copy_text(weida_zmq_last_error_errno());
}

static void split_free(napi_env env, struct split *w) {
    if (w->work)
        napi_delete_async_work(env, w->work);
    free(w->message);
    free(w->zmq_errno);
    free(w);
}

static void split_complete(napi_env env, napi_status status, void *data) {
    struct split *w = data;
    napi_value result = NULL, first, second;
    bool resolved = false;
    if (status == napi_ok && w->rc >= 0) {
        void *a = w->first, *b = w->second;
        w->first = w->second = NULL;
        first = wrap(env, a, w->drop_first);
        if (!first) {
            w->drop_second(b);
        } else {
            second = wrap(env, b, w->drop_second);
            result = second ? new_array(env, 2) : NULL;
            resolved = result && push(env, result, 0, first) && push(env, result, 1, second);
        }
    } else if (status == napi_ok) {
        result = build(env, -w->rc, w->message, w->zmq_errno);
    }
    if (resolved) {
        napi_resolve_deferred(env, w->deferred, result);
    } else {
        /* A failure to make the value is pending as an exception: it is the
         * rejection. */
        bool pending = false;
        napi_is_exception_pending(env, &pending);
        if (pending)
            napi_get_and_clear_last_exception(env, &result);
        if (!result)
            napi_create_string_utf8(env, "the split could not complete", NAPI_AUTO_LENGTH, &result);
        napi_reject_deferred(env, w->deferred, result);
    }
    split_free(env, w);
}

/* Queues the split `execute` runs of the socket `s`, which the caller took
 * (R6: it is consumed on every path), and returns the promise of its
 * halves, `[first, second]`. */
static napi_value split_start(napi_env env, void *s, napi_async_execute_callback execute,
                              drop_fn drop_socket, drop_fn drop_first, drop_fn drop_second) {
    napi_value promise, name;
    struct split *w = calloc(1, sizeof *w);
    if (!w) {
        drop_socket(s);
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    w->socket = s;
    w->drop_first = drop_first;
    w->drop_second = drop_second;
    if (napi_create_string_utf8(env, "weida-zmq split", NAPI_AUTO_LENGTH, &name) != napi_ok ||
        napi_create_async_work(env, NULL, name, execute, split_complete, w, &w->work) != napi_ok) {
        drop_socket(s);
        split_free(env, w);
        return throw_napi(env);
    }
    if (napi_create_promise(env, &w->deferred, &promise) != napi_ok) {
        drop_socket(s);
        split_free(env, w);
        return throw_napi(env);
    }
    if (napi_queue_async_work(env, w->work) != napi_ok) {
        /* The deferred is settled so the promise is not left pending. */
        napi_value err = NULL;
        drop_socket(s);
        throw_napi(env);
        napi_get_and_clear_last_exception(env, &err);
        napi_reject_deferred(env, w->deferred, err);
        split_free(env, w);
    }
    return promise;
}

/* `<t>Split(h) -> Promise<[first, second]>` */
#define SPLITS(t, a, b) \
    static void t##_split_execute(napi_env env, void *data) { \
        (void)env; \
        struct split *w = data; \
        weida_zmq_##a *first = NULL; \
        weida_zmq_##b *second = NULL; \
        w->rc = weida_zmq_##t##_split(w->socket, &first, &second); \
        w->socket = NULL; \
        w->first = first; \
        w->second = second; \
        if (w->rc < 0) \
            split_failed(w); \
    } \
    static napi_value t##_split(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        void *s = take(env, argv[0], drop_##t); \
        if (!s) \
            return NULL; \
        return split_start(env, s, t##_split_execute, drop_##t, drop_##a, drop_##b); \
    }

/* ---- the eleven sockets and the ten halves ---- */

SOCKET(req_socket)
RECEIVES(req_socket)
TRANSMITS(req_socket)
FLAG_OUT(req_socket, awaiting_reply)

SOCKET(rep_socket)
RECEIVES(rep_socket)
REPORTS(rep_socket)
FLAG_OUT(rep_socket, owes_reply)

SOCKET(dealer_socket)
RECEIVES(dealer_socket)
TRANSMITS(dealer_socket)
SPLITS(dealer_socket, dealer_send, dealer_recv)
DEVICE(dealer_socket)

SOCKET(router_socket)
RECEIVES(router_socket)
REPORTS(router_socket)
REPORTS_NOW(router_socket)
LIST_OUT(router_socket, peers, routing_keys, routing_keys_value)
SPLITS(router_socket, router_send, router_recv)
DEVICE(router_socket)

SOCKET(pub_socket)
PUBLISHES(pub_socket, publish)
SUBSCRIBERS(pub_socket)
DEVICE(pub_socket)

SOCKET(sub_socket)
RECEIVES(sub_socket)
SUBSCRIBES(sub_socket)
LIST_OUT(sub_socket, subscriptions, byte_list, byte_list_value)
DEVICE(sub_socket)

SOCKET(xpub_socket)
RECEIVES(xpub_socket)
FORWARDS(xpub_socket)
PUBLISHES(xpub_socket, publish)
SUBSCRIBERS(xpub_socket)
SUBSCRIBES(xpub_socket)
SPLITS(xpub_socket, xpub_publish, xpub_recv)
DEVICE(xpub_socket)

SOCKET(xsub_socket)
RECEIVES(xsub_socket)
PUBLISHES(xsub_socket, send)
SUBSCRIBES(xsub_socket)
LIST_OUT(xsub_socket, subscriptions, byte_list, byte_list_value)
SPLITS(xsub_socket, xsub_send, xsub_recv)
DEVICE(xsub_socket)

SOCKET(push_socket)
TRANSMITS(push_socket)
DEVICE(push_socket)

SOCKET(pull_socket)
RECEIVES(pull_socket)
DEVICE(pull_socket)

SOCKET(pair_socket)
RECEIVES(pair_socket)
TRANSMITS(pair_socket)
FLAG_OUT(pair_socket, has_peer)
SPLITS(pair_socket, pair_send, pair_recv)
DEVICE(pair_socket)

TRANSMITS(dealer_send)
RECEIVES(dealer_recv)
REPORTS(router_send)
REPORTS_NOW(router_send)
LIST_OUT(router_send, peers, routing_keys, routing_keys_value)
RECEIVES(router_recv)
LIST_OUT(router_recv, peers, routing_keys, routing_keys_value)
TRANSMITS(pair_send)
RECEIVES(pair_recv)
PUBLISHES(xpub_publish, publish)
SUBSCRIBERS(xpub_publish)
RECEIVES(xpub_recv)
FORWARDS(xpub_recv)
SUBSCRIBES(xpub_recv)
PUBLISHES(xsub_send, send)
SUBSCRIBES(xsub_send)
LIST_OUT(xsub_send, subscriptions, byte_list, byte_list_value)
RECEIVES(xsub_recv)

/* ---- the context ---- */

static napi_value context_config_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_zmq_context_config *out = NULL;
    int rc = weida_zmq_context_config_new(&out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_context_config);
}

#define CONFIG_SET(f) \
    static napi_value context_config_set_##f(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t v = 0; \
        const weida_zmq_context_config *c = live(env, argv[0], drop_context_config); \
        if (!c || !get_u64(env, argv[1], UINT64_MAX, &v)) \
            return NULL; \
        int rc = weida_zmq_context_config_set_##f(c, v); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return js_undefined(env); \
    }
CONFIG_SET(max_sockets)
CONFIG_SET(worker_threads)
CONFIG_SET(close_budget_ms)

/* `contextOwned(config | null) -> handle` */
static napi_value context_owned(napi_env env, napi_callback_info info) {
    ARGS(1);
    void *config = NULL;
    weida_zmq_context *out = NULL;
    if (!optional(env, argv[0], drop_context_config, &config))
        return NULL;
    int rc = weida_zmq_context_owned(config, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_context);
}

static napi_value context_clone(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_context *out = NULL;
    const weida_zmq_context *ctx = live(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    int rc = weida_zmq_context_clone(ctx, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_context);
}

#define CONTEXT_NUMBER(f) \
    static napi_value context_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_zmq_context *ctx = live(env, argv[0], drop_context); \
        if (!ctx) \
            return NULL; \
        return js_int64(env, (int64_t)weida_zmq_context_##f(ctx)); \
    }
CONTEXT_NUMBER(max_sockets)
CONTEXT_NUMBER(worker_threads)
CONTEXT_NUMBER(close_budget_ms)
CONTEXT_NUMBER(socket_count)

static napi_value context_is_terminated(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_zmq_context *ctx = live(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    return js_bool(env, weida_zmq_context_is_terminated(ctx) == 1);
}

/* `contextShutdown(ctx) -> op`: consumes `ctx` (R6). */
static napi_value context_shutdown(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_context_shutdown_op *out = NULL;
    weida_zmq_context *ctx = take(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    int rc = weida_zmq_context_shutdown(ctx, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_context_shutdown_op);
}

FD(context_shutdown_op)

static napi_value context_shutdown_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t outstanding = 0;
    const weida_zmq_context_shutdown_op *op = live(env, argv[0], drop_context_shutdown_op);
    if (!op)
        return NULL;
    int rc = weida_zmq_context_shutdown_op_wait(op, 0, &outstanding);
    if (rc < 0)
        return failed(env, rc);
    return js_int64(env, (int64_t)outstanding);
}

/* ---- options ---- */

static napi_value socket_options_new(napi_env env, napi_callback_info info) {
    (void)info;
    weida_zmq_socket_options *out = NULL;
    int rc = weida_zmq_socket_options_new(&out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_socket_options);
}

/* `socketOptionsSet(o, name, value)`: an integer row by libzmq's name, in
 * libzmq's units. */
static napi_value socket_options_set(napi_env env, napi_callback_info info) {
    ARGS(3);
    int64_t value = 0;
    const weida_zmq_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o || !get_i64(env, argv[2], &value))
        return NULL;
    char *name = get_string(env, argv[1]);
    if (!name)
        return NULL;
    int rc = weida_zmq_socket_options_set(o, name, value);
    free(name);
    if (rc < 0)
        return throw_rc(env, rc);
    return js_undefined(env);
}

/* `socketOptionsSetBytes(o, name, bytes)`: a byte row by libzmq's name. */
static napi_value socket_options_set_bytes(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *data = NULL;
    size_t len = 0;
    const weida_zmq_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o || !get_bytes(env, argv[2], &data, &len))
        return NULL;
    char *name = get_string(env, argv[1]);
    if (!name)
        return NULL;
    int rc = weida_zmq_socket_options_set_bytes(o, name, data, len);
    free(name);
    if (rc < 0)
        return throw_rc(env, rc);
    return js_undefined(env);
}

static napi_value option_count(napi_env env, napi_callback_info info) {
    (void)info;
    return js_int64(env, (int64_t)weida_zmq_option_count());
}

/* An index of the option table, as a number. */
static bool option_index(napi_env env, napi_value v, size_t *out) {
    uint64_t index = 0;
    if (!get_u64(env, v, SIZE_MAX, &index))
        return false;
    *out = (size_t)index;
    return true;
}

#define OPTION_TEXT(f) \
    static napi_value option_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        size_t index = 0, len = 0; \
        if (!option_index(env, argv[0], &index)) \
            return NULL; \
        const char *s = weida_zmq_option_##f(index, &len); \
        return text_value(env, s, len); \
    }
OPTION_TEXT(name)
OPTION_TEXT(binding)
OPTION_TEXT(refusal)

#define OPTION_INT(f) \
    static napi_value option_##f(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        size_t index = 0; \
        if (!option_index(env, argv[0], &index)) \
            return NULL; \
        int v = weida_zmq_option_##f(index); \
        if (v < 0) \
            return throw_rc(env, v); \
        return js_int64(env, v); \
    }
OPTION_INT(scope)
OPTION_INT(honoured)
OPTION_INT(refusal_kind)

/* ---- monitors ---- */

FD(monitor)

/* `monitorRecv(m) -> event | null | AGAIN`: null once the monitored socket
 * is gone (-WEIDA_ZMQ_ENOTSOCK), the end of the stream. */
static napi_value monitor_recv(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_monitor_event *out = NULL;
    const weida_zmq_monitor *m = live(env, argv[0], drop_monitor);
    if (!m)
        return NULL;
    int rc = weida_zmq_monitor_recv(m, 0, &out);
    if (rc == -WEIDA_ZMQ_ENOTSOCK)
        return js_null(env);
    if (rc < 0)
        return failed(env, rc);
    return event_value(env, out);
}

static napi_value monitor_resubscribe(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_monitor *out = NULL;
    const weida_zmq_monitor *m = live(env, argv[0], drop_monitor);
    if (!m)
        return NULL;
    int rc = weida_zmq_monitor_resubscribe(m, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    return wrap(env, out, drop_monitor);
}

/* `monitorServePair(m, pair) -> op | AGAIN` */
static napi_value monitor_serve_pair(napi_env env, napi_callback_info info) {
    ARGS(2);
    weida_zmq_monitor_serve_pair_op *out = NULL;
    const weida_zmq_monitor *m = live(env, argv[0], drop_monitor);
    if (!m)
        return NULL;
    const weida_zmq_pair_socket *pair = live(env, argv[1], drop_pair_socket);
    if (!pair)
        return NULL;
    int rc = weida_zmq_monitor_serve_pair(m, pair, &out);
    if (rc < 0)
        return failed(env, rc);
    return wrap(env, out, drop_monitor_serve_pair_op);
}

FD(monitor_serve_pair_op)

static napi_value monitor_serve_pair_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_zmq_monitor_serve_pair_op *op = live(env, argv[0], drop_monitor_serve_pair_op);
    if (!op)
        return NULL;
    int rc = weida_zmq_monitor_serve_pair_op_wait(op, 0);
    if (rc < 0)
        return failed(env, rc);
    return js_bool(env, true);
}

/* `monitorEventDecode(frames) -> event`: libzmq's two-frame form read back. */
static napi_value monitor_event_decode(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_monitor_event *out = NULL;
    weida_zmq_message *m = message_of(env, argv[0]);
    if (!m)
        return NULL;
    int rc = weida_zmq_monitor_event_decode(m, &out);
    weida_zmq_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    return event_value(env, out);
}

/* ---- devices ---- */

/* `proxy(frontend, backend, capture | null) -> op` */
static napi_value js_proxy(napi_env env, napi_callback_info info) {
    ARGS(3);
    void *capture = NULL;
    weida_zmq_proxy_op *out = NULL;
    const weida_zmq_device *front = live(env, argv[0], drop_device);
    if (!front)
        return NULL;
    const weida_zmq_device *back = live(env, argv[1], drop_device);
    if (!back || !optional(env, argv[2], drop_device, &capture))
        return NULL;
    int rc = weida_zmq_proxy(front, back, capture, &out);
    if (rc < 0)
        return failed(env, rc);
    return wrap(env, out, drop_proxy_op);
}

/* `proxySteerable(frontend, backend, capture | null, control) -> op` */
static napi_value proxy_steerable(napi_env env, napi_callback_info info) {
    ARGS(4);
    void *capture = NULL;
    weida_zmq_proxy_op *out = NULL;
    const weida_zmq_device *front = live(env, argv[0], drop_device);
    if (!front)
        return NULL;
    const weida_zmq_device *back = live(env, argv[1], drop_device);
    if (!back || !optional(env, argv[2], drop_device, &capture))
        return NULL;
    const weida_zmq_device *control = live(env, argv[3], drop_device);
    if (!control)
        return NULL;
    int rc = weida_zmq_proxy_steerable(front, back, capture, control, &out);
    if (rc < 0)
        return failed(env, rc);
    return wrap(env, out, drop_proxy_op);
}

FD(proxy_op)

static napi_value proxy_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    const weida_zmq_proxy_op *op = live(env, argv[0], drop_proxy_op);
    if (!op)
        return NULL;
    int rc = weida_zmq_proxy_op_wait(op, 0, &out);
    if (rc < 0)
        return failed(env, rc);
    return statistics_value(env, &out);
}

/* `proxyStatisticsDecode(frames) -> counters`: the reply to STATISTICS. */
static napi_value proxy_statistics_decode(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    weida_zmq_message *m = message_of(env, argv[0]);
    if (!m)
        return NULL;
    int rc = weida_zmq_proxy_statistics_decode(m, &out);
    weida_zmq_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    return statistics_value(env, &out);
}

static napi_value steer_command(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t steer = 0;
    if (!get_i32(env, argv[0], &steer))
        return NULL;
    const char *word = weida_zmq_steer_command(steer);
    if (!word)
        return throw_code(env, ABI_EINVAL);
    return js_string(env, word, NAPI_AUTO_LENGTH);
}

/* ---- CURVE keys ---- */

/* `curveKeypair() -> [public, secret]`, 32 octets each. */
static napi_value curve_keypair(napi_env env, napi_callback_info info) {
    (void)info;
    uint8_t public_key[WEIDA_ZMQ_CURVE_KEY_LEN], secret_key[WEIDA_ZMQ_CURVE_KEY_LEN];
    int rc = weida_zmq_curve_keypair(public_key, secret_key);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value pair = new_array(env, 2);
    bool ok = pair && push(env, pair, 0, bytes_value(env, public_key, sizeof public_key)) &&
              push(env, pair, 1, bytes_value(env, secret_key, sizeof secret_key));
    memset(secret_key, 0, sizeof secret_key);
    return ok ? pair : NULL;
}

/* `curvePublicKeyParse(bytes) -> Uint8Array`: 32 octets or 40 characters of
 * Z85, as 32 octets. */
static napi_value curve_public_key_parse(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint8_t key[WEIDA_ZMQ_CURVE_KEY_LEN];
    const uint8_t *data = NULL;
    size_t len = 0;
    if (!get_bytes(env, argv[0], &data, &len))
        return NULL;
    int rc = weida_zmq_curve_public_key_parse(data, len, key);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value v = bytes_value(env, key, sizeof key);
    memset(key, 0, sizeof key);
    return v;
}

/* `curvePublicKeyToZ85(bytes32) -> string` */
static napi_value curve_public_key_to_z85(napi_env env, napi_callback_info info) {
    ARGS(1);
    char text[WEIDA_ZMQ_CURVE_KEY_TEXT_LEN + 1];
    const uint8_t *data = NULL;
    size_t len = 0;
    if (!get_bytes(env, argv[0], &data, &len))
        return NULL;
    if (len != WEIDA_ZMQ_CURVE_KEY_LEN)
        return throw_code(env, ABI_EINVAL);
    int rc = weida_zmq_curve_public_key_to_z85(data, text);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value v = js_string(env, text, WEIDA_ZMQ_CURVE_KEY_TEXT_LEN);
    memset(text, 0, sizeof text);
    return v;
}

/* `curveSecretKeyPublicKey(bytes) -> Uint8Array`: the public half X25519
 * derives from a secret key. */
static napi_value curve_secret_key_public_key(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint8_t key[WEIDA_ZMQ_CURVE_KEY_LEN];
    const uint8_t *data = NULL;
    size_t len = 0;
    if (!get_bytes(env, argv[0], &data, &len))
        return NULL;
    int rc = weida_zmq_curve_secret_key_public_key(data, len, key);
    if (rc < 0)
        return throw_rc(env, rc);
    return bytes_value(env, key, sizeof key);
}

/* ---- the options libzmq does not have ---- */

/* `socketOptionsSet<Field>(o, n)`: a ceiling of the library's own, or a
 * constant (the subscription form), a flag (binding routing ids to the ZAP
 * user). */
#define OPTION_U64(f) \
    static napi_value socket_options_set_##f(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t v = 0; \
        const weida_zmq_socket_options *o = live(env, argv[0], drop_socket_options); \
        if (!o || !get_u64(env, argv[1], UINT64_MAX, &v)) \
            return NULL; \
        int rc = weida_zmq_socket_options_set_##f(o, v); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return js_undefined(env); \
    }
OPTION_U64(max_message_frames)
OPTION_U64(max_subscriptions)
OPTION_U64(max_subscription_bytes)
OPTION_U64(max_peers)
OPTION_U64(max_resolved_addresses)
OPTION_U64(outgoing_max_bytes)
OPTION_U64(incoming_max_bytes)

static napi_value socket_options_set_subscription_form(napi_env env, napi_callback_info info) {
    ARGS(2);
    int32_t form = 0;
    const weida_zmq_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o || !get_i32(env, argv[1], &form))
        return NULL;
    int rc = weida_zmq_socket_options_set_subscription_form(o, form);
    if (rc < 0)
        return throw_rc(env, rc);
    return js_undefined(env);
}

static napi_value socket_options_set_router_bind_identity_to_user(napi_env env,
                                                                  napi_callback_info info) {
    ARGS(2);
    int flag = 0;
    const weida_zmq_socket_options *o = live(env, argv[0], drop_socket_options);
    if (!o || !get_flag(env, argv[1], &flag))
        return NULL;
    int rc = weida_zmq_socket_options_set_router_bind_identity_to_user(o, flag);
    if (rc < 0)
        return throw_rc(env, rc);
    return js_undefined(env);
}

/* ---- ZAP ---- */

/* A byte getter's answer (R8): copied out, NULL as null. */
static napi_value optional_bytes(napi_env env, const uint8_t *data, size_t len) {
    return data ? bytes_value(env, data, len) : js_null(env);
}

/* `zapRequestDecode(frames) -> request`: a request the library sent to the
 * handler, copied out into a plain object. */
static napi_value zap_request_decode(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_zap_request *r = NULL;
    weida_zmq_message *m = message_of(env, argv[0]);
    if (!m)
        return NULL;
    int rc = weida_zmq_zap_request_decode(m, &r);
    weida_zmq_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    size_t len = 0;
    napi_value obj = new_object(env), credentials = NULL, plain = NULL, principal = NULL;
    bool ok = obj != NULL;
    const uint8_t *b = weida_zmq_zap_request_request_id(r, &len);
    ok = ok && set(env, obj, "requestId", bytes_value(env, b, b ? len : 0));
    const char *s = weida_zmq_zap_request_domain(r, &len);
    ok = ok && set(env, obj, "domain", js_string(env, s ? s : "", s ? len : 0));
    s = weida_zmq_zap_request_address(r, &len);
    ok = ok && set(env, obj, "address", js_string(env, s ? s : "", s ? len : 0));
    b = weida_zmq_zap_request_identity(r, &len);
    ok = ok && set(env, obj, "identity", bytes_value(env, b, b ? len : 0));
    s = weida_zmq_zap_request_mechanism(r, &len);
    ok = ok && set(env, obj, "mechanism", js_string(env, s ? s : "", s ? len : 0));
    size_t n = weida_zmq_zap_request_credential_count(r);
    credentials = ok ? new_array(env, n) : NULL;
    ok = ok && credentials;
    for (size_t i = 0; ok && i < n; i++) {
        b = weida_zmq_zap_request_credential(r, i, &len);
        ok = push(env, credentials, i, bytes_value(env, b, b ? len : 0));
    }
    ok = ok && set(env, obj, "credentials", credentials);
    const uint8_t *user = NULL, *password = NULL;
    size_t user_len = 0, password_len = 0;
    int has_plain = weida_zmq_zap_request_plain_credentials(r, &user, &user_len, &password, &password_len);
    if (ok && has_plain == 1) {
        plain = new_object(env);
        ok = plain && set(env, plain, "username", bytes_value(env, user, user ? user_len : 0)) &&
             set(env, plain, "password", bytes_value(env, password, password ? password_len : 0));
    } else if (ok) {
        plain = js_null(env);
    }
    ok = ok && set(env, obj, "plain", plain);
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    int has_principal = weida_zmq_zap_request_local_principal(r, &uid, &gid, &pid);
    if (ok && has_principal == 1) {
        principal = new_object(env);
        ok = principal && set(env, principal, "uid", js_int64(env, uid)) &&
             set(env, principal, "gid", js_int64(env, gid)) &&
             set(env, principal, "pid", pid < 0 ? js_null(env) : js_int64(env, pid));
    } else if (ok) {
        principal = js_null(env);
    }
    ok = ok && set(env, obj, "localPrincipal", principal);
    weida_zmq_zap_request_drop(r);
    return ok ? obj : NULL;
}

/* Copies a reply out into `{ requestId, status, text, userId, metadata,
 * frames }` (`frames` its encoding) and drops it. */
static napi_value zap_reply_value(napi_env env, weida_zmq_zap_reply *r) {
    weida_zmq_message *m = NULL;
    size_t len = 0;
    int rc = weida_zmq_zap_reply_encode(r, &m);
    if (rc < 0) {
        weida_zmq_zap_reply_drop(r);
        return throw_rc(env, rc);
    }
    /* Copied out (and dropped) first, so no path leaves it behind. */
    napi_value frames = frames_value(env, m);
    napi_value obj = frames ? new_object(env) : NULL;
    bool ok = obj != NULL;
    const uint8_t *b = weida_zmq_zap_reply_request_id(r, &len);
    ok = ok && set(env, obj, "requestId", bytes_value(env, b, b ? len : 0));
    int status = weida_zmq_zap_reply_status(r);
    ok = ok && set(env, obj, "status", js_int64(env, status));
    const char *s = weida_zmq_zap_reply_text(r, &len);
    ok = ok && set(env, obj, "text", js_string(env, s ? s : "", s ? len : 0));
    s = weida_zmq_zap_reply_user_id(r, &len);
    ok = ok && set(env, obj, "userId", js_string(env, s ? s : "", s ? len : 0));
    b = weida_zmq_zap_reply_metadata(r, &len);
    ok = ok && set(env, obj, "metadata", optional_bytes(env, b, len));
    ok = ok && set(env, obj, "frames", frames);
    weida_zmq_zap_reply_drop(r);
    return ok ? obj : NULL;
}

/* `zapReplyAllowed(requestId, userId, metadata | null) -> reply` */
static napi_value zap_reply_allowed(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *id = NULL, *metadata = NULL;
    size_t id_len = 0, metadata_len = 0;
    napi_valuetype type;
    weida_zmq_zap_reply *out = NULL;
    if (!get_bytes(env, argv[0], &id, &id_len) || napi_typeof(env, argv[2], &type) != napi_ok)
        return NULL;
    if (type != napi_null && type != napi_undefined && !get_bytes(env, argv[2], &metadata, &metadata_len))
        return NULL;
    char *user = get_string(env, argv[1]);
    if (!user)
        return NULL;
    int rc = weida_zmq_zap_reply_allowed(id, id_len, user, metadata, metadata_len, &out);
    free(user);
    if (rc < 0)
        return throw_rc(env, rc);
    return zap_reply_value(env, out);
}

/* `zapReplyRefused(requestId, status, text) -> reply` */
static napi_value zap_reply_refused(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *id = NULL;
    size_t id_len = 0;
    int32_t status = 0;
    weida_zmq_zap_reply *out = NULL;
    if (!get_bytes(env, argv[0], &id, &id_len) || !get_i32(env, argv[1], &status))
        return NULL;
    char *text = get_string(env, argv[2]);
    if (!text)
        return NULL;
    int rc = weida_zmq_zap_reply_refused(id, id_len, status, text, &out);
    free(text);
    if (rc < 0)
        return throw_rc(env, rc);
    return zap_reply_value(env, out);
}

/* `zapReplyDecode(frames) -> reply` */
static napi_value zap_reply_decode(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_zmq_zap_reply *out = NULL;
    weida_zmq_message *m = message_of(env, argv[0]);
    if (!m)
        return NULL;
    int rc = weida_zmq_zap_reply_decode(m, &out);
    weida_zmq_message_drop(m);
    if (rc < 0)
        return throw_rc(env, rc);
    return zap_reply_value(env, out);
}

/* ---- the library ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_zmq_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_zmq_strerror(code), NAPI_AUTO_LENGTH);
}

static napi_value zap_endpoint(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_zmq_zap_endpoint(), NAPI_AUTO_LENGTH);
}

/* `CONSTANTS`: the constants of weida_zmq.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_ZMQ_" #c, js_int64(env, WEIDA_ZMQ_##c))) \
        return NULL;
    CONSTANT(TCP_HOST_ANY)
    CONSTANT(TCP_HOST_IP)
    CONSTANT(TCP_HOST_NAME)
    CONSTANT(EFSM)
    CONSTANT(ETERM)
    CONSTANT(EHOSTUNREACH)
    CONSTANT(EMFILE)
    CONSTANT(EINVALID_VALUE)
    CONSTANT(EPROTONOSUPPORT)
    CONSTANT(ENOCOMPATPROTO)
    CONSTANT(EACCES)
    CONSTANT(EADDRINUSE)
    CONSTANT(EADDRNOTAVAIL)
    CONSTANT(ENOTSOCK)
    CONSTANT(EINTERRUPTED)
    CONSTANT(EMTHREAD)
    CONSTANT(EMSGSIZE)
    CONSTANT(ENOTSUP)
    CONSTANT(ETIMEDOUT)
    CONSTANT(ENOENT)
    CONSTANT(EIO)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(SECURITY_NULL)
    CONSTANT(SECURITY_PLAIN_SERVER)
    CONSTANT(SECURITY_PLAIN_CLIENT)
    CONSTANT(SECURITY_CURVE_SERVER)
    CONSTANT(SECURITY_CURVE_CLIENT)
    CONSTANT(STEER_PAUSE)
    CONSTANT(STEER_RESUME)
    CONSTANT(STEER_TERMINATE)
    CONSTANT(STEER_STATISTICS)
    CONSTANT(SENT_QUEUED)
    CONSTANT(SENT_DROPPED)
    CONSTANT(SOCKET_TYPE_PAIR)
    CONSTANT(SOCKET_TYPE_PUB)
    CONSTANT(SOCKET_TYPE_SUB)
    CONSTANT(SOCKET_TYPE_REQ)
    CONSTANT(SOCKET_TYPE_REP)
    CONSTANT(SOCKET_TYPE_DEALER)
    CONSTANT(SOCKET_TYPE_ROUTER)
    CONSTANT(SOCKET_TYPE_PULL)
    CONSTANT(SOCKET_TYPE_PUSH)
    CONSTANT(SOCKET_TYPE_XPUB)
    CONSTANT(SOCKET_TYPE_XSUB)
    CONSTANT(SUBSCRIPTION_FORM_COMMANDS)
    CONSTANT(SUBSCRIPTION_FORM_LEGACY_MESSAGE)
    CONSTANT(ZAP_STATUS_ALLOWED)
    CONSTANT(ZAP_STATUS_TEMPORARY_ERROR)
    CONSTANT(ZAP_STATUS_AUTHENTICATION_FAILURE)
    CONSTANT(ZAP_STATUS_INTERNAL_ERROR)
    CONSTANT(SCOPE_SOCKET)
    CONSTANT(SCOPE_CONTEXT)
    CONSTANT(REFUSAL_NO_TRANSPORT)
    CONSTANT(REFUSAL_DRAFT_ONLY)
    CONSTANT(REFUSAL_ZAP_INSTEAD)
    CONSTANT(REFUSAL_RUNTIME_INSTEAD)
    CONSTANT(REFUSAL_ABSENT)
    CONSTANT(EVENT_CONNECTED)
    CONSTANT(EVENT_CONNECT_DELAYED)
    CONSTANT(EVENT_CONNECT_RETRIED)
    CONSTANT(EVENT_LISTENING)
    CONSTANT(EVENT_BIND_FAILED)
    CONSTANT(EVENT_ACCEPTED)
    CONSTANT(EVENT_ACCEPT_FAILED)
    CONSTANT(EVENT_CLOSED)
    CONSTANT(EVENT_CLOSE_FAILED)
    CONSTANT(EVENT_DISCONNECTED)
    CONSTANT(EVENT_MONITOR_STOPPED)
    CONSTANT(EVENT_HANDSHAKE_FAILED_NO_DETAIL)
    CONSTANT(EVENT_HANDSHAKE_SUCCEEDED)
    CONSTANT(EVENT_HANDSHAKE_FAILED_PROTOCOL)
    CONSTANT(EVENT_HANDSHAKE_FAILED_AUTH)
    CONSTANT(EVENTS_ALL)
    CONSTANT(MONITOR_CAPACITY)
    CONSTANT(DEFAULT_MAX_SOCKETS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS)
    CONSTANT(DEFAULT_RECONNECT_IVL_MS)
    CONSTANT(DEFAULT_HANDSHAKE_IVL_MS)
    CONSTANT(DEFAULT_BACKLOG)
    CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES)
    CONSTANT(DEFAULT_MAX_PEERS)
    CONSTANT(MAX_HEARTBEAT_TTL_MS)
    CONSTANT(MAX_TCP_KEEPALIVE_SECS)
    CONSTANT(MAX_TCP_KEEPALIVE_CNT)
    CONSTANT(MAX_ZAP_DOMAIN_BYTES)
    CONSTANT(MAX_ROUTING_ID_BYTES)
    CONSTANT(MAX_INPROC_NAME_BYTES)
    CONSTANT(MAX_IPC_ENDPOINT_BYTES)
    CONSTANT(DEFAULT_MAX_MESSAGE_SIZE)
    CONSTANT(DEFAULT_MAX_MESSAGE_FRAMES)
    CONSTANT(DEFAULT_SNDHWM)
    CONSTANT(DEFAULT_RCVHWM)
    CONSTANT(DEFAULT_QUEUE_BYTES)
    CONSTANT(DEFAULT_MAX_SUBSCRIPTIONS)
    CONSTANT(DEFAULT_MAX_SUBSCRIPTION_BYTES)
    CONSTANT(UPSTREAM_SHARE_DIVISOR)
    CONSTANT(UPSTREAM_SHARE_FLOOR)
    CONSTANT(COOKIE_LIFETIME_MS)
    CONSTANT(CURVE_KEY_LEN)
    CONSTANT(CURVE_KEY_TEXT_LEN)
    CONSTANT(SUBSCRIBE_PREFIX)
    CONSTANT(CANCEL_PREFIX)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* The property descriptors of each shape, the JS name of a type `js`
 * ("reqSocket") joined to the function's ("New" makes "reqSocketNew"). */
#define SOCKET_FNS(js, t) \
    FN(js "New", t##_new), FN(js "Bind", t##_bind), FN(js "BindOpFd", t##_bind_op_fd), \
        FN(js "BindOpWait", t##_bind_op_wait), FN(js "Connect", t##_connect), \
        FN(js "Unbind", t##_unbind), FN(js "Disconnect", t##_disconnect), \
        FN(js "LastEndpoint", t##_last_endpoint), FN(js "PeerCount", t##_peer_count), \
        FN(js "Connections", t##_connections), FN(js "SocketType", t##_socket_type), \
        FN(js "Monitor", t##_monitor), FN(js "Close", t##_close)
#define RECEIVES_FNS(js, t) FN(js "Fd", t##_fd), FN(js "Recv", t##_recv)
#define TRANSMITS_FNS(js, t) \
    FN(js "Send", t##_send), FN(js "SendOpFd", t##_send_op_fd), \
        FN(js "SendOpWait", t##_send_op_wait), FN(js "TrySend", t##_try_send)
#define REPORTS_FNS(js, t) \
    FN(js "Send", t##_send), FN(js "SendOpFd", t##_send_op_fd), FN(js "SendOpWait", t##_send_op_wait)
#define SUBSCRIBERS_FNS(js, t) \
    FN(js "SubscriberCount", t##_subscriber_count), FN(js "AnybodyWants", t##_anybody_wants)
#define SUBSCRIBES_FNS(js, t) FN(js "Subscribe", t##_subscribe), FN(js "Unsubscribe", t##_unsubscribe)
#define FORWARDS_FNS(js, t) FN(js "RecvForwarded", t##_recv_forwarded), FN(js "Refuse", t##_refuse)

/* Loading the module calls nothing of libweida_zmq: lib/native.js calls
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
        FN("zapEndpoint", zap_endpoint),
        FN("contextConfigNew", context_config_new),
        FN("contextConfigSetMaxSockets", context_config_set_max_sockets),
        FN("contextConfigSetWorkerThreads", context_config_set_worker_threads),
        FN("contextConfigSetCloseBudgetMs", context_config_set_close_budget_ms),
        FN("contextOwned", context_owned),
        FN("contextClone", context_clone),
        FN("contextMaxSockets", context_max_sockets),
        FN("contextWorkerThreads", context_worker_threads),
        FN("contextCloseBudgetMs", context_close_budget_ms),
        FN("contextSocketCount", context_socket_count),
        FN("contextIsTerminated", context_is_terminated),
        FN("contextShutdown", context_shutdown),
        FN("contextShutdownOpFd", context_shutdown_op_fd),
        FN("contextShutdownOpWait", context_shutdown_op_wait),
        FN("socketOptionsNew", socket_options_new),
        FN("socketOptionsSet", socket_options_set),
        FN("socketOptionsSetBytes", socket_options_set_bytes),
        FN("optionCount", option_count),
        FN("optionName", option_name),
        FN("optionScope", option_scope),
        FN("optionHonoured", option_honoured),
        FN("optionBinding", option_binding),
        FN("optionRefusalKind", option_refusal_kind),
        FN("optionRefusal", option_refusal),
        SOCKET_FNS("reqSocket", req_socket),
        RECEIVES_FNS("reqSocket", req_socket),
        TRANSMITS_FNS("reqSocket", req_socket),
        FN("reqSocketAwaitingReply", req_socket_awaiting_reply),
        SOCKET_FNS("repSocket", rep_socket),
        RECEIVES_FNS("repSocket", rep_socket),
        REPORTS_FNS("repSocket", rep_socket),
        FN("repSocketOwesReply", rep_socket_owes_reply),
        SOCKET_FNS("dealerSocket", dealer_socket),
        RECEIVES_FNS("dealerSocket", dealer_socket),
        TRANSMITS_FNS("dealerSocket", dealer_socket),
        FN("dealerSocketSplit", dealer_socket_split),
        FN("dealerSocketAsDevice", dealer_socket_as_device),
        SOCKET_FNS("routerSocket", router_socket),
        RECEIVES_FNS("routerSocket", router_socket),
        REPORTS_FNS("routerSocket", router_socket),
        FN("routerSocketTrySend", router_socket_try_send),
        FN("routerSocketPeers", router_socket_peers),
        FN("routerSocketSplit", router_socket_split),
        FN("routerSocketAsDevice", router_socket_as_device),
        SOCKET_FNS("pubSocket", pub_socket),
        FN("pubSocketPublish", pub_socket_publish),
        SUBSCRIBERS_FNS("pubSocket", pub_socket),
        FN("pubSocketAsDevice", pub_socket_as_device),
        SOCKET_FNS("subSocket", sub_socket),
        RECEIVES_FNS("subSocket", sub_socket),
        SUBSCRIBES_FNS("subSocket", sub_socket),
        FN("subSocketSubscriptions", sub_socket_subscriptions),
        FN("subSocketAsDevice", sub_socket_as_device),
        SOCKET_FNS("xpubSocket", xpub_socket),
        RECEIVES_FNS("xpubSocket", xpub_socket),
        FORWARDS_FNS("xpubSocket", xpub_socket),
        FN("xpubSocketPublish", xpub_socket_publish),
        SUBSCRIBERS_FNS("xpubSocket", xpub_socket),
        SUBSCRIBES_FNS("xpubSocket", xpub_socket),
        FN("xpubSocketSplit", xpub_socket_split),
        FN("xpubSocketAsDevice", xpub_socket_as_device),
        SOCKET_FNS("xsubSocket", xsub_socket),
        RECEIVES_FNS("xsubSocket", xsub_socket),
        FN("xsubSocketSend", xsub_socket_send),
        SUBSCRIBES_FNS("xsubSocket", xsub_socket),
        FN("xsubSocketSubscriptions", xsub_socket_subscriptions),
        FN("xsubSocketSplit", xsub_socket_split),
        FN("xsubSocketAsDevice", xsub_socket_as_device),
        SOCKET_FNS("pushSocket", push_socket),
        TRANSMITS_FNS("pushSocket", push_socket),
        FN("pushSocketAsDevice", push_socket_as_device),
        SOCKET_FNS("pullSocket", pull_socket),
        RECEIVES_FNS("pullSocket", pull_socket),
        FN("pullSocketAsDevice", pull_socket_as_device),
        SOCKET_FNS("pairSocket", pair_socket),
        RECEIVES_FNS("pairSocket", pair_socket),
        TRANSMITS_FNS("pairSocket", pair_socket),
        FN("pairSocketHasPeer", pair_socket_has_peer),
        FN("pairSocketSplit", pair_socket_split),
        FN("pairSocketAsDevice", pair_socket_as_device),
        TRANSMITS_FNS("dealerSend", dealer_send),
        RECEIVES_FNS("dealerRecv", dealer_recv),
        REPORTS_FNS("routerSend", router_send),
        FN("routerSendTrySend", router_send_try_send),
        FN("routerSendPeers", router_send_peers),
        RECEIVES_FNS("routerRecv", router_recv),
        FN("routerRecvPeers", router_recv_peers),
        TRANSMITS_FNS("pairSend", pair_send),
        RECEIVES_FNS("pairRecv", pair_recv),
        FN("xpubPublishPublish", xpub_publish_publish),
        SUBSCRIBERS_FNS("xpubPublish", xpub_publish),
        RECEIVES_FNS("xpubRecv", xpub_recv),
        FORWARDS_FNS("xpubRecv", xpub_recv),
        SUBSCRIBES_FNS("xpubRecv", xpub_recv),
        FN("xsubSendSend", xsub_send_send),
        SUBSCRIBES_FNS("xsubSend", xsub_send),
        FN("xsubSendSubscriptions", xsub_send_subscriptions),
        RECEIVES_FNS("xsubRecv", xsub_recv),
        FN("monitorFd", monitor_fd),
        FN("monitorRecv", monitor_recv),
        FN("monitorResubscribe", monitor_resubscribe),
        FN("monitorServePair", monitor_serve_pair),
        FN("monitorServePairOpFd", monitor_serve_pair_op_fd),
        FN("monitorServePairOpWait", monitor_serve_pair_op_wait),
        FN("monitorEventDecode", monitor_event_decode),
        FN("proxy", js_proxy),
        FN("proxySteerable", proxy_steerable),
        FN("proxyOpFd", proxy_op_fd),
        FN("proxyOpWait", proxy_op_wait),
        FN("proxyStatisticsDecode", proxy_statistics_decode),
        FN("steerCommand", steer_command),
        FN("curveKeypair", curve_keypair),
        FN("curvePublicKeyParse", curve_public_key_parse),
        FN("curvePublicKeyToZ85", curve_public_key_to_z85),
        FN("curveSecretKeyPublicKey", curve_secret_key_public_key),
        FN("socketOptionsSetMaxMessageFrames", socket_options_set_max_message_frames),
        FN("socketOptionsSetMaxSubscriptions", socket_options_set_max_subscriptions),
        FN("socketOptionsSetMaxSubscriptionBytes", socket_options_set_max_subscription_bytes),
        FN("socketOptionsSetMaxPeers", socket_options_set_max_peers),
        FN("socketOptionsSetMaxResolvedAddresses", socket_options_set_max_resolved_addresses),
        FN("socketOptionsSetOutgoingMaxBytes", socket_options_set_outgoing_max_bytes),
        FN("socketOptionsSetIncomingMaxBytes", socket_options_set_incoming_max_bytes),
        FN("socketOptionsSetSubscriptionForm", socket_options_set_subscription_form),
        FN("socketOptionsSetRouterBindIdentityToUser", socket_options_set_router_bind_identity_to_user),
        FN("zapRequestDecode", zap_request_decode),
        FN("zapReplyAllowed", zap_reply_allowed),
        FN("zapReplyRefused", zap_reply_refused),
        FN("zapReplyDecode", zap_reply_decode),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
