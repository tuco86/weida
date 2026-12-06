/*
 * The NIF over libweida_zmq (docs/libraries/zmq-beam.md): one function per
 * weida_zmq.h function the package maps, or per shape the socket types
 * share, after the functions every NIF of crates/beam has (SHARED_FUNCS).
 *
 * It includes weida_zmq_dyn.h, the loader stub, in place of weida_zmq.h and
 * links no weida library: the load callback opens the libweida_zmq (or the
 * libweida_full of weida_native_full) that weida_core's loader rule named
 * (crates/beam/shared/README.md, "The loader rule").
 *
 * The eleven socket types and the ten halves of a split share their shapes
 * (an endpoint surface, a receive, three kinds of send, subscriptions, a
 * split, a device end), which the C ABI writes once per type. A NIF of a
 * shape takes the handle and switches over the kinds of the types that
 * have it (the X-macro lists below); a handle of another kind is badarg.
 *
 * No call blocks a scheduler: every try and op wait passes timeout_ms = 0.
 * -WEIDA_ZMQ_EAGAIN with no errno name is the atom `again`: for a try or an
 * op wait "not ready yet" (weida_core waits for the handle's descriptor in
 * a `receive`), for a plain call "an op in flight holds the socket"
 * (docs/c/zmq.md, "Sockets and threads"; the module weida_zmq waits for the
 * op to end). The library's own EAGAIN (an expired ZMQ_RCVTIMEO or
 * ZMQ_SNDTIMEO, a full queue under ZMQ_DONTWAIT, a monitor that dropped
 * events) names its errno and is a failure, {error, Map}, as every other
 * one is: the shared `fail` takes every EAGAIN for "again", which would wait
 * on an expired ZMQ_RCVTIMEO for ever, so this glue has its own (zfail). The
 * map carries the thread-local record (R9) read in the same call: `code`,
 * `message` and `zmq_errno`, the record's errno name, for the module
 * weida_zmq to classify (its kind, the Python package's class). The one
 * call that may block is `_split`, which waits for an op in flight on the
 * socket it consumes: it runs on a dirty I/O scheduler.
 *
 * What a call hands out and the package only reads (a message, an
 * endpoint, a peer list, an event, routing keys, a ZAP request or reply,
 * the counters of a publish, a disconnect or a device) is copied into a term
 * in the same call and dropped; the values a call builds (socket options, a
 * message, the device ends of a proxy) are built by the call that needs
 * them and dropped there.
 *
 * Beside the handles the NIF keeps a state per socket and per half (`struct
 * port`, a resource of its own): which processes have an op of this package
 * in flight on it, which processes wait for those ops to end, and whether a
 * split retired it. The C ABI signals nothing when an op releases its socket
 * (B-402), so the module weida_zmq tells the waiting processes itself.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first.
 */
#include "glue.h"

#include <string.h>

/* ---- the socket types and the halves, by shape ---- */

/* The eleven socket types: the endpoint surface. */
#define SOCKETS(X) \
    X(req_socket) X(rep_socket) X(dealer_socket) X(router_socket) X(pub_socket) X(sub_socket) \
    X(xpub_socket) X(xsub_socket) X(push_socket) X(pull_socket) X(pair_socket)

/* Those that receive: a descriptor (the kind tables') and a receive try. */
#define RECEIVERS(X) \
    X(req_socket) X(rep_socket) X(dealer_socket) X(router_socket) X(sub_socket) X(xpub_socket) \
    X(xsub_socket) X(pull_socket) X(pair_socket) X(dealer_recv) X(router_recv) X(pair_recv) \
    X(xpub_recv) X(xsub_recv)

/* The send that waits for room rather than discarding: an op whose wait
 * yields nothing, and ZMQ_DONTWAIT's try. */
#define TRANSMITTERS(X) \
    X(req_socket) X(dealer_socket) X(push_socket) X(pair_socket) X(dealer_send) X(pair_send)

/* The send that drops and says so: an op whose wait writes WEIDA_ZMQ_SENT_*. */
#define REPORTERS(X) X(rep_socket) X(router_socket) X(router_send)

/* ZMQ_DONTWAIT's form of a reporting send (not REP's). */
#define REPORTERS_NOW(X) X(router_socket) X(router_send)

/* The publish, which never waits for room: PUB's and XPUB's `publish`,
 * XSUB's `send`. */
#define PUBLISHERS(X) \
    X(pub_socket, publish) X(xpub_socket, publish) X(xpub_publish, publish) X(xsub_socket, send) \
    X(xsub_send, send)

#define SUBSCRIBERS(X) X(sub_socket) X(xpub_socket) X(xsub_socket) X(xpub_recv) X(xsub_send)

/* The prefixes a SUB or XSUB holds. */
#define SUBSCRIPTION_LISTS(X) X(sub_socket) X(xsub_socket) X(xsub_send)

/* A publisher's view of its subscribers. */
#define SUBSCRIBER_COUNTS(X) X(pub_socket) X(xpub_socket) X(xpub_publish)

/* ROUTER's routing table. */
#define ROUTING_TABLES(X) X(router_socket) X(router_send) X(router_recv)

/* XPUB's receive for a forwarding device, and its refusal. */
#define FORWARDERS(X) X(xpub_socket) X(xpub_recv)

/* The types whose two directions are independent, with their halves. */
#define SPLITTERS(X) \
    X(dealer_socket, dealer_send, dealer_recv) X(router_socket, router_send, router_recv) \
    X(pair_socket, pair_send, pair_recv) X(xpub_socket, xpub_publish, xpub_recv) \
    X(xsub_socket, xsub_send, xsub_recv)

/* The device ends: every socket type but REQ and REP. */
#define DEVICES(X) \
    X(dealer_socket) X(router_socket) X(pub_socket) X(sub_socket) X(xpub_socket) X(xsub_socket) \
    X(push_socket) X(pull_socket) X(pair_socket)

/* What a shape's switch leaves in `rc` for a kind without the shape: no
 * status of the library is positive past 1. */
#define NO_SUCH 0x7fff

/* ---- errors ---- */

/* docs/c/README.md R9, as snake_case atoms; the ABI's own five are shared. */
const struct code_name GLUE_CODES[] = {
    {WEIDA_ZMQ_EFSM, "efsm"},
    {WEIDA_ZMQ_ETERM, "eterm"},
    {WEIDA_ZMQ_EHOSTUNREACH, "ehostunreach"},
    {WEIDA_ZMQ_EMFILE, "emfile"},
    {WEIDA_ZMQ_EINVALID_VALUE, "einvalid_value"},
    {WEIDA_ZMQ_EPROTONOSUPPORT, "eprotonosupport"},
    {WEIDA_ZMQ_ENOCOMPATPROTO, "enocompatproto"},
    {WEIDA_ZMQ_EACCES, "eacces"},
    {WEIDA_ZMQ_EADDRINUSE, "eaddrinuse"},
    {WEIDA_ZMQ_EADDRNOTAVAIL, "eaddrnotavail"},
    {WEIDA_ZMQ_ENOTSOCK, "enotsock"},
    {WEIDA_ZMQ_EINTERRUPTED, "einterrupted"},
    {WEIDA_ZMQ_EMTHREAD, "emthread"},
    {WEIDA_ZMQ_EMSGSIZE, "emsgsize"},
    {WEIDA_ZMQ_ENOTSUP, "enotsup"},
    {WEIDA_ZMQ_ETIMEDOUT, "etimedout"},
    {WEIDA_ZMQ_ENOENT, "enoent"},
    {WEIDA_ZMQ_EIO, "eio"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes, made at load. */
#define ATOMS(X) \
    X(zmq_errno) X(outgoing) X(incoming) X(delivered) X(dropped) X(unmatched) X(queued) X(id) \
    X(name) X(endpoint) X(reason) X(value) X(connected) X(announced) X(attempts) X(routing_id) \
    X(user_id) X(credentials) X(key) X(generated) X(request_id) X(domain) X(address) X(identity) \
    X(mechanism) X(plain) X(local_principal) X(status) X(text) X(metadata) X(allowed) X(scope) \
    X(socket) X(context) X(honoured) X(binding) X(refusal) X(no_transport) X(draft_only) \
    X(zap_instead) X(runtime_instead) X(absent) X(frontend_messages_in) X(frontend_bytes_in) \
    X(frontend_messages_out) X(frontend_bytes_out) X(backend_messages_in) X(backend_bytes_in) \
    X(backend_messages_out) X(backend_bytes_out) X(refused) X(weida_zmq_released) X(watching) \
    X(idle) X(req) X(rep) X(dealer) X(router) X(pub) X(sub) X(xpub) X(xsub) X(push) X(pull) \
    X(pair) X(commands) X(legacy_message)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)

/* The monitor events by name: libzmq's ZMQ_EVENT_* without the prefix, in
 * lower case. */
static const struct {
    int id;
    const char *name;
} EVENTS[] = {
    {WEIDA_ZMQ_EVENT_CONNECTED, "connected"},
    {WEIDA_ZMQ_EVENT_CONNECT_DELAYED, "connect_delayed"},
    {WEIDA_ZMQ_EVENT_CONNECT_RETRIED, "connect_retried"},
    {WEIDA_ZMQ_EVENT_LISTENING, "listening"},
    {WEIDA_ZMQ_EVENT_BIND_FAILED, "bind_failed"},
    {WEIDA_ZMQ_EVENT_ACCEPTED, "accepted"},
    {WEIDA_ZMQ_EVENT_ACCEPT_FAILED, "accept_failed"},
    {WEIDA_ZMQ_EVENT_CLOSED, "closed"},
    {WEIDA_ZMQ_EVENT_CLOSE_FAILED, "close_failed"},
    {WEIDA_ZMQ_EVENT_DISCONNECTED, "disconnected"},
    {WEIDA_ZMQ_EVENT_MONITOR_STOPPED, "monitor_stopped"},
    {WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL, "handshake_failed_no_detail"},
    {WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED, "handshake_succeeded"},
    {WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL, "handshake_failed_protocol"},
    {WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH, "handshake_failed_auth"},
};
#define EVENT_COUNT (sizeof EVENTS / sizeof EVENTS[0])
static ERL_NIF_TERM EVENT_ATOMS[EVENT_COUNT];

/* Every failure of libweida_zmq records, the ABI's own codes included: the
 * record's errno name is libzmq's name of the failure (NULL for a failure
 * of the ABI's own, and for an EAGAIN that is not the library's). */
void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    const char *zmq_errno = weida_zmq_last_error_errno();
    if (zmq_errno)
        put(env, map, AT_zmq_errno, text0_out(env, zmq_errno));
}

static bool open_state_type(ErlNifEnv *env);

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    for (size_t i = 0; i < EVENT_COUNT; i++)
        EVENT_ATOMS[i] = atom(env, EVENTS[i].name);
    return open_state_type(env);
}

/* What a failed call (`rc` negative) returns: `again` for
 * -WEIDA_ZMQ_EAGAIN with no errno name (not ready, or the socket held by
 * an op in flight), else the error term with the record, the library's own
 * EAGAIN included. */
static ERL_NIF_TERM zfail(ErlNifEnv *env, int rc) {
    if (rc == -WEIDA_ZMQ_EAGAIN && weida_zmq_last_error_errno() == NULL)
        return A_again;
    return error_tuple(env, -rc, true);
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : zfail(env, rc);
}

/* `rc` of a shape's switch: badarg for a kind without the shape, else the
 * status as a NIF returns it, `ok` for 0. */
static ERL_NIF_TERM status(ErlNifEnv *env, int rc) {
    if (rc == NO_SUCH)
        return enif_make_badarg(env);
    return rc < 0 ? zfail(env, rc) : A_ok;
}

/* ---- values in ---- */

/* A non-NULL pointer for an empty binary: R7 tells none from empty. */
static const uint8_t *bytes_of(const ErlNifBinary *b) {
    return b->data ? b->data : (const uint8_t *)"";
}

/* The message `t` names: one binary as one frame, or a list of frames,
 * each a binary or an iolist. 0 with *out set, OPTIONS_BADARG for a term of
 * another shape, or the library's status. The library copies each frame;
 * a message of no frames is the library's to refuse where it is sent. */
static int message_of(ErlNifEnv *env, ERL_NIF_TERM t, weida_zmq_message **out) {
    ErlNifBinary b;
    *out = NULL;
    if (enif_inspect_binary(env, t, &b))
        return weida_zmq_message_single(bytes_of(&b), b.size, out);
    if (!enif_is_list(env, t))
        return OPTIONS_BADARG;
    weida_zmq_message *m = NULL;
    int rc = weida_zmq_message_new(&m);
    if (rc < 0)
        return rc;
    ERL_NIF_TERM head, list = t;
    while (enif_get_list_cell(env, list, &head, &list)) {
        if (!enif_inspect_iolist_as_binary(env, head, &b)) {
            weida_zmq_message_drop(m);
            return OPTIONS_BADARG;
        }
        rc = weida_zmq_message_add_frame(m, bytes_of(&b), b.size);
        if (rc < 0) {
            weida_zmq_message_drop(m);
            return rc;
        }
    }
    if (!enif_is_empty_list(env, list)) {
        weida_zmq_message_drop(m);
        return OPTIONS_BADARG;
    }
    *out = m;
    return 0;
}

/* ---- values out ---- */

/* Copies a message into a list of binaries and drops it. */
static ERL_NIF_TERM frames_value(ErlNifEnv *env, weida_zmq_message *m) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_zmq_message_len(m); i-- > 0;) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_message_frame_data(m, i, &len);
        list = enif_make_list_cell(env, binary_out(env, data, data ? len : 0), list);
    }
    weida_zmq_message_drop(m);
    return list;
}

/* Copies a byte list into a list of binaries and drops it. */
static ERL_NIF_TERM byte_list_value(ErlNifEnv *env, weida_zmq_byte_list *l) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_zmq_byte_list_len(l); i-- > 0;) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_byte_list_at(l, i, &len);
        list = enif_make_list_cell(env, binary_out(env, data, data ? len : 0), list);
    }
    weida_zmq_byte_list_drop(l);
    return list;
}

/* The text of an endpoint, which is dropped. */
static ERL_NIF_TERM endpoint_value(ErlNifEnv *env, weida_zmq_endpoint *e) {
    size_t len = 0;
    const char *s = weida_zmq_endpoint_text(e, &len);
    ERL_NIF_TERM text = s ? text_out(env, s, len) : binary_out(env, NULL, 0);
    weida_zmq_endpoint_drop(e);
    return text;
}

/* {Uid, Gid, Pid | undefined}: what the kernel says about a local peer. */
static ERL_NIF_TERM principal_value(ErlNifEnv *env, uint32_t uid, uint32_t gid, int64_t pid) {
    return enif_make_tuple3(env, enif_make_uint(env, uid), enif_make_uint(env, gid),
                            pid < 0 ? A_undefined : enif_make_int64(env, pid));
}

/* One peer as a map; the peer is the caller's to drop. Its value in *out,
 * or a failure of the library's as the term to return. */
static bool peer_value(ErlNifEnv *env, const weida_zmq_peer *p, ERL_NIF_TERM *out) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_id, enif_make_uint64(env, weida_zmq_peer_id(p)));
    put(env, &map, AT_connected, bool_out(weida_zmq_peer_connected(p) == 1));
    put(env, &map, AT_announced, bool_out(weida_zmq_peer_announced(p) == 1));
    put(env, &map, AT_attempts, enif_make_uint64(env, weida_zmq_peer_attempts(p)));
    weida_zmq_endpoint *e = NULL;
    int rc = weida_zmq_peer_endpoint(p, &e);
    if (rc < 0) {
        *out = zfail(env, rc);
        return false;
    }
    put(env, &map, AT_endpoint, rc == 1 ? endpoint_value(env, e) : A_undefined);
    const uint8_t *identity = weida_zmq_peer_identity(p, &len);
    put(env, &map, AT_routing_id, bytes_out(env, identity, len));
    const char *user = weida_zmq_peer_user_id(p, &len);
    put(env, &map, AT_user_id, text_out(env, user, len));
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    rc = weida_zmq_peer_credentials(p, &uid, &gid, &pid);
    if (rc < 0) {
        *out = zfail(env, rc);
        return false;
    }
    put(env, &map, AT_credentials, rc == 1 ? principal_value(env, uid, gid, pid) : A_undefined);
    *out = map;
    return true;
}

/* {ok, [Peer]} of a peer list, which is dropped. */
static ERL_NIF_TERM peers_value(ErlNifEnv *env, weida_zmq_peers *l) {
    ERL_NIF_TERM list = enif_make_list(env, 0), result = A_undefined;
    bool ok = true;
    for (size_t i = weida_zmq_peers_len(l); ok && i-- > 0;) {
        weida_zmq_peer *p = NULL;
        int rc = weida_zmq_peers_at(l, i, &p);
        if (rc < 0) {
            result = zfail(env, rc);
            ok = false;
            break;
        }
        ERL_NIF_TERM peer;
        ok = peer_value(env, p, &peer);
        weida_zmq_peer_drop(p);
        if (ok)
            list = enif_make_list_cell(env, peer, list);
        else
            result = peer;
    }
    weida_zmq_peers_drop(l);
    return ok ? ok_tuple(env, list) : result;
}

/* {ok, [#{key, generated}]} of routing keys, which are dropped. */
static ERL_NIF_TERM routing_keys_value(ErlNifEnv *env, weida_zmq_routing_keys *l) {
    ERL_NIF_TERM list = enif_make_list(env, 0), result = A_undefined;
    bool ok = true;
    for (size_t i = weida_zmq_routing_keys_len(l); i-- > 0;) {
        weida_zmq_routing_key *k = NULL;
        int rc = weida_zmq_routing_keys_at(l, i, &k);
        if (rc < 0) {
            result = zfail(env, rc);
            ok = false;
            break;
        }
        size_t len = 0;
        const uint8_t *data = weida_zmq_routing_key_data(k, &len);
        ERL_NIF_TERM map = enif_make_new_map(env);
        put(env, &map, AT_key, binary_out(env, data, data ? len : 0));
        put(env, &map, AT_generated, bool_out(weida_zmq_routing_key_is_generated(k) == 1));
        weida_zmq_routing_key_drop(k);
        list = enif_make_list_cell(env, map, list);
    }
    weida_zmq_routing_keys_drop(l);
    return ok ? ok_tuple(env, list) : result;
}

/* #{id, name, endpoint, reason, value} of a monitor event, which is dropped;
 * `name` is the event's atom, its id for one this package does not name. */
static ERL_NIF_TERM event_value(ErlNifEnv *env, weida_zmq_monitor_event *e) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    int id = weida_zmq_monitor_event_id(e);
    ERL_NIF_TERM name = enif_make_int(env, id);
    for (size_t i = 0; i < EVENT_COUNT; i++)
        if (EVENTS[i].id == id)
            name = EVENT_ATOMS[i];
    put(env, &map, AT_id, enif_make_int(env, id));
    put(env, &map, AT_name, name);
    const char *s = weida_zmq_monitor_event_endpoint(e, &len);
    put(env, &map, AT_endpoint, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    s = weida_zmq_monitor_event_reason(e, &len);
    put(env, &map, AT_reason, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    put(env, &map, AT_value, enif_make_uint(env, weida_zmq_monitor_event_value(e)));
    weida_zmq_monitor_event_drop(e);
    return map;
}

/* A device's counters: libzmq's eight and `refused`, by the Python
 * package's names. */
static ERL_NIF_TERM statistics_value(ErlNifEnv *env, const weida_zmq_proxy_statistics *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_frontend_messages_in, enif_make_uint64(env, s->frontend_in_messages));
    put(env, &map, AT_frontend_bytes_in, enif_make_uint64(env, s->frontend_in_bytes));
    put(env, &map, AT_frontend_messages_out, enif_make_uint64(env, s->frontend_out_messages));
    put(env, &map, AT_frontend_bytes_out, enif_make_uint64(env, s->frontend_out_bytes));
    put(env, &map, AT_backend_messages_in, enif_make_uint64(env, s->backend_in_messages));
    put(env, &map, AT_backend_bytes_in, enif_make_uint64(env, s->backend_in_bytes));
    put(env, &map, AT_backend_messages_out, enif_make_uint64(env, s->backend_out_messages));
    put(env, &map, AT_backend_bytes_out, enif_make_uint64(env, s->backend_out_bytes));
    put(env, &map, AT_refused, enif_make_uint64(env, s->refused));
    return map;
}

/* {ok, #{delivered, dropped, unmatched}}: what a publish reached. */
static ERL_NIF_TERM published_value(ErlNifEnv *env, const weida_zmq_published *p) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_delivered, enif_make_uint64(env, p->delivered));
    put(env, &map, AT_dropped, enif_make_uint64(env, p->dropped));
    put(env, &map, AT_unmatched, enif_make_uint64(env, p->unmatched));
    return ok_tuple(env, map);
}

/* `queued` or `dropped`: what a reporting send did. */
static ERL_NIF_TERM sent_value(int sent) {
    return sent == WEIDA_ZMQ_SENT_QUEUED ? AT_queued : AT_dropped;
}

/* Zeroes `n` bytes of a secret in a way the compiler keeps. */
static void wipe(void *p, size_t n) {
    volatile uint8_t *v = p;
    while (n--)
        *v++ = 0;
}

/* ---- the library, its constants and its option table ---- */

#define CONSTANT(c) {"WEIDA_ZMQ_" #c, (int64_t)(WEIDA_ZMQ_##c)},

/* Every constant of weida_zmq.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(TCP_HOST_ANY) CONSTANT(TCP_HOST_IP) CONSTANT(TCP_HOST_NAME) CONSTANT(EFSM)
    CONSTANT(ETERM) CONSTANT(EHOSTUNREACH) CONSTANT(EMFILE) CONSTANT(EINVALID_VALUE)
    CONSTANT(EPROTONOSUPPORT) CONSTANT(ENOCOMPATPROTO) CONSTANT(EACCES) CONSTANT(EADDRINUSE)
    CONSTANT(EADDRNOTAVAIL) CONSTANT(ENOTSOCK) CONSTANT(EINTERRUPTED) CONSTANT(EMTHREAD)
    CONSTANT(EMSGSIZE) CONSTANT(ENOTSUP) CONSTANT(ETIMEDOUT) CONSTANT(ENOENT) CONSTANT(EIO)
    CONSTANT(EAGAIN) CONSTANT(EINTR) CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC)
    CONSTANT(POLLIN) CONSTANT(SECURITY_NULL) CONSTANT(SECURITY_PLAIN_SERVER)
    CONSTANT(SECURITY_PLAIN_CLIENT) CONSTANT(SECURITY_CURVE_SERVER) CONSTANT(SECURITY_CURVE_CLIENT)
    CONSTANT(STEER_PAUSE) CONSTANT(STEER_RESUME) CONSTANT(STEER_TERMINATE) CONSTANT(STEER_STATISTICS)
    CONSTANT(SENT_QUEUED) CONSTANT(SENT_DROPPED) CONSTANT(SOCKET_TYPE_PAIR) CONSTANT(SOCKET_TYPE_PUB)
    CONSTANT(SOCKET_TYPE_SUB) CONSTANT(SOCKET_TYPE_REQ) CONSTANT(SOCKET_TYPE_REP)
    CONSTANT(SOCKET_TYPE_DEALER) CONSTANT(SOCKET_TYPE_ROUTER) CONSTANT(SOCKET_TYPE_PULL)
    CONSTANT(SOCKET_TYPE_PUSH) CONSTANT(SOCKET_TYPE_XPUB) CONSTANT(SOCKET_TYPE_XSUB)
    CONSTANT(SUBSCRIPTION_FORM_COMMANDS) CONSTANT(SUBSCRIPTION_FORM_LEGACY_MESSAGE)
    CONSTANT(ZAP_STATUS_ALLOWED) CONSTANT(ZAP_STATUS_TEMPORARY_ERROR)
    CONSTANT(ZAP_STATUS_AUTHENTICATION_FAILURE) CONSTANT(ZAP_STATUS_INTERNAL_ERROR)
    CONSTANT(SCOPE_SOCKET) CONSTANT(SCOPE_CONTEXT) CONSTANT(REFUSAL_NO_TRANSPORT)
    CONSTANT(REFUSAL_DRAFT_ONLY) CONSTANT(REFUSAL_ZAP_INSTEAD) CONSTANT(REFUSAL_RUNTIME_INSTEAD)
    CONSTANT(REFUSAL_ABSENT) CONSTANT(EVENT_CONNECTED) CONSTANT(EVENT_CONNECT_DELAYED)
    CONSTANT(EVENT_CONNECT_RETRIED) CONSTANT(EVENT_LISTENING) CONSTANT(EVENT_BIND_FAILED)
    CONSTANT(EVENT_ACCEPTED) CONSTANT(EVENT_ACCEPT_FAILED) CONSTANT(EVENT_CLOSED)
    CONSTANT(EVENT_CLOSE_FAILED) CONSTANT(EVENT_DISCONNECTED) CONSTANT(EVENT_MONITOR_STOPPED)
    CONSTANT(EVENT_HANDSHAKE_FAILED_NO_DETAIL) CONSTANT(EVENT_HANDSHAKE_SUCCEEDED)
    CONSTANT(EVENT_HANDSHAKE_FAILED_PROTOCOL) CONSTANT(EVENT_HANDSHAKE_FAILED_AUTH)
    CONSTANT(EVENTS_ALL) CONSTANT(MONITOR_CAPACITY) CONSTANT(DEFAULT_MAX_SOCKETS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS) CONSTANT(DEFAULT_RECONNECT_IVL_MS)
    CONSTANT(DEFAULT_HANDSHAKE_IVL_MS) CONSTANT(DEFAULT_BACKLOG) CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES)
    CONSTANT(DEFAULT_MAX_PEERS) CONSTANT(MAX_HEARTBEAT_TTL_MS) CONSTANT(MAX_TCP_KEEPALIVE_SECS)
    CONSTANT(MAX_TCP_KEEPALIVE_CNT) CONSTANT(MAX_ZAP_DOMAIN_BYTES) CONSTANT(MAX_ROUTING_ID_BYTES)
    CONSTANT(MAX_INPROC_NAME_BYTES) CONSTANT(MAX_IPC_ENDPOINT_BYTES) CONSTANT(DEFAULT_MAX_MESSAGE_SIZE)
    CONSTANT(DEFAULT_MAX_MESSAGE_FRAMES) CONSTANT(DEFAULT_SNDHWM) CONSTANT(DEFAULT_RCVHWM)
    CONSTANT(DEFAULT_QUEUE_BYTES) CONSTANT(DEFAULT_MAX_SUBSCRIPTIONS)
    CONSTANT(DEFAULT_MAX_SUBSCRIPTION_BYTES) CONSTANT(UPSTREAM_SHARE_DIVISOR)
    CONSTANT(UPSTREAM_SHARE_FLOOR) CONSTANT(COOKIE_LIFETIME_MS) CONSTANT(CURVE_KEY_LEN)
    CONSTANT(CURVE_KEY_TEXT_LEN) CONSTANT(SUBSCRIBE_PREFIX) CONSTANT(CANCEL_PREFIX)
};

#undef CONSTANT
#define CONSTANT_COUNT (sizeof CONSTANTS / sizeof CONSTANTS[0])

/* constants() -> [{Name, Value}] in the header's order. */
NIF(nif_constants) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = CONSTANT_COUNT; i-- > 0;)
        list = enif_make_list_cell(env,
                                   enif_make_tuple2(env, text0_out(env, CONSTANTS[i].name),
                                                    enif_make_int64(env, CONSTANTS[i].value)),
                                   list);
    return list;
}

/* zap_endpoint() -> binary(): inproc://zeromq.zap.01. */
NIF(nif_zap_endpoint) {
    return text0_out(env, weida_zmq_zap_endpoint());
}

/* steer_command(Steer) -> binary(): the control word of a
 * WEIDA_ZMQ_STEER_* constant; badarg for another integer. */
NIF(nif_steer_command) {
    int steer = 0;
    if (!enif_get_int(env, argv[0], &steer))
        return enif_make_badarg(env);
    const char *word = weida_zmq_steer_command(steer);
    if (!word)
        return enif_make_badarg(env);
    return text0_out(env, word);
}

static ERL_NIF_TERM refusal_atom(int kind) {
    switch (kind) {
    case WEIDA_ZMQ_REFUSAL_NO_TRANSPORT:
        return AT_no_transport;
    case WEIDA_ZMQ_REFUSAL_DRAFT_ONLY:
        return AT_draft_only;
    case WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD:
        return AT_zap_instead;
    case WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD:
        return AT_runtime_instead;
    case WEIDA_ZMQ_REFUSAL_ABSENT:
        return AT_absent;
    default:
        return A_undefined;
    }
}

/* options() -> [#{name, scope, honoured, binding, reason, refusal}]: every
 * row of the option table, in the library's order. */
NIF(nif_options) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_zmq_option_count(); i-- > 0;) {
        ERL_NIF_TERM map = enif_make_new_map(env);
        size_t len = 0;
        const char *s = weida_zmq_option_name(i, &len);
        put(env, &map, AT_name, text_out(env, s, len));
        int scope = weida_zmq_option_scope(i);
        put(env, &map, AT_scope, scope == WEIDA_ZMQ_SCOPE_CONTEXT ? AT_context : AT_socket);
        bool honoured = weida_zmq_option_honoured(i) == 1;
        put(env, &map, AT_honoured, bool_out(honoured));
        s = honoured ? weida_zmq_option_binding(i, &len) : NULL;
        put(env, &map, AT_binding, text_out(env, s, len));
        put(env, &map, AT_reason, honoured ? A_undefined : refusal_atom(weida_zmq_option_refusal_kind(i)));
        s = honoured ? NULL : weida_zmq_option_refusal(i, &len);
        put(env, &map, AT_refusal, text_out(env, s, len));
        list = enif_make_list_cell(env, map, list);
    }
    return list;
}

/* option_refusal(Name) -> ok | {error, _}: the library's answer to setting
 * the row Name to 1 on socket options, which for a refused row is its
 * refusal in the library's words. */
NIF(nif_option_refusal) {
    char *name = NULL;
    if (!get_text(env, argv[0], &name))
        return enif_make_badarg(env);
    weida_zmq_socket_options *o = NULL;
    int rc = weida_zmq_socket_options_new(&o);
    if (rc >= 0)
        rc = weida_zmq_socket_options_set(o, name, 1);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : A_ok;
    weida_zmq_socket_options_drop(o);
    enif_free(name);
    return result;
}

/* ---- the context ---- */

/* An integer in range or `undefined` (*set false). */
static bool get_optional_u64(ErlNifEnv *env, ERL_NIF_TERM t, bool *set, uint64_t *out) {
    *set = !enif_is_identical(t, A_undefined);
    return !*set || get_u64(env, t, out);
}

/* context_owned(MaxSockets, WorkerThreads, CloseBudgetMs) -> {ok, Ctx};
 * each `undefined` for the library's default. */
NIF(nif_context_owned) {
    uint64_t max = 0, workers = 0, budget = 0;
    bool has_max, has_workers, has_budget;
    if (!get_optional_u64(env, argv[0], &has_max, &max) ||
        !get_optional_u64(env, argv[1], &has_workers, &workers) ||
        !get_optional_u64(env, argv[2], &has_budget, &budget))
        return enif_make_badarg(env);
    weida_zmq_context_config *config = NULL;
    int rc = 0;
    if (has_max || has_workers || has_budget) {
        rc = weida_zmq_context_config_new(&config);
        if (rc >= 0 && has_max)
            rc = weida_zmq_context_config_set_max_sockets(config, max);
        if (rc >= 0 && has_workers)
            rc = weida_zmq_context_config_set_worker_threads(config, workers);
        if (rc >= 0 && has_budget)
            rc = weida_zmq_context_config_set_close_budget_ms(config, budget);
    }
    weida_zmq_context *out = NULL;
    if (rc >= 0)
        rc = weida_zmq_context_owned(config, &out);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : ok_handle(env, K_context, out);
    weida_zmq_context_config_drop(config);
    return result;
}

/* `context_<x>(Ctx) -> non_neg_integer()`: a getter of the context. */
#define CONTEXT_COUNT(name, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_context); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        uint64_t n = weida_zmq_context_##x(h->ptr); \
        unlock(h); \
        return enif_make_uint64(env, n); \
    }

CONTEXT_COUNT(nif_context_max_sockets, max_sockets)
CONTEXT_COUNT(nif_context_worker_threads, worker_threads)
CONTEXT_COUNT(nif_context_close_budget_ms, close_budget_ms)
CONTEXT_COUNT(nif_context_socket_count, socket_count)

NIF(nif_context_is_terminated) {
    struct handle *h = handle_arg(env, argv[0], K_context);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int terminated = weida_zmq_context_is_terminated(h->ptr);
    unlock(h);
    return bool_out(terminated == 1);
}

/* context_shutdown(Ctx) -> {ok, Op}: the shutdown of a clone of the
 * context, which the C call consumes, so it may run again and the context
 * stays readable. */
NIF(nif_context_shutdown) {
    struct handle *h = handle_arg(env, argv[0], K_context);
    weida_zmq_context *clone = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_context_clone(h->ptr, &clone);
    unlock(h);
    if (rc < 0)
        return zfail(env, rc);
    weida_zmq_context_shutdown_op *op = NULL;
    rc = weida_zmq_context_shutdown(clone, &op);
    if (rc < 0)
        return zfail(env, rc);
    return ok_handle(env, K_context_shutdown_op, op);
}

/* context_shutdown_op_wait(Op) -> {ok, StillOpen} | again | {error, _} */
NIF(nif_context_shutdown_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_context_shutdown_op);
    uint64_t outstanding = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_context_shutdown_op_wait(h->ptr, 0, &outstanding);
    unlock(h);
    if (rc < 0)
        return zfail(env, rc);
    return ok_tuple(env, enif_make_uint64(env, outstanding));
}

/* ---- sockets ---- */

/* The library's own options, which libzmq does not have, by their field
 * names: a ceiling (a count), the subscription form, the binding of routing
 * ids to the ZAP user. OPTIONS_BADARG for a name it has not. */
static int set_own(ErlNifEnv *env, const weida_zmq_socket_options *o, ERL_NIF_TERM field,
                   ERL_NIF_TERM value) {
    char f[64];
    uint64_t count = 0;
    if (enif_get_atom(env, field, f, sizeof f, ERL_NIF_LATIN1) <= 0)
        return OPTIONS_BADARG;
    if (strcmp(f, "subscription_form") == 0) {
        if (enif_is_identical(value, AT_commands))
            return option_rc(
                weida_zmq_socket_options_set_subscription_form(o, WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS));
        if (enif_is_identical(value, AT_legacy_message))
            return option_rc(weida_zmq_socket_options_set_subscription_form(
                o, WEIDA_ZMQ_SUBSCRIPTION_FORM_LEGACY_MESSAGE));
        return OPTIONS_BADARG;
    }
    if (strcmp(f, "router_bind_identity_to_user") == 0) {
        int flag = 0;
        if (!get_bool(env, value, &flag))
            return OPTIONS_BADARG;
        return option_rc(weida_zmq_socket_options_set_router_bind_identity_to_user(o, flag));
    }
    if (!get_u64(env, value, &count))
        return OPTIONS_BADARG;
    if (strcmp(f, "max_message_frames") == 0)
        return option_rc(weida_zmq_socket_options_set_max_message_frames(o, count));
    if (strcmp(f, "max_subscriptions") == 0)
        return option_rc(weida_zmq_socket_options_set_max_subscriptions(o, count));
    if (strcmp(f, "max_subscription_bytes") == 0)
        return option_rc(weida_zmq_socket_options_set_max_subscription_bytes(o, count));
    if (strcmp(f, "max_peers") == 0)
        return option_rc(weida_zmq_socket_options_set_max_peers(o, count));
    if (strcmp(f, "max_resolved_addresses") == 0)
        return option_rc(weida_zmq_socket_options_set_max_resolved_addresses(o, count));
    if (strcmp(f, "outgoing_max_bytes") == 0)
        return option_rc(weida_zmq_socket_options_set_outgoing_max_bytes(o, count));
    if (strcmp(f, "incoming_max_bytes") == 0)
        return option_rc(weida_zmq_socket_options_set_incoming_max_bytes(o, count));
    return OPTIONS_BADARG;
}

/* One row by libzmq's name: {Name, Integer} through `_set`, {Name, Bytes}
 * through `_set_bytes`, in libzmq's units. */
static int set_row(ErlNifEnv *env, const weida_zmq_socket_options *o, ERL_NIF_TERM row) {
    const ERL_NIF_TERM *pair;
    int n = 0;
    char *name = NULL;
    int64_t number = 0;
    ErlNifBinary bytes;
    if (!enif_get_tuple(env, row, &n, &pair) || n != 2 || !get_text(env, pair[0], &name))
        return OPTIONS_BADARG;
    int rc = OPTIONS_BADARG;
    if (get_i64(env, pair[1], &number))
        rc = option_rc(weida_zmq_socket_options_set(o, name, number));
    else if (enif_inspect_binary(env, pair[1], &bytes))
        rc = option_rc(weida_zmq_socket_options_set_bytes(o, name, bytes_of(&bytes), bytes.size));
    enif_free(name);
    return rc;
}

/* The socket options of Rows (set_row) and Own (set_own); *out NULL for
 * none at all, the library's defaults. */
static int build_options(ErlNifEnv *env, ERL_NIF_TERM rows, ERL_NIF_TERM own,
                         weida_zmq_socket_options **out) {
    *out = NULL;
    if (!enif_is_list(env, rows) || !enif_is_list(env, own))
        return OPTIONS_BADARG;
    if (enif_is_empty_list(env, rows) && enif_is_empty_list(env, own))
        return 0;
    weida_zmq_socket_options *o = NULL;
    int rc = weida_zmq_socket_options_new(&o);
    if (rc < 0)
        return rc;
    rc = 0;
    ERL_NIF_TERM head, list = rows;
    while (rc == 0 && enif_get_list_cell(env, list, &head, &list))
        rc = set_row(env, o, head);
    list = own;
    while (rc == 0 && enif_get_list_cell(env, list, &head, &list)) {
        const ERL_NIF_TERM *pair;
        int n = 0;
        rc = enif_get_tuple(env, head, &n, &pair) && n == 2 ? set_own(env, o, pair[0], pair[1])
                                                             : OPTIONS_BADARG;
    }
    if (rc != 0) {
        weida_zmq_socket_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* socket_new(Ctx, Type, Rows, Own) -> {ok, Socket}: Type is req, rep,
 * dealer, ...; every option is honoured or refused here. */
NIF(nif_socket_new) {
    struct handle *ctx = handle_arg(env, argv[0], K_context);
    if (!ctx || !enif_is_atom(env, argv[1]))
        return enif_make_badarg(env);
    int kind = -1;
#define TYPE(a, t) \
    if (enif_is_identical(argv[1], AT_##a)) \
        kind = K_##t;
    TYPE(req, req_socket) TYPE(rep, rep_socket) TYPE(dealer, dealer_socket)
    TYPE(router, router_socket) TYPE(pub, pub_socket) TYPE(sub, sub_socket) TYPE(xpub, xpub_socket)
    TYPE(xsub, xsub_socket) TYPE(push, push_socket) TYPE(pull, pull_socket) TYPE(pair, pair_socket)
#undef TYPE
    if (kind < 0)
        return enif_make_badarg(env);
    weida_zmq_socket_options *o = NULL;
    int rc = build_options(env, argv[2], argv[3], &o);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(ctx)) {
        weida_zmq_socket_options_drop(o);
        return closed(env);
    }
    void *out = NULL;
    switch (kind) {
#define CASE(t) \
    case K_##t: { \
        weida_zmq_##t *s = NULL; \
        rc = weida_zmq_##t##_new(ctx->ptr, o, &s); \
        out = s; \
        break; \
    }
        SOCKETS(CASE)
#undef CASE
    default:
        rc = NO_SUCH;
    }
    unlock(ctx);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : ok_handle(env, kind, out);
    weida_zmq_socket_options_drop(o);
    return result;
}

/* bind(S, Endpoint) -> {ok, Op} | again | {error, _} */
NIF(nif_bind) {
    struct handle *h = handle_arg(env, argv[0], -1);
    char *e = NULL;
    if (!h || !get_text(env, argv[1], &e))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(e);
        return closed(env);
    }
    void *out = NULL;
    int rc = NO_SUCH, kind = -1;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: { \
        weida_zmq_##t##_bind_op *op = NULL; \
        rc = weida_zmq_##t##_bind(h->ptr, e, &op); \
        out = op; \
        kind = K_##t##_bind_op; \
        break; \
    }
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    enif_free(e);
    if (rc != 0)
        return status(env, rc);
    return ok_handle(env, kind, out);
}

/* bind_op_wait(Op) -> {ok, Endpoint} | again | {error, _}: the endpoint
 * bound, with the port the kernel chose for a wildcard. */
NIF(nif_bind_op_wait) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_endpoint *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t##_bind_op: \
        rc = weida_zmq_##t##_bind_op_wait(h->ptr, 0, &out); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return ok_tuple(env, endpoint_value(env, out));
}

/* `<name>(S, Text) -> ok | again | {error, _}`: connect, unbind, refuse. */
#define TEXT_CALL(name, f, LIST) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], -1); \
        char *s = NULL; \
        if (!h || !get_text(env, argv[1], &s)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) { \
            enif_free(s); \
            return closed(env); \
        } \
        int rc = NO_SUCH; \
        switch (h->kind) { LIST(TEXT_CASE_##f) } \
        unlock(h); \
        enif_free(s); \
        return status(env, rc); \
    }
#define TEXT_CASE_connect(t) \
    case K_##t: \
        rc = weida_zmq_##t##_connect(h->ptr, s); \
        break;
#define TEXT_CASE_unbind(t) \
    case K_##t: \
        rc = weida_zmq_##t##_unbind(h->ptr, s); \
        break;
#define TEXT_CASE_refuse(t) \
    case K_##t: \
        rc = weida_zmq_##t##_refuse(h->ptr, s); \
        break;
TEXT_CALL(nif_connect, connect, SOCKETS)
TEXT_CALL(nif_unbind, unbind, SOCKETS)
TEXT_CALL(nif_refuse, refuse, FORWARDERS)

/* disconnect(S, Endpoint) -> {ok, #{outgoing, incoming}}: what the
 * endpoint's queues held. */
NIF(nif_disconnect) {
    struct handle *h = handle_arg(env, argv[0], -1);
    char *e = NULL;
    if (!h || !get_text(env, argv[1], &e))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(e);
        return closed(env);
    }
    weida_zmq_discarded out = {0, 0};
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_disconnect(h->ptr, e, &out); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    enif_free(e);
    if (rc != 0)
        return status(env, rc);
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_outgoing, enif_make_uint64(env, out.outgoing));
    put(env, &map, AT_incoming, enif_make_uint64(env, out.incoming));
    return ok_tuple(env, map);
}

/* last_endpoint(S) -> {ok, Endpoint | undefined} */
NIF(nif_last_endpoint) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_endpoint *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_last_endpoint(h->ptr, &out); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc < 0 || rc == NO_SUCH)
        return status(env, rc);
    return ok_tuple(env, rc == 1 ? endpoint_value(env, out) : A_undefined);
}

/* `<name>(S) -> {ok, non_neg_integer()}`: a count written to a uint64_t. */
#define COUNT_CALL(name, f, LIST) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], -1); \
        uint64_t out = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = NO_SUCH; \
        switch (h->kind) { LIST(COUNT_CASE_##f) } \
        unlock(h); \
        if (rc != 0) \
            return status(env, rc); \
        return ok_tuple(env, enif_make_uint64(env, out)); \
    }
#define COUNT_CASE_peer_count(t) \
    case K_##t: \
        rc = weida_zmq_##t##_peer_count(h->ptr, &out); \
        break;
#define COUNT_CASE_subscriber_count(t) \
    case K_##t: \
        rc = weida_zmq_##t##_subscriber_count(h->ptr, &out); \
        break;
COUNT_CALL(nif_peer_count, peer_count, SOCKETS)
COUNT_CALL(nif_subscriber_count, subscriber_count, SUBSCRIBER_COUNTS)

/* connections(S) -> {ok, [Peer]}: a snapshot of every connection. */
NIF(nif_connections) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_peers *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_connections(h->ptr, &out); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return peers_value(env, out);
}

/* socket_monitor(S, Events) -> {ok, Monitor} */
NIF(nif_socket_monitor) {
    struct handle *h = handle_arg(env, argv[0], -1);
    uint16_t events = 0;
    weida_zmq_monitor *out = NULL;
    if (!h || !get_u16(env, argv[1], &events))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_monitor(h->ptr, events, &out); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return ok_handle(env, K_monitor, out);
}

/* close(S) -> ok: zmq_close. The library takes no lock for it and ends a
 * take, a send or a device in flight on the socket with ENOTSOCK. */
NIF(nif_close) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_close(h->ptr); \
        break;
        SOCKETS(CASE)
#undef CASE
    }
    unlock(h);
    return status(env, rc);
}

/* ---- the shapes of the sockets and the halves ---- */

/* `<name>(S) -> {ok, [Frame]} | again | {error, _}`: a receive try. */
#define RECEIVE(name, f, LIST) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], -1); \
        weida_zmq_message *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = NO_SUCH; \
        switch (h->kind) { LIST(RECEIVE_CASE_##f) } \
        unlock(h); \
        if (rc != 0) \
            return status(env, rc); \
        return ok_tuple(env, frames_value(env, out)); \
    }
#define RECEIVE_CASE_recv(t) \
    case K_##t: \
        rc = weida_zmq_##t##_recv(h->ptr, 0, &out); \
        break;
#define RECEIVE_CASE_recv_forwarded(t) \
    case K_##t: \
        rc = weida_zmq_##t##_recv_forwarded(h->ptr, 0, &out); \
        break;
RECEIVE(nif_recv, recv, RECEIVERS)
RECEIVE(nif_recv_forwarded, recv_forwarded, FORWARDERS)

/* send(S, Message) -> {ok, Op} | again | {error, _}: the send op of a
 * transmitting or a reporting socket or half. */
NIF(nif_send) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_message *m = NULL;
    if (!h)
        return enif_make_badarg(env);
    int rc = message_of(env, argv[1], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_zmq_message_drop(m);
        return closed(env);
    }
    void *out = NULL;
    int kind = -1;
    rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: { \
        weida_zmq_##t##_send_op *op = NULL; \
        rc = weida_zmq_##t##_send(h->ptr, m, &op); \
        out = op; \
        kind = K_##t##_send_op; \
        break; \
    }
        TRANSMITTERS(CASE)
        REPORTERS(CASE)
#undef CASE
    }
    unlock(h);
    ERL_NIF_TERM result = rc != 0 ? status(env, rc) : ok_handle(env, kind, out);
    weida_zmq_message_drop(m);
    return result;
}

/* send_op_wait(Op) -> ok | {ok, queued | dropped} | again | {error, _}:
 * `ok` for a transmitting send, what became of the message for a
 * reporting one. */
NIF(nif_send_op_wait) {
    struct handle *h = handle_arg(env, argv[0], -1);
    int sent = WEIDA_ZMQ_SENT_QUEUED;
    bool reports = false;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define TRANSMIT(t) \
    case K_##t##_send_op: \
        rc = weida_zmq_##t##_send_op_wait(h->ptr, 0); \
        break;
#define REPORT(t) \
    case K_##t##_send_op: \
        rc = weida_zmq_##t##_send_op_wait(h->ptr, 0, &sent); \
        reports = true; \
        break;
        TRANSMITTERS(TRANSMIT)
        REPORTERS(REPORT)
#undef TRANSMIT
#undef REPORT
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return reports ? ok_tuple(env, sent_value(sent)) : A_ok;
}

/* try_send(S, Message) -> ok | {ok, queued | dropped} | again |
 * {error, _}: ZMQ_DONTWAIT's send. `again` while an op holds the socket;
 * the library's EAGAIN where there is no room. */
NIF(nif_try_send) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_message *m = NULL;
    int sent = WEIDA_ZMQ_SENT_QUEUED;
    bool reports = false;
    if (!h)
        return enif_make_badarg(env);
    int rc = message_of(env, argv[1], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_zmq_message_drop(m);
        return closed(env);
    }
    rc = NO_SUCH;
    switch (h->kind) {
#define TRANSMIT(t) \
    case K_##t: \
        rc = weida_zmq_##t##_try_send(h->ptr, m); \
        break;
#define REPORT(t) \
    case K_##t: \
        rc = weida_zmq_##t##_try_send(h->ptr, m, &sent); \
        reports = true; \
        break;
        TRANSMITTERS(TRANSMIT)
        REPORTERS_NOW(REPORT)
#undef TRANSMIT
#undef REPORT
    }
    unlock(h);
    ERL_NIF_TERM result;
    if (rc != 0)
        result = status(env, rc);
    else
        result = reports ? ok_tuple(env, sent_value(sent)) : A_ok;
    weida_zmq_message_drop(m);
    return result;
}

/* publish(S, Message) -> {ok, #{delivered, dropped, unmatched}} | again |
 * {error, _}: a publish never waits for room. */
NIF(nif_publish) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_message *m = NULL;
    weida_zmq_published out = {0, 0, 0};
    if (!h)
        return enif_make_badarg(env);
    int rc = message_of(env, argv[1], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_zmq_message_drop(m);
        return closed(env);
    }
    rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t, f) \
    case K_##t: \
        rc = weida_zmq_##t##_##f(h->ptr, m, &out); \
        break;
        PUBLISHERS(CASE)
#undef CASE
    }
    unlock(h);
    ERL_NIF_TERM result = rc != 0 ? status(env, rc) : published_value(env, &out);
    weida_zmq_message_drop(m);
    return result;
}

/* `<name>(S, Prefix) -> ok | again | {error, _}`: subscribe, unsubscribe. */
#define BYTES_CALL(name, f) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], -1); \
        ErlNifBinary b; \
        if (!h || !get_bytes(env, argv[1], &b)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = NO_SUCH; \
        switch (h->kind) { SUBSCRIBERS(BYTES_CASE_##f) } \
        unlock(h); \
        return status(env, rc); \
    }
#define BYTES_CASE_subscribe(t) \
    case K_##t: \
        rc = weida_zmq_##t##_subscribe(h->ptr, bytes_of(&b), b.size); \
        break;
#define BYTES_CASE_unsubscribe(t) \
    case K_##t: \
        rc = weida_zmq_##t##_unsubscribe(h->ptr, bytes_of(&b), b.size); \
        break;
BYTES_CALL(nif_subscribe, subscribe)
BYTES_CALL(nif_unsubscribe, unsubscribe)

/* subscriptions(S) -> {ok, [Prefix]} */
NIF(nif_subscriptions) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_byte_list *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_subscriptions(h->ptr, &out); \
        break;
        SUBSCRIPTION_LISTS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return ok_tuple(env, byte_list_value(env, out));
}

/* anybody_wants(S, Topic) -> {ok, boolean()} */
NIF(nif_anybody_wants) {
    struct handle *h = handle_arg(env, argv[0], -1);
    ErlNifBinary b;
    int wants = 0;
    if (!h || !get_bytes(env, argv[1], &b))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_anybody_wants(h->ptr, bytes_of(&b), b.size, &wants); \
        break;
        SUBSCRIBER_COUNTS(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return ok_tuple(env, bool_out(wants == 1));
}

/* routing_keys(S) -> {ok, [#{key, generated}]}: ROUTER's `_peers`. */
NIF(nif_routing_keys) {
    struct handle *h = handle_arg(env, argv[0], -1);
    weida_zmq_routing_keys *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_peers(h->ptr, &out); \
        break;
        ROUTING_TABLES(CASE)
#undef CASE
    }
    unlock(h);
    if (rc != 0)
        return status(env, rc);
    return routing_keys_value(env, out);
}

/* `<name>(S) -> {ok, boolean()}`: a flag written to an int, of one type. */
#define FLAG(name, t, f) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        int flag = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_zmq_##t##_##f(h->ptr, &flag); \
        unlock(h); \
        if (rc < 0) \
            return zfail(env, rc); \
        return ok_tuple(env, bool_out(flag == 1)); \
    }
FLAG(nif_awaiting_reply, req_socket, awaiting_reply)
FLAG(nif_owes_reply, rep_socket, owes_reply)
FLAG(nif_has_peer, pair_socket, has_peer)

/* ---- a socket's state beside its handle ---- */

/* A process with an op of this package in flight on the socket. */
struct holder {
    struct holder *next;
    ErlNifPid pid;
    ErlNifMonitor mon;
    uint64_t id;
};

/* A process waiting for those ops to end; told {weida_zmq_released, Ref}. */
struct watcher {
    struct watcher *next;
    ErlNifPid pid;
    ErlNifMonitor mon;
    ErlNifEnv *env; /* holds `ref` */
    ERL_NIF_TERM ref;
};

/* What the module weida_zmq keeps for a socket or a half beside its handle
 * (the module's documentation, "Ops that hold a socket"): the processes
 * with an op in flight on it (an op holds its socket, and the C ABI signals
 * nothing when it lets go, B-402), the processes waiting for one of those to
 * end, and whether a split retired the socket. Each process is monitored,
 * so one that dies leaves, and a holder that dies releases. */
struct state {
    ErlNifMutex *mu;
    struct holder *holders;
    struct watcher *watchers;
    uint64_t next_id;
    bool retired;
};

static ErlNifResourceType *STATE;

/* Tells every watcher and empties the list. Under `s->mu`. */
static void tell_watchers(ErlNifEnv *env, struct state *s) {
    struct watcher *w = s->watchers;
    s->watchers = NULL;
    while (w) {
        struct watcher *next = w->next;
        enif_demonitor_process(env, s, &w->mon);
        enif_send(env, &w->pid, w->env, enif_make_tuple2(w->env, AT_weida_zmq_released, w->ref));
        enif_free_env(w->env);
        enif_free(w);
        w = next;
    }
}

static void state_dtor(ErlNifEnv *env, void *obj) {
    (void)env;
    struct state *s = obj;
    while (s->holders) {
        struct holder *h = s->holders;
        s->holders = h->next;
        enif_free(h);
    }
    while (s->watchers) {
        struct watcher *w = s->watchers;
        s->watchers = w->next;
        enif_free_env(w->env);
        enif_free(w);
    }
    if (s->mu)
        enif_mutex_destroy(s->mu);
}

static void state_down(ErlNifEnv *env, void *obj, ErlNifPid *pid, ErlNifMonitor *mon) {
    (void)pid;
    struct state *s = obj;
    enif_mutex_lock(s->mu);
    for (struct holder **pp = &s->holders; *pp; pp = &(*pp)->next) {
        if (enif_compare_monitors(&(*pp)->mon, mon) == 0) {
            struct holder *h = *pp;
            *pp = h->next;
            enif_free(h);
            tell_watchers(env, s);
            enif_mutex_unlock(s->mu);
            return;
        }
    }
    for (struct watcher **pp = &s->watchers; *pp; pp = &(*pp)->next) {
        if (enif_compare_monitors(&(*pp)->mon, mon) == 0) {
            struct watcher *w = *pp;
            *pp = w->next;
            enif_free_env(w->env);
            enif_free(w);
            break;
        }
    }
    enif_mutex_unlock(s->mu);
}

static bool open_state_type(ErlNifEnv *env) {
    ErlNifResourceTypeInit init = {.dtor = state_dtor, .down = state_down};
    STATE = enif_open_resource_type_x(env, "weida_zmq_state", &init, ERL_NIF_RT_CREATE, NULL);
    return STATE != NULL;
}

static struct state *state_arg(ErlNifEnv *env, ERL_NIF_TERM t) {
    struct state *s = NULL;
    return enif_get_resource(env, t, STATE, (void **)&s) ? s : NULL;
}

/* state_new() -> State */
NIF(nif_state_new) {
    struct state *s = enif_alloc_resource(STATE, sizeof *s);
    if (!s)
        return enif_raise_exception(env, A_enomem);
    s->holders = NULL;
    s->watchers = NULL;
    s->next_id = 1;
    s->retired = false;
    s->mu = enif_mutex_create("weida_zmq_state");
    if (!s->mu) {
        enif_release_resource(s);
        return enif_raise_exception(env, A_enomem);
    }
    ERL_NIF_TERM t = enif_make_resource(env, s);
    enif_release_resource(s);
    return t;
}

/* state_hold(State) -> Id: the calling process has an op in flight on the
 * socket until state_release/2 of Id, or until it dies. */
NIF(nif_state_hold) {
    struct state *s = state_arg(env, argv[0]);
    if (!s)
        return enif_make_badarg(env);
    struct holder *h = enif_alloc(sizeof *h);
    if (!h)
        return enif_raise_exception(env, A_enomem);
    enif_self(env, &h->pid);
    enif_mutex_lock(s->mu);
    if (enif_monitor_process(env, s, &h->pid, &h->mon) != 0) {
        enif_mutex_unlock(s->mu);
        enif_free(h);
        return enif_make_badarg(env);
    }
    h->id = s->next_id++;
    h->next = s->holders;
    s->holders = h;
    uint64_t id = h->id;
    enif_mutex_unlock(s->mu);
    return enif_make_uint64(env, id);
}

/* state_release(State, Id) -> ok: the op of Id ended; every watcher is
 * told. */
NIF(nif_state_release) {
    struct state *s = state_arg(env, argv[0]);
    uint64_t id = 0;
    if (!s || !get_u64(env, argv[1], &id))
        return enif_make_badarg(env);
    enif_mutex_lock(s->mu);
    for (struct holder **pp = &s->holders; *pp; pp = &(*pp)->next) {
        if ((*pp)->id == id) {
            struct holder *h = *pp;
            *pp = h->next;
            enif_demonitor_process(env, s, &h->mon);
            enif_free(h);
            break;
        }
    }
    tell_watchers(env, s);
    enif_mutex_unlock(s->mu);
    return A_ok;
}

/* state_watch(State, Ref) -> watching | idle: `watching` when another
 * process holds the socket, which then tells the caller
 * {weida_zmq_released, Ref} once one of its ops ended; `idle` when none
 * does, and nothing is sent. */
NIF(nif_state_watch) {
    struct state *s = state_arg(env, argv[0]);
    if (!s || !enif_is_ref(env, argv[1]))
        return enif_make_badarg(env);
    ErlNifPid self;
    enif_self(env, &self);
    enif_mutex_lock(s->mu);
    bool held = false;
    for (struct holder *h = s->holders; h && !held; h = h->next)
        held = enif_compare_pids(&h->pid, &self) != 0;
    if (!held) {
        enif_mutex_unlock(s->mu);
        return AT_idle;
    }
    struct watcher *w = enif_alloc(sizeof *w);
    if (!w) {
        enif_mutex_unlock(s->mu);
        return enif_raise_exception(env, A_enomem);
    }
    w->pid = self;
    w->env = enif_alloc_env();
    w->ref = enif_make_copy(w->env, argv[1]);
    if (enif_monitor_process(env, s, &w->pid, &w->mon) != 0) {
        enif_mutex_unlock(s->mu);
        enif_free_env(w->env);
        enif_free(w);
        return enif_make_badarg(env);
    }
    w->next = s->watchers;
    s->watchers = w;
    enif_mutex_unlock(s->mu);
    return AT_watching;
}

/* state_unwatch(State, Ref) -> ok: stops watching; a message sent before
 * may still arrive. */
NIF(nif_state_unwatch) {
    struct state *s = state_arg(env, argv[0]);
    if (!s || !enif_is_ref(env, argv[1]))
        return enif_make_badarg(env);
    enif_mutex_lock(s->mu);
    for (struct watcher **pp = &s->watchers; *pp; pp = &(*pp)->next) {
        if (enif_is_identical((*pp)->ref, argv[1])) {
            struct watcher *w = *pp;
            *pp = w->next;
            enif_demonitor_process(env, s, &w->mon);
            enif_free_env(w->env);
            enif_free(w);
            break;
        }
    }
    enif_mutex_unlock(s->mu);
    return A_ok;
}

/* state_wake(State) -> ok: tells every watcher (the handle was dropped). */
NIF(nif_state_wake) {
    struct state *s = state_arg(env, argv[0]);
    if (!s)
        return enif_make_badarg(env);
    enif_mutex_lock(s->mu);
    tell_watchers(env, s);
    enif_mutex_unlock(s->mu);
    return A_ok;
}

/* state_retired(State) -> boolean(): whether a split retired the socket. */
NIF(nif_state_retired) {
    struct state *s = state_arg(env, argv[0]);
    if (!s)
        return enif_make_badarg(env);
    enif_mutex_lock(s->mu);
    bool retired = s->retired;
    enif_mutex_unlock(s->mu);
    return bool_out(retired);
}

/* split(S, State) -> {ok, {Send, Recv}} | {error, _}: consumes the socket
 * (R6) on every path and retires it in State first, so that every later
 * call on it is the split's ENOTSOCK. The C call waits for an op in flight
 * on the socket, so this runs on a dirty I/O scheduler. */
NIF(nif_split) {
    struct handle *h = handle_arg(env, argv[0], -1);
    struct state *s = state_arg(env, argv[1]);
    if (!h || !s)
        return enif_make_badarg(env);
    switch (h->kind) {
#define CASE(t, a, b) case K_##t:
        SPLITTERS(CASE)
#undef CASE
        break;
    default:
        return enif_make_badarg(env);
    }
    enif_mutex_lock(s->mu);
    bool was = s->retired;
    s->retired = true;
    enif_mutex_unlock(s->mu);
    void *p = take_ptr(env, h);
    if (!p) {
        enif_mutex_lock(s->mu);
        s->retired = was;
        enif_mutex_unlock(s->mu);
        return closed(env);
    }
    void *first = NULL, *second = NULL;
    int kind_first = -1, kind_second = -1, rc = NO_SUCH;
    switch (h->kind) {
#define CASE(t, a, b) \
    case K_##t: { \
        weida_zmq_##a *x = NULL; \
        weida_zmq_##b *y = NULL; \
        rc = weida_zmq_##t##_split(p, &x, &y); \
        first = x; \
        second = y; \
        kind_first = K_##a; \
        kind_second = K_##b; \
        break; \
    }
        SPLITTERS(CASE)
#undef CASE
    }
    if (rc < 0)
        return zfail(env, rc);
    ERL_NIF_TERM a, b;
    if (!new_handle(env, kind_first, first, &a)) {
        kind_drop(kind_second, second);
        return enif_raise_exception(env, A_enomem);
    }
    if (!new_handle(env, kind_second, second, &b))
        return enif_raise_exception(env, A_enomem);
    return ok_tuple(env, enif_make_tuple2(env, a, b));
}

/* ---- monitors ---- */

/* monitor_recv(M) -> {ok, Event} | again | {error, _}; ENOTSOCK is the end
 * of the stream. */
NIF(nif_monitor_recv) {
    struct handle *h = handle_arg(env, argv[0], K_monitor);
    weida_zmq_monitor_event *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_monitor_recv(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return zfail(env, rc);
    return ok_tuple(env, event_value(env, out));
}

/* monitor_resubscribe(M) -> {ok, M2}: a second receiver of the stream. */
NIF(nif_monitor_resubscribe) {
    struct handle *h = handle_arg(env, argv[0], K_monitor);
    weida_zmq_monitor *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_monitor_resubscribe(h->ptr, &out);
    unlock(h);
    if (rc < 0)
        return zfail(env, rc);
    return ok_handle(env, K_monitor, out);
}

/* monitor_serve_pair(M, Pair) -> {ok, Op} | again | {error, _} */
NIF(nif_monitor_serve_pair) {
    struct handle *hs[2] = {handle_arg(env, argv[0], K_monitor), handle_arg(env, argv[1], K_pair_socket)};
    weida_zmq_monitor_serve_pair_op *out = NULL;
    if (!hs[0] || !hs[1])
        return enif_make_badarg(env);
    if (!lock_all(hs, 2))
        return closed(env);
    int rc = weida_zmq_monitor_serve_pair(hs[0]->ptr, hs[1]->ptr, &out);
    unlock_all(hs, 2);
    if (rc < 0)
        return zfail(env, rc);
    return ok_handle(env, K_monitor_serve_pair_op, out);
}

/* monitor_serve_pair_op_wait(Op) -> ok | again | {error, _} */
NIF(nif_monitor_serve_pair_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_monitor_serve_pair_op);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_monitor_serve_pair_op_wait(h->ptr, 0);
    unlock(h);
    return rc < 0 ? zfail(env, rc) : A_ok;
}

/* monitor_event_decode(Message) -> {ok, Event}: libzmq's two-frame form. */
NIF(nif_monitor_event_decode) {
    weida_zmq_message *m = NULL;
    int rc = message_of(env, argv[0], &m);
    if (rc != 0)
        return refused(env, rc);
    weida_zmq_monitor_event *out = NULL;
    rc = weida_zmq_monitor_event_decode(m, &out);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : ok_tuple(env, event_value(env, out));
    weida_zmq_message_drop(m);
    return result;
}

/* ---- devices ---- */

/* proxy(Frontend, Backend, Capture | undefined, Control | undefined) ->
 * {ok, Op} | again | {error, _}: the device ends of the sockets, made all
 * at once, the proxy (steerable with a control socket) started over them,
 * and the ends dropped: the op holds its own references. */
NIF(nif_proxy) {
    struct handle *hs[4] = {NULL, NULL, NULL, NULL};
    for (int i = 0; i < 4; i++) {
        if (i >= 2 && enif_is_identical(argv[i], A_undefined))
            continue;
        hs[i] = handle_arg(env, argv[i], -1);
        if (!hs[i])
            return enif_make_badarg(env);
        switch (hs[i]->kind) {
#define CASE(t) case K_##t:
            DEVICES(CASE)
#undef CASE
            break;
        default:
            return enif_make_badarg(env);
        }
    }
    if (!lock_all(hs, 4))
        return closed(env);
    weida_zmq_device *ends[4] = {NULL, NULL, NULL, NULL};
    int rc = 0;
    for (int i = 0; i < 4 && rc >= 0; i++) {
        if (!hs[i])
            continue;
        switch (hs[i]->kind) {
#define CASE(t) \
    case K_##t: \
        rc = weida_zmq_##t##_as_device(hs[i]->ptr, &ends[i]); \
        break;
            DEVICES(CASE)
#undef CASE
        }
    }
    unlock_all(hs, 4);
    weida_zmq_proxy_op *op = NULL;
    if (rc >= 0) {
        if (hs[3])
            rc = weida_zmq_proxy_steerable(ends[0], ends[1], ends[2], ends[3], &op);
        else
            rc = weida_zmq_proxy(ends[0], ends[1], ends[2], &op);
    }
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : A_undefined;
    for (int i = 0; i < 4; i++)
        weida_zmq_device_drop(ends[i]);
    if (rc < 0)
        return result;
    return ok_handle(env, K_proxy_op, op);
}

/* proxy_op_wait(Op) -> {ok, Statistics} | again | {error, _} */
NIF(nif_proxy_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_proxy_op);
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_zmq_proxy_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return zfail(env, rc);
    return ok_tuple(env, statistics_value(env, &out));
}

/* proxy_statistics_decode(Message) -> {ok, Statistics}: a STATISTICS reply. */
NIF(nif_proxy_statistics_decode) {
    weida_zmq_message *m = NULL;
    int rc = message_of(env, argv[0], &m);
    if (rc != 0)
        return refused(env, rc);
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    rc = weida_zmq_proxy_statistics_decode(m, &out);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : ok_tuple(env, statistics_value(env, &out));
    weida_zmq_message_drop(m);
    return result;
}

/* ---- CURVE keys ---- */

/* 32 octets as a binary. */
static ERL_NIF_TERM key_value(ErlNifEnv *env, const uint8_t *key) {
    return binary_out(env, key, WEIDA_ZMQ_CURVE_KEY_LEN);
}

/* curve_keypair() -> {ok, {Public, Secret}}, 32 octets each. */
NIF(nif_curve_keypair) {
    uint8_t public_key[WEIDA_ZMQ_CURVE_KEY_LEN], secret_key[WEIDA_ZMQ_CURVE_KEY_LEN];
    int rc = weida_zmq_curve_keypair(public_key, secret_key);
    if (rc < 0)
        return zfail(env, rc);
    ERL_NIF_TERM pair = enif_make_tuple2(env, key_value(env, public_key), key_value(env, secret_key));
    wipe(secret_key, sizeof secret_key);
    return ok_tuple(env, pair);
}

/* `<name>(Key) -> {ok, Octets}`: a key of 32 octets or 40 characters of
 * Z85 read as 32 octets; for secret_key_public_key the public key a secret
 * one derives. */
#define CURVE_KEY(name, f) \
    NIF(name) { \
        ErlNifBinary b; \
        uint8_t key[WEIDA_ZMQ_CURVE_KEY_LEN]; \
        if (!get_bytes(env, argv[0], &b)) \
            return enif_make_badarg(env); \
        int rc = f(bytes_of(&b), b.size, key); \
        if (rc < 0) \
            return zfail(env, rc); \
        ERL_NIF_TERM v = ok_tuple(env, key_value(env, key)); \
        wipe(key, sizeof key); \
        return v; \
    }
CURVE_KEY(nif_curve_public_key_parse, weida_zmq_curve_public_key_parse)
CURVE_KEY(nif_curve_secret_key_parse, weida_zmq_curve_secret_key_parse)
CURVE_KEY(nif_curve_secret_key_public_key, weida_zmq_curve_secret_key_public_key)

/* curve_public_key_to_z85(Key) -> {ok, Z85}: the 40 characters of a key
 * given in either form. */
NIF(nif_curve_public_key_to_z85) {
    ErlNifBinary b;
    uint8_t key[WEIDA_ZMQ_CURVE_KEY_LEN];
    char text[WEIDA_ZMQ_CURVE_KEY_TEXT_LEN + 1];
    if (!get_bytes(env, argv[0], &b))
        return enif_make_badarg(env);
    int rc = weida_zmq_curve_public_key_parse(bytes_of(&b), b.size, key);
    if (rc >= 0)
        rc = weida_zmq_curve_public_key_to_z85(key, text);
    if (rc < 0)
        return zfail(env, rc);
    return ok_tuple(env, text_out(env, text, WEIDA_ZMQ_CURVE_KEY_TEXT_LEN));
}

/* curve_secret_key_to_z85(Key) -> {ok, Z85} */
NIF(nif_curve_secret_key_to_z85) {
    ErlNifBinary b;
    char text[WEIDA_ZMQ_CURVE_KEY_TEXT_LEN + 1];
    if (!get_bytes(env, argv[0], &b))
        return enif_make_badarg(env);
    int rc = weida_zmq_curve_secret_key_to_z85(bytes_of(&b), b.size, text);
    if (rc < 0)
        return zfail(env, rc);
    ERL_NIF_TERM v = ok_tuple(env, text_out(env, text, WEIDA_ZMQ_CURVE_KEY_TEXT_LEN));
    wipe(text, sizeof text);
    return v;
}

/* ---- ZAP ---- */

/* zap_request_decode(Message) -> {ok, #{request_id, domain, address,
 * identity, mechanism, credentials, plain, local_principal}}: a request the
 * library sent a handler. */
NIF(nif_zap_request_decode) {
    weida_zmq_message *m = NULL;
    int rc = message_of(env, argv[0], &m);
    if (rc != 0)
        return refused(env, rc);
    weida_zmq_zap_request *r = NULL;
    rc = weida_zmq_zap_request_decode(m, &r);
    if (rc < 0) {
        ERL_NIF_TERM failed = zfail(env, rc);
        weida_zmq_message_drop(m);
        return failed;
    }
    weida_zmq_message_drop(m);
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const uint8_t *b = weida_zmq_zap_request_request_id(r, &len);
    put(env, &map, AT_request_id, binary_out(env, b, b ? len : 0));
    const char *s = weida_zmq_zap_request_domain(r, &len);
    put(env, &map, AT_domain, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    s = weida_zmq_zap_request_address(r, &len);
    put(env, &map, AT_address, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    b = weida_zmq_zap_request_identity(r, &len);
    put(env, &map, AT_identity, binary_out(env, b, b ? len : 0));
    s = weida_zmq_zap_request_mechanism(r, &len);
    put(env, &map, AT_mechanism, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    ERL_NIF_TERM credentials = enif_make_list(env, 0);
    for (size_t i = weida_zmq_zap_request_credential_count(r); i-- > 0;) {
        b = weida_zmq_zap_request_credential(r, i, &len);
        credentials = enif_make_list_cell(env, binary_out(env, b, b ? len : 0), credentials);
    }
    put(env, &map, AT_credentials, credentials);
    const uint8_t *user = NULL, *pass = NULL;
    size_t user_len = 0, pass_len = 0;
    int has_plain = weida_zmq_zap_request_plain_credentials(r, &user, &user_len, &pass, &pass_len);
    put(env, &map, AT_plain,
        has_plain == 1 ? enif_make_tuple2(env, binary_out(env, user, user ? user_len : 0),
                                          binary_out(env, pass, pass ? pass_len : 0))
                       : A_undefined);
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    int has_principal = weida_zmq_zap_request_local_principal(r, &uid, &gid, &pid);
    put(env, &map, AT_local_principal, has_principal == 1 ? principal_value(env, uid, gid, pid) : A_undefined);
    weida_zmq_zap_request_drop(r);
    return ok_tuple(env, map);
}

/* #{request_id, status, text, user_id, metadata, allowed} of a reply,
 * which is not dropped. */
static ERL_NIF_TERM reply_value(ErlNifEnv *env, const weida_zmq_zap_reply *r) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const uint8_t *b = weida_zmq_zap_reply_request_id(r, &len);
    put(env, &map, AT_request_id, binary_out(env, b, b ? len : 0));
    int code = weida_zmq_zap_reply_status(r);
    put(env, &map, AT_status, enif_make_int(env, code));
    const char *s = weida_zmq_zap_reply_text(r, &len);
    put(env, &map, AT_text, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    s = weida_zmq_zap_reply_user_id(r, &len);
    put(env, &map, AT_user_id, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    b = weida_zmq_zap_reply_metadata(r, &len);
    put(env, &map, AT_metadata, bytes_out(env, b, len));
    put(env, &map, AT_allowed, bool_out(weida_zmq_zap_status_is_allowed(code) == 1));
    return map;
}

/* {ok, [Frame]} of a reply's 27/ZAP frames, the message a handler sends;
 * the reply is dropped. */
static ERL_NIF_TERM reply_frames(ErlNifEnv *env, weida_zmq_zap_reply *r) {
    weida_zmq_message *m = NULL;
    int rc = weida_zmq_zap_reply_encode(r, &m);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : ok_tuple(env, frames_value(env, m));
    weida_zmq_zap_reply_drop(r);
    return result;
}

/* zap_reply_allowed(RequestId, UserId, Metadata | undefined) ->
 * {ok, [Frame]}: a 200. */
NIF(nif_zap_reply_allowed) {
    ErlNifBinary id, meta;
    char *user = NULL;
    if (!get_bytes(env, argv[0], &id) || !get_optional_bytes(env, argv[2], &meta) ||
        !get_text(env, argv[1], &user))
        return enif_make_badarg(env);
    weida_zmq_zap_reply *out = NULL;
    int rc = weida_zmq_zap_reply_allowed(bytes_of(&id), id.size, user, meta.data, meta.size, &out);
    enif_free(user);
    if (rc < 0)
        return zfail(env, rc);
    return reply_frames(env, out);
}

/* zap_reply_refused(RequestId, Status, Text) -> {ok, [Frame]}: a 300, 400
 * or 500. */
NIF(nif_zap_reply_refused) {
    ErlNifBinary id;
    int code = 0;
    char *text = NULL;
    if (!get_bytes(env, argv[0], &id) || !enif_get_int(env, argv[1], &code) ||
        !get_text(env, argv[2], &text))
        return enif_make_badarg(env);
    weida_zmq_zap_reply *out = NULL;
    int rc = weida_zmq_zap_reply_refused(bytes_of(&id), id.size, code, text, &out);
    enif_free(text);
    if (rc < 0)
        return zfail(env, rc);
    return reply_frames(env, out);
}

/* zap_reply_decode(Message) -> {ok, Reply} */
NIF(nif_zap_reply_decode) {
    weida_zmq_message *m = NULL;
    int rc = message_of(env, argv[0], &m);
    if (rc != 0)
        return refused(env, rc);
    weida_zmq_zap_reply *out = NULL;
    rc = weida_zmq_zap_reply_decode(m, &out);
    ERL_NIF_TERM result = rc < 0 ? zfail(env, rc) : A_undefined;
    weida_zmq_message_drop(m);
    if (rc < 0)
        return result;
    result = ok_tuple(env, reply_value(env, out));
    weida_zmq_zap_reply_drop(out);
    return result;
}

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"zap_endpoint", 0, nif_zap_endpoint, 0},
    {"steer_command", 1, nif_steer_command, 0},
    {"options", 0, nif_options, 0},
    {"option_refusal", 1, nif_option_refusal, 0},
    {"context_owned", 3, nif_context_owned, 0},
    {"context_max_sockets", 1, nif_context_max_sockets, 0},
    {"context_worker_threads", 1, nif_context_worker_threads, 0},
    {"context_close_budget_ms", 1, nif_context_close_budget_ms, 0},
    {"context_socket_count", 1, nif_context_socket_count, 0},
    {"context_is_terminated", 1, nif_context_is_terminated, 0},
    {"context_shutdown", 1, nif_context_shutdown, 0},
    {"context_shutdown_op_wait", 1, nif_context_shutdown_op_wait, 0},
    {"socket_new", 4, nif_socket_new, 0},
    {"bind", 2, nif_bind, 0},
    {"bind_op_wait", 1, nif_bind_op_wait, 0},
    {"connect", 2, nif_connect, 0},
    {"unbind", 2, nif_unbind, 0},
    {"disconnect", 2, nif_disconnect, 0},
    {"last_endpoint", 1, nif_last_endpoint, 0},
    {"peer_count", 1, nif_peer_count, 0},
    {"connections", 1, nif_connections, 0},
    {"socket_monitor", 2, nif_socket_monitor, 0},
    {"close", 1, nif_close, 0},
    {"recv", 1, nif_recv, 0},
    {"recv_forwarded", 1, nif_recv_forwarded, 0},
    {"send", 2, nif_send, 0},
    {"send_op_wait", 1, nif_send_op_wait, 0},
    {"try_send", 2, nif_try_send, 0},
    {"publish", 2, nif_publish, 0},
    {"subscribe", 2, nif_subscribe, 0},
    {"unsubscribe", 2, nif_unsubscribe, 0},
    {"subscriptions", 1, nif_subscriptions, 0},
    {"subscriber_count", 1, nif_subscriber_count, 0},
    {"anybody_wants", 2, nif_anybody_wants, 0},
    {"routing_keys", 1, nif_routing_keys, 0},
    {"refuse", 2, nif_refuse, 0},
    {"awaiting_reply", 1, nif_awaiting_reply, 0},
    {"owes_reply", 1, nif_owes_reply, 0},
    {"has_peer", 1, nif_has_peer, 0},
    {"split", 2, nif_split, ERL_NIF_DIRTY_JOB_IO_BOUND},
    {"state_new", 0, nif_state_new, 0},
    {"state_hold", 1, nif_state_hold, 0},
    {"state_release", 2, nif_state_release, 0},
    {"state_watch", 2, nif_state_watch, 0},
    {"state_unwatch", 2, nif_state_unwatch, 0},
    {"state_wake", 1, nif_state_wake, 0},
    {"state_retired", 1, nif_state_retired, 0},
    {"monitor_recv", 1, nif_monitor_recv, 0},
    {"monitor_resubscribe", 1, nif_monitor_resubscribe, 0},
    {"monitor_serve_pair", 2, nif_monitor_serve_pair, 0},
    {"monitor_serve_pair_op_wait", 1, nif_monitor_serve_pair_op_wait, 0},
    {"monitor_event_decode", 1, nif_monitor_event_decode, 0},
    {"proxy", 4, nif_proxy, 0},
    {"proxy_op_wait", 1, nif_proxy_op_wait, 0},
    {"proxy_statistics_decode", 1, nif_proxy_statistics_decode, 0},
    {"curve_keypair", 0, nif_curve_keypair, 0},
    {"curve_public_key_parse", 1, nif_curve_public_key_parse, 0},
    {"curve_public_key_to_z85", 1, nif_curve_public_key_to_z85, 0},
    {"curve_secret_key_parse", 1, nif_curve_secret_key_parse, 0},
    {"curve_secret_key_to_z85", 1, nif_curve_secret_key_to_z85, 0},
    {"curve_secret_key_public_key", 1, nif_curve_secret_key_public_key, 0},
    {"zap_request_decode", 1, nif_zap_request_decode, 0},
    {"zap_reply_allowed", 3, nif_zap_reply_allowed, 0},
    {"zap_reply_refused", 3, nif_zap_reply_refused, 0},
    {"zap_reply_decode", 1, nif_zap_reply_decode, 0},
};

SHARED_INIT(weida_zmq_nif, nif_funcs)
