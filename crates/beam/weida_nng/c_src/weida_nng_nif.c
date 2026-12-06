/*
 * The NIF over libweida_nng (docs/libraries/nng-beam.md): one function per
 * weida_nng.h function the package maps, after the functions every NIF of
 * crates/beam has (SHARED_FUNCS).
 *
 * It includes weida_nng_dyn.h, the loader stub, in place of weida_nng.h
 * and links no weida library: the load callback opens the libweida_nng (or
 * the libweida_full of weida_native_full) that weida_core's loader rule
 * named (crates/beam/shared/README.md, "The loader rule").
 *
 * The eleven socket types and the raw socket share one surface, which the C
 * ABI writes once per type (docs/c/nng.md, "Decisions this mapping took").
 * A handle carries its kind, so one NIF serves that surface for every type
 * that has the function: it switches on the handle's kind over the types of
 * one capability list (SOCKET_TYPES, ENDPOINTS, RECEIVERS, SENDERS,
 * TRY_SENDERS, BROADCASTERS, CONTEXTS), and a handle of another kind is
 * badarg. A context's NIFs switch the same way over the four context kinds.
 *
 * No call blocks a scheduler: every try and op wait passes timeout_ms = 0,
 * one that would block returns the atom `again`, and weida_core waits for
 * the handle's readiness descriptor in a `receive`. Any other failure
 * returns {error, Map} with the thread-local record (R9) read in the same
 * call: `code`, `message` and `condition`, NNG's name for it, for the
 * module weida_nng to classify (its kind, the Python package's class).
 *
 * A value the package only reads (a message's bytes, a pipe's facts, a
 * dialler's or a listener's URL, a subscriptions snapshot, a broadcast's
 * counts, the options in force) is copied into a term in the same call and
 * dropped. A value the caller builds (socket options with their TLS terms,
 * endpoint options, a context configuration, a raw message) arrives as the
 * map or binaries the module weida_nng checked, is built by the call that
 * needs it and dropped there.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first.
 */
#include "glue.h"

#include <string.h>

/* ---- the socket types and their capabilities ---- */

/* The eleven cooked types, with their protocol constants. */
#define SOCKET_TYPES(X) \
    X(req, REQ) X(rep, REP) X(push, PUSH) X(pull, PULL) X(pub, PUB) X(sub, SUB) X(pair0, PAIR0) \
    X(pair1, PAIR1) X(surveyor, SURVEYOR) X(respondent, RESPONDENT) X(bus, BUS)
/* Every type with the endpoint surface: the eleven and the raw socket. */
#define ENDPOINTS(X) SOCKET_TYPES(X) X(raw, RAW)
/* The cooked types that receive with a try, and those whose send is an op. */
#define RECEIVERS(X) \
    X(req, REQ) X(rep, REP) X(pull, PULL) X(sub, SUB) X(pair0, PAIR0) X(pair1, PAIR1) \
    X(surveyor, SURVEYOR) X(respondent, RESPONDENT) X(bus, BUS)
#define SENDERS(X) \
    X(req, REQ) X(rep, REP) X(push, PUSH) X(pair0, PAIR0) X(pair1, PAIR1) X(surveyor, SURVEYOR) \
    X(respondent, RESPONDENT)
/* The types with a try_send, the two that broadcast, the four with
 * contexts (whose context kinds are named after them). */
#define TRY_SENDERS(X) X(push, PUSH) X(pair0, PAIR0) X(pair1, PAIR1)
#define BROADCASTERS(X) X(pub, PUB) X(bus, BUS)
#define CONTEXTS(X) X(req, REQ) X(rep, REP) X(surveyor, SURVEYOR) X(respondent, RESPONDENT)

#define CASE_SOCKET(t, T) case K_##t##_socket:
#define CASE_CTX(t, T) case K_##t##_ctx:

/* The handle `t` names when it is a socket of a type of the list `LIST`
 * (one of the capability lists above), else NULL. */
#define SOCKET_OF(LIST, name) \
    static struct handle *name(ErlNifEnv *env, ERL_NIF_TERM t) { \
        struct handle *h = handle_arg(env, t, -1); \
        if (!h) \
            return NULL; \
        switch (h->kind) { \
            LIST(CASE_SOCKET) \
            return h; \
        default: \
            return NULL; \
        } \
    }

SOCKET_OF(ENDPOINTS, endpoint_arg)
SOCKET_OF(RECEIVERS, receiver_arg)
SOCKET_OF(SENDERS, sender_arg)
SOCKET_OF(TRY_SENDERS, try_sender_arg)
SOCKET_OF(BROADCASTERS, broadcaster_arg)
SOCKET_OF(CONTEXTS, contexts_arg)

/* The handle `t` names when it is a context of one of the four kinds. */
static struct handle *ctx_arg(ErlNifEnv *env, ERL_NIF_TERM t) {
    struct handle *h = handle_arg(env, t, -1);
    if (!h)
        return NULL;
    switch (h->kind) {
        CONTEXTS(CASE_CTX)
        return h;
    default:
        return NULL;
    }
}

/* ---- errors ---- */

/* docs/c/README.md R9, as snake_case atoms (the constant's name without
 * WEIDA_NNG_E); the ABI's own five are shared. */
const struct code_name GLUE_CODES[] = {
    {WEIDA_NNG_ESTATE, "state"},
    {WEIDA_NNG_ETIMEDOUT, "timedout"},
    {WEIDA_NNG_EOBJECT_CLOSED, "object_closed"},
    {WEIDA_NNG_EMSGSIZE, "msgsize"},
    {WEIDA_NNG_ECONNREFUSED, "connrefused"},
    {WEIDA_NNG_ECONNABORTED, "connaborted"},
    {WEIDA_NNG_ECONNRESET, "connreset"},
    {WEIDA_NNG_EUNREACHABLE, "unreachable"},
    {WEIDA_NNG_EADDRINUSE, "addrinuse"},
    {WEIDA_NNG_EADDRINVAL, "addrinval"},
    {WEIDA_NNG_ENOTSUP, "notsup"},
    {WEIDA_NNG_EINVALID_VALUE, "invalid_value"},
    {WEIDA_NNG_EWOULD_BLOCK, "would_block"},
    {WEIDA_NNG_EPROTO, "proto"},
    {WEIDA_NNG_EPEERAUTH, "peerauth"},
    {WEIDA_NNG_EPERM, "perm"},
    {WEIDA_NNG_ENOENT, "noent"},
    {WEIDA_NNG_EREADONLY, "readonly"},
    {WEIDA_NNG_EWRITEONLY, "writeonly"},
    {WEIDA_NNG_ECANCELED, "canceled"},
    {WEIDA_NNG_EINTERRUPTED, "interrupted"},
    {WEIDA_NNG_ENOFILES, "nofiles"},
    {WEIDA_NNG_ESYSERR, "syserr"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes, made at load. */
#define ATOMS(X) \
    X(condition) X(id) X(role) X(peer) X(url) X(local_addr) X(remote_addr) X(uid) X(gid) X(pid) \
    X(tls_verified) X(tls_common_name) X(tls_alt_names) X(dial) X(listen) X(kind) X(pipe) \
    X(event) X(add_pre) X(add_post) X(rem_post) X(queued) X(dropped) X(forwarded) X(header) \
    X(body) X(name) X(scope) X(honoured) X(note) X(honoured_by) X(refusal) X(socket) X(dialer) \
    X(listener) X(transport) X(auth_mode) X(has_ca) X(has_cert) X(has_key) X(has_server_name) \
    X(recv_max_size) X(send_depth) X(recv_depth) X(send_timeout_us) X(recv_timeout_us) \
    X(reconnect_min_us) X(reconnect_max_us) X(max_pipes) X(handshake_timeout_us) \
    X(max_addresses) X(max_pipes_per_peer) X(max_tls_handshakes) X(message_timeout_us) \
    X(idle_timeout_us) X(sub_prefer_new) X(resend_time_us) X(max_ttl) X(survey_time_us) X(tls) \
    X(sent)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    const char *condition = weida_nng_last_error_condition();
    if (condition)
        put(env, map, AT_condition, text0_out(env, condition));
}

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    return true;
}

/* ---- values out ---- */

/* The body of a received message, copied out, and the message dropped. */
static ERL_NIF_TERM body_value(ErlNifEnv *env, weida_nng_message *m) {
    size_t len = 0;
    const uint8_t *body = weida_nng_message_body(m, &len);
    ERL_NIF_TERM v = binary_out(env, body, len);
    weida_nng_message_drop(m);
    return v;
}

/* #{header => Bytes, body => Bytes} of a received message, which is
 * dropped. */
static ERL_NIF_TERM message_value(ErlNifEnv *env, weida_nng_message *m) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const uint8_t *header = weida_nng_message_header(m, &len);
    put(env, &map, AT_header, binary_out(env, header, len));
    const uint8_t *body = weida_nng_message_body(m, &len);
    put(env, &map, AT_body, binary_out(env, body, len));
    weida_nng_message_drop(m);
    return map;
}

/* The URL of a finished dial, and the dialler handle dropped (dropping it
 * does not stop the dialler). */
static ERL_NIF_TERM dialer_url_value(ErlNifEnv *env, weida_nng_dialer *d) {
    size_t len = 0;
    const char *url = weida_nng_dialer_url(d, &len);
    ERL_NIF_TERM v = url ? text_out(env, url, len) : binary_out(env, NULL, 0);
    weida_nng_dialer_drop(d);
    return v;
}

/* The endpoint a finished listen bound (the only way to learn the port
 * behind a `:0`), and the listener handle dropped. */
static ERL_NIF_TERM listener_url_value(ErlNifEnv *env, weida_nng_listener *l) {
    size_t len = 0;
    const char *url = weida_nng_listener_url(l, &len);
    ERL_NIF_TERM v = url ? text_out(env, url, len) : binary_out(env, NULL, 0);
    weida_nng_listener_drop(l);
    return v;
}

/* Copies a pipe's facts into a map and drops the info: `id`, `role` (dial
 * or listen), `peer` (a protocol constant), `url`, `local_addr`,
 * `remote_addr`, `uid`, `gid`, `pid`, `tls_verified`, `tls_common_name`,
 * `tls_alt_names`; an absent value is `undefined`. */
static ERL_NIF_TERM pipe_info_value(ErlNifEnv *env, weida_nng_pipe_info *p) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s;

    put(env, &map, AT_id, enif_make_uint(env, weida_nng_pipe_info_id(p)));
    int role = weida_nng_pipe_info_role(p);
    put(env, &map, AT_role,
        role == WEIDA_NNG_ROLE_DIAL     ? AT_dial
        : role == WEIDA_NNG_ROLE_LISTEN ? AT_listen
                                        : enif_make_int(env, role));
    int protocol = 0;
    int has_peer = weida_nng_pipe_info_peer(p, &protocol);
    put(env, &map, AT_peer, optional_out(has_peer, enif_make_int(env, protocol)));
    ERL_NIF_TERM url = A_undefined;
    weida_nng_endpoint *e = NULL;
    int rc = weida_nng_pipe_info_endpoint(p, &e);
    if (rc == 0 && e) {
        s = weida_nng_endpoint_url(e, &len);
        url = text_out(env, s, len);
        weida_nng_endpoint_drop(e);
    }
    put(env, &map, AT_url, url);
    s = weida_nng_pipe_info_local_addr(p, &len);
    put(env, &map, AT_local_addr, text_out(env, s, len));
    s = weida_nng_pipe_info_remote_addr(p, &len);
    put(env, &map, AT_remote_addr, text_out(env, s, len));
    uint32_t uid = 0, gid = 0, pid = 0;
    int has_credentials = weida_nng_pipe_info_credentials(p, &uid, &gid);
    put(env, &map, AT_uid, optional_out(has_credentials, enif_make_uint(env, uid)));
    put(env, &map, AT_gid, optional_out(has_credentials, enif_make_uint(env, gid)));
    int has_pid = weida_nng_pipe_info_credentials_pid(p, &pid);
    put(env, &map, AT_pid, optional_out(has_pid, enif_make_uint(env, pid)));
    int verified = 0;
    int is_tls = weida_nng_pipe_info_tls_verified(p, &verified);
    put(env, &map, AT_tls_verified, optional_out(is_tls, bool_out(verified != 0)));
    s = weida_nng_pipe_info_tls_common_name(p, &len);
    put(env, &map, AT_tls_common_name, text_out(env, s, len));
    ERL_NIF_TERM names = enif_make_list(env, 0);
    for (size_t i = weida_nng_pipe_info_tls_alt_name_count(p); i-- > 0;) {
        s = weida_nng_pipe_info_tls_alt_name(p, i, &len);
        names = enif_make_list_cell(env, s ? text_out(env, s, len) : binary_out(env, NULL, 0), names);
    }
    put(env, &map, AT_tls_alt_names, names);
    weida_nng_pipe_info_drop(p);
    return map;
}

/* {ok, [Info]} of a socket's pipes in id order, and the snapshot dropped. */
static ERL_NIF_TERM pipe_infos_value(ErlNifEnv *env, weida_nng_pipe_infos *l) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    ERL_NIF_TERM result;
    for (size_t i = weida_nng_pipe_infos_len(l); i-- > 0;) {
        weida_nng_pipe_info *p = NULL;
        int rc = weida_nng_pipe_infos_at(l, i, &p);
        if (rc < 0) {
            result = fail(env, rc);
            weida_nng_pipe_infos_drop(l);
            return result;
        }
        list = enif_make_list_cell(env, pipe_info_value(env, p), list);
    }
    weida_nng_pipe_infos_drop(l);
    return ok_tuple(env, list);
}

/* #{queued => N, dropped => N}: what a broadcast became. */
static ERL_NIF_TERM broadcast_value(ErlNifEnv *env, size_t queued, size_t dropped) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_queued, enif_make_uint64(env, (uint64_t)queued));
    put(env, &map, AT_dropped, enif_make_uint64(env, (uint64_t)dropped));
    return map;
}

/* What TLS terms hold, as the options read them back: the mode and which
 * of the PEM values and the server name are there (the key is write only,
 * and no getter reads the PEM or the name). */
static ERL_NIF_TERM tls_value(ErlNifEnv *env, const weida_nng_tls_config *t) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_auth_mode, enif_make_int(env, weida_nng_tls_config_auth_mode(t)));
    put(env, &map, AT_has_ca, bool_out(weida_nng_tls_config_has_ca(t) == 1));
    put(env, &map, AT_has_cert, bool_out(weida_nng_tls_config_has_cert(t) == 1));
    put(env, &map, AT_has_key, bool_out(weida_nng_tls_config_has_key(t) == 1));
    put(env, &map, AT_has_server_name, bool_out(weida_nng_tls_config_has_server_name(t) == 1));
    return map;
}

/* Every field of socket options as the library holds it, defaults
 * included: durations in microseconds, an option that is the protocol's
 * own, or for ever, `undefined`. */
static ERL_NIF_TERM options_value(ErlNifEnv *env, const weida_nng_socket_options *o) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    uint64_t x = 0;
    int has = 0;
#define FIELD(key, getter) \
    put(env, &map, AT_##key, enif_make_uint64(env, (uint64_t)weida_nng_socket_options_##getter(o)));
#define MAYBE(key, getter) \
    has = weida_nng_socket_options_##getter(o, &x); \
    put(env, &map, AT_##key, optional_out(has, enif_make_uint64(env, x)));
    FIELD(recv_max_size, recv_max_size)
    MAYBE(send_depth, send_depth)
    MAYBE(recv_depth, recv_depth)
    MAYBE(send_timeout_us, send_timeout_us)
    MAYBE(recv_timeout_us, recv_timeout_us)
    FIELD(reconnect_min_us, reconnect_min_us)
    FIELD(reconnect_max_us, reconnect_max_us)
    FIELD(max_pipes, max_pipes)
    FIELD(handshake_timeout_us, handshake_timeout_us)
    FIELD(max_addresses, max_addresses)
    FIELD(max_pipes_per_peer, max_pipes_per_peer)
    FIELD(max_tls_handshakes, max_tls_handshakes)
    MAYBE(message_timeout_us, message_timeout_us)
    MAYBE(idle_timeout_us, idle_timeout_us)
    FIELD(resend_time_us, resend_time_us)
    FIELD(max_ttl, max_ttl)
    FIELD(survey_time_us, survey_time_us)
#undef FIELD
#undef MAYBE
    put(env, &map, AT_sub_prefer_new, bool_out(weida_nng_socket_options_sub_prefer_new(o) == 1));
    weida_nng_tls_config *t = NULL;
    has = weida_nng_socket_options_tls(o, &t);
    if (has == 1 && t) {
        put(env, &map, AT_tls, tls_value(env, t));
        weida_nng_tls_config_drop(t);
    } else {
        put(env, &map, AT_tls, A_undefined);
    }
    return map;
}

/* ---- values in: maps the module weida_nng checked and normalized ---- */

/* A key used by the module, not by a setter. */
#define OPTION_SKIP(setter, ...) rc = 0;

static int build_tls(ErlNifEnv *env, ERL_NIF_TERM map, weida_nng_tls_config **out);

/* A TLS map, built, set (the options copy it) and dropped. */
#define OPTION_TLS(setter, ...) \
    weida_nng_tls_config *t_ = NULL; \
    rc = build_tls(env, v_, &t_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, t_)); \
        weida_nng_tls_config_drop(t_); \
    }

/* #{auth_mode := Constant, ca, cert, key := Pem, server_name := Text}, every
 * key optional; the module joined a list of CAs into one PEM text. */
#define TLS_OPTIONS(X) \
    X(INT, auth_mode, weida_nng_tls_config_set_auth_mode) \
    X(BYTES, ca, weida_nng_tls_config_set_ca_pem) \
    X(BYTES, cert, weida_nng_tls_config_set_cert_pem) \
    X(BYTES, key, weida_nng_tls_config_set_key_pem) \
    X(TEXT, server_name, weida_nng_tls_config_set_server_name)
APPLY_OPTIONS(apply_tls, weida_nng_tls_config, TLS_OPTIONS)

/* Durations in milliseconds; the module refused a negative value, so a
 * negative "for ever" or "the protocol's own" is never set from here. */
#define SOCKET_OPTIONS(X) \
    X(U64, recv_max_size, weida_nng_socket_options_set_recv_max_size) \
    X(I64, send_depth, weida_nng_socket_options_set_send_depth) \
    X(I64, recv_depth, weida_nng_socket_options_set_recv_depth) \
    X(I64, send_timeout_ms, weida_nng_socket_options_set_send_timeout_ms) \
    X(I64, recv_timeout_ms, weida_nng_socket_options_set_recv_timeout_ms) \
    X(U64, reconnect_min_ms, weida_nng_socket_options_set_reconnect_min_ms) \
    X(U64, reconnect_max_ms, weida_nng_socket_options_set_reconnect_max_ms) \
    X(U64, max_pipes, weida_nng_socket_options_set_max_pipes) \
    X(U64, handshake_timeout_ms, weida_nng_socket_options_set_handshake_timeout_ms) \
    X(U64, max_addresses, weida_nng_socket_options_set_max_addresses) \
    X(U64, max_pipes_per_peer, weida_nng_socket_options_set_max_pipes_per_peer) \
    X(U64, max_tls_handshakes, weida_nng_socket_options_set_max_tls_handshakes) \
    X(I64, message_timeout_ms, weida_nng_socket_options_set_message_timeout_ms) \
    X(I64, idle_timeout_ms, weida_nng_socket_options_set_idle_timeout_ms) \
    X(BOOL, sub_prefer_new, weida_nng_socket_options_set_sub_prefer_new) \
    X(U64, resend_time_ms, weida_nng_socket_options_set_resend_time_ms) \
    X(U64, max_ttl, weida_nng_socket_options_set_max_ttl) \
    X(U64, survey_time_ms, weida_nng_socket_options_set_survey_time_ms) \
    X(TLS, tls, weida_nng_socket_options_set_tls) \
    X(SKIP, subscribe, -)
APPLY_OPTIONS(apply_socket_options, weida_nng_socket_options, SOCKET_OPTIONS)

#define ENDPOINT_OPTIONS(X) X(I64, recv_max_size, weida_nng_endpoint_options_set_recv_max_size)
APPLY_OPTIONS(apply_endpoint_options, weida_nng_endpoint_options, ENDPOINT_OPTIONS)

#define CONTEXT_CONFIG(X) \
    X(U64, max_sockets, weida_nng_context_config_set_max_sockets) \
    X(U64, worker_threads, weida_nng_context_config_set_worker_threads) \
    X(U64, close_budget_ms, weida_nng_context_config_set_close_budget_ms)
APPLY_OPTIONS(apply_context_config, weida_nng_context_config, CONTEXT_CONFIG)

/* Each builder returns 0 with *out set (NULL for `undefined` where the C
 * ABI takes NULL for the defaults), OPTIONS_BADARG for a term of the wrong
 * shape, or the negative status of the library call that refused, whose
 * record is this thread's; *out is NULL then. */

static int build_tls(ErlNifEnv *env, ERL_NIF_TERM map, weida_nng_tls_config **out) {
    weida_nng_tls_config *t = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_nng_tls_config_new(&t);
    if (rc < 0)
        return rc;
    rc = apply_tls(env, map, t);
    if (rc != 0) {
        weida_nng_tls_config_drop(t);
        return rc;
    }
    *out = t;
    return 0;
}

static int build_socket_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_nng_socket_options **out) {
    weida_nng_socket_options *o = NULL;
    *out = NULL;
    if (enif_is_identical(map, A_undefined))
        return 0;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_nng_socket_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_socket_options(env, map, o);
    if (rc != 0) {
        weida_nng_socket_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

static int build_endpoint_options(ErlNifEnv *env, ERL_NIF_TERM map,
                                  weida_nng_endpoint_options **out) {
    weida_nng_endpoint_options *o = NULL;
    *out = NULL;
    if (enif_is_identical(map, A_undefined))
        return 0;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_nng_endpoint_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_endpoint_options(env, map, o);
    if (rc != 0) {
        weida_nng_endpoint_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* A raw message of `header` and `body`, which go out in that order. */
static int build_message(ErlNifEnv *env, ERL_NIF_TERM header, ERL_NIF_TERM body,
                         weida_nng_message **out) {
    ErlNifBinary h, b;
    *out = NULL;
    if (!get_bytes(env, header, &h) || !get_bytes(env, body, &b))
        return OPTIONS_BADARG;
    return weida_nng_message_from_parts(h.data, h.size, b.data, b.size, out);
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : fail(env, rc);
}

/* ---- the library, its constants and tables ---- */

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

/* protocols() -> [Constant]: the protocol table, in its order. */
NIF(nif_protocols) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_nng_protocol_count(); i-- > 0;)
        list = enif_make_list_cell(env, enif_make_int(env, weida_nng_protocol_at(i)), list);
    return list;
}

NIF(nif_option_count) {
    return enif_make_uint64(env, (uint64_t)weida_nng_option_count());
}

/* option_row(I) -> #{name, scope, honoured, note, honoured_by, refusal}:
 * one row of nng_options(5); `refusal` the failure option_check reports
 * for a refused row (code, message, condition), else `undefined`. */
NIF(nif_option_row) {
    size_t i = 0;
    if (!get_size(env, argv[0], &i) || i >= weida_nng_option_count())
        return enif_make_badarg(env);
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_nng_option_name(i, &len);
    put(env, &map, AT_name, text_out(env, s, len));
    ERL_NIF_TERM scope;
    switch (weida_nng_option_scope(i)) {
    case WEIDA_NNG_SCOPE_SOCKET:
        scope = AT_socket;
        break;
    case WEIDA_NNG_SCOPE_DIALER:
        scope = AT_dialer;
        break;
    case WEIDA_NNG_SCOPE_LISTENER:
        scope = AT_listener;
        break;
    case WEIDA_NNG_SCOPE_PIPE:
        scope = AT_pipe;
        break;
    case WEIDA_NNG_SCOPE_TRANSPORT:
        scope = AT_transport;
        break;
    default:
        scope = enif_make_int(env, weida_nng_option_scope(i));
        break;
    }
    put(env, &map, AT_scope, scope);
    put(env, &map, AT_honoured, bool_out(weida_nng_option_is_honoured(i) == 1));
    s = weida_nng_option_note(i, &len);
    put(env, &map, AT_note, text_out(env, s, len));
    s = weida_nng_option_honoured_by(i, &len);
    put(env, &map, AT_honoured_by, text_out(env, s, len));
    int rc = weida_nng_option_check(i);
    put(env, &map, AT_refusal, rc < 0 ? fail(env, rc) : A_undefined);
    return map;
}

/* ---- the context ---- */

NIF(nif_context_owned) {
    uint64_t threads = 0;
    weida_nng_context *out = NULL;
    if (!get_u64(env, argv[0], &threads))
        return enif_make_badarg(env);
    int rc = weida_nng_context_owned(threads, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_context, out);
}

/* context_owned_with(#{max_sockets, worker_threads, close_budget_ms}) ->
 * {ok, Ctx}: what the map leaves out is the library's default. */
NIF(nif_context_owned_with) {
    weida_nng_context_config *c = NULL;
    if (!enif_is_map(env, argv[0]))
        return enif_make_badarg(env);
    int rc = weida_nng_context_config_new(&c);
    if (rc < 0)
        return fail(env, rc);
    rc = apply_context_config(env, argv[0], c);
    if (rc != 0) {
        weida_nng_context_config_drop(c);
        return refused(env, rc);
    }
    weida_nng_context *out = NULL;
    rc = weida_nng_context_owned_with(c, &out);
    ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_context_config_drop(c);
    if (rc < 0)
        return failed;
    return ok_handle(env, K_context, out);
}

/* `<name>(H) -> non_neg_integer()`: a count, a size or a duration. */
#define U64_GETTER(name, t, f) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        uint64_t n = (uint64_t)f(h->ptr); \
        unlock(h); \
        return enif_make_uint64(env, n); \
    }

U64_GETTER(nif_context_socket_count, context, weida_nng_context_socket_count)
U64_GETTER(nif_context_max_sockets, context, weida_nng_context_max_sockets)
U64_GETTER(nif_context_worker_threads, context, weida_nng_context_worker_threads)
U64_GETTER(nif_context_close_budget_us, context, weida_nng_context_close_budget_us)
U64_GETTER(nif_context_max_inproc_name_bytes, context, weida_nng_context_max_inproc_name_bytes)

NIF(nif_context_is_closed) {
    struct handle *h = handle_arg(env, argv[0], K_context);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nng_context_is_closed(h->ptr);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return bool_out(rc == 1);
}

/* Consumes the context (R6). */
CONSUME1(nif_context_shutdown, context, weida_nng_context_shutdown, context_shutdown_op)

/* context_shutdown_op_wait(Op) -> {ok, Outstanding} | again | {error, _} */
NIF(nif_context_shutdown_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_context_shutdown_op);
    size_t outstanding = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nng_context_shutdown_op_wait(h->ptr, 0, &outstanding);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, enif_make_uint64(env, (uint64_t)outstanding));
}

/* ---- options ---- */

/* socket_options_validate(Map) -> {ok, Map} | {error, _}: the options
 * built and validated as a socket's are, then read back. */
NIF(nif_socket_options_validate) {
    weida_nng_socket_options *o = NULL;
    if (!enif_is_map(env, argv[0]))
        return enif_make_badarg(env);
    int rc = build_socket_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    rc = weida_nng_socket_options_validate(o);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_tuple(env, options_value(env, o));
    weida_nng_socket_options_drop(o);
    return result;
}

/* socket_options_validate_for(Map, Protocol) -> ok | {error, _} */
NIF(nif_socket_options_validate_for) {
    weida_nng_socket_options *o = NULL;
    int protocol = 0;
    if (!enif_is_map(env, argv[0]) || !enif_get_int(env, argv[1], &protocol))
        return enif_make_badarg(env);
    int rc = build_socket_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    rc = weida_nng_socket_options_validate_for(o, protocol);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_socket_options_drop(o);
    return result;
}

/* tls_config_validate(Map, Listening) -> ok | {error, _} */
NIF(nif_tls_config_validate) {
    weida_nng_tls_config *t = NULL;
    int listening = 0;
    if (!get_bool(env, argv[1], &listening))
        return enif_make_badarg(env);
    int rc = build_tls(env, argv[0], &t);
    if (rc != 0)
        return refused(env, rc);
    rc = weida_nng_tls_config_validate(t, listening);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_tls_config_drop(t);
    return result;
}

/* ---- the surface of every socket ---- */

/* socket_new(Protocol, Ctx, Options | undefined) -> {ok, Socket} */
NIF(nif_socket_new) {
    int protocol = 0;
    struct handle *c = handle_arg(env, argv[1], K_context);
    if (!enif_get_int(env, argv[0], &protocol) || !c)
        return enif_make_badarg(env);
    switch (protocol) {
#define KNOWN(t, T) case WEIDA_NNG_PROTOCOL_##T:
        SOCKET_TYPES(KNOWN)
#undef KNOWN
        break;
    default:
        return enif_make_badarg(env);
    }
    weida_nng_socket_options *o = NULL;
    int rc = build_socket_options(env, argv[2], &o);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(c)) {
        weida_nng_socket_options_drop(o);
        return closed(env);
    }
    void *out = NULL;
    int kind = -1;
    switch (protocol) {
#define NEW(t, T) \
    case WEIDA_NNG_PROTOCOL_##T: { \
        weida_nng_##t##_socket *s = NULL; \
        rc = weida_nng_##t##_socket_new(c->ptr, o, &s); \
        out = s; \
        kind = K_##t##_socket; \
        break; \
    }
        SOCKET_TYPES(NEW)
#undef NEW
    }
    unlock(c);
    ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_socket_options_drop(o);
    if (rc < 0)
        return failed;
    return ok_handle(env, kind, out);
}

/* raw_socket_open(Ctx, Protocol, Options | undefined) -> {ok, Socket} */
NIF(nif_raw_socket_open) {
    int protocol = 0;
    struct handle *c = handle_arg(env, argv[0], K_context);
    if (!c || !enif_get_int(env, argv[1], &protocol))
        return enif_make_badarg(env);
    weida_nng_socket_options *o = NULL;
    int rc = build_socket_options(env, argv[2], &o);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(c)) {
        weida_nng_socket_options_drop(o);
        return closed(env);
    }
    weida_nng_raw_socket *out = NULL;
    rc = weida_nng_raw_socket_open(c->ptr, protocol, o, &out);
    unlock(c);
    ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_socket_options_drop(o);
    if (rc < 0)
        return failed;
    return ok_handle(env, K_raw_socket, out);
}

/* Dial and listen: `what` is dial or listen. `<what>(S, Url, Options |
 * undefined) -> {ok, Op}`; the op's wait `{ok, Url}`. */
#define ENDPOINT_OP(what, Url) \
    NIF(nif_socket_##what) { \
        struct handle *h = endpoint_arg(env, argv[0]); \
        char *url = NULL; \
        if (!h || !get_text(env, argv[1], &url)) \
            return enif_make_badarg(env); \
        weida_nng_endpoint_options *eo = NULL; \
        int rc = build_endpoint_options(env, argv[2], &eo); \
        if (rc != 0) { \
            enif_free(url); \
            return refused(env, rc); \
        } \
        if (!lock_live(h)) { \
            enif_free(url); \
            weida_nng_endpoint_options_drop(eo); \
            return closed(env); \
        } \
        void *op = NULL; \
        int kind = -1; \
        switch (h->kind) { \
            ENDPOINTS(what##_CASE) \
        } \
        unlock(h); \
        ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok; \
        enif_free(url); \
        weida_nng_endpoint_options_drop(eo); \
        if (rc < 0) \
            return failed; \
        return ok_handle(env, kind, op); \
    } \
    NIF(nif_socket_##what##_op_wait) { \
        struct handle *h = handle_arg(env, argv[0], -1); \
        weida_nng_##Url *d = NULL; \
        int rc = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        switch (h->kind) { \
            ENDPOINTS(what##_KIND) \
            break; \
        default: \
            return enif_make_badarg(env); \
        } \
        if (!lock_live(h)) \
            return closed(env); \
        switch (h->kind) { \
            ENDPOINTS(what##_WAIT) \
        } \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, Url##_url_value(env, d)); \
    }

#define dial_CASE(t, T) \
    case K_##t##_socket: { \
        weida_nng_##t##_socket_dial_op *o = NULL; \
        if (eo) \
            rc = weida_nng_##t##_socket_dial_with(h->ptr, url, eo, &o); \
        else \
            rc = weida_nng_##t##_socket_dial(h->ptr, url, &o); \
        op = o; \
        kind = K_##t##_socket_dial_op; \
        break; \
    }
#define dial_KIND(t, T) case K_##t##_socket_dial_op:
#define dial_WAIT(t, T) \
    case K_##t##_socket_dial_op: \
        rc = weida_nng_##t##_socket_dial_op_wait(h->ptr, 0, &d); \
        break;
#define listen_CASE(t, T) \
    case K_##t##_socket: { \
        weida_nng_##t##_socket_listen_op *o = NULL; \
        if (eo) \
            rc = weida_nng_##t##_socket_listen_with(h->ptr, url, eo, &o); \
        else \
            rc = weida_nng_##t##_socket_listen(h->ptr, url, &o); \
        op = o; \
        kind = K_##t##_socket_listen_op; \
        break; \
    }
#define listen_KIND(t, T) case K_##t##_socket_listen_op:
#define listen_WAIT(t, T) \
    case K_##t##_socket_listen_op: \
        rc = weida_nng_##t##_socket_listen_op_wait(h->ptr, 0, &d); \
        break;

ENDPOINT_OP(dial, dialer)
ENDPOINT_OP(listen, listener)

/* socket_dial_nonblocking(S, Url) -> {ok, Url}: NNG_FLAG_NONBLOCK. */
NIF(nif_socket_dial_nonblocking) {
    struct handle *h = endpoint_arg(env, argv[0]);
    char *url = NULL;
    if (!h || !get_text(env, argv[1], &url))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(url);
        return closed(env);
    }
    weida_nng_dialer *d = NULL;
    int rc = 0;
    switch (h->kind) {
#define DIAL(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_dial_nonblocking(h->ptr, url, &d); \
        break;
        ENDPOINTS(DIAL)
#undef DIAL
    }
    unlock(h);
    enif_free(url);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, dialer_url_value(env, d));
}

/* socket_notify(S, Queue | undefined) -> ok: installs the queue's gate on
 * the socket, or removes it. */
NIF(nif_socket_notify) {
    struct handle *hs[2] = {endpoint_arg(env, argv[0]), NULL};
    if (!hs[0])
        return enif_make_badarg(env);
    if (!enif_is_identical(argv[1], A_undefined) && !(hs[1] = handle_arg(env, argv[1], K_pipe_queue)))
        return enif_make_badarg(env);
    if (!lock_all(hs, 2))
        return closed(env);
    const weida_nng_pipe_queue *q = hs[1] ? hs[1]->ptr : NULL;
    int rc = 0;
    switch (hs[0]->kind) {
#define NOTIFY(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_notify(hs[0]->ptr, q); \
        break;
        ENDPOINTS(NOTIFY)
#undef NOTIFY
    }
    unlock_all(hs, 2);
    return rc < 0 ? fail(env, rc) : A_ok;
}

NIF(nif_socket_pipe_count) {
    struct handle *h = endpoint_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    size_t n = 0;
    switch (h->kind) {
#define COUNT(t, T) \
    case K_##t##_socket: \
        n = weida_nng_##t##_socket_pipe_count(h->ptr); \
        break;
        ENDPOINTS(COUNT)
#undef COUNT
    }
    unlock(h);
    return enif_make_uint64(env, (uint64_t)n);
}

/* socket_pipe_infos(S) -> {ok, [Info]} in id order. */
NIF(nif_socket_pipe_infos) {
    struct handle *h = endpoint_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_pipe_infos *l = NULL;
    int rc = 0;
    switch (h->kind) {
#define INFOS(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_pipe_infos(h->ptr, &l); \
        break;
        ENDPOINTS(INFOS)
#undef INFOS
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return pipe_infos_value(env, l);
}

/* socket_protocol(S) -> Constant */
NIF(nif_socket_protocol) {
    struct handle *h = endpoint_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = 0;
    switch (h->kind) {
#define PROTOCOL(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_protocol(h->ptr); \
        break;
        ENDPOINTS(PROTOCOL)
#undef PROTOCOL
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return enif_make_int(env, rc);
}

/* socket_options(S) -> {ok, Map}: the options the socket runs under. */
NIF(nif_socket_options) {
    struct handle *h = endpoint_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_socket_options *o = NULL;
    int rc = 0;
    switch (h->kind) {
#define OPTIONS(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_options(h->ptr, &o); \
        break;
        ENDPOINTS(OPTIONS)
#undef OPTIONS
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM v = ok_tuple(env, options_value(env, o));
    weida_nng_socket_options_drop(o);
    return v;
}

/* socket_close(S) -> ok: nng_close. */
NIF(nif_socket_close) {
    struct handle *h = endpoint_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = 0;
    switch (h->kind) {
#define CLOSE(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_close(h->ptr); \
        break;
        ENDPOINTS(CLOSE)
#undef CLOSE
    }
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

/* socket_recv(S) -> {ok, Body} | again | {error, _}: a try (R3a); for the
 * raw socket {ok, {Pipe, #{header, body}}}, the message as it arrived. */
NIF(nif_socket_recv) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h || (h->kind != K_raw_socket && !receiver_arg(env, argv[0])))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_message *m = NULL;
    uint32_t pipe = 0;
    int rc = 0;
    switch (h->kind) {
#define RECV(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_recv(h->ptr, 0, &m); \
        break;
        RECEIVERS(RECV)
#undef RECV
    case K_raw_socket:
        rc = weida_nng_raw_socket_recv(h->ptr, 0, &pipe, &m);
        break;
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (h->kind == K_raw_socket)
        return ok_tuple(env, enif_make_tuple2(env, enif_make_uint(env, pipe), message_value(env, m)));
    return ok_tuple(env, body_value(env, m));
}

/* socket_send(S, Body) -> {ok, Op} | {sent, #{queued, dropped}}: a send
 * that waits for room, as an op (the body is copied before this returns);
 * PUB's and BUS's send, which never waits, done here with what became of
 * the copies. */
NIF(nif_socket_send) {
    struct handle *h = handle_arg(env, argv[0], -1);
    ErlNifBinary b;
    if (!h || !(sender_arg(env, argv[0]) || broadcaster_arg(env, argv[0])) ||
        !get_bytes(env, argv[1], &b))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    void *op = NULL;
    int kind = -1;
    size_t queued = 0, dropped = 0;
    int rc = 0;
    switch (h->kind) {
#define SEND(t, T) \
    case K_##t##_socket: { \
        weida_nng_##t##_socket_send_op *o = NULL; \
        rc = weida_nng_##t##_socket_send(h->ptr, b.data, b.size, &o); \
        op = o; \
        kind = K_##t##_socket_send_op; \
        break; \
    }
        SENDERS(SEND)
#undef SEND
#define BROADCAST(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_send(h->ptr, b.data, b.size, &queued, &dropped); \
        break;
        BROADCASTERS(BROADCAST)
#undef BROADCAST
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (kind < 0)
        return enif_make_tuple2(env, AT_sent, broadcast_value(env, queued, dropped));
    return ok_handle(env, kind, op);
}

/* socket_send_op_wait(Op) -> ok | {ok, Pipe} (a raw send's) | again |
 * {error, _} */
NIF(nif_socket_send_op_wait) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    switch (h->kind) {
#define KIND(t, T) case K_##t##_socket_send_op:
        SENDERS(KIND)
#undef KIND
    case K_raw_socket_send_op:
        break;
    default:
        return enif_make_badarg(env);
    }
    if (!lock_live(h))
        return closed(env);
    uint32_t pipe = 0;
    int rc = 0;
    switch (h->kind) {
#define WAIT(t, T) \
    case K_##t##_socket_send_op: \
        rc = weida_nng_##t##_socket_send_op_wait(h->ptr, 0); \
        break;
        SENDERS(WAIT)
#undef WAIT
    case K_raw_socket_send_op:
        rc = weida_nng_raw_socket_send_op_wait(h->ptr, 0, &pipe);
        break;
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (h->kind == K_raw_socket_send_op)
        return ok_tuple(env, enif_make_uint(env, pipe));
    return A_ok;
}

/* socket_try_send(S, Body) -> ok: queued now, or ETIMEDOUT when no peer
 * can take a message now. */
NIF(nif_socket_try_send) {
    struct handle *h = try_sender_arg(env, argv[0]);
    ErlNifBinary b;
    if (!h || !get_bytes(env, argv[1], &b))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = 0;
    switch (h->kind) {
#define TRY(t, T) \
    case K_##t##_socket: \
        rc = weida_nng_##t##_socket_try_send(h->ptr, b.data, b.size); \
        break;
        TRY_SENDERS(TRY)
#undef TRY
    }
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

/* socket_context(S, Implicit) -> {ok, Ctx}: a context of its own, or the
 * one the socket's own send and recv use. */
NIF(nif_socket_context) {
    struct handle *h = contexts_arg(env, argv[0]);
    int implicit = 0;
    if (!h || !get_bool(env, argv[1], &implicit))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    void *out = NULL;
    int kind = -1;
    int rc = 0;
    switch (h->kind) {
#define CONTEXT(t, T) \
    case K_##t##_socket: { \
        weida_nng_##t##_ctx *c = NULL; \
        if (implicit) \
            rc = weida_nng_##t##_socket_implicit_context(h->ptr, &c); \
        else \
            rc = weida_nng_##t##_socket_context(h->ptr, &c); \
        out = c; \
        kind = K_##t##_ctx; \
        break; \
    }
        CONTEXTS(CONTEXT)
#undef CONTEXT
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, kind, out);
}

/* ---- what one socket type adds ---- */

U64_GETTER(nif_req_socket_resend_time_us, req_socket, weida_nng_req_socket_resend_time_us)
U64_GETTER(nif_surveyor_socket_survey_time_us, surveyor_socket,
           weida_nng_surveyor_socket_survey_time_us)
U64_GETTER(nif_surveyor_socket_discarded_late, surveyor_socket,
           weida_nng_surveyor_socket_discarded_late)
U64_GETTER(nif_pair1_socket_dropped_over_ttl, pair1_socket, weida_nng_pair1_socket_dropped_over_ttl)
U64_GETTER(nif_pair1_socket_max_ttl, pair1_socket, weida_nng_pair1_socket_max_ttl)
U64_GETTER(nif_sub_socket_discarded, sub_socket, weida_nng_sub_socket_discarded)
U64_GETTER(nif_pipe_queue_dropped, pipe_queue, weida_nng_pipe_queue_dropped)

/* socket_dropped(S) -> N: the requests (surveys) a REP (RESPONDENT) socket
 * received and discarded. */
NIF(nif_socket_dropped) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h || (h->kind != K_rep_socket && h->kind != K_respondent_socket))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    uint64_t n = h->kind == K_rep_socket ? weida_nng_rep_socket_dropped(h->ptr)
                                         : weida_nng_respondent_socket_dropped(h->ptr);
    unlock(h);
    return enif_make_uint64(env, n);
}

ACT_BYTES(nif_sub_socket_subscribe, sub_socket, weida_nng_sub_socket_subscribe)
ACT_BYTES(nif_sub_socket_unsubscribe, sub_socket, weida_nng_sub_socket_unsubscribe)

/* sub_socket_subscriptions(S) -> {ok, [Prefix]} in the order they were
 * added, a snapshot copied out and dropped. */
NIF(nif_sub_socket_subscriptions) {
    struct handle *h = handle_arg(env, argv[0], K_sub_socket);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_subscriptions *l = NULL;
    int rc = weida_nng_sub_socket_subscriptions(h->ptr, &l);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_nng_subscriptions_len(l); i-- > 0;) {
        size_t len = 0;
        const uint8_t *prefix = weida_nng_subscriptions_at(l, i, &len);
        list = enif_make_list_cell(env, binary_out(env, prefix, len), list);
    }
    weida_nng_subscriptions_drop(l);
    return ok_tuple(env, list);
}

/* ---- contexts ---- */

NIF(nif_ctx_id) {
    struct handle *h = ctx_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    uint64_t id = 0;
    switch (h->kind) {
#define ID(t, T) \
    case K_##t##_ctx: \
        id = weida_nng_##t##_ctx_id(h->ptr); \
        break;
        CONTEXTS(ID)
#undef ID
    }
    unlock(h);
    return enif_make_uint64(env, id);
}

/* ctx_send(C, Body) -> {ok, Op} */
NIF(nif_ctx_send) {
    struct handle *h = ctx_arg(env, argv[0]);
    ErlNifBinary b;
    if (!h || !get_bytes(env, argv[1], &b))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    void *op = NULL;
    int kind = -1;
    int rc = 0;
    switch (h->kind) {
#define SEND(t, T) \
    case K_##t##_ctx: { \
        weida_nng_##t##_ctx_send_op *o = NULL; \
        rc = weida_nng_##t##_ctx_send(h->ptr, b.data, b.size, &o); \
        op = o; \
        kind = K_##t##_ctx_send_op; \
        break; \
    }
        CONTEXTS(SEND)
#undef SEND
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, kind, op);
}

/* ctx_send_op_wait(Op) -> ok | again | {error, _} */
NIF(nif_ctx_send_op_wait) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    switch (h->kind) {
#define KIND(t, T) case K_##t##_ctx_send_op:
        CONTEXTS(KIND)
#undef KIND
        break;
    default:
        return enif_make_badarg(env);
    }
    if (!lock_live(h))
        return closed(env);
    int rc = 0;
    switch (h->kind) {
#define WAIT(t, T) \
    case K_##t##_ctx_send_op: \
        rc = weida_nng_##t##_ctx_send_op_wait(h->ptr, 0); \
        break;
        CONTEXTS(WAIT)
#undef WAIT
    }
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

/* ctx_recv(C) -> {ok, Body} | again | {error, _}: a try. */
NIF(nif_ctx_recv) {
    struct handle *h = ctx_arg(env, argv[0]);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_message *m = NULL;
    int rc = 0;
    switch (h->kind) {
#define RECV(t, T) \
    case K_##t##_ctx: \
        rc = weida_nng_##t##_ctx_recv(h->ptr, 0, &m); \
        break;
        CONTEXTS(RECV)
#undef RECV
    }
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, body_value(env, m));
}

/* ---- the raw socket ---- */

/* raw_socket_send(R, Header, Body) -> {ok, Op}: to the pipe the protocol
 * picks; the op's wait names it. */
NIF(nif_raw_socket_send) {
    struct handle *h = handle_arg(env, argv[0], K_raw_socket);
    weida_nng_message *m = NULL;
    if (!h)
        return enif_make_badarg(env);
    int rc = build_message(env, argv[1], argv[2], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_nng_message_drop(m);
        return closed(env);
    }
    weida_nng_raw_socket_send_op *op = NULL;
    rc = weida_nng_raw_socket_send(h->ptr, m, &op);
    unlock(h);
    ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_message_drop(m);
    if (rc < 0)
        return failed;
    return ok_handle(env, K_raw_socket_send_op, op);
}

/* raw_socket_send_to(R, Pipe, Header, Body) -> {ok, Op}: to one pipe. */
NIF(nif_raw_socket_send_to) {
    struct handle *h = handle_arg(env, argv[0], K_raw_socket);
    uint32_t pipe = 0;
    weida_nng_message *m = NULL;
    if (!h || !get_u32(env, argv[1], &pipe))
        return enif_make_badarg(env);
    int rc = build_message(env, argv[2], argv[3], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_nng_message_drop(m);
        return closed(env);
    }
    weida_nng_raw_socket_send_to_op *op = NULL;
    rc = weida_nng_raw_socket_send_to(h->ptr, pipe, m, &op);
    unlock(h);
    ERL_NIF_TERM failed = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_message_drop(m);
    if (rc < 0)
        return failed;
    return ok_handle(env, K_raw_socket_send_to_op, op);
}

OP_WAIT0(nif_raw_socket_send_to_op_wait, raw_socket_send_to_op)

/* raw_socket_send_to_all(R, Excluding, Pipe, Header, Body) -> {ok,
 * #{queued, dropped}}: to every pipe, or every pipe but `Pipe` when
 * `Excluding`; never waits. */
NIF(nif_raw_socket_send_to_all) {
    struct handle *h = handle_arg(env, argv[0], K_raw_socket);
    int excluding = 0;
    uint32_t pipe = 0;
    weida_nng_message *m = NULL;
    if (!h || !get_bool(env, argv[1], &excluding) || !get_u32(env, argv[2], &pipe))
        return enif_make_badarg(env);
    int rc = build_message(env, argv[3], argv[4], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_nng_message_drop(m);
        return closed(env);
    }
    size_t queued = 0, dropped = 0;
    if (excluding)
        rc = weida_nng_raw_socket_send_to_all_excluding(h->ptr, pipe, m, &queued, &dropped);
    else
        rc = weida_nng_raw_socket_send_to_all(h->ptr, m, &queued, &dropped);
    unlock(h);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_message_drop(m);
    if (rc < 0)
        return result;
    return ok_tuple(env, broadcast_value(env, queued, dropped));
}

/* device(First, Second) -> {ok, Op}: forwards between two raw sockets
 * until either is closed. */
FROM2(nif_device, raw_socket, raw_socket, weida_nng_device, device_op)

/* device_op_wait(Op) -> {ok, #{forwarded, dropped}} | again | {error, _} */
NIF(nif_device_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_device_op);
    uint64_t forwarded = 0, dropped = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nng_device_op_wait(h->ptr, 0, &forwarded, &dropped);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_forwarded, enif_make_uint64(env, forwarded));
    put(env, &map, AT_dropped, enif_make_uint64(env, dropped));
    return ok_tuple(env, map);
}

/* ---- the pipe-event queue ---- */

NIF(nif_pipe_queue_new) {
    uint64_t bound = 0;
    weida_nng_pipe_queue *out = NULL;
    if (!get_u64(env, argv[0], &bound))
        return enif_make_badarg(env);
    int rc = weida_nng_pipe_queue_new(bound, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_pipe_queue, out);
}

NIF(nif_pipe_queue_set_bound_ms) {
    struct handle *h = handle_arg(env, argv[0], K_pipe_queue);
    uint64_t bound = 0;
    if (!h || !get_u64(env, argv[1], &bound))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nng_pipe_queue_set_bound_ms(h->ptr, bound);
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

/* pipe_queue_recv(Q) -> {ok, Event} | again | {error, _}: the event's
 * kind and pipe copied out into #{kind => add_pre | add_post | rem_post,
 * pipe => Info}; an add_pre event, a question, also carries `event`, the
 * handle that answers it (dropping it unanswered rejects the pipe); a told
 * event is dropped here. */
NIF(nif_pipe_queue_recv) {
    struct handle *h = handle_arg(env, argv[0], K_pipe_queue);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_nng_pipe_event *e = NULL;
    int rc = weida_nng_pipe_queue_recv(h->ptr, 0, &e);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    int kind = weida_nng_pipe_event_kind(e);
    weida_nng_pipe_info *p = NULL;
    rc = weida_nng_pipe_event_info(e, &p);
    if (rc < 0) {
        ERL_NIF_TERM failed = fail(env, rc);
        weida_nng_pipe_event_drop(e);
        return failed;
    }
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_kind,
        kind == WEIDA_NNG_PIPE_EV_ADD_PRE    ? AT_add_pre
        : kind == WEIDA_NNG_PIPE_EV_ADD_POST ? AT_add_post
        : kind == WEIDA_NNG_PIPE_EV_REM_POST ? AT_rem_post
                                             : enif_make_int(env, kind));
    put(env, &map, AT_pipe, pipe_info_value(env, p));
    if (kind == WEIDA_NNG_PIPE_EV_ADD_PRE) {
        ERL_NIF_TERM question;
        if (!new_handle(env, K_pipe_event, e, &question))
            return enif_raise_exception(env, A_enomem);
        put(env, &map, AT_event, question);
    } else {
        weida_nng_pipe_event_drop(e);
    }
    return ok_tuple(env, map);
}

/* pipe_event_kind(E) -> Constant | {error, closed}: closed once the event
 * was answered (an answer consumes it). */
NIF(nif_pipe_event_kind) {
    struct handle *h = handle_arg(env, argv[0], K_pipe_event);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int kind = weida_nng_pipe_event_kind(h->ptr);
    unlock(h);
    return enif_make_int(env, kind);
}

/* pipe_event_accept(E) -> ok | {error, _}: answers the question once and
 * consumes the event. */
NIF(nif_pipe_event_accept) {
    struct handle *h = handle_arg(env, argv[0], K_pipe_event);
    if (!h)
        return enif_make_badarg(env);
    void *e = take_ptr(env, h);
    if (!e)
        return closed(env);
    int rc = weida_nng_pipe_event_accept(e);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_pipe_event_drop(e);
    return result;
}

/* pipe_event_reject(E, Cause | undefined) -> ok | {error, _}: answers the
 * question once and consumes the event; the cause becomes the text of the
 * EPEERAUTH a dial reports. */
NIF(nif_pipe_event_reject) {
    struct handle *h = handle_arg(env, argv[0], K_pipe_event);
    char *cause = NULL;
    if (!h || !get_optional_text(env, argv[1], &cause))
        return enif_make_badarg(env);
    void *e = take_ptr(env, h);
    if (!e) {
        if (cause)
            enif_free(cause);
        return closed(env);
    }
    int rc = weida_nng_pipe_event_reject(e, cause);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_nng_pipe_event_drop(e);
    if (cause)
        enif_free(cause);
    return result;
}

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"protocols", 0, nif_protocols, 0},
    {"option_count", 0, nif_option_count, 0},
    {"option_row", 1, nif_option_row, 0},
    {"context_owned", 1, nif_context_owned, 0},
    {"context_owned_with", 1, nif_context_owned_with, 0},
    {"context_socket_count", 1, nif_context_socket_count, 0},
    {"context_is_closed", 1, nif_context_is_closed, 0},
    {"context_max_sockets", 1, nif_context_max_sockets, 0},
    {"context_worker_threads", 1, nif_context_worker_threads, 0},
    {"context_close_budget_us", 1, nif_context_close_budget_us, 0},
    {"context_max_inproc_name_bytes", 1, nif_context_max_inproc_name_bytes, 0},
    {"context_shutdown", 1, nif_context_shutdown, 0},
    {"context_shutdown_op_wait", 1, nif_context_shutdown_op_wait, 0},
    {"socket_options_validate", 1, nif_socket_options_validate, 0},
    {"socket_options_validate_for", 2, nif_socket_options_validate_for, 0},
    {"tls_config_validate", 2, nif_tls_config_validate, 0},
    {"socket_new", 3, nif_socket_new, 0},
    {"raw_socket_open", 3, nif_raw_socket_open, 0},
    {"socket_dial", 3, nif_socket_dial, 0},
    {"socket_dial_op_wait", 1, nif_socket_dial_op_wait, 0},
    {"socket_listen", 3, nif_socket_listen, 0},
    {"socket_listen_op_wait", 1, nif_socket_listen_op_wait, 0},
    {"socket_dial_nonblocking", 2, nif_socket_dial_nonblocking, 0},
    {"socket_notify", 2, nif_socket_notify, 0},
    {"socket_pipe_count", 1, nif_socket_pipe_count, 0},
    {"socket_pipe_infos", 1, nif_socket_pipe_infos, 0},
    {"socket_protocol", 1, nif_socket_protocol, 0},
    {"socket_options", 1, nif_socket_options, 0},
    {"socket_close", 1, nif_socket_close, 0},
    {"socket_recv", 1, nif_socket_recv, 0},
    {"socket_send", 2, nif_socket_send, 0},
    {"socket_send_op_wait", 1, nif_socket_send_op_wait, 0},
    {"socket_try_send", 2, nif_socket_try_send, 0},
    {"socket_context", 2, nif_socket_context, 0},
    {"socket_dropped", 1, nif_socket_dropped, 0},
    {"req_socket_resend_time_us", 1, nif_req_socket_resend_time_us, 0},
    {"surveyor_socket_survey_time_us", 1, nif_surveyor_socket_survey_time_us, 0},
    {"surveyor_socket_discarded_late", 1, nif_surveyor_socket_discarded_late, 0},
    {"pair1_socket_dropped_over_ttl", 1, nif_pair1_socket_dropped_over_ttl, 0},
    {"pair1_socket_max_ttl", 1, nif_pair1_socket_max_ttl, 0},
    {"sub_socket_subscribe", 2, nif_sub_socket_subscribe, 0},
    {"sub_socket_unsubscribe", 2, nif_sub_socket_unsubscribe, 0},
    {"sub_socket_subscriptions", 1, nif_sub_socket_subscriptions, 0},
    {"sub_socket_discarded", 1, nif_sub_socket_discarded, 0},
    {"ctx_id", 1, nif_ctx_id, 0},
    {"ctx_send", 2, nif_ctx_send, 0},
    {"ctx_send_op_wait", 1, nif_ctx_send_op_wait, 0},
    {"ctx_recv", 1, nif_ctx_recv, 0},
    {"raw_socket_send", 3, nif_raw_socket_send, 0},
    {"raw_socket_send_to", 4, nif_raw_socket_send_to, 0},
    {"raw_socket_send_to_op_wait", 1, nif_raw_socket_send_to_op_wait, 0},
    {"raw_socket_send_to_all", 5, nif_raw_socket_send_to_all, 0},
    {"device", 2, nif_device, 0},
    {"device_op_wait", 1, nif_device_op_wait, 0},
    {"pipe_queue_new", 1, nif_pipe_queue_new, 0},
    {"pipe_queue_set_bound_ms", 2, nif_pipe_queue_set_bound_ms, 0},
    {"pipe_queue_recv", 1, nif_pipe_queue_recv, 0},
    {"pipe_queue_dropped", 1, nif_pipe_queue_dropped, 0},
    {"pipe_event_kind", 1, nif_pipe_event_kind, 0},
    {"pipe_event_accept", 1, nif_pipe_event_accept, 0},
    {"pipe_event_reject", 2, nif_pipe_event_reject, 0},
};

SHARED_INIT(weida_nng_nif, nif_funcs)
