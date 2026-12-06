/*
 * The NIF over libweida (docs/libraries/weida-beam.md): one function per
 * weida.h function of the slice, named like it without the `weida_`
 * prefix, after the functions every NIF of crates/beam has (SHARED_FUNCS:
 * version/0, strerror/1, library_path/0, load_error/0, drop/1, select/3,
 * select_cancel/2, keep/2, take_kept/1).
 *
 * It includes weida_dyn.h, the loader stub, in place of weida.h and links
 * no weida library: the load callback opens the libweida (or the
 * libweida_full of weida_native_full) that weida_core's loader rule named
 * (crates/beam/shared/README.md, "The loader rule").
 *
 * No call blocks a scheduler: every C call passes timeout_ms = 0, a try or
 * an op wait that would block returns the atom `again`, and weida_core
 * waits for the handle's readiness descriptor in a `receive`. Any other
 * failure returns {error, Map} with the thread-local record (R9) read in
 * the same call. Every C handle lives in the shared handle resource, tagged
 * with its kind (c_src/kinds.txt).
 */
#include "glue.h"

#include <string.h>

/* ---- errors ---- */

/* docs/c/README.md R9, as snake_case atoms; the ABI's own five are shared. */
const struct code_name GLUE_CODES[] = {
    {WEIDA_ERUNTIME, "runtime"},
    {WEIDA_EINVALID_ADDRESS, "invalid_address"},
    {WEIDA_EINVALID_ENDPOINT_PATH, "invalid_endpoint_path"},
    {WEIDA_EINVALID_FINGERPRINT, "invalid_fingerprint"},
    {WEIDA_EALREADY_REGISTERED, "already_registered"},
    {WEIDA_ENOT_CONNECTED, "not_connected"},
    {WEIDA_ECONNECTION_LOST, "connection_lost"},
    {WEIDA_ENEGOTIATION, "negotiation"},
    {WEIDA_EPROTOCOL, "protocol"},
    {WEIDA_EREJECTED, "rejected"},
    {WEIDA_EUNKNOWN_ENDPOINT, "unknown_endpoint"},
    {WEIDA_EUNSUPPORTED, "unsupported"},
    {WEIDA_ENO_PARKED_CONNECTION, "no_parked_connection"},
    {WEIDA_ENO_REPLY, "no_reply"},
    {WEIDA_ECANCELED, "canceled"},
    {WEIDA_EEXPIRED, "expired"},
    {WEIDA_EINDETERMINATE, "indeterminate"},
    {WEIDA_ELIMIT_EXCEEDED, "limit_exceeded"},
    {WEIDA_EDATAGRAMS_UNAVAILABLE, "datagrams_unavailable"},
    {WEIDA_ETOO_LARGE, "too_large"},
    {WEIDA_ETLS, "tls"},
    {WEIDA_EUNTRUSTED, "untrusted"},
    {WEIDA_EIO, "io"},
    {WEIDA_ETRANSPORT, "transport"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* Indexed by the WEIDA_LOSS_* value. */
static const char *const LOSSES[] = {
    NULL,
    "idle_timeout",
    "peer_closed",
    "peer_restarting",
    "locally_closed",
    "reset",
    "transport_error",
};
#define NLOSSES (sizeof LOSSES / sizeof LOSSES[0])
static ERL_NIF_TERM LOSS_ATOMS[NLOSSES];

static ERL_NIF_TERM A_loss_cause, A_fingerprint, A_max, A_os_code, A_endpoint, A_content_type,
    A_topic, A_peer_fingerprint, A_content_len, A_sequence, A_payload, A_meta, A_peer_chain;

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    int loss = weida_last_error_loss_cause();
    if (loss > 0 && (size_t)loss < NLOSSES)
        put(env, map, A_loss_cause, LOSS_ATOMS[loss]);
    const char *fp = weida_last_error_fingerprint();
    if (fp)
        put(env, map, A_fingerprint, text0_out(env, fp));
    int64_t max = weida_last_error_max();
    if (max >= 0)
        put(env, map, A_max, enif_make_int64(env, max));
    int os = weida_last_error_os_code();
    if (os != 0)
        put(env, map, A_os_code, enif_make_int(env, os));
}

bool glue_load(ErlNifEnv *env) {
    A_loss_cause = atom(env, "loss_cause");
    A_fingerprint = atom(env, "fingerprint");
    A_max = atom(env, "max");
    A_os_code = atom(env, "os_code");
    A_endpoint = atom(env, "endpoint");
    A_content_type = atom(env, "content_type");
    A_topic = atom(env, "topic");
    A_peer_fingerprint = atom(env, "peer_fingerprint");
    A_peer_chain = atom(env, "peer_chain");
    A_content_len = atom(env, "content_len");
    A_sequence = atom(env, "sequence");
    A_payload = atom(env, "payload");
    A_meta = atom(env, "meta");
    for (size_t i = 1; i < NLOSSES; i++)
        LOSS_ATOMS[i] = atom(env, LOSSES[i]);
    return true;
}

/* ---- values ---- */

static ERL_NIF_TERM optional_u64(ErlNifEnv *env, int present, uint64_t n) {
    return optional_out(present, enif_make_uint64(env, n));
}

/* Copies a weida_incoming_meta out into a map and drops it. */
static ERL_NIF_TERM meta_value(ErlNifEnv *env, weida_incoming_meta *m) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    uint64_t n = 0;
    const char *s = weida_incoming_meta_endpoint(m, &len);
    put(env, &map, A_endpoint, text_out(env, s, len));
    s = weida_incoming_meta_content_type(m, &len);
    put(env, &map, A_content_type, text_out(env, s, len));
    s = weida_incoming_meta_topic(m, &len);
    put(env, &map, A_topic, text_out(env, s, len));
    s = weida_incoming_meta_peer_fingerprint(m, &len);
    put(env, &map, A_peer_fingerprint, text_out(env, s, len));
    int present = weida_incoming_meta_content_len(m, &n);
    put(env, &map, A_content_len, optional_u64(env, present, n));
    present = weida_incoming_meta_sequence(m, &n);
    put(env, &map, A_sequence, optional_u64(env, present, n));
    size_t count = 0;
    ERL_NIF_TERM chain = A_undefined;
    if (weida_incoming_meta_peer_chain_len(m, &count) == 1) {
        chain = enif_make_list(env, 0);
        for (size_t i = count; i-- > 0;) {
            size_t der_len = 0;
            const uint8_t *der = weida_incoming_meta_peer_chain_cert(m, i, &der_len);
            chain = enif_make_list_cell(env, binary_out(env, der, der_len), chain);
        }
    }
    put(env, &map, A_peer_chain, chain);
    weida_incoming_meta_drop(m);
    return map;
}

/* Copies a weida_msg out into #{payload, meta} and drops it. */
static ERL_NIF_TERM msg_value(ErlNifEnv *env, weida_msg *msg) {
    weida_incoming_meta *m = NULL;
    int rc = weida_msg_meta(msg, &m);
    if (rc < 0) {
        ERL_NIF_TERM e = fail(env, rc);
        weida_msg_drop(msg);
        return e;
    }
    size_t len = weida_msg_len(msg);
    ERL_NIF_TERM payload = binary_out(env, weida_msg_data(msg), len);
    weida_msg_drop(msg);
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, A_payload, payload);
    put(env, &map, A_meta, meta_value(env, m));
    return ok_tuple(env, map);
}

/* ---- runtime ---- */

/* The keys of runtime_owned/1's map: the weida_runtime_config setters. */
#define RUNTIME_OPTIONS(X) \
    X(U32, worker_threads, weida_runtime_config_set_worker_threads) \
    X(U64, shutdown_timeout_ms, weida_runtime_config_set_shutdown_timeout_ms)
APPLY_OPTIONS(apply_runtime_options, weida_runtime_config, RUNTIME_OPTIONS)

/* runtime_owned(#{worker_threads => N, shutdown_timeout_ms => Ms}): another
 * key or a value out of range is badarg. */
NIF(nif_runtime_owned) {
    weida_runtime_config *cfg = NULL;
    weida_runtime *rt = NULL;
    if (!enif_is_map(env, argv[0]))
        return enif_make_badarg(env);
    int rc = weida_runtime_config_new(&cfg);
    if (rc < 0)
        return fail(env, rc);
    rc = apply_runtime_options(env, argv[0], cfg);
    if (rc == OPTIONS_BADARG) {
        weida_runtime_config_drop(cfg);
        return enif_make_badarg(env);
    }
    if (rc == 0)
        rc = weida_runtime_owned(cfg, &rt);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_handle(env, K_runtime, rt);
    weida_runtime_config_drop(cfg);
    return result;
}

FROM1(nif_runtime_listener, runtime, weida_runtime_listener, listener)
FROM2(nif_runtime_requester, runtime, client_tls, weida_runtime_requester, requester)
CONSUME1(nif_runtime_shutdown, runtime, weida_runtime_shutdown, runtime_shutdown_op)
OP_WAIT0(nif_runtime_shutdown_op_wait, runtime_shutdown_op)

/* ---- TLS values ---- */

CTOR0(nif_trust_new, trust, weida_trust_new)
ACT_TEXT(nif_trust_add_pin, trust, weida_trust_add_pin)
ACT_BYTES(nif_trust_add_anchor, trust, weida_trust_add_anchor)
ACT_TEXT(nif_trust_add_anchor_file, trust, weida_trust_add_anchor_file)
CTOR0(nif_identity_generate, identity, weida_identity_generate)

/* identity_generate_for([Name]): every name a binary or iolist without NUL. */
NIF(nif_identity_generate_for) {
    char **names = NULL;
    unsigned n = 0;
    weida_identity *out = NULL;
    if (!get_texts(env, argv[0], &names, &n))
        return enif_make_badarg(env);
    int rc = weida_identity_generate_for((const char *const *)names, n, &out);
    free_texts(names, n);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_identity, out);
}

NIF(nif_identity_from_pem_file) {
    char *path = NULL;
    weida_identity *out = NULL;
    if (!get_text(env, argv[0], &path))
        return enif_make_badarg(env);
    int rc = weida_identity_from_pem_file(path, &out);
    enif_free(path);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_identity, out);
}

NIF(nif_identity_from_pem_files) {
    char *cert = NULL, *key = NULL;
    weida_identity *out = NULL;
    if (!get_text(env, argv[0], &cert))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &key)) {
        enif_free(cert);
        return enif_make_badarg(env);
    }
    int rc = weida_identity_from_pem_files(cert, key, &out);
    enif_free(cert);
    enif_free(key);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_identity, out);
}

NIF(nif_identity_from_pem) {
    ErlNifBinary cert, key;
    weida_identity *out = NULL;
    if (!get_bytes(env, argv[0], &cert) || !get_bytes(env, argv[1], &key))
        return enif_make_badarg(env);
    int rc = weida_identity_from_pem(cert.data, cert.size, key.data, key.size, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_identity, out);
}

NIF(nif_identity_fingerprint) {
    struct handle *h = handle_arg(env, argv[0], K_identity);
    const char *fp = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_identity_fingerprint(h->ptr, &fp);
    ERL_NIF_TERM v = rc < 0 ? fail(env, rc) : ok_tuple(env, text0_out(env, fp));
    unlock(h);
    return v;
}

/* `f(Identity) -> {ok, Pem}`: copies the weida_pem into a binary and drops
 * (wipes) it. */
static ERL_NIF_TERM pem_out(ErlNifEnv *env, ERL_NIF_TERM t,
                            int (*f)(const weida_identity *, weida_pem **)) {
    struct handle *h = handle_arg(env, t, K_identity);
    weida_pem *p = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = f(h->ptr, &p);
    ERL_NIF_TERM v;
    if (rc < 0) {
        v = fail(env, rc);
    } else {
        size_t len = weida_pem_len(p);
        v = ok_tuple(env, binary_out(env, weida_pem_data(p), len));
        weida_pem_drop(p);
    }
    unlock(h);
    return v;
}

NIF(nif_identity_certificate_pem) {
    return pem_out(env, argv[0], weida_identity_certificate_pem);
}

NIF(nif_identity_to_pem) {
    return pem_out(env, argv[0], weida_identity_to_pem);
}

FROM1(nif_client_tls_new, trust, weida_client_tls_new, client_tls)
FROM1(nif_server_tls_new, identity, weida_server_tls_new, server_tls)
ACT2(nif_client_tls_set_identity, client_tls, identity, weida_client_tls_set_identity)
ACT2(nif_server_tls_require_client, server_tls, trust, weida_server_tls_require_client)
ACT1(nif_server_tls_require_any_key, server_tls, weida_server_tls_require_any_key)

/* ---- listener and bindings ---- */

NIF(nif_listener_bind_quic) {
    struct handle *hs[2] = {handle_arg(env, argv[0], K_listener),
                            handle_arg(env, argv[2], K_server_tls)};
    char *addr = NULL;
    weida_listener_bind_quic_op *op = NULL;
    if (!hs[0] || !hs[1] || !get_text(env, argv[1], &addr))
        return enif_make_badarg(env);
    if (!lock_all(hs, 2)) {
        enif_free(addr);
        return closed(env);
    }
    int rc = weida_listener_bind_quic(hs[0]->ptr, addr, hs[1]->ptr, &op);
    unlock_all(hs, 2);
    enif_free(addr);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_listener_bind_quic_op, op);
}

OP_WAIT_HANDLE(nif_listener_bind_quic_op_wait, listener_bind_quic_op, binding)
FROM_TEXT(nif_listener_bind_inproc, listener, weida_listener_bind_inproc, local_binding)
FROM_TEXT(nif_listener_replier, listener, weida_listener_replier, replier)
TEXT_GETTER(nif_binding_local_addr, binding, local_addr)
TEXT_GETTER(nif_local_binding_bus, local_binding, bus)

/* ---- replier and incoming request ---- */

TEXT_GETTER(nif_replier_path, replier, path)

NIF(nif_replier_accept) {
    struct handle *h = handle_arg(env, argv[0], K_replier);
    weida_incoming_request *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_replier_accept(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_incoming_request, out);
}

/* `<t>_meta(H) -> {ok, Meta}` */
#define META(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        weida_incoming_meta *m = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_##t##_meta(h->ptr, &m); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, meta_value(env, m)); \
    }

META(nif_incoming_request_meta, incoming_request)
FROM1(nif_incoming_request_take_body, incoming_request, weida_incoming_request_take_body,
      incoming_transfer)

/* incoming_request_reply(Q, #{content_type => Binary}): consumes Q. */
NIF(nif_incoming_request_reply) {
    struct handle *h = handle_arg(env, argv[0], K_incoming_request);
    ERL_NIF_TERM v;
    char *content_type = NULL;
    if (!h || !enif_is_map(env, argv[1]))
        return enif_make_badarg(env);
    if (enif_get_map_value(env, argv[1], A_content_type, &v) && !get_text(env, v, &content_type))
        return enif_make_badarg(env);
    weida_incoming_request *q = take_ptr(env, h);
    if (!q) {
        enif_free(content_type);
        return closed(env);
    }
    weida_transfer_meta *meta = NULL;
    weida_incoming_request_reply_op *op = NULL;
    int rc = 0;
    if (content_type) {
        rc = weida_transfer_meta_new(&meta);
        if (rc == 0)
            rc = weida_transfer_meta_set_content_type(meta, content_type);
        enif_free(content_type);
    }
    if (rc == 0)
        rc = weida_incoming_request_reply(q, meta, &op);
    else
        weida_incoming_request_drop(q); /* consumed on every path */
    ERL_NIF_TERM result =
        rc < 0 ? fail(env, rc) : ok_handle(env, K_incoming_request_reply_op, op);
    weida_transfer_meta_drop(meta);
    return result;
}

OP_WAIT_HANDLE(nif_incoming_request_reply_op_wait, incoming_request_reply_op, outgoing_transfer)

/* ---- requester ---- */

NIF(nif_requester_connect) {
    struct handle *h = handle_arg(env, argv[0], K_requester);
    char *url = NULL;
    weida_requester_connect_op *op = NULL;
    if (!h || !get_text(env, argv[1], &url))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(url);
        return closed(env);
    }
    int rc = weida_requester_connect(h->ptr, url, &op);
    unlock(h);
    enif_free(url);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_requester_connect_op, op);
}

OP_WAIT0(nif_requester_connect_op_wait, requester_connect_op)

NIF(nif_requester_request) {
    struct handle *h = handle_arg(env, argv[0], K_requester);
    ErlNifBinary body;
    weida_requester_request_op *op = NULL;
    if (!h || !get_bytes(env, argv[1], &body))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_requester_request(h->ptr, body.data, body.size, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_requester_request_op, op);
}

OP_WAIT_HANDLE(nif_requester_request_op_wait, requester_request_op, incoming_transfer)

/* ---- incoming transfer ---- */

META(nif_incoming_transfer_meta, incoming_transfer)

/* incoming_transfer_read(T, Max) -> {ok, Binary} | eof | again | {error, _} */
NIF(nif_incoming_transfer_read) {
    struct handle *h = handle_arg(env, argv[0], K_incoming_transfer);
    size_t cap = 0;
    ErlNifBinary buf;
    size_t n = 0;
    if (!h || !get_size(env, argv[1], &cap))
        return enif_make_badarg(env);
    if (!enif_alloc_binary(cap, &buf))
        return enif_raise_exception(env, A_enomem);
    if (!lock_live(h)) {
        enif_release_binary(&buf);
        return closed(env);
    }
    int rc = weida_incoming_transfer_read(h->ptr, buf.data, buf.size, 0, &n);
    unlock(h);
    if (rc < 0 || n == 0) {
        enif_release_binary(&buf);
        return rc < 0 ? fail(env, rc) : A_eof;
    }
    if (n < buf.size && !enif_realloc_binary(&buf, n)) {
        enif_release_binary(&buf);
        return enif_raise_exception(env, A_enomem);
    }
    return ok_tuple(env, enif_make_binary(env, &buf));
}

/* incoming_transfer_collect(T, Max): consumes T. */
NIF(nif_incoming_transfer_collect) {
    struct handle *h = handle_arg(env, argv[0], K_incoming_transfer);
    ErlNifUInt64 max = 0;
    weida_incoming_transfer_collect_op *op = NULL;
    if (!h || !enif_get_uint64(env, argv[1], &max))
        return enif_make_badarg(env);
    weida_incoming_transfer *t = take_ptr(env, h);
    if (!t)
        return closed(env);
    int rc = weida_incoming_transfer_collect(t, max, &op);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_incoming_transfer_collect_op, op);
}

NIF(nif_incoming_transfer_collect_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_incoming_transfer_collect_op);
    weida_msg *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_incoming_transfer_collect_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return msg_value(env, out);
}

/* ---- outgoing transfer and delivery ---- */

/* outgoing_transfer_write(T, Data) -> {ok, Count} | again | {error, _} */
NIF(nif_outgoing_transfer_write) {
    struct handle *h = handle_arg(env, argv[0], K_outgoing_transfer);
    ErlNifBinary data;
    size_t n = 0;
    if (!h || !get_bytes(env, argv[1], &data))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_outgoing_transfer_write(h->ptr, data.data, data.size, 0, &n);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, enif_make_uint64(env, n));
}

CONSUME1(nif_outgoing_transfer_finish, outgoing_transfer, weida_outgoing_transfer_finish, delivery)
CONSUME1(nif_delivery_delivered, delivery, weida_delivery_delivered, delivery_delivered_op)
OP_WAIT0(nif_delivery_delivered_op_wait, delivery_delivered_op)

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"runtime_owned", 1, nif_runtime_owned, 0},
    {"runtime_listener", 1, nif_runtime_listener, 0},
    {"runtime_requester", 2, nif_runtime_requester, 0},
    {"runtime_shutdown", 1, nif_runtime_shutdown, 0},
    {"runtime_shutdown_op_wait", 1, nif_runtime_shutdown_op_wait, 0},
    {"trust_new", 0, nif_trust_new, 0},
    {"trust_add_pin", 2, nif_trust_add_pin, 0},
    {"trust_add_anchor", 2, nif_trust_add_anchor, 0},
    {"trust_add_anchor_file", 2, nif_trust_add_anchor_file, 0},
    {"identity_generate", 0, nif_identity_generate, 0},
    {"identity_generate_for", 1, nif_identity_generate_for, 0},
    {"identity_from_pem", 2, nif_identity_from_pem, 0},
    {"identity_from_pem_file", 1, nif_identity_from_pem_file, 0},
    {"identity_from_pem_files", 2, nif_identity_from_pem_files, 0},
    {"identity_certificate_pem", 1, nif_identity_certificate_pem, 0},
    {"identity_to_pem", 1, nif_identity_to_pem, 0},
    {"identity_fingerprint", 1, nif_identity_fingerprint, 0},
    {"client_tls_new", 1, nif_client_tls_new, 0},
    {"server_tls_new", 1, nif_server_tls_new, 0},
    {"client_tls_set_identity", 2, nif_client_tls_set_identity, 0},
    {"server_tls_require_client", 2, nif_server_tls_require_client, 0},
    {"server_tls_require_any_key", 1, nif_server_tls_require_any_key, 0},
    {"listener_bind_quic", 3, nif_listener_bind_quic, 0},
    {"listener_bind_quic_op_wait", 1, nif_listener_bind_quic_op_wait, 0},
    {"listener_bind_inproc", 2, nif_listener_bind_inproc, 0},
    {"listener_replier", 2, nif_listener_replier, 0},
    {"binding_local_addr", 1, nif_binding_local_addr, 0},
    {"local_binding_bus", 1, nif_local_binding_bus, 0},
    {"replier_path", 1, nif_replier_path, 0},
    {"replier_accept", 1, nif_replier_accept, 0},
    {"incoming_request_meta", 1, nif_incoming_request_meta, 0},
    {"incoming_request_take_body", 1, nif_incoming_request_take_body, 0},
    {"incoming_request_reply", 2, nif_incoming_request_reply, 0},
    {"incoming_request_reply_op_wait", 1, nif_incoming_request_reply_op_wait, 0},
    {"requester_connect", 2, nif_requester_connect, 0},
    {"requester_connect_op_wait", 1, nif_requester_connect_op_wait, 0},
    {"requester_request", 2, nif_requester_request, 0},
    {"requester_request_op_wait", 1, nif_requester_request_op_wait, 0},
    {"incoming_transfer_meta", 1, nif_incoming_transfer_meta, 0},
    {"incoming_transfer_read", 2, nif_incoming_transfer_read, 0},
    {"incoming_transfer_collect", 2, nif_incoming_transfer_collect, 0},
    {"incoming_transfer_collect_op_wait", 1, nif_incoming_transfer_collect_op_wait, 0},
    {"outgoing_transfer_write", 2, nif_outgoing_transfer_write, 0},
    {"outgoing_transfer_finish", 1, nif_outgoing_transfer_finish, 0},
    {"delivery_delivered", 1, nif_delivery_delivered, 0},
    {"delivery_delivered_op_wait", 1, nif_delivery_delivered_op_wait, 0},
};

SHARED_INIT(weida_nif, nif_funcs)
