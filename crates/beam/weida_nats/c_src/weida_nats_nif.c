/*
 * The NIF over libweida_nats (docs/libraries/nats-beam.md): one function per
 * weida_nats.h function the package maps, named like it without the
 * `weida_nats_` prefix, after the functions every NIF of crates/beam has
 * (SHARED_FUNCS).
 *
 * It includes weida_nats_dyn.h, the loader stub, in place of weida_nats.h
 * and links no weida library: the load callback opens the libweida_nats (or
 * the libweida_full of weida_native_full) that weida_core's loader rule
 * named (crates/beam/shared/README.md, "The loader rule").
 *
 * No call blocks a scheduler: every try and op wait passes timeout_ms = 0,
 * one that would block returns the atom `again`, and weida_core waits for
 * the handle's readiness descriptor in a `receive`. Any other failure
 * returns {error, Map} with the thread-local record (R9) read in the same
 * call: `code`, `message`, and where the library recorded them `condition`,
 * `max` and `os_code`, for the module weida_nats to classify (its kind, the
 * Python package's class).
 *
 * A value the package only reads (a message with its header block, the
 * replies of a scatter-gather, the server's INFO, a state, a refusal) is
 * copied into a term in the same call and dropped. A value the caller builds
 * (the connection options with their credential form, the TLS terms, a
 * header block to publish) arrives as a term the module weida_nats checked
 * and normalized, is built by the call that needs it and dropped there.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first.
 */
#include "glue.h"

#include <string.h>

/* ---- errors ---- */

/* docs/c/README.md R9, as snake_case atoms; the ABI's own five are shared. */
const struct code_name GLUE_CODES[] = {
    {WEIDA_NATS_EIO, "io"},
    {WEIDA_NATS_ERUNTIME, "runtime"},
    {WEIDA_NATS_EDECODE, "decode"},
    {WEIDA_NATS_EENCODE, "encode"},
    {WEIDA_NATS_EPROTOCOL, "protocol"},
    {WEIDA_NATS_ESERVER, "server"},
    {WEIDA_NATS_EAUTHENTICATION_REQUIRED, "authentication_required"},
    {WEIDA_NATS_ENONCE_MISSING, "nonce_missing"},
    {WEIDA_NATS_ESIGNATURE, "signature"},
    {WEIDA_NATS_ETLS_REQUIRED, "tls_required"},
    {WEIDA_NATS_ETLS_UNSUPPORTED, "tls_unsupported"},
    {WEIDA_NATS_ETLS, "tls"},
    {WEIDA_NATS_EPAYLOAD_TOO_LARGE, "payload_too_large"},
    {WEIDA_NATS_ECONTROL_LINE_TOO_LONG, "control_line_too_long"},
    {WEIDA_NATS_EHEADERS_UNSUPPORTED, "headers_unsupported"},
    {WEIDA_NATS_ENO_RESPONDERS, "no_responders"},
    {WEIDA_NATS_EREQUEST_TIMEOUT, "request_timeout"},
    {WEIDA_NATS_ESTALE_CONNECTION, "stale_connection"},
    {WEIDA_NATS_EHANDSHAKE_TIMEOUT, "handshake_timeout"},
    {WEIDA_NATS_EWRITE_TIMEOUT, "write_timeout"},
    {WEIDA_NATS_ECONNECTION_GONE, "connection_gone"},
    {WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS, "too_many_subscriptions"},
    {WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS, "too_many_pending_requests"},
    {WEIDA_NATS_EINVALID_SUBJECT, "invalid_subject"},
    {WEIDA_NATS_ECONFIGURATION, "configuration"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes and reads, made at load. */
#define ATOMS(X) \
    X(condition) X(max) X(os_code) X(subject) X(sid) X(reply_to) X(payload) X(headers) \
    X(status) X(description) X(is_no_responders) X(server_id) X(server_name) X(version) \
    X(proto) X(host) X(port) X(max_payload) X(auth_required) X(tls_required) \
    X(tls_available) X(tls_verify) X(nonce) X(connect_urls) X(lame_duck) X(name) X(why) \
    X(is_usable) X(connected) X(closed) X(failed) X(kind) X(reason) \
    X(permission_violation) X(invalid_subject) X(subscription_limit) X(unknown) X(token) \
    X(user_password) X(jwt) X(nkey)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    const char *condition = weida_nats_last_error_condition();
    if (condition)
        put(env, map, AT_condition, text0_out(env, condition));
    int64_t max = weida_nats_last_error_max();
    if (max >= 0)
        put(env, map, AT_max, enif_make_int64(env, max));
    int os = weida_nats_last_error_os_code();
    if (os != 0)
        put(env, map, AT_os_code, enif_make_int(env, os));
}

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    return true;
}

/* ---- values out ---- */

/* A string the C ABI always has, as a binary: empty for NULL. */
static ERL_NIF_TERM octets_out(ErlNifEnv *env, const char *s, size_t len) {
    return binary_out(env, (const uint8_t *)s, s ? len : 0);
}

/* Copies a message into a map and drops it: true with the map in *out, or
 * false with the failure in *out. #{subject, sid, reply_to (undefined for
 * none), payload, headers ([{Name, Value}] in order, undefined without a
 * block), status and description (undefined for none), is_no_responders}.
 * The subject and the reply subject are the exact octets. */
static bool message_value(ErlNifEnv *env, weida_nats_message *m, ERL_NIF_TERM *out) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    uint64_t sid = 0;
    int rc = weida_nats_message_sid(m, &sid);
    if (rc < 0) {
        *out = fail(env, rc);
        weida_nats_message_drop(m);
        return false;
    }
    put(env, &map, AT_sid, enif_make_uint64(env, sid));
    const char *s = weida_nats_message_subject(m, &len);
    put(env, &map, AT_subject, octets_out(env, s, len));
    s = weida_nats_message_reply_to(m, &len);
    put(env, &map, AT_reply_to, text_out(env, s, len));
    const uint8_t *p = weida_nats_message_payload(m, &len);
    put(env, &map, AT_payload, binary_out(env, p, len));
    weida_nats_header_block *block = NULL;
    rc = weida_nats_message_headers(m, &block);
    if (rc < 0) {
        *out = fail(env, rc);
        weida_nats_message_drop(m);
        return false;
    }
    ERL_NIF_TERM headers = A_undefined, description = A_undefined;
    if (rc == 1) {
        headers = enif_make_list(env, 0);
        for (size_t i = weida_nats_header_block_len(block); i-- > 0;) {
            size_t nlen = 0, vlen = 0;
            const char *n = weida_nats_header_block_name_at(block, i, &nlen);
            const char *v = weida_nats_header_block_value_at(block, i, &vlen);
            ERL_NIF_TERM pair = enif_make_tuple2(env, octets_out(env, n, nlen), octets_out(env, v, vlen));
            headers = enif_make_list_cell(env, pair, headers);
        }
        s = weida_nats_header_block_description(block, &len);
        description = text_out(env, s, len);
        weida_nats_header_block_drop(block);
    }
    put(env, &map, AT_headers, headers);
    put(env, &map, AT_description, description);
    int status = weida_nats_message_status(m);
    put(env, &map, AT_status, status < 0 ? A_undefined : enif_make_int(env, status));
    put(env, &map, AT_is_no_responders, bool_out(weida_nats_message_is_no_responders(m) == 1));
    weida_nats_message_drop(m);
    *out = map;
    return true;
}

/* Copies the replies of a scatter-gather into a list of message maps, in
 * the order they arrived, and drops the list: true with the list in *out,
 * or false with the failure. */
static bool replies_value(ErlNifEnv *env, weida_nats_replies *r, ERL_NIF_TERM *out) {
    size_t n = weida_nats_replies_len(r);
    ERL_NIF_TERM list = enif_make_list(env, 0);
    bool ok = true;
    for (size_t i = n; ok && i-- > 0;) {
        weida_nats_message *m = NULL;
        int rc = weida_nats_replies_at(r, i, &m);
        if (rc < 0) {
            list = fail(env, rc);
            ok = false;
            break;
        }
        ERL_NIF_TERM value;
        ok = message_value(env, m, &value);
        list = ok ? enif_make_list_cell(env, value, list) : value;
    }
    weida_nats_replies_drop(r);
    *out = list;
    return ok;
}

/* Copies the server's INFO into a map and drops it. */
static ERL_NIF_TERM info_value(ErlNifEnv *env, weida_nats_info *i) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_nats_info_server_id(i, &len);
    put(env, &map, AT_server_id, text_out(env, s, len));
    s = weida_nats_info_server_name(i, &len);
    put(env, &map, AT_server_name, text_out(env, s, len));
    s = weida_nats_info_version(i, &len);
    put(env, &map, AT_version, text_out(env, s, len));
    s = weida_nats_info_host(i, &len);
    put(env, &map, AT_host, text_out(env, s, len));
    s = weida_nats_info_nonce(i, &len);
    put(env, &map, AT_nonce, text_out(env, s, len));
    put(env, &map, AT_proto, enif_make_uint64(env, weida_nats_info_proto(i)));
    uint64_t port = 0;
    int present = weida_nats_info_port(i, &port);
    put(env, &map, AT_port, optional_out(present, enif_make_uint64(env, port)));
    put(env, &map, AT_max_payload, enif_make_uint64(env, weida_nats_info_max_payload(i)));
    put(env, &map, AT_headers, bool_out(weida_nats_info_headers(i) == 1));
    put(env, &map, AT_auth_required, bool_out(weida_nats_info_auth_required(i) == 1));
    put(env, &map, AT_tls_required, bool_out(weida_nats_info_tls_required(i) == 1));
    put(env, &map, AT_tls_available, bool_out(weida_nats_info_tls_available(i) == 1));
    put(env, &map, AT_tls_verify, bool_out(weida_nats_info_tls_verify(i) == 1));
    put(env, &map, AT_lame_duck, bool_out(weida_nats_info_lame_duck(i) == 1));
    ERL_NIF_TERM urls = enif_make_list(env, 0);
    for (size_t k = weida_nats_info_connect_url_count(i); k-- > 0;) {
        s = weida_nats_info_connect_url_at(i, k, &len);
        urls = enif_make_list_cell(env, octets_out(env, s, len), urls);
    }
    put(env, &map, AT_connect_urls, urls);
    weida_nats_info_drop(i);
    return map;
}

/* Copies a state into #{name => connected | closed | failed, why =>
 * Text | undefined, is_usable => Boolean} and drops it. */
static ERL_NIF_TERM state_value(ErlNifEnv *env, weida_nats_state *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    int kind = weida_nats_state_kind(s);
    ERL_NIF_TERM name;
    switch (kind) {
    case WEIDA_NATS_STATE_CONNECTED:
        name = AT_connected;
        break;
    case WEIDA_NATS_STATE_CLOSED:
        name = AT_closed;
        break;
    case WEIDA_NATS_STATE_FAILED:
        name = AT_failed;
        break;
    default:
        name = enif_make_int(env, kind);
    }
    put(env, &map, AT_name, name);
    const char *why = weida_nats_state_message(s, &len);
    put(env, &map, AT_why, text_out(env, why, len));
    put(env, &map, AT_is_usable, bool_out(kind == WEIDA_NATS_STATE_CONNECTED));
    weida_nats_state_drop(s);
    return map;
}

/* Copies a refusal into #{kind, subject (undefined where the sentence names
 * none), reason} and drops it; a kind this package does not know is
 * `unknown` (RefusalKind is non-exhaustive). */
static ERL_NIF_TERM refusal_value(ErlNifEnv *env, weida_nats_refusal *r) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    ERL_NIF_TERM kind;
    switch (weida_nats_refusal_kind(r)) {
    case WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION:
        kind = AT_permission_violation;
        break;
    case WEIDA_NATS_REFUSAL_INVALID_SUBJECT:
        kind = AT_invalid_subject;
        break;
    case WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT:
        kind = AT_subscription_limit;
        break;
    default:
        kind = AT_unknown;
    }
    put(env, &map, AT_kind, kind);
    const char *s = weida_nats_refusal_subject(r, &len);
    put(env, &map, AT_subject, text_out(env, s, len));
    s = weida_nats_refusal_reason(r, &len);
    put(env, &map, AT_reason, octets_out(env, s, len));
    weida_nats_refusal_drop(r);
    return map;
}

/* ---- values in: terms the module weida_nats checked and normalized ---- */

/* The credential form: none, nkey, {token, T}, {user_password, U, P} or
 * {jwt, Jwt, SignsTheNonce}. One setter replaces the one before. */
static int set_credentials(ErlNifEnv *env, ERL_NIF_TERM t, const weida_nats_connection_options *o) {
    const ERL_NIF_TERM *e;
    int n = 0, rc = OPTIONS_BADARG;
    char *a = NULL, *b = NULL;
    if (enif_is_identical(t, A_none))
        return option_rc(weida_nats_connection_options_set_credentials_none(o));
    if (enif_is_identical(t, AT_nkey))
        return option_rc(weida_nats_connection_options_set_credentials_nkey(o));
    if (!enif_get_tuple(env, t, &n, &e) || n < 2 || !get_text(env, e[1], &a))
        return OPTIONS_BADARG;
    if (n == 2 && enif_is_identical(e[0], AT_token)) {
        rc = option_rc(weida_nats_connection_options_set_credentials_token(o, a));
    } else if (n == 3 && enif_is_identical(e[0], AT_user_password)) {
        if (get_text(env, e[2], &b))
            rc = option_rc(weida_nats_connection_options_set_credentials_user_password(o, a, b));
    } else if (n == 3 && enif_is_identical(e[0], AT_jwt)) {
        int signs = 0;
        if (get_bool(env, e[2], &signs))
            rc = option_rc(weida_nats_connection_options_set_credentials_jwt(o, a, signs));
    }
    enif_free(a);
    if (b)
        enif_free(b);
    return rc;
}

#define OPTION_CREDENTIALS(setter, ...) rc = set_credentials(env, v_, target);

#define CONNECTION_OPTIONS(X) \
    X(TEXT, name, weida_nats_connection_options_set_name) \
    X(BOOL, verbose, weida_nats_connection_options_set_verbose) \
    X(BOOL, pedantic, weida_nats_connection_options_set_pedantic) \
    X(BOOL, headers, weida_nats_connection_options_set_headers) \
    X(BOOL, no_responders, weida_nats_connection_options_set_no_responders) \
    X(BOOL, echo, weida_nats_connection_options_set_echo) \
    X(BOOL, require_tls, weida_nats_connection_options_set_require_tls) \
    X(TEXT, tls_server_name, weida_nats_connection_options_set_tls_server_name) \
    X(U64, ping_interval_ms, weida_nats_connection_options_set_ping_interval_ms) \
    X(U32, max_pings_out, weida_nats_connection_options_set_max_pings_out) \
    X(TEXT, inbox_prefix, weida_nats_connection_options_set_inbox_prefix) \
    X(U64, max_subscriptions, weida_nats_connection_options_set_max_subscriptions) \
    X(U64, max_pending_requests, weida_nats_connection_options_set_max_pending_requests) \
    X(U64, subscription_queue, weida_nats_connection_options_set_subscription_queue) \
    X(U64, max_queued_bytes, weida_nats_connection_options_set_max_queued_bytes) \
    X(U64, outgoing_queue, weida_nats_connection_options_set_outgoing_queue) \
    X(U64, refusal_queue, weida_nats_connection_options_set_refusal_queue) \
    X(U32, max_connect_urls, weida_nats_connection_options_set_max_connect_urls) \
    X(U32, max_header_entries, weida_nats_connection_options_set_max_header_entries) \
    X(U64, max_control_line, weida_nats_connection_options_set_max_control_line) \
    X(U64, max_inbound_control_line, weida_nats_connection_options_set_max_inbound_control_line) \
    X(U64, max_info_line, weida_nats_connection_options_set_max_info_line) \
    X(U64, max_inbound_payload, weida_nats_connection_options_set_max_inbound_payload) \
    X(U64, handshake_timeout_ms, weida_nats_connection_options_set_handshake_timeout_ms) \
    X(U64, write_timeout_ms, weida_nats_connection_options_set_write_timeout_ms) \
    X(U64, max_resolved_addresses, weida_nats_connection_options_set_max_resolved_addresses) \
    X(CREDENTIALS, credentials, -)
APPLY_OPTIONS(apply_options, weida_nats_connection_options, CONNECTION_OPTIONS)

/* Each builder returns 0 with *out set, OPTIONS_BADARG for a term of the
 * wrong shape, or the negative status of the library call that refused,
 * whose record is this thread's; *out is NULL then. */

/* The connection options of `map` (the CONNECTION_OPTIONS keys), validated
 * by the library (weida_nats_connection_options_validate), so a refusal
 * comes before anything is dialled. */
static int build_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_nats_connection_options **out) {
    weida_nats_connection_options *o = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_nats_connection_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_options(env, map, o);
    if (rc == 0)
        rc = option_rc(weida_nats_connection_options_validate(o));
    if (rc != 0) {
        weida_nats_connection_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* A block to publish: {[{Name, Value}], Status (negative for none),
 * Description | undefined}, the pairs in order. */
static int build_headers(ErlNifEnv *env, ERL_NIF_TERM t, weida_nats_headers **out) {
    const ERL_NIF_TERM *e;
    int n = 0;
    int64_t status = -1;
    char *description = NULL;
    weida_nats_headers *h = NULL;
    *out = NULL;
    if (!enif_get_tuple(env, t, &n, &e) || n != 3 || !enif_is_list(env, e[0]) ||
        !get_i64(env, e[1], &status) || !get_optional_text(env, e[2], &description))
        return OPTIONS_BADARG;
    int rc = weida_nats_headers_new(&h);
    if (rc < 0) {
        if (description)
            enif_free(description);
        return rc;
    }
    rc = 0;
    ERL_NIF_TERM head, list = e[0];
    while (rc == 0 && enif_get_list_cell(env, list, &head, &list)) {
        const ERL_NIF_TERM *pair;
        int arity = 0;
        char *name = NULL, *value = NULL;
        if (enif_get_tuple(env, head, &arity, &pair) && arity == 2 && get_text(env, pair[0], &name) &&
            get_text(env, pair[1], &value))
            rc = option_rc(weida_nats_headers_push(h, name, value));
        else
            rc = OPTIONS_BADARG;
        if (name)
            enif_free(name);
        if (value)
            enif_free(value);
    }
    if (rc == 0 && status >= 0)
        rc = option_rc(weida_nats_headers_set_status(h, status));
    if (rc == 0 && description)
        rc = option_rc(weida_nats_headers_set_description(h, description));
    if (description)
        enif_free(description);
    if (rc != 0) {
        weida_nats_headers_drop(h);
        return rc;
    }
    *out = h;
    return 0;
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : fail(env, rc);
}

/* ---- the library and its constants ---- */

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

/* ---- the context ---- */

NIF(nif_context_owned) {
    uint64_t threads = 0;
    weida_nats_context *out = NULL;
    if (!get_u64(env, argv[0], &threads))
        return enif_make_badarg(env);
    int rc = weida_nats_context_owned(threads, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_context, out);
}

/* ---- the nonce queue ---- */

NIF(nif_nonce_queue_new) {
    uint64_t bound = 0;
    weida_nats_nonce_queue *out = NULL;
    if (!get_u64(env, argv[0], &bound))
        return enif_make_badarg(env);
    int rc = weida_nats_nonce_queue_new(bound, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_nonce_queue, out);
}

/* nonce_queue_recv(Q) -> {ok, Request} | again | {error, _} */
NIF(nif_nonce_queue_recv) {
    struct handle *h = handle_arg(env, argv[0], K_nonce_queue);
    weida_nats_nonce_request *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_nonce_queue_recv(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_nonce_request, out);
}

/* nonce_request_nonce(R) -> Bytes: the nonce exactly as INFO carried it. */
NIF(nif_nonce_request_nonce) {
    struct handle *h = handle_arg(env, argv[0], K_nonce_request);
    size_t len = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    const char *nonce = weida_nats_nonce_request_nonce(h->ptr, &len);
    ERL_NIF_TERM v = octets_out(env, nonce, len);
    unlock(h);
    return v;
}

/* nonce_request_answer(R, Signature, PublicKey | undefined) -> ok | {error, _} */
NIF(nif_nonce_request_answer) {
    struct handle *h = handle_arg(env, argv[0], K_nonce_request);
    char *signature = NULL, *key = NULL;
    if (!h || !get_optional_text(env, argv[2], &key))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &signature)) {
        if (key)
            enif_free(key);
        return enif_make_badarg(env);
    }
    int rc = -ABI_ECLOSED;
    bool live = lock_live(h);
    if (live) {
        rc = weida_nats_nonce_request_answer(h->ptr, signature, key);
        unlock(h);
    }
    enif_free(signature);
    if (key)
        enif_free(key);
    if (!live)
        return closed(env);
    return rc < 0 ? fail(env, rc) : A_ok;
}

ACT1(nif_nonce_request_refuse, nonce_request, weida_nats_nonce_request_refuse)

/* ---- connecting ---- */

/* connection_connect(Ctx, Host, Port, Options, Tls | undefined, Queue |
 * undefined) -> {ok, Op}: weida_nats_connection_connect, or _connect_tls
 * with TLS terms. The options are validated first. */
NIF(nif_connection_connect) {
    struct handle *hs[2] = {handle_arg(env, argv[0], K_context), NULL};
    unsigned int port = 0;
    char *host = NULL;
    if (!hs[0] || !enif_get_uint(env, argv[2], &port) || port > UINT16_MAX)
        return enif_make_badarg(env);
    if (!enif_is_identical(argv[5], A_undefined) && !(hs[1] = handle_arg(env, argv[5], K_nonce_queue)))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &host))
        return enif_make_badarg(env);
    weida_nats_connection_options *o = NULL;
    int rc = build_options(env, argv[3], &o);
    if (rc != 0) {
        enif_free(host);
        return refused(env, rc);
    }
    weida_nats_tls_client *tls = NULL;
    if (!enif_is_identical(argv[4], A_undefined)) {
        rc = tls_client_build(env, argv[4], &tls);
        if (rc != 0) {
            enif_free(host);
            weida_nats_connection_options_drop(o);
            return refused(env, rc);
        }
    }
    ERL_NIF_TERM result;
    if (!lock_all(hs, 2)) {
        result = closed(env);
    } else {
        weida_nats_connection_connect_op *op = NULL;
        const weida_nats_nonce_queue *queue = hs[1] ? hs[1]->ptr : NULL;
        if (tls)
            rc = weida_nats_connection_connect_tls(hs[0]->ptr, host, (uint16_t)port, o, tls, queue, &op);
        else
            rc = weida_nats_connection_connect(hs[0]->ptr, host, (uint16_t)port, o, queue, &op);
        unlock_all(hs, 2);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_connection_connect_op, op);
    }
    enif_free(host);
    weida_nats_connection_options_drop(o);
    if (tls)
        weida_nats_tls_client_drop(tls);
    return result;
}

OP_WAIT_HANDLE(nif_connection_connect_op_wait, connection_connect_op, connection)

/* connection_options_validate(Options, Tls | undefined) -> ok | {error, _}:
 * the options built and validated as a connect does, and the TLS terms
 * built (their anchors read). */
NIF(nif_connection_options_validate) {
    weida_nats_connection_options *o = NULL;
    int rc = build_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    weida_nats_connection_options_drop(o);
    if (enif_is_identical(argv[1], A_undefined))
        return A_ok;
    weida_nats_tls_client *tls = NULL;
    rc = tls_client_build(env, argv[1], &tls);
    if (rc != 0)
        return refused(env, rc);
    weida_nats_tls_client_drop(tls);
    return A_ok;
}

/* connection_options_credentials_kind(Options) -> none | token |
 * user_password | jwt | nkey | {error, _}: the form the library holds. */
NIF(nif_connection_options_credentials_kind) {
    weida_nats_connection_options *o = NULL;
    int rc = build_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    int kind = weida_nats_connection_options_credentials_kind(o);
    ERL_NIF_TERM result;
    switch (kind) {
    case WEIDA_NATS_CREDENTIALS_NONE:
        result = A_none;
        break;
    case WEIDA_NATS_CREDENTIALS_TOKEN:
        result = AT_token;
        break;
    case WEIDA_NATS_CREDENTIALS_USER_PASSWORD:
        result = AT_user_password;
        break;
    case WEIDA_NATS_CREDENTIALS_JWT:
        result = AT_jwt;
        break;
    case WEIDA_NATS_CREDENTIALS_NKEY:
        result = AT_nkey;
        break;
    default:
        result = kind < 0 ? fail(env, kind) : enif_make_int(env, kind);
    }
    weida_nats_connection_options_drop(o);
    return result;
}

/* ---- the connection's getters ---- */

/* `<t>_<x>(H) -> {ok, Value}`: a snapshot handle, copied out and dropped. */
#define SNAPSHOT(name, t, x, type, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        type *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_nats_##t##_##x(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, value(env, out)); \
    }

SNAPSHOT(nif_connection_info, connection, info, weida_nats_info, info_value)
SNAPSHOT(nif_connection_state, connection, state, weida_nats_state, state_value)
FROM1(nif_connection_refusals, connection, weida_nats_connection_refusals, refusals)

/* `<t>_<x>(H) -> non_neg_integer()`: a uint64_t out-parameter. */
#define U64_GETTER(name, t, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        uint64_t out = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_nats_##t##_##x(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return enif_make_uint64(env, out); \
    }

U64_GETTER(nif_connection_max_payload, connection, max_payload)

/* `<t>_<x>(H) -> boolean()`: an int function answering 1 or 0. */
#define BOOL_GETTER(name, t, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_nats_##t##_##x(h->ptr); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return bool_out(rc == 1); \
    }

BOOL_GETTER(nif_connection_headers_supported, connection, headers_supported)
BOOL_GETTER(nif_connection_is_lame_duck, connection, is_lame_duck)

/* ---- the connection's operations ---- */

/* connection_publish(C, Subject, Payload) -> {ok, Op} */
NIF(nif_connection_publish) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    ErlNifBinary payload;
    char *subject = NULL;
    if (!h || !get_bytes(env, argv[2], &payload) || !get_text(env, argv[1], &subject))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(subject);
        return closed(env);
    }
    weida_nats_connection_publish_op *op = NULL;
    int rc = weida_nats_connection_publish(h->ptr, subject, payload.data, payload.size, &op);
    unlock(h);
    enif_free(subject);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_connection_publish_op, op);
}

/* connection_publish_with(C, Subject, ReplyTo | undefined, Block |
 * undefined, Payload) -> {ok, Op} */
NIF(nif_connection_publish_with) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    ErlNifBinary payload;
    char *subject = NULL, *reply_to = NULL;
    if (!h || !get_bytes(env, argv[4], &payload) || !get_optional_text(env, argv[2], &reply_to))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &subject)) {
        if (reply_to)
            enif_free(reply_to);
        return enif_make_badarg(env);
    }
    weida_nats_headers *block = NULL;
    int rc = 0;
    if (!enif_is_identical(argv[3], A_undefined))
        rc = build_headers(env, argv[3], &block);
    ERL_NIF_TERM result;
    if (rc != 0) {
        result = refused(env, rc);
    } else if (!lock_live(h)) {
        result = closed(env);
    } else {
        weida_nats_connection_publish_op *op = NULL;
        rc = weida_nats_connection_publish_with(h->ptr, subject, reply_to, block, payload.data,
                                                payload.size, &op);
        unlock(h);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_connection_publish_op, op);
    }
    enif_free(subject);
    if (reply_to)
        enif_free(reply_to);
    if (block)
        weida_nats_headers_drop(block);
    return result;
}

OP_WAIT0(nif_connection_publish_op_wait, connection_publish_op)

/* headers_len(Block) -> non_neg_integer(): the entries of the block built
 * from Block, as a publish builds it. */
NIF(nif_headers_len) {
    weida_nats_headers *block = NULL;
    int rc = build_headers(env, argv[0], &block);
    if (rc != 0)
        return refused(env, rc);
    uint64_t n = (uint64_t)weida_nats_headers_len(block);
    weida_nats_headers_drop(block);
    return enif_make_uint64(env, n);
}

FROM_TEXT(nif_connection_subscribe, connection, weida_nats_connection_subscribe, connection_subscribe_op)

/* connection_subscribe_with_queue_group(C, Subject, Group) -> {ok, Op} */
NIF(nif_connection_subscribe_with_queue_group) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    char *subject = NULL, *group = NULL;
    if (!h || !get_text(env, argv[1], &subject))
        return enif_make_badarg(env);
    if (!get_text(env, argv[2], &group)) {
        enif_free(subject);
        return enif_make_badarg(env);
    }
    ERL_NIF_TERM result;
    if (!lock_live(h)) {
        result = closed(env);
    } else {
        weida_nats_connection_subscribe_op *op = NULL;
        int rc = weida_nats_connection_subscribe_with_queue_group(h->ptr, subject, group, &op);
        unlock(h);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_connection_subscribe_op, op);
    }
    enif_free(subject);
    enif_free(group);
    return result;
}

OP_WAIT_HANDLE(nif_connection_subscribe_op_wait, connection_subscribe_op, subscription)

/* connection_request(C, Subject, Payload, WindowMs) -> {ok, Op} */
NIF(nif_connection_request) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    ErlNifBinary payload;
    uint64_t window = 0;
    char *subject = NULL;
    if (!h || !get_bytes(env, argv[2], &payload) || !get_u64(env, argv[3], &window) ||
        !get_text(env, argv[1], &subject))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(subject);
        return closed(env);
    }
    weida_nats_connection_request_op *op = NULL;
    int rc = weida_nats_connection_request(h->ptr, subject, payload.data, payload.size, window, &op);
    unlock(h);
    enif_free(subject);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_connection_request_op, op);
}

/* connection_request_op_wait(Op) -> {ok, Message} | again | {error, _} */
NIF(nif_connection_request_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_connection_request_op);
    weida_nats_message *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_connection_request_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM value;
    if (!message_value(env, out, &value))
        return value;
    return ok_tuple(env, value);
}

/* connection_request_many(C, Subject, Payload, WindowMs, MaxResponses) ->
 * {ok, Op} */
NIF(nif_connection_request_many) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    ErlNifBinary payload;
    uint64_t window = 0, most = 0;
    char *subject = NULL;
    if (!h || !get_bytes(env, argv[2], &payload) || !get_u64(env, argv[3], &window) ||
        !get_u64(env, argv[4], &most) || !get_text(env, argv[1], &subject))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(subject);
        return closed(env);
    }
    weida_nats_connection_request_many_op *op = NULL;
    int rc = weida_nats_connection_request_many(h->ptr, subject, payload.data, payload.size, window,
                                                most, &op);
    unlock(h);
    enif_free(subject);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_connection_request_many_op, op);
}

/* connection_request_many_op_wait(Op) -> {ok, [Message]} | again | {error, _} */
NIF(nif_connection_request_many_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_connection_request_many_op);
    weida_nats_replies *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_connection_request_many_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM value;
    if (!replies_value(env, out, &value))
        return value;
    return ok_tuple(env, value);
}

FROM1(nif_connection_flush, connection, weida_nats_connection_flush, connection_flush_op)
OP_WAIT0(nif_connection_flush_op_wait, connection_flush_op)
FROM1(nif_connection_close, connection, weida_nats_connection_close, connection_close_op)
OP_WAIT0(nif_connection_close_op_wait, connection_close_op)
FROM1(nif_connection_lame_duck_notice, connection, weida_nats_connection_lame_duck_notice,
      connection_lame_duck_notice_op)
FROM1(nif_connection_closed, connection, weida_nats_connection_closed, connection_closed_op)

/* connection_lame_duck_notice_op_wait(Op) -> {ok, Boolean} | again |
 * {error, _}: true for the notice, false when the connection ended first. */
NIF(nif_connection_lame_duck_notice_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_connection_lame_duck_notice_op);
    int notified = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_connection_lame_duck_notice_op_wait(h->ptr, 0, &notified);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, bool_out(notified == 1));
}

/* connection_closed_op_wait(Op) -> {ok, State} | again | {error, _} */
NIF(nif_connection_closed_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_connection_closed_op);
    weida_nats_state *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_connection_closed_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, state_value(env, out));
}

/* ---- subscriptions ---- */

/* subscription_next(S) -> {ok, Message} | eof | again | {error, _}: eof
 * once the subscription has ended and every message was taken. */
NIF(nif_subscription_next) {
    struct handle *h = handle_arg(env, argv[0], K_subscription);
    weida_nats_message *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_subscription_next(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (!out)
        return A_eof;
    ERL_NIF_TERM value;
    if (!message_value(env, out, &value))
        return value;
    return ok_tuple(env, value);
}

/* subscription_unsubscribe(S) -> ok | again | {error, _} */
NIF(nif_subscription_unsubscribe) {
    struct handle *h = handle_arg(env, argv[0], K_subscription);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_subscription_unsubscribe(h->ptr, 0);
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

/* subscription_unsubscribe_after(S, MaxMsgs) -> ok | again | {error, _} */
NIF(nif_subscription_unsubscribe_after) {
    struct handle *h = handle_arg(env, argv[0], K_subscription);
    uint64_t most = 0;
    if (!h || !get_u64(env, argv[1], &most))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_subscription_unsubscribe_after(h->ptr, most, 0);
    unlock(h);
    return rc < 0 ? fail(env, rc) : A_ok;
}

U64_GETTER(nif_subscription_sid, subscription, sid)
U64_GETTER(nif_subscription_dropped, subscription, dropped)

/* subscription_subject(S) -> Bytes: the subject or pattern asked for. */
NIF(nif_subscription_subject) {
    struct handle *h = handle_arg(env, argv[0], K_subscription);
    size_t len = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    const char *s = weida_nats_subscription_subject(h->ptr, &len);
    ERL_NIF_TERM v = octets_out(env, s, len);
    unlock(h);
    return v;
}

TEXT_GETTER(nif_subscription_queue_group, subscription, queue_group)

/* subscription_refusal(S) -> {ok, Refusal} | none | {error, _} */
NIF(nif_subscription_refusal) {
    struct handle *h = handle_arg(env, argv[0], K_subscription);
    weida_nats_refusal *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_subscription_refusal(h->ptr, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (rc == 0)
        return A_none;
    return ok_tuple(env, refusal_value(env, out));
}

/* ---- refusals ---- */

/* refusals_next(R) -> {ok, Refusal} | eof | again | {error, _}: eof once
 * the connection has ended and every refusal was taken. */
NIF(nif_refusals_next) {
    struct handle *h = handle_arg(env, argv[0], K_refusals);
    weida_nats_refusal *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_nats_refusals_next(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (!out)
        return A_eof;
    return ok_tuple(env, refusal_value(env, out));
}

U64_GETTER(nif_refusals_lost, refusals, lost)

/* ---- subjects ---- */

NIF(nif_subject_matches) {
    char *pattern = NULL, *subject = NULL;
    if (!get_text(env, argv[0], &pattern))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &subject)) {
        enif_free(pattern);
        return enif_make_badarg(env);
    }
    int rc = weida_nats_subject_matches(pattern, subject);
    enif_free(pattern);
    enif_free(subject);
    return rc < 0 ? fail(env, rc) : bool_out(rc == 1);
}

/* `<f>(Text) -> ok | {error, _}`: the rule Text breaks. */
#define SUBJECT_CHECK(name, f) \
    NIF(name) { \
        char *t = NULL; \
        if (!get_text(env, argv[0], &t)) \
            return enif_make_badarg(env); \
        int rc = f(t); \
        enif_free(t); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

SUBJECT_CHECK(nif_check_publish_subject, weida_nats_check_publish_subject)
SUBJECT_CHECK(nif_check_subscribe_subject, weida_nats_check_subscribe_subject)
SUBJECT_CHECK(nif_check_queue_group, weida_nats_check_queue_group)

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"context_owned", 1, nif_context_owned, 0},
    {"nonce_queue_new", 1, nif_nonce_queue_new, 0},
    {"nonce_queue_recv", 1, nif_nonce_queue_recv, 0},
    {"nonce_request_nonce", 1, nif_nonce_request_nonce, 0},
    {"nonce_request_answer", 3, nif_nonce_request_answer, 0},
    {"nonce_request_refuse", 1, nif_nonce_request_refuse, 0},
    {"connection_connect", 6, nif_connection_connect, 0},
    {"connection_connect_op_wait", 1, nif_connection_connect_op_wait, 0},
    {"connection_options_validate", 2, nif_connection_options_validate, 0},
    {"connection_options_credentials_kind", 1, nif_connection_options_credentials_kind, 0},
    {"connection_info", 1, nif_connection_info, 0},
    {"connection_state", 1, nif_connection_state, 0},
    {"connection_refusals", 1, nif_connection_refusals, 0},
    {"connection_max_payload", 1, nif_connection_max_payload, 0},
    {"connection_headers_supported", 1, nif_connection_headers_supported, 0},
    {"connection_is_lame_duck", 1, nif_connection_is_lame_duck, 0},
    {"connection_publish", 3, nif_connection_publish, 0},
    {"connection_publish_with", 5, nif_connection_publish_with, 0},
    {"connection_publish_op_wait", 1, nif_connection_publish_op_wait, 0},
    {"headers_len", 1, nif_headers_len, 0},
    {"connection_subscribe", 2, nif_connection_subscribe, 0},
    {"connection_subscribe_with_queue_group", 3, nif_connection_subscribe_with_queue_group, 0},
    {"connection_subscribe_op_wait", 1, nif_connection_subscribe_op_wait, 0},
    {"connection_request", 4, nif_connection_request, 0},
    {"connection_request_op_wait", 1, nif_connection_request_op_wait, 0},
    {"connection_request_many", 5, nif_connection_request_many, 0},
    {"connection_request_many_op_wait", 1, nif_connection_request_many_op_wait, 0},
    {"connection_flush", 1, nif_connection_flush, 0},
    {"connection_flush_op_wait", 1, nif_connection_flush_op_wait, 0},
    {"connection_close", 1, nif_connection_close, 0},
    {"connection_close_op_wait", 1, nif_connection_close_op_wait, 0},
    {"connection_lame_duck_notice", 1, nif_connection_lame_duck_notice, 0},
    {"connection_lame_duck_notice_op_wait", 1, nif_connection_lame_duck_notice_op_wait, 0},
    {"connection_closed", 1, nif_connection_closed, 0},
    {"connection_closed_op_wait", 1, nif_connection_closed_op_wait, 0},
    {"subscription_next", 1, nif_subscription_next, 0},
    {"subscription_unsubscribe", 1, nif_subscription_unsubscribe, 0},
    {"subscription_unsubscribe_after", 2, nif_subscription_unsubscribe_after, 0},
    {"subscription_sid", 1, nif_subscription_sid, 0},
    {"subscription_subject", 1, nif_subscription_subject, 0},
    {"subscription_queue_group", 1, nif_subscription_queue_group, 0},
    {"subscription_dropped", 1, nif_subscription_dropped, 0},
    {"subscription_refusal", 1, nif_subscription_refusal, 0},
    {"refusals_next", 1, nif_refusals_next, 0},
    {"refusals_lost", 1, nif_refusals_lost, 0},
    {"subject_matches", 2, nif_subject_matches, 0},
    {"check_publish_subject", 1, nif_check_publish_subject, 0},
    {"check_subscribe_subject", 1, nif_check_subscribe_subject, 0},
    {"check_queue_group", 1, nif_check_queue_group, 0},
};

SHARED_INIT(weida_nats_nif, nif_funcs)
