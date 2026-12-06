/*
 * The NIF over libweida_http (docs/libraries/http-beam.md): one function per
 * weida_http.h function the package maps, named like it without the
 * `weida_http_` prefix, after the functions every NIF of crates/beam has
 * (SHARED_FUNCS).
 *
 * It includes weida_http_dyn.h, the loader stub, in place of weida_http.h
 * and links no weida library: the load callback opens the libweida_http (or
 * the libweida_full of weida_native_full) that weida_core's loader rule
 * named (crates/beam/shared/README.md, "The loader rule").
 *
 * No call blocks a scheduler: every try and op wait passes timeout_ms = 0,
 * one that would block returns the atom `again`, and weida_core waits for
 * the handle's readiness descriptor in a `receive`. Any other failure
 * returns {error, Map} with the thread-local record (R9) read in the same
 * call: `code`, `message`, and `condition`, `os_code`, `reason` and `max`
 * for the module weida_http to classify (its kind, the Python package's
 * class).
 *
 * What the package only reads is copied into a term in the same call and
 * dropped: a chunk, a received field list, a parsed URL, a bound address,
 * and the heads of a response and of an exchange, whose body (and
 * responder) are taken in that call as handles of their own. A value the
 * caller builds (fields, limits, TLS terms, options) arrives as the term
 * the module weida_http checked and normalized, is built by the call that
 * needs it and dropped there.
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
    {WEIDA_HTTP_EIO, "io"},
    {WEIDA_HTTP_ERUNTIME, "runtime"},
    {WEIDA_HTTP_EDECODE, "decode"},
    {WEIDA_HTTP_EENCODE, "encode"},
    {WEIDA_HTTP_ETLS, "tls"},
    {WEIDA_HTTP_ETIMEOUT, "timeout"},
    {WEIDA_HTTP_EPROTOCOL, "protocol"},
    {WEIDA_HTTP_ERESET, "reset"},
    {WEIDA_HTTP_EGOING_AWAY, "going_away"},
    {WEIDA_HTTP_ECONNECTION_CLOSED, "connection_closed"},
    {WEIDA_HTTP_ETOO_LARGE, "too_large"},
    {WEIDA_HTTP_EUNSUPPORTED, "unsupported"},
    {WEIDA_HTTP_ECONFIGURATION, "configuration"},
    {WEIDA_HTTP_EINVALID_URL, "invalid_url"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes and reads, made at load. */
#define ATOMS(X) \
    X(condition) X(os_code) X(reason) X(max) X(status) X(version) X(headers) X(body) X(method) \
    X(scheme) X(authority) X(path) X(peer) X(responder) X(host) X(port) X(path_and_query) \
    X(http) X(https) X(identity) X(client_ca) X(client_auth)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)
static ERL_NIF_TERM AT_http11, AT_http2, AT_http3;

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    const char *condition = weida_http_last_error_condition();
    if (condition)
        put(env, map, AT_condition, text0_out(env, condition));
    int os = weida_http_last_error_os_code();
    if (os != 0)
        put(env, map, AT_os_code, enif_make_int(env, os));
    int reason = weida_http_last_error_reason();
    put(env, map, AT_reason, enif_make_int(env, reason));
    int64_t max = weida_http_last_error_max();
    if (max >= 0)
        put(env, map, AT_max, enif_make_int64(env, max));
}

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    AT_http11 = atom(env, "HTTP/1.1");
    AT_http2 = atom(env, "HTTP/2");
    AT_http3 = atom(env, "HTTP/3");
    return true;
}

/* ---- values out ---- */

/* 'HTTP/1.1', 'HTTP/2' or 'HTTP/3'; the number of a version this package
 * does not know. */
static ERL_NIF_TERM version_value(ErlNifEnv *env, int version) {
    switch (version) {
    case WEIDA_HTTP_VERSION_HTTP11:
        return AT_http11;
    case WEIDA_HTTP_VERSION_HTTP2:
        return AT_http2;
    case WEIDA_HTTP_VERSION_HTTP3:
        return AT_http3;
    default:
        return enif_make_int(env, version);
    }
}

static ERL_NIF_TERM scheme_value(ErlNifEnv *env, int scheme) {
    switch (scheme) {
    case WEIDA_HTTP_SCHEME_HTTP:
        return AT_http;
    case WEIDA_HTTP_SCHEME_HTTPS:
        return AT_https;
    default:
        return enif_make_int(env, scheme);
    }
}

/* A text getter's value, empty for NULL (a live handle always has one). */
static ERL_NIF_TERM text_value(ErlNifEnv *env, const char *s, size_t len) {
    return binary_out(env, (const uint8_t *)s, s ? len : 0);
}

/* Copies a received field list into [{Name, Value}] in order and drops it. */
static ERL_NIF_TERM field_list_value(ErlNifEnv *env, weida_http_field_list *l) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_http_field_list_len(l); i-- > 0;) {
        size_t name_len = 0, value_len = 0;
        const char *name = weida_http_field_list_name_at(l, i, &name_len);
        const uint8_t *value = weida_http_field_list_value_at(l, i, &value_len);
        ERL_NIF_TERM pair = enif_make_tuple2(env, text_value(env, name, name_len),
                                             binary_out(env, value, value ? value_len : 0));
        list = enif_make_list_cell(env, pair, list);
    }
    weida_http_field_list_drop(l);
    return list;
}

/* Copies a chunk into a binary and drops it. */
static ERL_NIF_TERM chunk_value(ErlNifEnv *env, weida_http_chunk *c) {
    size_t len = 0;
    const uint8_t *data = weida_http_chunk_data(c, &len);
    ERL_NIF_TERM v = binary_out(env, data, data ? len : 0);
    weida_http_chunk_drop(c);
    return v;
}

/* {ok, #{status, version, headers, body}}: the head copied out, the body
 * taken as a handle, the response dropped. */
static ERL_NIF_TERM response_value(ErlNifEnv *env, weida_http_response *r) {
    weida_http_field_list *fields = NULL;
    weida_http_body_reader *body = NULL;
    int rc = weida_http_response_fields(r, &fields);
    if (rc >= 0)
        rc = weida_http_response_take_body(r, &body);
    if (rc < 0) {
        ERL_NIF_TERM failed = fail(env, rc);
        weida_http_field_list_drop(fields);
        weida_http_response_drop(r);
        return failed;
    }
    int status = weida_http_response_status(r);
    int version = weida_http_response_version(r);
    weida_http_response_drop(r);
    ERL_NIF_TERM map = enif_make_new_map(env), b;
    put(env, &map, AT_status, enif_make_int(env, status));
    put(env, &map, AT_version, version_value(env, version));
    put(env, &map, AT_headers, field_list_value(env, fields));
    if (!new_handle(env, K_body_reader, body, &b))
        return enif_raise_exception(env, A_enomem);
    put(env, &map, AT_body, b);
    return ok_tuple(env, map);
}

/* {ok, #{method, scheme, authority, path, version, peer, headers, body,
 * responder}}: the request head copied out, the body and the responder
 * taken as handles, the exchange dropped. */
static ERL_NIF_TERM exchange_value(ErlNifEnv *env, weida_http_exchange *e) {
    weida_http_field_list *fields = NULL;
    weida_http_body_reader *body = NULL;
    weida_http_responder *responder = NULL;
    int rc = weida_http_exchange_fields(e, &fields);
    if (rc >= 0)
        rc = weida_http_exchange_take_body(e, &body);
    if (rc >= 0)
        rc = weida_http_exchange_take_responder(e, &responder);
    if (rc < 0) {
        ERL_NIF_TERM failed = fail(env, rc);
        weida_http_field_list_drop(fields);
        weida_http_body_reader_drop(body);
        weida_http_exchange_drop(e);
        return failed;
    }
    ERL_NIF_TERM map = enif_make_new_map(env), b, r;
    size_t len = 0;
    const char *s = weida_http_exchange_method(e, &len);
    put(env, &map, AT_method, text_value(env, s, len));
    s = weida_http_exchange_authority(e, &len);
    put(env, &map, AT_authority, text_value(env, s, len));
    s = weida_http_exchange_path(e, &len);
    put(env, &map, AT_path, text_value(env, s, len));
    s = weida_http_exchange_peer(e, &len);
    put(env, &map, AT_peer, text_value(env, s, len));
    int scheme = weida_http_exchange_scheme(e);
    put(env, &map, AT_scheme, scheme_value(env, scheme));
    int version = weida_http_exchange_version(e);
    put(env, &map, AT_version, version_value(env, version));
    weida_http_exchange_drop(e);
    put(env, &map, AT_headers, field_list_value(env, fields));
    if (!new_handle(env, K_body_reader, body, &b)) {
        weida_http_responder_drop(responder);
        return enif_raise_exception(env, A_enomem);
    }
    if (!new_handle(env, K_responder, responder, &r))
        return enif_raise_exception(env, A_enomem);
    put(env, &map, AT_body, b);
    put(env, &map, AT_responder, r);
    return ok_tuple(env, map);
}

/* ---- values in: terms the module weida_http checked and normalized ---- */

/* Each builder returns 0 with *out set, OPTIONS_BADARG for a term of the
 * wrong shape, or the negative status of the library call that refused,
 * whose record is this thread's; *out is NULL then. */

/* `undefined` (NULL: no fields) or [{Name, Value, Sensitive}], in order. */
static int build_fields(ErlNifEnv *env, ERL_NIF_TERM t, weida_http_fields **out) {
    weida_http_fields *f = NULL;
    ERL_NIF_TERM head, list = t;
    *out = NULL;
    if (enif_is_identical(t, A_undefined))
        return 0;
    if (!enif_is_list(env, t))
        return OPTIONS_BADARG;
    int rc = weida_http_fields_new(&f);
    if (rc < 0)
        return rc;
    rc = 0;
    while (rc == 0 && enif_get_list_cell(env, list, &head, &list)) {
        const ERL_NIF_TERM *entry;
        int n = 0, sensitive = 0;
        char *name = NULL;
        ErlNifBinary value;
        if (!enif_get_tuple(env, head, &n, &entry) || n != 3 ||
            !get_optional_bytes(env, entry[1], &value) || !value.data ||
            !get_bool(env, entry[2], &sensitive) || !get_text(env, entry[0], &name)) {
            rc = OPTIONS_BADARG;
            break;
        }
        if (sensitive)
            rc = weida_http_fields_append_sensitive(f, name, value.data, value.size);
        else
            rc = weida_http_fields_append(f, name, value.data, value.size);
        rc = option_rc(rc);
        enif_free(name);
    }
    if (rc != 0) {
        weida_http_fields_drop(f);
        return rc;
    }
    *out = f;
    return 0;
}

#define LIMITS(X) \
    X(U64, max_head_bytes, weida_http_limits_set_max_head_bytes) \
    X(U64, max_fields, weida_http_limits_set_max_fields) \
    X(U64, max_chunk_line, weida_http_limits_set_max_chunk_line) \
    X(U32, max_frame_size, weida_http_limits_set_max_frame_size)
APPLY_OPTIONS(apply_limits, weida_http_limits, LIMITS)

static int build_limits(ErlNifEnv *env, ERL_NIF_TERM map, weida_http_limits **out) {
    weida_http_limits *l = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_http_limits_new(&l);
    if (rc < 0)
        return rc;
    rc = apply_limits(env, map, l);
    if (rc != 0) {
        weida_http_limits_drop(l);
        return rc;
    }
    *out = l;
    return 0;
}

/* A limits map, built, set and dropped. */
#define OPTION_LIMITS(setter, ...) \
    weida_http_limits *l_ = NULL; \
    rc = build_limits(env, v_, &l_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, l_)); \
        weida_http_limits_drop(l_); \
    }

#define CLIENT_OPTIONS(X) \
    X(TLS_CLIENT, tls, weida_http_client_options_set_tls) \
    X(INT, protocol, weida_http_client_options_set_protocol) \
    X(U64, connect_timeout_ms, weida_http_client_options_set_connect_timeout_ms) \
    X(U64, idle_timeout_ms, weida_http_client_options_set_idle_timeout_ms) \
    X(U64, max_idle_per_origin, weida_http_client_options_set_max_idle_per_origin) \
    X(U64, max_resolved_addresses, weida_http_client_options_set_max_resolved_addresses) \
    X(U32, stream_window, weida_http_client_options_set_stream_window) \
    X(U32, connection_window, weida_http_client_options_set_connection_window) \
    X(LIMITS, limits, weida_http_client_options_set_limits)
APPLY_OPTIONS(apply_client_options, weida_http_client_options, CLIENT_OPTIONS)

#define SERVER_OPTIONS(X) \
    X(U64, max_connections, weida_http_server_options_set_max_connections) \
    X(U64, accept_queue, weida_http_server_options_set_accept_queue) \
    X(U32, max_concurrent_streams, weida_http_server_options_set_max_concurrent_streams) \
    X(U64, header_timeout_ms, weida_http_server_options_set_header_timeout_ms) \
    X(U64, idle_timeout_ms, weida_http_server_options_set_idle_timeout_ms) \
    X(U64, close_timeout_ms, weida_http_server_options_set_close_timeout_ms) \
    X(U32, stream_window, weida_http_server_options_set_stream_window) \
    X(U32, connection_window, weida_http_server_options_set_connection_window) \
    X(LIMITS, limits, weida_http_server_options_set_limits)
APPLY_OPTIONS(apply_server_options, weida_http_server_options, SERVER_OPTIONS)

static int build_client_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_http_client_options **out) {
    weida_http_client_options *o = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_http_client_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_client_options(env, map, o);
    if (rc != 0) {
        weida_http_client_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

static int build_server_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_http_server_options **out) {
    weida_http_server_options *o = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_http_server_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_server_options(env, map, o);
    if (rc != 0) {
        weida_http_server_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* #{identity := {ChainPem, KeyPem}, client_ca := [Pem], client_auth :=
 * Constant}: a server's TLS terms. */
static int build_tls_server(ErlNifEnv *env, ERL_NIF_TERM map, weida_http_tls_server **out) {
    weida_http_tls_server *b = NULL;
    ERL_NIF_TERM v, head, list;
    const ERL_NIF_TERM *pair;
    int n = 0, auth = 0;
    ErlNifBinary chain, key;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_identity, &v) ||
        !enif_get_tuple(env, v, &n, &pair) || n != 2 || !get_bytes(env, pair[0], &chain) ||
        !get_bytes(env, pair[1], &key) || !enif_get_map_value(env, map, AT_client_auth, &v) ||
        !enif_get_int(env, v, &auth) || !enif_get_map_value(env, map, AT_client_ca, &list) ||
        !enif_is_list(env, list))
        return OPTIONS_BADARG;
    int rc = weida_http_tls_server_new(&b);
    if (rc < 0)
        return rc;
    rc = option_rc(weida_http_tls_server_set_identity_pem(b, chain.data, chain.size, key.data, key.size));
    while (rc == 0 && enif_get_list_cell(env, list, &head, &list)) {
        ErlNifBinary pem;
        if (!get_bytes(env, head, &pem))
            rc = OPTIONS_BADARG;
        else
            rc = option_rc(weida_http_tls_server_add_client_anchors_pem(b, pem.data, pem.size));
    }
    if (rc == 0)
        rc = option_rc(weida_http_tls_server_set_client_auth(b, auth));
    if (rc != 0) {
        weida_http_tls_server_drop(b);
        return rc;
    }
    *out = b;
    return 0;
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : fail(env, rc);
}

/* ---- the library and its constants ---- */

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

/* ---- values ---- */

/* fields_check(Name, Value) -> ok | {error, _}: the library's verdict on one
 * field, judged on a scratch list (EENCODE for a name that is not a token or
 * a value the wire cannot carry). */
NIF(nif_fields_check) {
    weida_http_fields *f = NULL;
    char *name = NULL;
    ErlNifBinary value;
    if (!get_optional_bytes(env, argv[1], &value) || !value.data || !get_text(env, argv[0], &name))
        return enif_make_badarg(env);
    int rc = weida_http_fields_new(&f);
    if (rc >= 0)
        rc = weida_http_fields_append(f, name, value.data, value.size);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_http_fields_drop(f);
    enif_free(name);
    return result;
}

/* url_parse(Text) -> {ok, #{scheme, host, port, path_and_query, authority}}
 * | {error, _}: the parts copied out, the URL dropped. */
NIF(nif_url_parse) {
    char *text = NULL;
    weida_http_url *u = NULL;
    if (!get_text(env, argv[0], &text))
        return enif_make_badarg(env);
    int rc = weida_http_url_parse(text, &u);
    enif_free(text);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    int scheme = weida_http_url_scheme(u);
    put(env, &map, AT_scheme, scheme_value(env, scheme));
    const char *s = weida_http_url_host(u, &len);
    put(env, &map, AT_host, text_value(env, s, len));
    int port = weida_http_url_port(u);
    put(env, &map, AT_port, enif_make_int(env, port));
    s = weida_http_url_path_and_query(u, &len);
    put(env, &map, AT_path_and_query, text_value(env, s, len));
    s = weida_http_url_authority(u, &len);
    put(env, &map, AT_authority, text_value(env, s, len));
    weida_http_url_drop(u);
    return ok_tuple(env, map);
}

/* `status_is_<x>(Code) -> boolean() | {error, _}` (EPROTOCOL outside 100 to
 * 999). */
#define STATUS_IS(name, x) \
    NIF(name) { \
        uint16_t code = 0; \
        if (!get_u16(env, argv[0], &code)) \
            return enif_make_badarg(env); \
        int rc = weida_http_status_is_##x(code); \
        return rc < 0 ? fail(env, rc) : bool_out(rc == 1); \
    }

STATUS_IS(nif_status_is_informational, informational)
STATUS_IS(nif_status_is_success, success)
STATUS_IS(nif_status_is_redirection, redirection)

/* `<t>_options_validate(Options) -> ok | {error, _}` */
#define VALIDATE(name, t) \
    NIF(name) { \
        weida_http_##t##_options *o = NULL; \
        int rc = build_##t##_options(env, argv[0], &o); \
        if (rc != 0) \
            return refused(env, rc); \
        rc = weida_http_##t##_options_validate(o); \
        ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok; \
        weida_http_##t##_options_drop(o); \
        return result; \
    }

VALIDATE(nif_client_options_validate, client)
VALIDATE(nif_server_options_validate, server)

/* ---- context ---- */

NIF(nif_context_owned) {
    uint64_t threads = 0;
    weida_http_context *out = NULL;
    if (!get_u64(env, argv[0], &threads))
        return enif_make_badarg(env);
    int rc = weida_http_context_owned(threads, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_context, out);
}

/* `<t>_new(Ctx, Options) -> {ok, H}`: a client or a server on the
 * context's reactor, with options validated. */
#define NEW_WITH_OPTIONS(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_context); \
        weida_http_##t##_options *o = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        int rc = build_##t##_options(env, argv[1], &o); \
        if (rc != 0) \
            return refused(env, rc); \
        if (!lock_live(h)) { \
            weida_http_##t##_options_drop(o); \
            return closed(env); \
        } \
        weida_http_##t *out = NULL; \
        rc = weida_http_##t##_new(h->ptr, o, &out); \
        unlock(h); \
        ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_handle(env, K_##t, out); \
        weida_http_##t##_options_drop(o); \
        return result; \
    }

NEW_WITH_OPTIONS(nif_client_new, client)
NEW_WITH_OPTIONS(nif_server_new, server)

/* ---- the client ---- */

/* client_request(C, Method, Url, Fields | undefined, Body | undefined) ->
 * {ok, Op} */
NIF(nif_client_request) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    char *method = NULL, *url = NULL;
    ErlNifBinary body;
    weida_http_fields *f = NULL;
    if (!h || !get_optional_bytes(env, argv[4], &body) || !get_text(env, argv[1], &method))
        return enif_make_badarg(env);
    if (!get_text(env, argv[2], &url)) {
        enif_free(method);
        return enif_make_badarg(env);
    }
    int rc = build_fields(env, argv[3], &f);
    ERL_NIF_TERM result;
    if (rc != 0) {
        result = refused(env, rc);
    } else if (!lock_live(h)) {
        result = closed(env);
    } else {
        weida_http_client_request_op *op = NULL;
        rc = weida_http_client_request(h->ptr, method, url, f, body.data, body.size, &op);
        unlock(h);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_client_request_op, op);
    }
    weida_http_fields_drop(f);
    enif_free(method);
    enif_free(url);
    return result;
}

/* `<t>_wait(Op) -> {ok, Response} | again | {error, _}` */
#define RESPONSE_WAIT(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        weida_http_response *r = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_http_##t##_wait(h->ptr, 0, &r); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return response_value(env, r); \
    }

RESPONSE_WAIT(nif_client_request_op_wait, client_request_op)

/* client_open(C, Method, Url, Fields | undefined) -> {ok, Op} */
NIF(nif_client_open) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    char *method = NULL, *url = NULL;
    weida_http_fields *f = NULL;
    if (!h || !get_text(env, argv[1], &method))
        return enif_make_badarg(env);
    if (!get_text(env, argv[2], &url)) {
        enif_free(method);
        return enif_make_badarg(env);
    }
    int rc = build_fields(env, argv[3], &f);
    ERL_NIF_TERM result;
    if (rc != 0) {
        result = refused(env, rc);
    } else if (!lock_live(h)) {
        result = closed(env);
    } else {
        weida_http_client_open_op *op = NULL;
        rc = weida_http_client_open(h->ptr, method, url, f, &op);
        unlock(h);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_client_open_op, op);
    }
    weida_http_fields_drop(f);
    enif_free(method);
    enif_free(url);
    return result;
}

OP_WAIT_HANDLE(nif_client_open_op_wait, client_open_op, open_request)

/* `<t>_write(H, Data) -> {ok, Op}`: a part of a body, copied now. */
#define WRITE(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        ErlNifBinary data; \
        if (!h || !get_bytes(env, argv[1], &data)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        weida_http_##t##_write_op *op = NULL; \
        int rc = weida_http_##t##_write(h->ptr, data.data, data.size, &op); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t##_write_op, op); \
    }

/* `<t>_finish_with_trailers(H, Fields) -> {ok, Op}` */
#define FINISH_WITH_TRAILERS(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        weida_http_fields *f = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        int rc = build_fields(env, argv[1], &f); \
        if (rc != 0) \
            return refused(env, rc); \
        if (!lock_live(h)) { \
            weida_http_fields_drop(f); \
            return closed(env); \
        } \
        weida_http_##t##_finish_op *op = NULL; \
        rc = weida_http_##t##_finish_with_trailers(h->ptr, f, &op); \
        unlock(h); \
        ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_handle(env, K_##t##_finish_op, op); \
        weida_http_fields_drop(f); \
        return result; \
    }

WRITE(nif_open_request_write, open_request)
OP_WAIT0(nif_open_request_write_op_wait, open_request_write_op)
FROM1(nif_open_request_finish, open_request, weida_http_open_request_finish, open_request_finish_op)
FINISH_WITH_TRAILERS(nif_open_request_finish_with_trailers, open_request)
RESPONSE_WAIT(nif_open_request_finish_op_wait, open_request_finish_op)

/* ---- bodies that arrive ---- */

/* body_reader_chunk(B) -> {ok, Chunk} | eof | again | {error, _}: the try;
 * one that gives up leaves its take in flight. */
NIF(nif_body_reader_chunk) {
    struct handle *h = handle_arg(env, argv[0], K_body_reader);
    weida_http_chunk *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_http_body_reader_chunk(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (!out)
        return A_eof;
    return ok_tuple(env, chunk_value(env, out));
}

/* body_reader_content_length(B) -> Length | undefined */
NIF(nif_body_reader_content_length) {
    struct handle *h = handle_arg(env, argv[0], K_body_reader);
    uint64_t length = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_http_body_reader_content_length(h->ptr, &length);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return optional_out(rc, enif_make_uint64(env, length));
}

/* body_reader_trailers(B) -> Fields | undefined (the body has not ended,
 * or ended with none) */
NIF(nif_body_reader_trailers) {
    struct handle *h = handle_arg(env, argv[0], K_body_reader);
    weida_http_field_list *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_http_body_reader_trailers(h->ptr, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (rc == 0 || !out)
        return A_undefined;
    return field_list_value(env, out);
}

/* body_reader_collect(B, Max) -> {ok, Op} */
NIF(nif_body_reader_collect) {
    struct handle *h = handle_arg(env, argv[0], K_body_reader);
    uint64_t max = 0;
    if (!h || !get_u64(env, argv[1], &max))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_http_body_reader_collect_op *op = NULL;
    int rc = weida_http_body_reader_collect(h->ptr, max, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_body_reader_collect_op, op);
}

/* body_reader_collect_op_wait(Op) -> {ok, Body} | again | {error, _} */
NIF(nif_body_reader_collect_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_body_reader_collect_op);
    weida_http_chunk *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_http_body_reader_collect_op_wait(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, chunk_value(env, out));
}

/* ---- the server ---- */

/* server_bind_tcp(S, Address) -> {ok, Op} */
NIF(nif_server_bind_tcp) {
    struct handle *h = handle_arg(env, argv[0], K_server);
    char *address = NULL;
    if (!h || !get_text(env, argv[1], &address))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(address);
        return closed(env);
    }
    weida_http_server_bind_tcp_op *op = NULL;
    int rc = weida_http_server_bind_tcp(h->ptr, address, &op);
    unlock(h);
    enif_free(address);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_server_bind_tcp_op, op);
}

/* `server_bind_<x>(S, Address, Tls) -> {ok, Op}`: TLS terms built, copied
 * by the call and dropped. */
#define BIND_TLS(name, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_server); \
        char *address = NULL; \
        weida_http_tls_server *tls = NULL; \
        if (!h || !get_text(env, argv[1], &address)) \
            return enif_make_badarg(env); \
        int rc = build_tls_server(env, argv[2], &tls); \
        ERL_NIF_TERM result; \
        if (rc != 0) { \
            result = refused(env, rc); \
        } else if (!lock_live(h)) { \
            result = closed(env); \
        } else { \
            weida_http_server_bind_##x##_op *op = NULL; \
            rc = weida_http_server_bind_##x(h->ptr, address, tls, &op); \
            unlock(h); \
            result = rc < 0 ? fail(env, rc) : ok_handle(env, K_server_bind_##x##_op, op); \
        } \
        weida_http_tls_server_drop(tls); \
        enif_free(address); \
        return result; \
    }

BIND_TLS(nif_server_bind_tls, tls)
BIND_TLS(nif_server_bind_quic, quic)

/* `server_bind_<x>_op_wait(Op) -> {ok, {Port, AddressText}}` */
#define BIND_WAIT(name, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_server_bind_##x##_op); \
        uint16_t port = 0; \
        weida_http_text *text = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_http_server_bind_##x##_op_wait(h->ptr, 0, &port, &text); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        size_t len = 0; \
        const char *s = text ? weida_http_text_data(text, &len) : NULL; \
        ERL_NIF_TERM address = text_out(env, s, len); \
        weida_http_text_drop(text); \
        return ok_tuple(env, enif_make_tuple2(env, enif_make_uint(env, port), address)); \
    }

BIND_WAIT(nif_server_bind_tcp_op_wait, tcp)
BIND_WAIT(nif_server_bind_tls_op_wait, tls)
BIND_WAIT(nif_server_bind_quic_op_wait, quic)

/* server_accept(S) -> {ok, Exchange} | again | {error, _}: the try; one
 * that gives up leaves its take in flight. */
NIF(nif_server_accept) {
    struct handle *h = handle_arg(env, argv[0], K_server);
    weida_http_exchange *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_http_server_accept(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return exchange_value(env, out);
}

FROM1(nif_server_close, server, weida_http_server_close, server_close_op)
OP_WAIT0(nif_server_close_op_wait, server_close_op)

/* ---- answering ---- */

/* responder_respond(R, Status, Fields | undefined) -> {ok, Op} */
NIF(nif_responder_respond) {
    struct handle *h = handle_arg(env, argv[0], K_responder);
    uint16_t status = 0;
    weida_http_fields *f = NULL;
    if (!h || !get_u16(env, argv[1], &status))
        return enif_make_badarg(env);
    int rc = build_fields(env, argv[2], &f);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_http_fields_drop(f);
        return closed(env);
    }
    weida_http_responder_respond_op *op = NULL;
    rc = weida_http_responder_respond(h->ptr, status, f, &op);
    unlock(h);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_handle(env, K_responder_respond_op, op);
    weida_http_fields_drop(f);
    return result;
}

OP_WAIT_HANDLE(nif_responder_respond_op_wait, responder_respond_op, body_writer)

/* responder_respond_bytes(R, Status, Fields | undefined, Body | undefined)
 * -> {ok, Op} */
NIF(nif_responder_respond_bytes) {
    struct handle *h = handle_arg(env, argv[0], K_responder);
    uint16_t status = 0;
    ErlNifBinary body;
    weida_http_fields *f = NULL;
    if (!h || !get_u16(env, argv[1], &status) || !get_optional_bytes(env, argv[3], &body))
        return enif_make_badarg(env);
    int rc = build_fields(env, argv[2], &f);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_http_fields_drop(f);
        return closed(env);
    }
    weida_http_responder_respond_bytes_op *op = NULL;
    rc = weida_http_responder_respond_bytes(h->ptr, status, f, body.data, body.size, &op);
    unlock(h);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : ok_handle(env, K_responder_respond_bytes_op, op);
    weida_http_fields_drop(f);
    return result;
}

OP_WAIT0(nif_responder_respond_bytes_op_wait, responder_respond_bytes_op)

WRITE(nif_body_writer_write, body_writer)
OP_WAIT0(nif_body_writer_write_op_wait, body_writer_write_op)
FROM1(nif_body_writer_finish, body_writer, weida_http_body_writer_finish, body_writer_finish_op)
FINISH_WITH_TRAILERS(nif_body_writer_finish_with_trailers, body_writer)
OP_WAIT0(nif_body_writer_finish_op_wait, body_writer_finish_op)

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"fields_check", 2, nif_fields_check, 0},
    {"url_parse", 1, nif_url_parse, 0},
    {"status_is_informational", 1, nif_status_is_informational, 0},
    {"status_is_success", 1, nif_status_is_success, 0},
    {"status_is_redirection", 1, nif_status_is_redirection, 0},
    {"client_options_validate", 1, nif_client_options_validate, 0},
    {"server_options_validate", 1, nif_server_options_validate, 0},
    {"context_owned", 1, nif_context_owned, 0},
    {"client_new", 2, nif_client_new, 0},
    {"client_request", 5, nif_client_request, 0},
    {"client_request_op_wait", 1, nif_client_request_op_wait, 0},
    {"client_open", 4, nif_client_open, 0},
    {"client_open_op_wait", 1, nif_client_open_op_wait, 0},
    {"open_request_write", 2, nif_open_request_write, 0},
    {"open_request_write_op_wait", 1, nif_open_request_write_op_wait, 0},
    {"open_request_finish", 1, nif_open_request_finish, 0},
    {"open_request_finish_with_trailers", 2, nif_open_request_finish_with_trailers, 0},
    {"open_request_finish_op_wait", 1, nif_open_request_finish_op_wait, 0},
    {"body_reader_chunk", 1, nif_body_reader_chunk, 0},
    {"body_reader_content_length", 1, nif_body_reader_content_length, 0},
    {"body_reader_trailers", 1, nif_body_reader_trailers, 0},
    {"body_reader_collect", 2, nif_body_reader_collect, 0},
    {"body_reader_collect_op_wait", 1, nif_body_reader_collect_op_wait, 0},
    {"server_new", 2, nif_server_new, 0},
    {"server_bind_tcp", 2, nif_server_bind_tcp, 0},
    {"server_bind_tcp_op_wait", 1, nif_server_bind_tcp_op_wait, 0},
    {"server_bind_tls", 3, nif_server_bind_tls, 0},
    {"server_bind_tls_op_wait", 1, nif_server_bind_tls_op_wait, 0},
    {"server_bind_quic", 3, nif_server_bind_quic, 0},
    {"server_bind_quic_op_wait", 1, nif_server_bind_quic_op_wait, 0},
    {"server_accept", 1, nif_server_accept, 0},
    {"server_close", 1, nif_server_close, 0},
    {"server_close_op_wait", 1, nif_server_close_op_wait, 0},
    {"responder_respond", 3, nif_responder_respond, 0},
    {"responder_respond_op_wait", 1, nif_responder_respond_op_wait, 0},
    {"responder_respond_bytes", 4, nif_responder_respond_bytes, 0},
    {"responder_respond_bytes_op_wait", 1, nif_responder_respond_bytes_op_wait, 0},
    {"body_writer_write", 2, nif_body_writer_write, 0},
    {"body_writer_write_op_wait", 1, nif_body_writer_write_op_wait, 0},
    {"body_writer_finish", 1, nif_body_writer_finish, 0},
    {"body_writer_finish_with_trailers", 2, nif_body_writer_finish_with_trailers, 0},
    {"body_writer_finish_op_wait", 1, nif_body_writer_finish_op_wait, 0},
};

SHARED_INIT(weida_http_nif, nif_funcs)
