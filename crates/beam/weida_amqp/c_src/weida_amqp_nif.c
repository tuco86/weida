/*
 * The NIF over libweida_amqp (docs/libraries/amqp-beam.md): one function per
 * weida_amqp.h function the package maps, named like it without the
 * `weida_amqp_` prefix, after the functions every NIF of crates/beam has
 * (SHARED_FUNCS).
 *
 * It includes weida_amqp_dyn.h, the loader stub, in place of weida_amqp.h
 * and links no weida library: the load callback opens the libweida_amqp (or
 * the libweida_full of weida_native_full) that weida_core's loader rule
 * named (crates/beam/shared/README.md, "The loader rule").
 *
 * No call blocks a scheduler: every take and op wait passes timeout_ms = 0,
 * one that would block returns the atom `again`, and weida_core waits for
 * the handle's readiness descriptor (an op's _fd, a link's or a session's
 * _events_fd) in a `receive`. An accessor of a link or a session answers
 * `again` too while an operation of the same object runs; there is no
 * descriptor for that, and the module weida_amqp asks again. Any other
 * failure returns {error, Map} with the thread-local record (R9) read in the
 * same call: `code`, `message`, and `reason`, `condition` and `os_code` for
 * the module weida_amqp to classify (its kind, the Python package's class).
 *
 * A value the package only reads (a state, a delivery, an event, an outcome,
 * a snapshot, the sections of a message) is copied into a term in the same
 * call and dropped; its enumerations are the header's integers, which
 * weida_amqp names, and the AMQP values the library carries encoded
 * (annotations, a footer, application property values, a filter, a body
 * that is not data) are the encoded binaries, which weida_amqp decodes. A
 * value the caller builds (options, a terminus, a message, an outcome) arrives
 * as a map weida_amqp checked and normalized (names as the header's
 * integers, AMQP values encoded), is built by the call that needs it and
 * dropped there.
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
    {WEIDA_AMQP_EIO, "io"},
    {WEIDA_AMQP_ERUNTIME, "runtime"},
    {WEIDA_AMQP_EDECODE, "decode"},
    {WEIDA_AMQP_EENCODE, "encode"},
    {WEIDA_AMQP_EBAD_PROTOCOL_HEADER, "bad_protocol_header"},
    {WEIDA_AMQP_ESECURITY_LAYER_REQUIRED, "security_layer_required"},
    {WEIDA_AMQP_EVERSION_MISMATCH, "version_mismatch"},
    {WEIDA_AMQP_ESASL, "sasl"},
    {WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM, "no_shared_sasl_mechanism"},
    {WEIDA_AMQP_ETLS, "tls"},
    {WEIDA_AMQP_ECONNECTION_CLOSED, "connection_closed"},
    {WEIDA_AMQP_ELOCAL, "local"},
    {WEIDA_AMQP_EIDLE_TIMEOUT, "idle_timeout"},
    {WEIDA_AMQP_EWRITE_TIMEOUT, "write_timeout"},
    {WEIDA_AMQP_EHANDSHAKE_TIMEOUT, "handshake_timeout"},
    {WEIDA_AMQP_ECONNECTION_GONE, "connection_gone"},
    {WEIDA_AMQP_ECONFIGURATION, "configuration"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes and reads, made at load. */
#define ATOMS(X) \
    X(reason) X(condition) X(os_code) X(description) X(kind) X(usable) X(failure) X(discarding) \
    X(container_id) X(hostname) X(max_frame_size) X(channel_max) X(idle_time_out_ms) \
    X(offered_capabilities) X(desired_capabilities) X(outgoing_frame_size) X(tls_mode) \
    X(tls_server_name) X(handshake_timeout_ms) X(close_budget_ms) X(write_timeout_ms) \
    X(max_resolved_addresses) X(sasl_mechanism) X(sasl_username) X(sasl_authzid) X(has_tls) \
    X(advertised_idle_time_out_ms) X(max_sessions) X(role) X(delivery_count) X(link_credit) \
    X(available) X(drain) X(delivery_limit) X(may_send) X(next_incoming_id) X(incoming_window) \
    X(next_outgoing_id) X(outgoing_window) X(remote_incoming_window) X(remote_outgoing_window) \
    X(seen_remote_begin) X(wire_next_incoming_id) X(snd_settle_mode) X(rcv_settle_mode) \
    X(remote_source) X(remote_target) X(max_message_size) X(address) X(durable) X(expiry_policy) \
    X(timeout) X(dynamic) X(dynamic_node_properties) X(capabilities) X(distribution_mode) \
    X(filter) X(default_outcome) X(outcomes) X(delivery_id) X(delivery_tag) X(message_format) \
    X(settled) X(handle) X(payload) X(frames) X(name) X(may_be_redelivered) \
    X(increments_delivery_count) X(error) X(delivery_failed) X(undeliverable_here) \
    X(message_annotations) X(ours) X(theirs) X(settled_here) X(settled_there) X(delivery) \
    X(outcome) X(credit) X(priority) X(ttl_ms) X(first_acquirer) X(header) X(properties) \
    X(application_properties) X(delivery_annotations) X(footer) X(body) X(body_kind) \
    X(bare_message) X(message_id) X(correlation_id) X(user_id) X(to) X(subject) X(reply_to) \
    X(content_type) X(content_encoding) X(group_id) X(reply_to_group_id) X(group_sequence) \
    X(absolute_expiry_time) X(creation_time) X(uuid) X(binary) X(data) X(value) X(own) \
    X(initial_delivery_count) X(sasl) X(anonymous) X(plain) X(external) X(source) X(target) \
    X(sender) X(handle_max) X(refusal) X(sequence) X(data_sections)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    put(env, map, AT_reason, enif_make_int(env, weida_amqp_last_error_reason()));
    const char *condition = weida_amqp_last_error_condition();
    if (condition)
        put(env, map, AT_condition, text0_out(env, condition));
    int os = weida_amqp_last_error_os_code();
    if (os != 0)
        put(env, map, AT_os_code, enif_make_int(env, os));
}

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    return true;
}

/* ---- values out ---- */

/* A string the C ABI always has: an empty binary for NULL. */
static ERL_NIF_TERM text_or_empty(ErlNifEnv *env, const char *s, size_t len) {
    return s ? text_out(env, s, len) : binary_out(env, NULL, 0);
}

/* `<name>(env, h)`: the strings of a list field (`_<item>_count`,
 * `_<item>_at`) as a list of binaries. */
#define TEXT_LIST(name, t, item) \
    static ERL_NIF_TERM name(ErlNifEnv *env, const weida_amqp_##t *h) { \
        ERL_NIF_TERM list = enif_make_list(env, 0); \
        for (size_t i = weida_amqp_##t##_##item##_count(h); i-- > 0;) { \
            size_t len = 0; \
            const char *s = weida_amqp_##t##_##item##_at(h, i, &len); \
            list = enif_make_list_cell(env, text_or_empty(env, s, len), list); \
        } \
        return list; \
    }

TEXT_LIST(remote_offered, remote_open, offered_capability)
TEXT_LIST(remote_desired, remote_open, desired_capability)
TEXT_LIST(negotiated_offered, negotiated, remote_offered_capability)
TEXT_LIST(options_offered, connection_options, offered_capability)
TEXT_LIST(options_desired, connection_options, desired_capability)
TEXT_LIST(link_options_offered, link_options, offered_capability)
TEXT_LIST(link_options_desired, link_options, desired_capability)
TEXT_LIST(source_outcomes, source, outcome)
TEXT_LIST(source_capabilities, source, capability)
TEXT_LIST(target_capabilities, target, capability)
TEXT_LIST(session_options_offered, session_options, offered_capability)
TEXT_LIST(session_options_desired, session_options, desired_capability)

/* `{ok, Binary}` of the bytes of a weida_amqp_bytes, which it drops. */
static ERL_NIF_TERM bytes_value(ErlNifEnv *env, weida_amqp_bytes *b) {
    size_t len = 0;
    const uint8_t *data = weida_amqp_bytes_data(b, &len);
    ERL_NIF_TERM v = binary_out(env, data, len);
    weida_amqp_bytes_drop(b);
    return ok_tuple(env, v);
}

/* #{condition => Name, description => Text | undefined}; drops the
 * condition. */
static ERL_NIF_TERM condition_value(ErlNifEnv *env, weida_amqp_condition *c) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *name = weida_amqp_condition_name(c, &len);
    put(env, &map, AT_condition, text_or_empty(env, name, len));
    ERL_NIF_TERM description = A_undefined;
    if (weida_amqp_condition_has_description(c) == 1) {
        const char *d = weida_amqp_condition_description(c, &len);
        description = text_or_empty(env, d, len);
    }
    put(env, &map, AT_description, description);
    weida_amqp_condition_drop(c);
    return map;
}

/* `<name>(env, h)`: the condition a getter `f(h, &c)` writes when it answers
 * 1, else `undefined`. */
#define CONDITION_OF(name, t, f) \
    static ERL_NIF_TERM name(ErlNifEnv *env, const weida_amqp_##t *h) { \
        weida_amqp_condition *c = NULL; \
        int rc = weida_amqp_##t##_##f(h, &c); \
        if (rc != 1 || !c) \
            return A_undefined; \
        return condition_value(env, c); \
    }

CONDITION_OF(state_condition, state, condition)
CONDITION_OF(session_state_condition, session_state, condition)
CONDITION_OF(link_state_condition, link_state, condition)
CONDITION_OF(link_event_condition, link_event, condition)
CONDITION_OF(session_event_condition, session_event, condition)
CONDITION_OF(outcome_error, outcome, error)

/* A tri-state flag (1, 0, negative for none) as true, false or undefined. */
static ERL_NIF_TERM tristate(int v) {
    return v < 0 ? A_undefined : bool_out(v == 1);
}

/* #{kind, usable, condition, failure} of a connection's state; dropped. */
static ERL_NIF_TERM state_value(ErlNifEnv *env, weida_amqp_state *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_kind, enif_make_int(env, weida_amqp_state_kind(s)));
    put(env, &map, AT_usable, bool_out(weida_amqp_state_is_usable(s) == 1));
    put(env, &map, AT_condition, state_condition(env, s));
    const char *failure = weida_amqp_state_failure(s, &len);
    put(env, &map, AT_failure, text_out(env, failure, len));
    /* The failure a call on this state would get, which state_refusal
     * records on this thread: read after it returned. */
    int refusal = weida_amqp_state_refusal(s);
    put(env, &map, AT_refusal, refusal < 0 ? error_tuple(env, -refusal, true) : A_undefined);
    weida_amqp_state_drop(s);
    return map;
}

static ERL_NIF_TERM session_state_value(ErlNifEnv *env, weida_amqp_session_state *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_kind, enif_make_int(env, weida_amqp_session_state_kind(s)));
    put(env, &map, AT_usable, bool_out(weida_amqp_session_state_is_usable(s) == 1));
    put(env, &map, AT_discarding, bool_out(weida_amqp_session_state_is_discarding(s) == 1));
    put(env, &map, AT_condition, session_state_condition(env, s));
    weida_amqp_session_state_drop(s);
    return map;
}

static ERL_NIF_TERM link_state_value(ErlNifEnv *env, weida_amqp_link_state *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_kind, enif_make_int(env, weida_amqp_link_state_kind(s)));
    put(env, &map, AT_usable, bool_out(weida_amqp_link_state_is_usable(s) == 1));
    put(env, &map, AT_condition, link_state_condition(env, s));
    weida_amqp_link_state_drop(s);
    return map;
}

/* What the peer said in its `open`; dropped. */
static ERL_NIF_TERM remote_value(ErlNifEnv *env, weida_amqp_remote_open *r) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_amqp_remote_open_container_id(r, &len);
    put(env, &map, AT_container_id, text_or_empty(env, s, len));
    s = weida_amqp_remote_open_hostname(r, &len);
    put(env, &map, AT_hostname, text_out(env, s, len));
    put(env, &map, AT_max_frame_size, enif_make_uint(env, weida_amqp_remote_open_max_frame_size(r)));
    put(env, &map, AT_channel_max, enif_make_uint(env, weida_amqp_remote_open_channel_max(r)));
    int64_t idle = weida_amqp_remote_open_idle_time_out_ms(r);
    put(env, &map, AT_idle_time_out_ms, idle < 0 ? A_undefined : enif_make_int64(env, idle));
    put(env, &map, AT_offered_capabilities, remote_offered(env, r));
    put(env, &map, AT_desired_capabilities, remote_desired(env, r));
    put(env, &map, AT_outgoing_frame_size,
        enif_make_uint(env, weida_amqp_remote_open_outgoing_frame_size(r)));
    weida_amqp_remote_open_drop(r);
    return map;
}

/* Every value of connection options (the password is never handed back);
 * dropped. */
static ERL_NIF_TERM options_value(ErlNifEnv *env, weida_amqp_connection_options *o) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_amqp_connection_options_container_id(o, &len);
    put(env, &map, AT_container_id, text_or_empty(env, s, len));
    s = weida_amqp_connection_options_hostname(o, &len);
    put(env, &map, AT_hostname, text_out(env, s, len));
    put(env, &map, AT_max_frame_size, enif_make_uint(env, weida_amqp_connection_options_max_frame_size(o)));
    put(env, &map, AT_channel_max, enif_make_uint(env, weida_amqp_connection_options_channel_max(o)));
    int64_t idle = weida_amqp_connection_options_idle_time_out_ms(o);
    put(env, &map, AT_idle_time_out_ms, idle < 0 ? A_undefined : enif_make_int64(env, idle));
    put(env, &map, AT_offered_capabilities, options_offered(env, o));
    put(env, &map, AT_desired_capabilities, options_desired(env, o));
    put(env, &map, AT_tls_mode, enif_make_int(env, weida_amqp_connection_options_tls_mode(o)));
    s = weida_amqp_connection_options_tls_server_name(o, &len);
    put(env, &map, AT_tls_server_name, text_out(env, s, len));
    put(env, &map, AT_handshake_timeout_ms,
        enif_make_uint64(env, weida_amqp_connection_options_handshake_timeout_ms(o)));
    put(env, &map, AT_close_budget_ms, enif_make_uint64(env, weida_amqp_connection_options_close_budget_ms(o)));
    put(env, &map, AT_write_timeout_ms, enif_make_uint64(env, weida_amqp_connection_options_write_timeout_ms(o)));
    put(env, &map, AT_max_resolved_addresses,
        enif_make_uint64(env, weida_amqp_connection_options_max_resolved_addresses(o)));
    put(env, &map, AT_sasl_mechanism, text0_out(env, weida_amqp_connection_options_sasl_mechanism(o)));
    s = weida_amqp_connection_options_sasl_username(o, &len);
    put(env, &map, AT_sasl_username, text_out(env, s, len));
    s = weida_amqp_connection_options_sasl_authzid(o, &len);
    put(env, &map, AT_sasl_authzid, text_out(env, s, len));
    put(env, &map, AT_has_tls, bool_out(weida_amqp_connection_options_has_tls(o) == 1));
    uint32_t advertised = 0;
    int present = weida_amqp_connection_options_advertised_idle_time_out_ms(o, &advertised);
    put(env, &map, AT_advertised_idle_time_out_ms, optional_out(present, enif_make_uint(env, advertised)));
    put(env, &map, AT_max_sessions, enif_make_uint(env, weida_amqp_connection_options_max_sessions(o)));
    weida_amqp_connection_options_drop(o);
    return map;
}

/* Every value of session options; dropped. */
static ERL_NIF_TERM session_options_value(ErlNifEnv *env, weida_amqp_session_options *o) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_incoming_window, enif_make_uint(env, weida_amqp_session_options_incoming_window(o)));
    put(env, &map, AT_outgoing_window, enif_make_uint(env, weida_amqp_session_options_outgoing_window(o)));
    put(env, &map, AT_handle_max, enif_make_uint(env, weida_amqp_session_options_handle_max(o)));
    put(env, &map, AT_offered_capabilities, session_options_offered(env, o));
    put(env, &map, AT_desired_capabilities, session_options_desired(env, o));
    weida_amqp_session_options_drop(o);
    return map;
}

/* A link's credit snapshot; dropped. */
static ERL_NIF_TERM credit_value(ErlNifEnv *env, weida_amqp_credit *c) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_role, enif_make_int(env, weida_amqp_credit_role(c)));
    put(env, &map, AT_delivery_count, enif_make_uint(env, weida_amqp_credit_delivery_count(c)));
    put(env, &map, AT_link_credit, enif_make_uint(env, weida_amqp_credit_link_credit(c)));
    put(env, &map, AT_available, enif_make_uint(env, weida_amqp_credit_available(c)));
    put(env, &map, AT_drain, bool_out(weida_amqp_credit_drain(c) == 1));
    put(env, &map, AT_delivery_limit, enif_make_uint(env, weida_amqp_credit_delivery_limit(c)));
    put(env, &map, AT_may_send, bool_out(weida_amqp_credit_may_send(c) == 1));
    weida_amqp_credit_drop(c);
    return map;
}

/* A session's flow-control variables; dropped. */
static ERL_NIF_TERM windows_value(ErlNifEnv *env, weida_amqp_windows *w) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_next_incoming_id, enif_make_uint(env, weida_amqp_windows_next_incoming_id(w)));
    put(env, &map, AT_incoming_window, enif_make_uint(env, weida_amqp_windows_incoming_window(w)));
    put(env, &map, AT_next_outgoing_id, enif_make_uint(env, weida_amqp_windows_next_outgoing_id(w)));
    put(env, &map, AT_outgoing_window, enif_make_uint(env, weida_amqp_windows_outgoing_window(w)));
    put(env, &map, AT_remote_incoming_window, enif_make_uint(env, weida_amqp_windows_remote_incoming_window(w)));
    put(env, &map, AT_remote_outgoing_window, enif_make_uint(env, weida_amqp_windows_remote_outgoing_window(w)));
    put(env, &map, AT_seen_remote_begin, bool_out(weida_amqp_windows_seen_remote_begin(w) == 1));
    put(env, &map, AT_may_send, bool_out(weida_amqp_windows_may_send(w) == 1));
    uint32_t wire = 0;
    int present = weida_amqp_windows_wire_next_incoming_id(w, &wire);
    put(env, &map, AT_wire_next_incoming_id, optional_out(present, enif_make_uint(env, wire)));
    weida_amqp_windows_drop(w);
    return map;
}

/* What a source and a target share, read into *map. */
#define TERMINUS_COMMON(t) \
    static void t##_common(ErlNifEnv *env, const weida_amqp_##t *h, ERL_NIF_TERM *map) { \
        size_t len = 0; \
        const char *a = weida_amqp_##t##_address(h, &len); \
        put(env, map, AT_address, text_out(env, a, len)); \
        put(env, map, AT_durable, enif_make_int(env, weida_amqp_##t##_durable(h))); \
        put(env, map, AT_expiry_policy, enif_make_int(env, weida_amqp_##t##_expiry_policy(h))); \
        put(env, map, AT_timeout, enif_make_uint(env, weida_amqp_##t##_timeout(h))); \
        put(env, map, AT_dynamic, bool_out(weida_amqp_##t##_dynamic(h) == 1)); \
        const uint8_t *p = weida_amqp_##t##_dynamic_node_properties(h, &len); \
        put(env, map, AT_dynamic_node_properties, bytes_out(env, p, len)); \
        put(env, map, AT_capabilities, t##_capabilities(env, h)); \
    }

TERMINUS_COMMON(source)
TERMINUS_COMMON(target)

/* A source, its encoded fields as binaries; dropped. */
static ERL_NIF_TERM source_value(ErlNifEnv *env, weida_amqp_source *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    source_common(env, s, &map);
    put(env, &map, AT_distribution_mode, enif_make_int(env, weida_amqp_source_distribution_mode(s)));
    const uint8_t *b = weida_amqp_source_filter(s, &len);
    put(env, &map, AT_filter, bytes_out(env, b, len));
    b = weida_amqp_source_default_outcome(s, &len);
    put(env, &map, AT_default_outcome, bytes_out(env, b, len));
    put(env, &map, AT_outcomes, source_outcomes(env, s));
    weida_amqp_source_drop(s);
    return map;
}

static ERL_NIF_TERM target_value(ErlNifEnv *env, weida_amqp_target *t) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    target_common(env, t, &map);
    weida_amqp_target_drop(t);
    return map;
}

/* `<name>(env, h)`: the terminus a getter `f(h, &out)` writes when it
 * answers 1, else `undefined`. */
#define TERMINUS_OF(name, t, f, u) \
    static ERL_NIF_TERM name(ErlNifEnv *env, const weida_amqp_##t *h) { \
        weida_amqp_##u *out = NULL; \
        int rc = weida_amqp_##t##_##f(h, &out); \
        if (rc != 1 || !out) \
            return A_undefined; \
        return u##_value(env, out); \
    }

TERMINUS_OF(negotiated_source, negotiated, remote_source, source)
TERMINUS_OF(negotiated_target, negotiated, remote_target, target)
TERMINUS_OF(link_options_source, link_options, source, source)
TERMINUS_OF(link_options_target, link_options, target, target)

/* What the answering `attach` said; dropped. */
static ERL_NIF_TERM negotiated_value(ErlNifEnv *env, weida_amqp_negotiated *n) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_snd_settle_mode, enif_make_int(env, weida_amqp_negotiated_snd_settle_mode(n)));
    put(env, &map, AT_rcv_settle_mode, enif_make_int(env, weida_amqp_negotiated_rcv_settle_mode(n)));
    put(env, &map, AT_remote_source, negotiated_source(env, n));
    put(env, &map, AT_remote_target, negotiated_target(env, n));
    int64_t size = weida_amqp_negotiated_remote_max_message_size(n);
    put(env, &map, AT_max_message_size, size < 0 ? A_undefined : enif_make_int64(env, size));
    put(env, &map, AT_offered_capabilities, negotiated_offered(env, n));
    weida_amqp_negotiated_drop(n);
    return map;
}

/* Every value of link options; dropped. */
static ERL_NIF_TERM link_options_value(ErlNifEnv *env, weida_amqp_link_options *o) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_amqp_link_options_name(o, &len);
    put(env, &map, AT_name, text_or_empty(env, s, len));
    put(env, &map, AT_role, enif_make_int(env, weida_amqp_link_options_role(o)));
    put(env, &map, AT_snd_settle_mode, enif_make_int(env, weida_amqp_link_options_snd_settle_mode(o)));
    put(env, &map, AT_rcv_settle_mode, enif_make_int(env, weida_amqp_link_options_rcv_settle_mode(o)));
    int64_t size = weida_amqp_link_options_max_message_size(o);
    put(env, &map, AT_max_message_size, size < 0 ? A_undefined : enif_make_int64(env, size));
    put(env, &map, AT_initial_delivery_count,
        enif_make_uint(env, weida_amqp_link_options_initial_delivery_count(o)));
    put(env, &map, AT_source, link_options_source(env, o));
    put(env, &map, AT_target, link_options_target(env, o));
    put(env, &map, AT_offered_capabilities, link_options_offered(env, o));
    put(env, &map, AT_desired_capabilities, link_options_desired(env, o));
    weida_amqp_link_options_drop(o);
    return map;
}

/* A delivery, its payload whole; dropped. */
static ERL_NIF_TERM delivery_value(ErlNifEnv *env, weida_amqp_delivery *d) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_delivery_id, enif_make_uint(env, weida_amqp_delivery_id(d)));
    const uint8_t *b = weida_amqp_delivery_tag(d, &len);
    put(env, &map, AT_delivery_tag, binary_out(env, b, len));
    put(env, &map, AT_message_format, enif_make_uint(env, weida_amqp_delivery_message_format(d)));
    put(env, &map, AT_settled, bool_out(weida_amqp_delivery_settled(d) == 1));
    put(env, &map, AT_handle, enif_make_uint(env, weida_amqp_delivery_handle(d)));
    b = weida_amqp_delivery_payload(d, &len);
    put(env, &map, AT_payload, binary_out(env, b, len));
    weida_amqp_delivery_drop(d);
    return map;
}

/* What a finished send reports; dropped. */
static ERL_NIF_TERM sent_value(ErlNifEnv *env, weida_amqp_sent *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_delivery_id, enif_make_uint(env, weida_amqp_sent_delivery_id(s)));
    const uint8_t *b = weida_amqp_sent_delivery_tag(s, &len);
    put(env, &map, AT_delivery_tag, binary_out(env, b, len));
    put(env, &map, AT_frames, enif_make_uint64(env, weida_amqp_sent_frames(s)));
    put(env, &map, AT_settled, bool_out(weida_amqp_sent_settled(s) == 1));
    weida_amqp_sent_drop(s);
    return map;
}

/* An outcome: its kind (the header's integer) and name, the two questions
 * Part 3 answers, a rejection's error and a modification's flags and
 * annotations (encoded); dropped. */
static ERL_NIF_TERM outcome_value(ErlNifEnv *env, weida_amqp_outcome *o) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_kind, enif_make_int(env, weida_amqp_outcome_kind(o)));
    put(env, &map, AT_name, text0_out(env, weida_amqp_outcome_name(o)));
    put(env, &map, AT_may_be_redelivered, bool_out(weida_amqp_outcome_may_be_redelivered(o) == 1));
    put(env, &map, AT_increments_delivery_count,
        bool_out(weida_amqp_outcome_increments_delivery_count(o) == 1));
    put(env, &map, AT_error, outcome_error(env, o));
    put(env, &map, AT_delivery_failed, tristate(weida_amqp_outcome_delivery_failed(o)));
    put(env, &map, AT_undeliverable_here, tristate(weida_amqp_outcome_undeliverable_here(o)));
    const uint8_t *b = weida_amqp_outcome_message_annotations(o, &len);
    put(env, &map, AT_message_annotations, bytes_out(env, b, len));
    weida_amqp_outcome_drop(o);
    return map;
}

/* `<name>(env, h)`: the outcome a pending entry's getter writes when it
 * answers 1, else `undefined`. */
#define PENDING_OUTCOME(name, f) \
    static ERL_NIF_TERM name(ErlNifEnv *env, const weida_amqp_pending *h) { \
        weida_amqp_outcome *o = NULL; \
        int rc = weida_amqp_pending_##f(h, &o); \
        if (rc != 1 || !o) \
            return A_undefined; \
        return outcome_value(env, o); \
    }

PENDING_OUTCOME(pending_ours, ours)
PENDING_OUTCOME(pending_theirs, theirs)

/* The deliveries a link holds state for, as a list of maps; dropped. */
static ERL_NIF_TERM unsettled_value(ErlNifEnv *env, weida_amqp_unsettled *u) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_amqp_unsettled_len(u); i-- > 0;) {
        weida_amqp_pending *e = NULL;
        int rc = weida_amqp_unsettled_at(u, i, &e);
        if (rc < 0 || !e)
            continue;
        ERL_NIF_TERM map = enif_make_new_map(env);
        size_t len = 0;
        put(env, &map, AT_delivery_id, enif_make_uint(env, weida_amqp_pending_delivery_id(e)));
        const uint8_t *tag = weida_amqp_pending_delivery_tag(e, &len);
        put(env, &map, AT_delivery_tag, binary_out(env, tag, len));
        put(env, &map, AT_ours, pending_ours(env, e));
        put(env, &map, AT_theirs, pending_theirs(env, e));
        put(env, &map, AT_settled_here, bool_out(weida_amqp_pending_settled_here(e) == 1));
        put(env, &map, AT_settled_there, bool_out(weida_amqp_pending_settled_there(e) == 1));
        weida_amqp_pending_drop(e);
        list = enif_make_list_cell(env, map, list);
    }
    weida_amqp_unsettled_drop(u);
    return list;
}

/* A link event, which it drops: #{kind => Kind} with `delivery`, or
 * `delivery_id`, `outcome` and `settled`, or `credit`, or `error` (the
 * detach's condition) by its kind (the header's integer). */
static ERL_NIF_TERM link_event_value(ErlNifEnv *env, weida_amqp_link_event *e) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    int kind = weida_amqp_link_event_kind(e);
    put(env, &map, AT_kind, enif_make_int(env, kind));
    if (kind == WEIDA_AMQP_LINK_EVENT_DELIVERY) {
        weida_amqp_delivery *d = NULL;
        int rc = weida_amqp_link_event_delivery(e, &d);
        if (rc == 1 && d)
            put(env, &map, AT_delivery, delivery_value(env, d));
    } else if (kind == WEIDA_AMQP_LINK_EVENT_OUTCOME) {
        uint32_t id = 0;
        int settled = 0;
        weida_amqp_outcome *o = NULL;
        int rc = weida_amqp_link_event_outcome(e, &id, &o, &settled);
        if (rc == 1 && o) {
            put(env, &map, AT_delivery_id, enif_make_uint(env, id));
            put(env, &map, AT_outcome, outcome_value(env, o));
            put(env, &map, AT_settled, bool_out(settled == 1));
        }
    } else if (kind == WEIDA_AMQP_LINK_EVENT_FLOW) {
        weida_amqp_credit *c = NULL;
        int rc = weida_amqp_link_event_credit(e, &c);
        if (rc == 1 && c)
            put(env, &map, AT_credit, credit_value(env, c));
    } else if (kind == WEIDA_AMQP_LINK_EVENT_DETACHED) {
        put(env, &map, AT_error, link_event_condition(env, e));
    }
    weida_amqp_link_event_drop(e);
    return map;
}

/* A session event, which it drops: #{kind => Kind, error => Condition}. */
static ERL_NIF_TERM session_event_value(ErlNifEnv *env, weida_amqp_session_event *e) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_kind, enif_make_int(env, weida_amqp_session_event_kind(e)));
    put(env, &map, AT_error, session_event_condition(env, e));
    weida_amqp_session_event_drop(e);
    return map;
}

/* Puts a message-id or correlation-id into *map under `key` where the
 * message has one: an integer (ulong), {uuid, Bytes16}, {binary, Bytes} or
 * a binary (string). */
#define IDENTIFIER(name, which) \
    static void name(ErlNifEnv *env, const weida_amqp_message *m, ERL_NIF_TERM *map) { \
        int kind = weida_amqp_message_##which##_kind(m); \
        size_t len = 0; \
        if (kind < 0) \
            return; \
        if (kind == WEIDA_AMQP_MESSAGE_ID_ULONG) { \
            uint64_t v = 0; \
            int rc = weida_amqp_message_##which##_ulong(m, &v); \
            if (rc >= 0) \
                put(env, map, AT_##which, enif_make_uint64(env, v)); \
        } else if (kind == WEIDA_AMQP_MESSAGE_ID_UUID) { \
            uint8_t v[16]; \
            int rc = weida_amqp_message_##which##_uuid(m, v); \
            if (rc >= 0) \
                put(env, map, AT_##which, enif_make_tuple2(env, AT_uuid, binary_out(env, v, 16))); \
        } else if (kind == WEIDA_AMQP_MESSAGE_ID_BINARY) { \
            const uint8_t *b = weida_amqp_message_##which##_binary(m, &len); \
            put(env, map, AT_##which, enif_make_tuple2(env, AT_binary, binary_out(env, b, len))); \
        } else { \
            const char *s = weida_amqp_message_##which##_string(m, &len); \
            put(env, map, AT_##which, text_or_empty(env, s, len)); \
        } \
    }

IDENTIFIER(message_id_value, message_id)
IDENTIFIER(correlation_id_value, correlation_id)

/* Puts the text property `key` of a message into *map where it is set. */
#define TEXT_PROPERTY(map, m, x) \
    do { \
        size_t len_ = 0; \
        const char *s_ = weida_amqp_message_##x(m, &len_); \
        if (s_) \
            put(env, map, AT_##x, text_out(env, s_, len_)); \
    } while (0)

/* Puts a time property (`int f(m, int64_t *)`) into *map where it is set. */
#define TIME_PROPERTY(map, m, x) \
    do { \
        int64_t v_ = 0; \
        int rc_ = weida_amqp_message_##x(m, &v_); \
        if (rc_ == 1) \
            put(env, map, AT_##x, enif_make_int64(env, v_)); \
    } while (0)

/* The sections of a message, which it drops: `header` (a map or
 * `undefined`), `properties` (a map of the fields present), the
 * application properties as [{Key, Encoded}] (or `undefined`), the
 * annotations and the footer encoded (or `undefined`), `body_kind` (the
 * header's integer) and `body`, the list of the body's sections (the
 * octets of each data section, or each encoded value). */
static ERL_NIF_TERM sections_value(ErlNifEnv *env, weida_amqp_message *m) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;

    ERL_NIF_TERM header = A_undefined;
    if (weida_amqp_message_has_header(m) == 1) {
        header = enif_make_new_map(env);
        put(env, &header, AT_durable, bool_out(weida_amqp_message_durable(m) == 1));
        put(env, &header, AT_priority, enif_make_int(env, weida_amqp_message_priority(m)));
        int64_t ttl = weida_amqp_message_ttl_ms(m);
        put(env, &header, AT_ttl_ms, ttl < 0 ? A_undefined : enif_make_int64(env, ttl));
        put(env, &header, AT_first_acquirer, bool_out(weida_amqp_message_first_acquirer(m) == 1));
        put(env, &header, AT_delivery_count, enif_make_uint(env, weida_amqp_message_delivery_count(m)));
    }
    put(env, &map, AT_header, header);

    ERL_NIF_TERM properties = enif_make_new_map(env);
    message_id_value(env, m, &properties);
    correlation_id_value(env, m, &properties);
    const uint8_t *user = weida_amqp_message_user_id(m, &len);
    if (user)
        put(env, &properties, AT_user_id, binary_out(env, user, len));
    TEXT_PROPERTY(&properties, m, to);
    TEXT_PROPERTY(&properties, m, subject);
    TEXT_PROPERTY(&properties, m, reply_to);
    TEXT_PROPERTY(&properties, m, content_type);
    TEXT_PROPERTY(&properties, m, content_encoding);
    TEXT_PROPERTY(&properties, m, group_id);
    TEXT_PROPERTY(&properties, m, reply_to_group_id);
    TIME_PROPERTY(&properties, m, absolute_expiry_time);
    TIME_PROPERTY(&properties, m, creation_time);
    uint32_t sequence = 0;
    int present = weida_amqp_message_group_sequence(m, &sequence);
    if (present == 1)
        put(env, &properties, AT_group_sequence, enif_make_uint(env, sequence));
    put(env, &map, AT_properties, properties);

    ERL_NIF_TERM application = A_undefined;
    if (weida_amqp_message_has_application_properties(m) == 1) {
        application = enif_make_list(env, 0);
        for (size_t i = weida_amqp_message_property_count(m); i-- > 0;) {
            size_t klen = 0, vlen = 0;
            const char *k = weida_amqp_message_property_key(m, i, &klen);
            const uint8_t *v = weida_amqp_message_property_encoded(m, i, &vlen);
            ERL_NIF_TERM pair = enif_make_tuple2(env, text_or_empty(env, k, klen), bytes_out(env, v, vlen));
            application = enif_make_list_cell(env, pair, application);
        }
    }
    put(env, &map, AT_application_properties, application);

    const uint8_t *b = weida_amqp_message_message_annotations(m, &len);
    put(env, &map, AT_message_annotations, bytes_out(env, b, len));
    b = weida_amqp_message_delivery_annotations(m, &len);
    put(env, &map, AT_delivery_annotations, bytes_out(env, b, len));
    b = weida_amqp_message_footer(m, &len);
    put(env, &map, AT_footer, bytes_out(env, b, len));

    int kind = weida_amqp_message_body_kind(m);
    put(env, &map, AT_body_kind, enif_make_int(env, kind));
    ERL_NIF_TERM body = enif_make_list(env, 0);
    for (size_t i = weida_amqp_message_body_count(m); i-- > 0;) {
        b = kind == WEIDA_AMQP_BODY_DATA ? weida_amqp_message_body_data(m, i, &len)
                                         : weida_amqp_message_body_encoded(m, i, &len);
        body = enif_make_list_cell(env, binary_out(env, b, len), body);
    }
    put(env, &map, AT_body, body);
    weida_amqp_message_drop(m);
    return map;
}

/* ---- values in: maps the module weida_amqp checked and normalized ---- */

/* The bytes of `b` as the C ABI takes a value that is present: never NULL,
 * so an empty value is not none (R7). */
static const uint8_t *octets(const ErlNifBinary *b) {
    return b->data ? b->data : (const uint8_t *)"";
}

/* A key used when the value is created, not by a setter. */
#define OPTION_SKIP(setter, ...) rc = 0;

/* Bytes that are present, even when empty. */
#define OPTION_OCTETS(setter, ...) \
    ErlNifBinary b_; \
    rc = get_bytes(env, v_, &b_) ? option_rc(setter(target, octets(&b_), b_.size)) : OPTIONS_BADARG;

/* A list of strings, each added in order. */
#define OPTION_TEXTS(setter, ...) \
    ERL_NIF_TERM l_ = v_, h_; \
    rc = enif_is_list(env, l_) ? 0 : OPTIONS_BADARG; \
    while (rc == 0 && enif_get_list_cell(env, l_, &h_, &l_)) { \
        char *s_ = NULL; \
        if (!get_text(env, h_, &s_)) { \
            rc = OPTIONS_BADARG; \
        } else { \
            rc = option_rc(setter(target, s_)); \
            enif_free(s_); \
        } \
    }

/* A list of {Key, Encoded} application properties, each set in order. */
#define OPTION_PROPERTIES(setter, ...) \
    ERL_NIF_TERM l_ = v_, p_; \
    rc = enif_is_list(env, l_) ? 0 : OPTIONS_BADARG; \
    while (rc == 0 && enif_get_list_cell(env, l_, &p_, &l_)) { \
        const ERL_NIF_TERM *kv_; \
        int n_ = 0; \
        char *k_ = NULL; \
        ErlNifBinary e_; \
        if (enif_get_tuple(env, p_, &n_, &kv_) && n_ == 2 && get_bytes(env, kv_[1], &e_) && \
            get_text(env, kv_[0], &k_)) \
            rc = option_rc(setter(target, k_, octets(&e_), e_.size)); \
        else \
            rc = OPTIONS_BADARG; \
        if (k_) \
            enif_free(k_); \
    }

/* A message-id or correlation-id: an integer (ulong), {uuid, Bytes16},
 * {binary, Bytes} or text (string); `setter` is a function of
 * IDENTIFIER_SETTER. */
#define OPTION_ID(setter, ...) rc = setter(env, v_, target);

#define IDENTIFIER_SETTER(name, which) \
    static int name(ErlNifEnv *env, ERL_NIF_TERM v, const weida_amqp_message *m) { \
        ErlNifUInt64 u = 0; \
        const ERL_NIF_TERM *t; \
        int n = 0; \
        ErlNifBinary b; \
        if (enif_get_uint64(env, v, &u)) \
            return option_rc(weida_amqp_message_set_##which##_ulong(m, u)); \
        if (enif_get_tuple(env, v, &n, &t)) { \
            if (n != 2) \
                return OPTIONS_BADARG; \
            if (enif_is_identical(t[0], AT_uuid) && get_bytes(env, t[1], &b) && b.size == 16) \
                return option_rc(weida_amqp_message_set_##which##_uuid(m, b.data)); \
            if (enif_is_identical(t[0], AT_binary) && get_bytes(env, t[1], &b)) \
                return option_rc(weida_amqp_message_set_##which##_binary(m, octets(&b), b.size)); \
            return OPTIONS_BADARG; \
        } \
        char *s = NULL; \
        if (!get_text(env, v, &s)) \
            return OPTIONS_BADARG; \
        int rc = option_rc(weida_amqp_message_set_##which##_string(m, s)); \
        enif_free(s); \
        return rc; \
    }

IDENTIFIER_SETTER(set_message_id, message_id)
IDENTIFIER_SETTER(set_correlation_id, correlation_id)

/* The SASL layer: `none`, `anonymous`, {plain, User, Password} or
 * {external, Authzid | undefined}. */
static int set_sasl(ErlNifEnv *env, ERL_NIF_TERM v, const weida_amqp_connection_options *o) {
    const ERL_NIF_TERM *t;
    int n = 0;
    if (enif_is_identical(v, A_none))
        return option_rc(weida_amqp_connection_options_set_sasl_none(o));
    if (enif_is_identical(v, AT_anonymous))
        return option_rc(weida_amqp_connection_options_set_sasl_anonymous(o));
    if (!enif_get_tuple(env, v, &n, &t))
        return OPTIONS_BADARG;
    if (n == 3 && enif_is_identical(t[0], AT_plain)) {
        char *user = NULL, *password = NULL;
        if (!get_text(env, t[1], &user))
            return OPTIONS_BADARG;
        if (!get_text(env, t[2], &password)) {
            enif_free(user);
            return OPTIONS_BADARG;
        }
        int rc = option_rc(weida_amqp_connection_options_set_sasl_plain(o, user, password));
        memset(password, 0, strlen(password));
        enif_free(user);
        enif_free(password);
        return rc;
    }
    if (n == 2 && enif_is_identical(t[0], AT_external)) {
        char *authzid = NULL;
        if (!get_optional_text(env, t[1], &authzid))
            return OPTIONS_BADARG;
        int rc = option_rc(weida_amqp_connection_options_set_sasl_external(o, authzid));
        if (authzid)
            enif_free(authzid);
        return rc;
    }
    return OPTIONS_BADARG;
}

#define OPTION_SASL(setter, ...) rc = set_sasl(env, v_, target);

static int build_source(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_source **out);
static int build_target(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_target **out);

/* A terminus map, built, set and dropped. */
#define OPTION_SOURCE(setter, ...) \
    weida_amqp_source *s_ = NULL; \
    rc = build_source(env, v_, &s_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, s_)); \
        weida_amqp_source_drop(s_); \
    }
#define OPTION_TARGET(setter, ...) \
    weida_amqp_target *t_ = NULL; \
    rc = build_target(env, v_, &t_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, t_)); \
        weida_amqp_target_drop(t_); \
    }

#define SOURCE(X) \
    X(TEXT, address, weida_amqp_source_set_address) \
    X(INT, durable, weida_amqp_source_set_durable) \
    X(INT, expiry_policy, weida_amqp_source_set_expiry_policy) \
    X(U32, timeout, weida_amqp_source_set_timeout) \
    X(BOOL, dynamic, weida_amqp_source_set_dynamic) \
    X(OCTETS, dynamic_node_properties, weida_amqp_source_set_dynamic_node_properties) \
    X(INT, distribution_mode, weida_amqp_source_set_distribution_mode) \
    X(OCTETS, filter, weida_amqp_source_set_filter) \
    X(OCTETS, default_outcome, weida_amqp_source_set_default_outcome) \
    X(TEXTS, outcomes, weida_amqp_source_add_outcome) \
    X(TEXTS, capabilities, weida_amqp_source_add_capability)
APPLY_OPTIONS(apply_source, weida_amqp_source, SOURCE)

#define TARGET(X) \
    X(TEXT, address, weida_amqp_target_set_address) \
    X(INT, durable, weida_amqp_target_set_durable) \
    X(INT, expiry_policy, weida_amqp_target_set_expiry_policy) \
    X(U32, timeout, weida_amqp_target_set_timeout) \
    X(BOOL, dynamic, weida_amqp_target_set_dynamic) \
    X(OCTETS, dynamic_node_properties, weida_amqp_target_set_dynamic_node_properties) \
    X(TEXTS, capabilities, weida_amqp_target_add_capability)
APPLY_OPTIONS(apply_target, weida_amqp_target, TARGET)

#define CONNECTION_OPTIONS(X) \
    X(SKIP, container_id, -) \
    X(OPTIONAL_TEXT, hostname, weida_amqp_connection_options_set_hostname) \
    X(U32, max_frame_size, weida_amqp_connection_options_set_max_frame_size) \
    X(U16, channel_max, weida_amqp_connection_options_set_channel_max) \
    X(I64, idle_time_out_ms, weida_amqp_connection_options_set_idle_time_out_ms) \
    X(U64, handshake_timeout_ms, weida_amqp_connection_options_set_handshake_timeout_ms) \
    X(U64, close_budget_ms, weida_amqp_connection_options_set_close_budget_ms) \
    X(U64, write_timeout_ms, weida_amqp_connection_options_set_write_timeout_ms) \
    X(U64, max_resolved_addresses, weida_amqp_connection_options_set_max_resolved_addresses) \
    X(TEXTS, offered_capabilities, weida_amqp_connection_options_add_offered_capability) \
    X(TEXTS, desired_capabilities, weida_amqp_connection_options_add_desired_capability) \
    X(INT, tls_mode, weida_amqp_connection_options_set_tls_mode) \
    X(TEXT, tls_server_name, weida_amqp_connection_options_set_tls_server_name) \
    X(SASL, sasl, -) \
    X(TLS_CLIENT, tls, weida_amqp_connection_options_set_tls)
APPLY_OPTIONS(apply_connection_options, weida_amqp_connection_options, CONNECTION_OPTIONS)

#define SESSION_OPTIONS(X) \
    X(U32, incoming_window, weida_amqp_session_options_set_incoming_window) \
    X(U32, outgoing_window, weida_amqp_session_options_set_outgoing_window) \
    X(U32, handle_max, weida_amqp_session_options_set_handle_max) \
    X(TEXTS, offered_capabilities, weida_amqp_session_options_add_offered_capability) \
    X(TEXTS, desired_capabilities, weida_amqp_session_options_add_desired_capability)
APPLY_OPTIONS(apply_session_options, weida_amqp_session_options, SESSION_OPTIONS)

/* `own` is the terminus of this end, which the constructor takes; `source`
 * or `target` the other end's. */
#define LINK_OPTIONS(X) \
    X(SKIP, name, -) \
    X(SKIP, role, -) \
    X(SKIP, own, -) \
    X(SOURCE, source, weida_amqp_link_options_set_source) \
    X(TARGET, target, weida_amqp_link_options_set_target) \
    X(INT, snd_settle_mode, weida_amqp_link_options_set_snd_settle_mode) \
    X(INT, rcv_settle_mode, weida_amqp_link_options_set_rcv_settle_mode) \
    X(I64, max_message_size, weida_amqp_link_options_set_max_message_size) \
    X(U32, initial_delivery_count, weida_amqp_link_options_set_initial_delivery_count) \
    X(TEXTS, offered_capabilities, weida_amqp_link_options_add_offered_capability) \
    X(TEXTS, desired_capabilities, weida_amqp_link_options_add_desired_capability)
APPLY_OPTIONS(apply_link_options, weida_amqp_link_options, LINK_OPTIONS)

#define MESSAGE(X) \
    X(SKIP, body, -) \
    X(BOOL, durable, weida_amqp_message_set_durable) \
    X(U8, priority, weida_amqp_message_set_priority) \
    X(I64, ttl_ms, weida_amqp_message_set_ttl_ms) \
    X(BOOL, first_acquirer, weida_amqp_message_set_first_acquirer) \
    X(U32, delivery_count, weida_amqp_message_set_delivery_count) \
    X(ID, message_id, set_message_id) \
    X(ID, correlation_id, set_correlation_id) \
    X(OCTETS, user_id, weida_amqp_message_set_user_id) \
    X(TEXT, to, weida_amqp_message_set_to) \
    X(TEXT, subject, weida_amqp_message_set_subject) \
    X(TEXT, reply_to, weida_amqp_message_set_reply_to) \
    X(TEXT, content_type, weida_amqp_message_set_content_type) \
    X(TEXT, content_encoding, weida_amqp_message_set_content_encoding) \
    X(TEXT, group_id, weida_amqp_message_set_group_id) \
    X(TEXT, reply_to_group_id, weida_amqp_message_set_reply_to_group_id) \
    X(U32, group_sequence, weida_amqp_message_set_group_sequence) \
    X(I64, absolute_expiry_time, weida_amqp_message_set_absolute_expiry_time) \
    X(I64, creation_time, weida_amqp_message_set_creation_time) \
    X(PROPERTIES, application_properties, weida_amqp_message_set_property_encoded) \
    X(OCTETS, message_annotations, weida_amqp_message_set_message_annotations) \
    X(OCTETS, delivery_annotations, weida_amqp_message_set_delivery_annotations) \
    X(OCTETS, footer, weida_amqp_message_set_footer)
APPLY_OPTIONS(apply_message, weida_amqp_message, MESSAGE)

#define OUTCOME(X) \
    X(SKIP, kind, -) \
    X(SKIP, condition, -) \
    X(SKIP, description, -) \
    X(INT, delivery_failed, weida_amqp_outcome_set_delivery_failed) \
    X(INT, undeliverable_here, weida_amqp_outcome_set_undeliverable_here) \
    X(OCTETS, message_annotations, weida_amqp_outcome_set_message_annotations)
APPLY_OPTIONS(apply_outcome, weida_amqp_outcome, OUTCOME)

/* Each builder returns 0 with *out set, OPTIONS_BADARG for a term of the
 * wrong shape, or the negative status of the library call that refused,
 * whose record is this thread's; *out is NULL then. */

static int build_source(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_source **out) {
    weida_amqp_source *s = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_amqp_source_new(&s);
    if (rc < 0)
        return rc;
    rc = apply_source(env, map, s);
    if (rc != 0) {
        weida_amqp_source_drop(s);
        return rc;
    }
    *out = s;
    return 0;
}

static int build_target(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_target **out) {
    weida_amqp_target *t = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_amqp_target_new(&t);
    if (rc < 0)
        return rc;
    rc = apply_target(env, map, t);
    if (rc != 0) {
        weida_amqp_target_drop(t);
        return rc;
    }
    *out = t;
    return 0;
}

/* #{container_id := Text, ...}: the CONNECTION_OPTIONS keys, validated as
 * a connect validates them. */
static int build_connection_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_connection_options **out) {
    weida_amqp_connection_options *o = NULL;
    ERL_NIF_TERM v;
    char *id = NULL;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_container_id, &v) || !get_text(env, v, &id))
        return OPTIONS_BADARG;
    int rc = weida_amqp_connection_options_new(id, &o);
    enif_free(id);
    if (rc < 0)
        return rc;
    rc = apply_connection_options(env, map, o);
    if (rc == 0)
        rc = option_rc(weida_amqp_connection_options_validate(o));
    if (rc != 0) {
        weida_amqp_connection_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

static int build_session_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_session_options **out) {
    weida_amqp_session_options *o = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_amqp_session_options_new(&o);
    if (rc < 0)
        return rc;
    rc = apply_session_options(env, map, o);
    if (rc != 0) {
        weida_amqp_session_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* #{name := Text, role := Role, own := Terminus, ...}: a sender's own
 * terminus is its target and a receiver's its source; validated. */
static int build_link_options(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_link_options **out) {
    weida_amqp_link_options *o = NULL;
    ERL_NIF_TERM v, own;
    char *name = NULL;
    int role = 0, rc;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_role, &v) || !enif_get_int(env, v, &role) ||
        !enif_get_map_value(env, map, AT_own, &own) || !enif_get_map_value(env, map, AT_name, &v) ||
        !get_text(env, v, &name))
        return OPTIONS_BADARG;
    if (role == WEIDA_AMQP_ROLE_SENDER) {
        weida_amqp_target *t = NULL;
        rc = build_target(env, own, &t);
        if (rc == 0) {
            rc = weida_amqp_link_options_sender(name, t, &o);
            weida_amqp_target_drop(t);
        }
    } else {
        weida_amqp_source *s = NULL;
        rc = build_source(env, own, &s);
        if (rc == 0) {
            rc = weida_amqp_link_options_receiver(name, s, &o);
            weida_amqp_source_drop(s);
        }
    }
    enif_free(name);
    if (rc != 0)
        return rc < 0 ? rc : OPTIONS_BADARG;
    rc = apply_link_options(env, map, o);
    if (rc == 0)
        rc = option_rc(weida_amqp_link_options_validate(o));
    if (rc != 0) {
        weida_amqp_link_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* Each section of a list of Bytes, added to an empty message with `add`
 * (one more data section, or one more amqp-sequence section of an encoded
 * list). */
static int add_sections(ErlNifEnv *env, ERL_NIF_TERM list, weida_amqp_message *m,
                        int (*add)(const weida_amqp_message *, const uint8_t *, size_t)) {
    ERL_NIF_TERM head;
    ErlNifBinary b;
    if (!enif_is_list(env, list))
        return OPTIONS_BADARG;
    while (enif_get_list_cell(env, list, &head, &list)) {
        if (!get_bytes(env, head, &b))
            return OPTIONS_BADARG;
        int rc = option_rc(add(m, octets(&b), b.size));
        if (rc != 0)
            return rc;
    }
    return 0;
}

/* #{body := {data, Bytes} | {value, Encoded} | {data_sections, [Bytes]} |
 * {sequence, [EncodedList]}, ...}: the MESSAGE keys. No section at all is
 * the empty message. */
static int build_message(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_message **out) {
    weida_amqp_message *m = NULL;
    ERL_NIF_TERM v;
    const ERL_NIF_TERM *body;
    int n = 0;
    ErlNifBinary b;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_body, &v) || !enif_get_tuple(env, v, &n, &body) ||
        n != 2)
        return OPTIONS_BADARG;
    int rc;
    if (enif_is_identical(body[0], AT_data) && get_bytes(env, body[1], &b)) {
        rc = weida_amqp_message_new_data(octets(&b), b.size, &m);
    } else if (enif_is_identical(body[0], AT_value) && get_bytes(env, body[1], &b)) {
        rc = weida_amqp_message_new_value(octets(&b), b.size, &m);
    } else if (enif_is_identical(body[0], AT_data_sections) || enif_is_identical(body[0], AT_sequence)) {
        rc = weida_amqp_message_new(&m);
        if (rc >= 0) {
            rc = add_sections(env, body[1], m,
                              enif_is_identical(body[0], AT_data_sections) ? weida_amqp_message_add_body_data
                                                                          : weida_amqp_message_add_body_sequence);
            if (rc != 0) {
                weida_amqp_message_drop(m);
                return rc;
            }
        }
    } else {
        return OPTIONS_BADARG;
    }
    if (rc < 0)
        return rc;
    rc = apply_message(env, map, m);
    if (rc != 0) {
        weida_amqp_message_drop(m);
        return rc;
    }
    *out = m;
    return 0;
}

/* #{kind := Kind, condition => Text, description => Text, ...}: the
 * OUTCOME keys; a condition is a rejection's error. */
static int build_outcome(ErlNifEnv *env, ERL_NIF_TERM map, weida_amqp_outcome **out) {
    weida_amqp_outcome *o = NULL;
    ERL_NIF_TERM v;
    int kind = 0;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_kind, &v) || !enif_get_int(env, v, &kind))
        return OPTIONS_BADARG;
    int rc = weida_amqp_outcome_new(kind, &o);
    if (rc < 0)
        return rc;
    rc = apply_outcome(env, map, o);
    if (rc == 0 && enif_get_map_value(env, map, AT_condition, &v)) {
        char *condition = NULL, *description = NULL;
        ERL_NIF_TERM d = A_undefined;
        (void)enif_get_map_value(env, map, AT_description, &d);
        if (!get_text(env, v, &condition)) {
            rc = OPTIONS_BADARG;
        } else if (!get_optional_text(env, d, &description)) {
            rc = OPTIONS_BADARG;
        } else {
            rc = option_rc(weida_amqp_outcome_set_error(o, condition, description));
        }
        if (condition)
            enif_free(condition);
        if (description)
            enif_free(description);
    }
    if (rc != 0) {
        weida_amqp_outcome_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : fail(env, rc);
}

/* ---- the library and its constants ---- */

#define CONSTANT(c) {"WEIDA_AMQP_" #c, (int64_t)(WEIDA_AMQP_##c)},

/* Every constant of weida_amqp.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(EIO) CONSTANT(ERUNTIME) CONSTANT(EDECODE) CONSTANT(EENCODE)
    CONSTANT(EBAD_PROTOCOL_HEADER) CONSTANT(ESECURITY_LAYER_REQUIRED) CONSTANT(EVERSION_MISMATCH)
    CONSTANT(ESASL) CONSTANT(ENO_SHARED_SASL_MECHANISM) CONSTANT(ETLS) CONSTANT(ECONNECTION_CLOSED)
    CONSTANT(ELOCAL) CONSTANT(EIDLE_TIMEOUT) CONSTANT(EWRITE_TIMEOUT) CONSTANT(EHANDSHAKE_TIMEOUT)
    CONSTANT(ECONNECTION_GONE) CONSTANT(ECONFIGURATION) CONSTANT(EAGAIN) CONSTANT(EINTR)
    CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN) CONSTANT(SOURCE_DESCRIPTOR)
    CONSTANT(TARGET_DESCRIPTOR) CONSTANT(TLS_VERIFY_PEER) CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(TLS_MODE_NONE) CONSTANT(TLS_MODE_LAYERED) CONSTANT(TLS_MODE_DIRECT) CONSTANT(ROLE_SENDER)
    CONSTANT(ROLE_RECEIVER) CONSTANT(SND_SETTLE_MODE_UNSETTLED) CONSTANT(SND_SETTLE_MODE_SETTLED)
    CONSTANT(SND_SETTLE_MODE_MIXED) CONSTANT(RCV_SETTLE_MODE_FIRST) CONSTANT(RCV_SETTLE_MODE_SECOND)
    CONSTANT(DURABILITY_NONE) CONSTANT(DURABILITY_CONFIGURATION) CONSTANT(DURABILITY_UNSETTLED_STATE)
    CONSTANT(EXPIRY_POLICY_LINK_DETACH) CONSTANT(EXPIRY_POLICY_SESSION_END)
    CONSTANT(EXPIRY_POLICY_CONNECTION_CLOSE) CONSTANT(EXPIRY_POLICY_NEVER)
    CONSTANT(DISTRIBUTION_MODE_MOVE) CONSTANT(DISTRIBUTION_MODE_COPY) CONSTANT(SASL_CODE_OK)
    CONSTANT(SASL_CODE_AUTH) CONSTANT(SASL_CODE_SYS) CONSTANT(SASL_CODE_SYS_PERM)
    CONSTANT(SASL_CODE_SYS_TEMP) CONSTANT(OUTCOME_ACCEPTED) CONSTANT(OUTCOME_REJECTED)
    CONSTANT(OUTCOME_RELEASED) CONSTANT(OUTCOME_MODIFIED) CONSTANT(SETTLEMENT_NOTHING)
    CONSTANT(SETTLEMENT_SETTLED) CONSTANT(SETTLEMENT_PROVISIONAL) CONSTANT(SETTLEMENT_PROGRESS)
    CONSTANT(CONNECTION_STATE_OPEN) CONSTANT(CONNECTION_STATE_CLOSING) CONSTANT(CONNECTION_STATE_CLOSED)
    CONSTANT(CONNECTION_STATE_FAILED) CONSTANT(SESSION_STATE_BEGINNING) CONSTANT(SESSION_STATE_BEGUN)
    CONSTANT(SESSION_STATE_ENDING) CONSTANT(SESSION_STATE_DISCARDING) CONSTANT(SESSION_STATE_ENDED)
    CONSTANT(LINK_STATE_ATTACHING) CONSTANT(LINK_STATE_ATTACHED) CONSTANT(LINK_STATE_DETACHING)
    CONSTANT(LINK_STATE_DETACHED) CONSTANT(LINK_EVENT_DELIVERY) CONSTANT(LINK_EVENT_OUTCOME)
    CONSTANT(LINK_EVENT_FLOW) CONSTANT(LINK_EVENT_DETACHED) CONSTANT(SESSION_EVENT_ENDED)
    CONSTANT(VALUE_NULL) CONSTANT(VALUE_BOOLEAN) CONSTANT(VALUE_UBYTE) CONSTANT(VALUE_USHORT)
    CONSTANT(VALUE_UINT) CONSTANT(VALUE_ULONG) CONSTANT(VALUE_BYTE) CONSTANT(VALUE_SHORT)
    CONSTANT(VALUE_INT) CONSTANT(VALUE_LONG) CONSTANT(VALUE_FLOAT) CONSTANT(VALUE_DOUBLE)
    CONSTANT(VALUE_DECIMAL32) CONSTANT(VALUE_DECIMAL64) CONSTANT(VALUE_DECIMAL128) CONSTANT(VALUE_CHAR)
    CONSTANT(VALUE_TIMESTAMP) CONSTANT(VALUE_UUID) CONSTANT(VALUE_BINARY) CONSTANT(VALUE_STRING)
    CONSTANT(VALUE_SYMBOL) CONSTANT(VALUE_LIST) CONSTANT(VALUE_MAP) CONSTANT(VALUE_ARRAY)
    CONSTANT(VALUE_DESCRIBED) CONSTANT(MESSAGE_ID_ULONG) CONSTANT(MESSAGE_ID_UUID)
    CONSTANT(MESSAGE_ID_BINARY) CONSTANT(MESSAGE_ID_STRING) CONSTANT(BODY_EMPTY) CONSTANT(BODY_DATA)
    CONSTANT(BODY_SEQUENCE) CONSTANT(BODY_VALUE) CONSTANT(DEFAULT_MAX_FRAME_SIZE)
    CONSTANT(DEFAULT_IDLE_TIME_OUT_MS) CONSTANT(DEFAULT_CHANNEL_MAX) CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS) CONSTANT(DEFAULT_WRITE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES) CONSTANT(MAX_TIMEOUT_MS) CONSTANT(PORT) CONSTANT(SECURE_PORT)
    CONSTANT(DEFAULT_HANDLE_MAX) CONSTANT(DEFAULT_WINDOW) CONSTANT(DEFAULT_MAX_MESSAGE_SIZE)
    CONSTANT(MAX_QUEUED_REPORTS) CONSTANT(DEFAULT_MAX_UNSETTLED) CONSTANT(OUTGOING_QUEUE)
    CONSTANT(MIN_KEEPALIVE_MS) CONSTANT(SASL_MAX_ROUNDS)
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

/* unmapped_channel_condition() -> Binary */
NIF(nif_unmapped_channel_condition) {
    return text0_out(env, weida_amqp_unmapped_channel_condition());
}

/* ---- context ---- */

NIF(nif_context_owned) {
    uint64_t threads = 0;
    weida_amqp_context *out = NULL;
    if (!get_u64(env, argv[0], &threads))
        return enif_make_badarg(env);
    int rc = weida_amqp_context_owned(threads, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_context, out);
}

/* ---- the shapes of this library's functions ---- */

/* `<name>(Op) -> {ok, Value} | again | {error, _}`: an op's wait whose
 * result is a value handle, copied out by `value` and dropped. */
#define OP_WAIT_VALUE(name, t, u, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        weida_amqp_##u *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_amqp_##t##_wait(h->ptr, 0, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, value(env, out)); \
    }

/* `<name>(H, Condition, Description) -> {ok, Op}`: `f(h, condition,
 * description, &op)`, each text optional (`undefined`). */
#define CONDITIONED(name, k, f, op_t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        char *condition = NULL, *description = NULL; \
        if (!h || !get_optional_text(env, argv[1], &condition)) \
            return enif_make_badarg(env); \
        if (!get_optional_text(env, argv[2], &description)) { \
            if (condition) \
                enif_free(condition); \
            return enif_make_badarg(env); \
        } \
        weida_amqp_##op_t *op = NULL; \
        int rc = -ABI_ECLOSED; \
        bool live = lock_live(h); \
        if (live) { \
            rc = f(h->ptr, condition, description, &op); \
            unlock(h); \
        } \
        if (condition) \
            enif_free(condition); \
        if (description) \
            enif_free(description); \
        if (!live) \
            return closed(env); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##op_t, op); \
    }

/* `<name>(H, N) -> {ok, Op}`: `f(h, n, &op)` for a uint32_t `n` (a credit,
 * a delivery-id). */
#define WITH_U32(name, k, f, op_t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        uint32_t n = 0; \
        if (!h || !get_u32(env, argv[1], &n)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        weida_amqp_##op_t *op = NULL; \
        int rc = f(h->ptr, n, &op); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##op_t, op); \
    }

/* `<name>(H) -> {ok, Value} | again | {error, _}`: an accessor `f(h, &out)`
 * of a link or a session, which answers -EAGAIN while an operation of the
 * same object runs; the value handle copied out by `value` and dropped. */
#define ACCESSOR(name, k, f, u, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        weida_amqp_##u *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = f(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, value(env, out)); \
    }

/* ACCESSOR for a getter that answers 1 with a value or 0 without one:
 * {ok, Value} or {ok, undefined}. */
#define OPTIONAL_ACCESSOR(name, k, f, u, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        weida_amqp_##u *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = f(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, rc == 1 && out ? value(env, out) : A_undefined); \
    }

/* `<name>(H) -> {ok, N} | {ok, undefined} | again | {error, _}`: an
 * accessor writing an integer of type `ctype` when it answers 1. */
#define OPTIONAL_NUMBER(name, k, f, ctype) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        ctype out = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = f(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, rc == 1 ? enif_make_uint(env, out) : A_undefined); \
    }

/* `<name>(H) -> {ok, boolean()} | again | {error, _}`: an int accessor
 * answering 1 or 0. */
#define BOOL_ACCESSOR(name, k, f) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = f(h->ptr); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, bool_out(rc == 1)); \
    }

/* `<name>(H) -> {ok, Value} | eof | again | {error, _}`: a take with
 * timeout 0 (`f(h, 0, &out)`), `eof` once the stream ended (0 and NULL). */
#define TAKE(name, k, f, u, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        weida_amqp_##u *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = f(h->ptr, 0, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        if (!out) \
            return A_eof; \
        return ok_tuple(env, value(env, out)); \
    }

/* ---- connections ---- */

/* connection_connect(Ctx, Host, Port, Options) -> {ok, Op}: the options
 * built and validated first, so a refused configuration starts nothing. */
NIF(nif_connection_connect) {
    struct handle *h = handle_arg(env, argv[0], K_context);
    char *host = NULL;
    uint16_t port = 0;
    if (!h || !get_u16(env, argv[2], &port) || !get_text(env, argv[1], &host))
        return enif_make_badarg(env);
    weida_amqp_connection_options *o = NULL;
    int rc = build_connection_options(env, argv[3], &o);
    if (rc != 0) {
        enif_free(host);
        return refused(env, rc);
    }
    if (!lock_live(h)) {
        enif_free(host);
        weida_amqp_connection_options_drop(o);
        return closed(env);
    }
    weida_amqp_connection_connect_op *op = NULL;
    rc = weida_amqp_connection_connect(h->ptr, host, port, o, &op);
    unlock(h);
    enif_free(host);
    weida_amqp_connection_options_drop(o);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_connection_connect_op, op);
}

OP_WAIT_HANDLE(nif_connection_connect_op_wait, connection_connect_op, connection)

/* connection_options_validate(Options) -> {ok, Settings}: what a connect
 * would use, read back. */
NIF(nif_connection_options_validate) {
    weida_amqp_connection_options *o = NULL;
    int rc = build_connection_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    return ok_tuple(env, options_value(env, o));
}

/* connection_begin(Conn, Options | undefined) -> {ok, Op} */
NIF(nif_connection_begin) {
    struct handle *h = handle_arg(env, argv[0], K_connection);
    weida_amqp_session_options *o = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!enif_is_identical(argv[1], A_undefined)) {
        int rc = build_session_options(env, argv[1], &o);
        if (rc != 0)
            return refused(env, rc);
    }
    if (!lock_live(h)) {
        weida_amqp_session_options_drop(o);
        return closed(env);
    }
    weida_amqp_connection_begin_op *op = NULL;
    int rc = weida_amqp_connection_begin(h->ptr, o, &op);
    unlock(h);
    weida_amqp_session_options_drop(o);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_connection_begin_op, op);
}

OP_WAIT_HANDLE(nif_connection_begin_op_wait, connection_begin_op, session)
CONDITIONED(nif_connection_close, connection, weida_amqp_connection_close, connection_close_op)
OP_WAIT0(nif_connection_close_op_wait, connection_close_op)
FROM1(nif_connection_closed, connection, weida_amqp_connection_closed, connection_closed_op)
OP_WAIT_VALUE(nif_connection_closed_op_wait, connection_closed_op, state, state_value)

/* `connection_<x>(Conn) -> {ok, Value} | {error, _}`: never `again`. */
ACCESSOR(nif_connection_state, connection, weida_amqp_connection_state, state, state_value)
ACCESSOR(nif_connection_remote, connection, weida_amqp_connection_remote, remote_open, remote_value)
ACCESSOR(nif_connection_get_options, connection, weida_amqp_connection_get_options, connection_options,
         options_value)

/* ---- sessions ---- */

/* session_attach(Session, LinkOptions) -> {ok, Op}: the link options built
 * and validated first. */
NIF(nif_session_attach) {
    struct handle *h = handle_arg(env, argv[0], K_session);
    weida_amqp_link_options *o = NULL;
    if (!h)
        return enif_make_badarg(env);
    int rc = build_link_options(env, argv[1], &o);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_amqp_link_options_drop(o);
        return closed(env);
    }
    weida_amqp_session_attach_op *op = NULL;
    rc = weida_amqp_session_attach(h->ptr, o, &op);
    unlock(h);
    weida_amqp_link_options_drop(o);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_session_attach_op, op);
}

OP_WAIT_HANDLE(nif_session_attach_op_wait, session_attach_op, link)

/* link_options_validate(LinkOptions) -> {ok, Settings}: what an attach
 * would send, read back. */
NIF(nif_link_options_validate) {
    weida_amqp_link_options *o = NULL;
    int rc = build_link_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    return ok_tuple(env, link_options_value(env, o));
}

/* session_options_new(SessionOptions) -> {ok, Settings}: what a begin of
 * these options would send, read back. */
NIF(nif_session_options_new) {
    weida_amqp_session_options *o = NULL;
    int rc = build_session_options(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    return ok_tuple(env, session_options_value(env, o));
}

/* session_flow(Session, Echo) -> {ok, Op} */
NIF(nif_session_flow) {
    struct handle *h = handle_arg(env, argv[0], K_session);
    int echo = 0;
    if (!h || !get_bool(env, argv[1], &echo))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_amqp_session_flow_op *op = NULL;
    int rc = weida_amqp_session_flow(h->ptr, echo, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_session_flow_op, op);
}

OP_WAIT0(nif_session_flow_op_wait, session_flow_op)
CONDITIONED(nif_session_end, session, weida_amqp_session_end, session_end_op)
OP_WAIT0(nif_session_end_op_wait, session_end_op)

/* session_outgoing_channel(Session) -> Channel */
NIF(nif_session_outgoing_channel) {
    struct handle *h = handle_arg(env, argv[0], K_session);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    unsigned channel = weida_amqp_session_outgoing_channel(h->ptr);
    unlock(h);
    return enif_make_uint(env, channel);
}

OPTIONAL_NUMBER(nif_session_incoming_channel, session, weida_amqp_session_incoming_channel, uint16_t)
ACCESSOR(nif_session_get_state, session, weida_amqp_session_get_state, session_state, session_state_value)
ACCESSOR(nif_session_windows, session, weida_amqp_session_windows, windows, windows_value)
BOOL_ACCESSOR(nif_session_may_send, session, weida_amqp_session_may_send)
TAKE(nif_session_next_event, session, weida_amqp_session_next_event, session_event, session_event_value)

/* ---- links ---- */

WITH_U32(nif_link_grant_credit, link, weida_amqp_link_grant_credit, link_grant_credit_op)
OP_WAIT0(nif_link_grant_credit_op_wait, link_grant_credit_op)
FROM1(nif_link_drain, link, weida_amqp_link_drain, link_drain_op)
OP_WAIT0(nif_link_drain_op_wait, link_drain_op)
FROM1(nif_link_stop, link, weida_amqp_link_stop, link_stop_op)
OP_WAIT0(nif_link_stop_op_wait, link_stop_op)
FROM1(nif_link_replenish_session_window, link, weida_amqp_link_replenish_session_window,
      link_replenish_session_window_op)
OP_WAIT0(nif_link_replenish_session_window_op_wait, link_replenish_session_window_op)
WITH_U32(nif_link_accept, link, weida_amqp_link_accept, link_accept_op)
OP_WAIT0(nif_link_accept_op_wait, link_accept_op)
WITH_U32(nif_link_release, link, weida_amqp_link_release, link_release_op)
OP_WAIT0(nif_link_release_op_wait, link_release_op)
OP_WAIT0(nif_link_reject_op_wait, link_reject_op)
OP_WAIT0(nif_link_modify_op_wait, link_modify_op)
OP_WAIT0(nif_link_settle_op_wait, link_settle_op)
WITH_U32(nif_link_settled, link, weida_amqp_link_settled, link_settled_op)
OP_WAIT_VALUE(nif_link_settled_op_wait, link_settled_op, outcome, outcome_value)
OP_WAIT_VALUE(nif_link_send_op_wait, link_send_op, sent, sent_value)
OP_WAIT_VALUE(nif_link_send_payload_op_wait, link_send_payload_op, sent, sent_value)
OP_WAIT0(nif_link_detach_op_wait, link_detach_op)

/* link_reject(Link, DeliveryId, Condition, Description) -> {ok, Op} */
NIF(nif_link_reject) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    uint32_t id = 0;
    char *condition = NULL, *description = NULL;
    if (!h || !get_u32(env, argv[1], &id) || !get_optional_text(env, argv[2], &condition))
        return enif_make_badarg(env);
    if (!get_optional_text(env, argv[3], &description)) {
        if (condition)
            enif_free(condition);
        return enif_make_badarg(env);
    }
    weida_amqp_link_reject_op *op = NULL;
    int rc = -ABI_ECLOSED;
    bool live = lock_live(h);
    if (live) {
        rc = weida_amqp_link_reject(h->ptr, id, condition, description, &op);
        unlock(h);
    }
    if (condition)
        enif_free(condition);
    if (description)
        enif_free(description);
    if (!live)
        return closed(env);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_reject_op, op);
}

/* link_modify(Link, DeliveryId, DeliveryFailed, UndeliverableHere) ->
 * {ok, Op}: each flag 1, 0, or negative for none. */
NIF(nif_link_modify) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    uint32_t id = 0;
    int failed = -1, undeliverable = -1;
    if (!h || !get_u32(env, argv[1], &id) || !enif_get_int(env, argv[2], &failed) ||
        !enif_get_int(env, argv[3], &undeliverable))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_amqp_link_modify_op *op = NULL;
    int rc = weida_amqp_link_modify(h->ptr, id, failed, undeliverable, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_modify_op, op);
}

/* link_settle(Link, First, Last, Outcome) -> {ok, Op} */
NIF(nif_link_settle) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    uint32_t first = 0, last = 0;
    if (!h || !get_u32(env, argv[1], &first) || !get_u32(env, argv[2], &last))
        return enif_make_badarg(env);
    weida_amqp_outcome *o = NULL;
    int rc = build_outcome(env, argv[3], &o);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_amqp_outcome_drop(o);
        return closed(env);
    }
    weida_amqp_link_settle_op *op = NULL;
    rc = weida_amqp_link_settle(h->ptr, first, last, o, &op);
    unlock(h);
    weida_amqp_outcome_drop(o);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_settle_op, op);
}

/* link_send(Link, Message) -> {ok, Op} */
NIF(nif_link_send) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    weida_amqp_message *m = NULL;
    if (!h)
        return enif_make_badarg(env);
    int rc = build_message(env, argv[1], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_amqp_message_drop(m);
        return closed(env);
    }
    weida_amqp_link_send_op *op = NULL;
    rc = weida_amqp_link_send(h->ptr, m, &op);
    unlock(h);
    weida_amqp_message_drop(m);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_send_op, op);
}

/* link_send_payload(Link, Octets) -> {ok, Op} */
NIF(nif_link_send_payload) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    ErlNifBinary b;
    if (!h || !get_bytes(env, argv[1], &b))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_amqp_link_send_payload_op *op = NULL;
    int rc = weida_amqp_link_send_payload(h->ptr, octets(&b), b.size, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_send_payload_op, op);
}

/* link_detach(Link, Closed, Condition, Description) -> {ok, Op} */
NIF(nif_link_detach) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    int closing = 1;
    char *condition = NULL, *description = NULL;
    if (!h || !get_bool(env, argv[1], &closing) || !get_optional_text(env, argv[2], &condition))
        return enif_make_badarg(env);
    if (!get_optional_text(env, argv[3], &description)) {
        if (condition)
            enif_free(condition);
        return enif_make_badarg(env);
    }
    weida_amqp_link_detach_op *op = NULL;
    int rc = -ABI_ECLOSED;
    bool live = lock_live(h);
    if (live) {
        rc = weida_amqp_link_detach(h->ptr, closing, condition, description, &op);
        unlock(h);
    }
    if (condition)
        enif_free(condition);
    if (description)
        enif_free(description);
    if (!live)
        return closed(env);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_link_detach_op, op);
}

TEXT_GETTER(nif_link_name, link, name)

/* link_role(Link) -> Role (the header's integer) */
NIF(nif_link_role) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int role = weida_amqp_link_role(h->ptr);
    unlock(h);
    return enif_make_int(env, role);
}

/* link_output_handle(Link) -> Handle */
NIF(nif_link_output_handle) {
    struct handle *h = handle_arg(env, argv[0], K_link);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    uint32_t handle = weida_amqp_link_output_handle(h->ptr);
    unlock(h);
    return enif_make_uint(env, handle);
}

OPTIONAL_NUMBER(nif_link_input_handle, link, weida_amqp_link_input_handle, uint32_t)
ACCESSOR(nif_link_get_state, link, weida_amqp_link_get_state, link_state, link_state_value)
OPTIONAL_ACCESSOR(nif_link_negotiated, link, weida_amqp_link_negotiated, negotiated, negotiated_value)
OPTIONAL_ACCESSOR(nif_link_remote_source, link, weida_amqp_link_remote_source, source, source_value)
OPTIONAL_ACCESSOR(nif_link_remote_target, link, weida_amqp_link_remote_target, target, target_value)
ACCESSOR(nif_link_credit, link, weida_amqp_link_credit, credit, credit_value)
BOOL_ACCESSOR(nif_link_may_send, link, weida_amqp_link_may_send)
ACCESSOR(nif_link_unsettled, link, weida_amqp_link_unsettled, unsettled, unsettled_value)
TAKE(nif_link_next_event, link, weida_amqp_link_next_event, link_event, link_event_value)
TAKE(nif_link_next_delivery, link, weida_amqp_link_next_delivery, delivery, delivery_value)

/* ---- values a caller builds, and the ones it reads ---- */

/* message_encode(Message) -> {ok, Octets} */
NIF(nif_message_encode) {
    weida_amqp_message *m = NULL;
    int rc = build_message(env, argv[0], &m);
    if (rc != 0)
        return refused(env, rc);
    weida_amqp_bytes *bytes = NULL;
    rc = weida_amqp_message_encode(m, &bytes);
    if (rc < 0) {
        ERL_NIF_TERM failed = fail(env, rc);
        weida_amqp_message_drop(m);
        return failed;
    }
    weida_amqp_message_drop(m);
    return bytes_value(env, bytes);
}

/* message_decode(Octets) -> {ok, Sections}: sections_value's map and
 * `bare_message`, the octets of the bare message (what a signature covers). */
NIF(nif_message_decode) {
    ErlNifBinary b;
    if (!get_bytes(env, argv[0], &b))
        return enif_make_badarg(env);
    weida_amqp_message *m = NULL;
    size_t offset = 0, length = 0;
    int rc = weida_amqp_message_decode(octets(&b), b.size, &m, &offset, &length, NULL);
    if (rc < 0)
        return fail(env, rc);
    ERL_NIF_TERM sections = sections_value(env, m);
    ERL_NIF_TERM bare = enif_is_binary(env, argv[0]) ? enif_make_sub_binary(env, argv[0], offset, length)
                                                     : binary_out(env, b.data + offset, length);
    put(env, &sections, AT_bare_message, bare);
    return ok_tuple(env, sections);
}

/* `<kind>_encode(Terminus) -> {ok, Octets}` and `<kind>_decode(Octets) ->
 * {ok, Terminus}` (`to_value`, `from_value`). */
#define TERMINUS_CODEC(t) \
    NIF(nif_##t##_encode) { \
        weida_amqp_##t *x = NULL; \
        int rc = build_##t(env, argv[0], &x); \
        if (rc != 0) \
            return refused(env, rc); \
        weida_amqp_bytes *bytes = NULL; \
        rc = weida_amqp_##t##_encode(x, &bytes); \
        if (rc < 0) { \
            ERL_NIF_TERM failed = fail(env, rc); \
            weida_amqp_##t##_drop(x); \
            return failed; \
        } \
        weida_amqp_##t##_drop(x); \
        return bytes_value(env, bytes); \
    } \
    NIF(nif_##t##_decode) { \
        ErlNifBinary b; \
        if (!get_bytes(env, argv[0], &b)) \
            return enif_make_badarg(env); \
        weida_amqp_##t *x = NULL; \
        int rc = weida_amqp_##t##_decode(octets(&b), b.size, &x); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, t##_value(env, x)); \
    }

TERMINUS_CODEC(source)
TERMINUS_CODEC(target)

/* outcome_new(Outcome) -> {ok, Outcome}: built as a settle builds it, and
 * read back. */
NIF(nif_outcome_new) {
    weida_amqp_outcome *o = NULL;
    int rc = build_outcome(env, argv[0], &o);
    if (rc != 0)
        return refused(env, rc);
    return ok_tuple(env, outcome_value(env, o));
}

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"unmapped_channel_condition", 0, nif_unmapped_channel_condition, 0},
    {"context_owned", 1, nif_context_owned, 0},
    {"connection_connect", 4, nif_connection_connect, 0},
    {"connection_connect_op_wait", 1, nif_connection_connect_op_wait, 0},
    {"connection_options_validate", 1, nif_connection_options_validate, 0},
    {"connection_begin", 2, nif_connection_begin, 0},
    {"connection_begin_op_wait", 1, nif_connection_begin_op_wait, 0},
    {"connection_close", 3, nif_connection_close, 0},
    {"connection_close_op_wait", 1, nif_connection_close_op_wait, 0},
    {"connection_closed", 1, nif_connection_closed, 0},
    {"connection_closed_op_wait", 1, nif_connection_closed_op_wait, 0},
    {"connection_state", 1, nif_connection_state, 0},
    {"connection_remote", 1, nif_connection_remote, 0},
    {"connection_get_options", 1, nif_connection_get_options, 0},
    {"session_attach", 2, nif_session_attach, 0},
    {"session_attach_op_wait", 1, nif_session_attach_op_wait, 0},
    {"link_options_validate", 1, nif_link_options_validate, 0},
    {"session_options_new", 1, nif_session_options_new, 0},
    {"session_flow", 2, nif_session_flow, 0},
    {"session_flow_op_wait", 1, nif_session_flow_op_wait, 0},
    {"session_end", 3, nif_session_end, 0},
    {"session_end_op_wait", 1, nif_session_end_op_wait, 0},
    {"session_outgoing_channel", 1, nif_session_outgoing_channel, 0},
    {"session_incoming_channel", 1, nif_session_incoming_channel, 0},
    {"session_get_state", 1, nif_session_get_state, 0},
    {"session_windows", 1, nif_session_windows, 0},
    {"session_may_send", 1, nif_session_may_send, 0},
    {"session_next_event", 1, nif_session_next_event, 0},
    {"link_grant_credit", 2, nif_link_grant_credit, 0},
    {"link_grant_credit_op_wait", 1, nif_link_grant_credit_op_wait, 0},
    {"link_drain", 1, nif_link_drain, 0},
    {"link_drain_op_wait", 1, nif_link_drain_op_wait, 0},
    {"link_stop", 1, nif_link_stop, 0},
    {"link_stop_op_wait", 1, nif_link_stop_op_wait, 0},
    {"link_replenish_session_window", 1, nif_link_replenish_session_window, 0},
    {"link_replenish_session_window_op_wait", 1, nif_link_replenish_session_window_op_wait, 0},
    {"link_accept", 2, nif_link_accept, 0},
    {"link_accept_op_wait", 1, nif_link_accept_op_wait, 0},
    {"link_reject", 4, nif_link_reject, 0},
    {"link_reject_op_wait", 1, nif_link_reject_op_wait, 0},
    {"link_release", 2, nif_link_release, 0},
    {"link_release_op_wait", 1, nif_link_release_op_wait, 0},
    {"link_modify", 4, nif_link_modify, 0},
    {"link_modify_op_wait", 1, nif_link_modify_op_wait, 0},
    {"link_settle", 4, nif_link_settle, 0},
    {"link_settle_op_wait", 1, nif_link_settle_op_wait, 0},
    {"link_settled", 2, nif_link_settled, 0},
    {"link_settled_op_wait", 1, nif_link_settled_op_wait, 0},
    {"link_send", 2, nif_link_send, 0},
    {"link_send_op_wait", 1, nif_link_send_op_wait, 0},
    {"link_send_payload", 2, nif_link_send_payload, 0},
    {"link_send_payload_op_wait", 1, nif_link_send_payload_op_wait, 0},
    {"link_detach", 4, nif_link_detach, 0},
    {"link_detach_op_wait", 1, nif_link_detach_op_wait, 0},
    {"link_name", 1, nif_link_name, 0},
    {"link_role", 1, nif_link_role, 0},
    {"link_output_handle", 1, nif_link_output_handle, 0},
    {"link_input_handle", 1, nif_link_input_handle, 0},
    {"link_get_state", 1, nif_link_get_state, 0},
    {"link_negotiated", 1, nif_link_negotiated, 0},
    {"link_remote_source", 1, nif_link_remote_source, 0},
    {"link_remote_target", 1, nif_link_remote_target, 0},
    {"link_credit", 1, nif_link_credit, 0},
    {"link_may_send", 1, nif_link_may_send, 0},
    {"link_unsettled", 1, nif_link_unsettled, 0},
    {"link_next_event", 1, nif_link_next_event, 0},
    {"link_next_delivery", 1, nif_link_next_delivery, 0},
    {"message_encode", 1, nif_message_encode, 0},
    {"message_decode", 1, nif_message_decode, 0},
    {"source_encode", 1, nif_source_encode, 0},
    {"source_decode", 1, nif_source_decode, 0},
    {"target_encode", 1, nif_target_encode, 0},
    {"target_decode", 1, nif_target_decode, 0},
    {"outcome_new", 1, nif_outcome_new, 0},
};

SHARED_INIT(weida_amqp_nif, nif_funcs)
