/*
 * The NIF over libweida_mqtt (docs/libraries/mqtt-beam.md): one function per
 * weida_mqtt.h function the package maps, named like it without the
 * `weida_mqtt_` prefix, after the functions every NIF of crates/beam has
 * (SHARED_FUNCS).
 *
 * It includes weida_mqtt_dyn.h, the loader stub, in place of weida_mqtt.h
 * and links no weida library: the load callback opens the libweida_mqtt (or
 * the libweida_full of weida_native_full) that weida_core's loader rule
 * named (crates/beam/shared/README.md, "The loader rule").
 *
 * No call blocks a scheduler: every try and op wait passes timeout_ms = 0,
 * one that would block returns the atom `again`, and weida_core waits for
 * the handle's readiness descriptor in a `receive`. Any other failure
 * returns {error, Map} with the thread-local record (R9) read in the same
 * call: `code`, `message`, and `reason`, `condition` and `os_code` for the
 * module weida_mqtt to classify (its kind, the Python package's class).
 *
 * A value the package only reads (an event, a delivery, the server's
 * limits, reason codes, a subscriptions snapshot, a text) is copied into a
 * term in the same call and dropped. A value the caller builds (a message, a
 * subscription, a Will, TLS terms, limits, connect options) arrives as a map
 * the module weida_mqtt checked and normalized, is built by the call that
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
    {WEIDA_MQTT_ECONNECTION_REFUSED, "connection_refused"},
    {WEIDA_MQTT_ESERVER_DISCONNECTED, "server_disconnected"},
    {WEIDA_MQTT_ECONNECTION_CLOSED, "connection_closed"},
    {WEIDA_MQTT_EUNAVAILABLE, "unavailable"},
    {WEIDA_MQTT_EUNEXPECTED_PACKET, "unexpected_packet"},
    {WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH, "authentication_method_mismatch"},
    {WEIDA_MQTT_EAUTHENTICATION_FAILED, "authentication_failed"},
    {WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE, "session_present_without_state"},
    {WEIDA_MQTT_EQUOTA_EXHAUSTED, "quota_exhausted"},
    {WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED, "receive_maximum_exceeded"},
    {WEIDA_MQTT_EINVALID_TOPIC, "invalid_topic"},
    {WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH, "acknowledgement_length_mismatch"},
    {WEIDA_MQTT_EPROTOCOL, "protocol"},
    {WEIDA_MQTT_EENCODE, "encode"},
    {WEIDA_MQTT_ECONFIGURATION, "configuration"},
    {WEIDA_MQTT_ETIMEOUT, "timeout"},
    {WEIDA_MQTT_ENOT_CONNECTED, "not_connected"},
    {WEIDA_MQTT_EIO, "io"},
    {WEIDA_MQTT_ERUNTIME, "runtime"},
};
const size_t GLUE_NCODES = sizeof GLUE_CODES / sizeof GLUE_CODES[0];

/* The atoms of the terms the NIF makes, made at load. */
#define ATOMS(X) \
    X(reason) X(condition) X(os_code) X(client_id) X(kind) X(reason_code) X(sent) \
    X(acknowledged) X(complete) X(refused) X(resumed) X(fresh) X(discarded) X(retained) \
    X(live) X(unknowable) X(challenge) X(finish) X(delivered) X(completed) X(abandoned) \
    X(disconnected) X(delivery) X(packet_id) X(completion) X(cause) X(topic) X(payload) \
    X(qos) X(retain) X(dup) X(origin) X(origin_as_published) X(payload_format_utf8) \
    X(message_expiry_us) X(content_type) X(response_topic) X(correlation_data) \
    X(user_properties) X(subscription_ids) X(truncated) X(filter) X(maximum_qos) \
    X(no_local) X(retain_as_published) X(retain_handling) X(subscription_id) X(granted) \
    X(retain_available) X(receive_maximum) X(maximum_packet_size) X(topic_alias_maximum) \
    X(wildcard_subscription_available) X(subscription_identifiers_available) \
    X(shared_subscription_available) X(server_keep_alive_us) X(session_expiry_interval_us) \
    X(assigned_client_identifier) X(response_information) X(server_reference) \
    X(reason_string) X(send_packet_ceiling) X(name) X(ca) X(identity) X(server_name) \
    X(verify) X(pem) X(path) X(error)
#define DECLARE_ATOM(a) static ERL_NIF_TERM AT_##a;
ATOMS(DECLARE_ATOM)

void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map) {
    put(env, map, AT_reason, enif_make_int(env, weida_mqtt_last_error_reason()));
    const char *condition = weida_mqtt_last_error_condition();
    if (condition)
        put(env, map, AT_condition, text0_out(env, condition));
    int os = weida_mqtt_last_error_os_code();
    if (os != 0)
        put(env, map, AT_os_code, enif_make_int(env, os));
}

bool glue_load(ErlNifEnv *env) {
#define MAKE_ATOM(a) AT_##a = atom(env, #a);
    ATOMS(MAKE_ATOM)
    return true;
}

/* ---- values out ---- */

/* `undefined` for an optional value that is absent (a getter's 0). */
static ERL_NIF_TERM u64_or_undefined(ErlNifEnv *env, int present, uint64_t n) {
    return optional_out(present, enif_make_uint64(env, n));
}

static ERL_NIF_TERM completion_kind(ErlNifEnv *env, int kind) {
    switch (kind) {
    case WEIDA_MQTT_COMPLETION_SENT:
        return AT_sent;
    case WEIDA_MQTT_COMPLETION_ACKNOWLEDGED:
        return AT_acknowledged;
    case WEIDA_MQTT_COMPLETION_COMPLETE:
        return AT_complete;
    case WEIDA_MQTT_COMPLETION_REFUSED:
        return AT_refused;
    default:
        return enif_make_int(env, kind);
    }
}

/* #{kind => sent | acknowledged | complete | refused, reason_code => Byte |
 * undefined}: what a publish op or a completed event yields. */
static ERL_NIF_TERM completion_value(ErlNifEnv *env, int kind, int reason) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    put(env, &map, AT_kind, completion_kind(env, kind));
    put(env, &map, AT_reason_code, reason < 0 ? A_undefined : enif_make_int(env, reason));
    return map;
}

static ERL_NIF_TERM origin_value(ErlNifEnv *env, int origin) {
    switch (origin) {
    case WEIDA_MQTT_ORIGIN_RETAINED:
        return AT_retained;
    case WEIDA_MQTT_ORIGIN_LIVE:
        return AT_live;
    case WEIDA_MQTT_ORIGIN_UNKNOWABLE:
        return AT_unknowable;
    default:
        return enif_make_int(env, origin);
    }
}

/* Copies a delivery into a map and drops it. */
static ERL_NIF_TERM delivery_value(ErlNifEnv *env, weida_mqtt_delivery *d) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    const char *s = weida_mqtt_delivery_topic(d, &len);
    put(env, &map, AT_topic, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    const uint8_t *b = weida_mqtt_delivery_payload(d, &len);
    put(env, &map, AT_payload, binary_out(env, b, len));
    put(env, &map, AT_qos, enif_make_int(env, weida_mqtt_delivery_qos(d)));
    put(env, &map, AT_retain, bool_out(weida_mqtt_delivery_retain(d) == 1));
    put(env, &map, AT_dup, bool_out(weida_mqtt_delivery_dup(d) == 1));
    uint16_t packet_id = 0;
    int present = weida_mqtt_delivery_packet_id(d, &packet_id);
    put(env, &map, AT_packet_id, optional_out(present, enif_make_uint(env, packet_id)));
    put(env, &map, AT_origin, origin_value(env, weida_mqtt_delivery_origin(d, 0)));
    put(env, &map, AT_origin_as_published, origin_value(env, weida_mqtt_delivery_origin(d, 1)));
    int format = 0;
    present = weida_mqtt_delivery_payload_format(d, &format);
    put(env, &map, AT_payload_format_utf8,
        optional_out(present, bool_out(format == WEIDA_MQTT_PAYLOAD_FORMAT_UTF8)));
    uint64_t expiry = 0;
    present = weida_mqtt_delivery_message_expiry_us(d, &expiry);
    put(env, &map, AT_message_expiry_us, u64_or_undefined(env, present, expiry));
    s = weida_mqtt_delivery_content_type(d, &len);
    put(env, &map, AT_content_type, text_out(env, s, len));
    s = weida_mqtt_delivery_response_topic(d, &len);
    put(env, &map, AT_response_topic, text_out(env, s, len));
    b = weida_mqtt_delivery_correlation_data(d, &len);
    put(env, &map, AT_correlation_data, bytes_out(env, b, len));

    ERL_NIF_TERM pairs = enif_make_list(env, 0);
    for (size_t i = weida_mqtt_delivery_user_property_count(d); i-- > 0;) {
        size_t klen = 0, vlen = 0;
        const char *k = weida_mqtt_delivery_user_property_key(d, i, &klen);
        const char *v = weida_mqtt_delivery_user_property_value(d, i, &vlen);
        ERL_NIF_TERM pair = enif_make_tuple2(env, k ? text_out(env, k, klen) : binary_out(env, NULL, 0),
                                             v ? text_out(env, v, vlen) : binary_out(env, NULL, 0));
        pairs = enif_make_list_cell(env, pair, pairs);
    }
    put(env, &map, AT_user_properties, pairs);
    ERL_NIF_TERM ids = enif_make_list(env, 0);
    for (size_t i = weida_mqtt_delivery_subscription_identifier_count(d); i-- > 0;)
        ids = enif_make_list_cell(env, enif_make_uint(env, weida_mqtt_delivery_subscription_identifier(d, i)),
                                  ids);
    put(env, &map, AT_subscription_ids, ids);
    put(env, &map, AT_truncated, bool_out(weida_mqtt_delivery_truncated(d) == 1));
    weida_mqtt_delivery_drop(d);
    return map;
}

/* What events_next returns for an event, which it drops:
 * {ok, #{kind => delivered, delivery => Map}},
 * {ok, #{kind => completed, packet_id => Id, completion => Map}},
 * {ok, #{kind => abandoned, packet_id => Id, cause => Text}},
 * {ok, #{kind => disconnected, error => Raw}} (the end: the error of a
 * server DISCONNECT or a failure, `not_connected` for an orderly end), or
 * {ok, #{kind => Integer}} for a kind this package does not know. */
static ERL_NIF_TERM event_value(ErlNifEnv *env, weida_mqtt_event *e) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    int kind = weida_mqtt_event_kind(e);
    if (kind == WEIDA_MQTT_EVENT_DELIVERED) {
        weida_mqtt_delivery *d = NULL;
        int rc = weida_mqtt_event_take_delivery(e, &d);
        if (rc < 0) {
            ERL_NIF_TERM failed = fail(env, rc);
            weida_mqtt_event_drop(e);
            return failed;
        }
        put(env, &map, AT_kind, AT_delivered);
        put(env, &map, AT_delivery, delivery_value(env, d));
    } else if (kind == WEIDA_MQTT_EVENT_COMPLETED || kind == WEIDA_MQTT_EVENT_ABANDONED) {
        uint16_t packet_id = 0;
        int present = weida_mqtt_event_packet_id(e, &packet_id);
        put(env, &map, AT_packet_id, optional_out(present, enif_make_uint(env, packet_id)));
        if (kind == WEIDA_MQTT_EVENT_COMPLETED) {
            int ck = -1, cr = -1;
            weida_mqtt_event_completion(e, &ck, &cr);
            put(env, &map, AT_kind, AT_completed);
            put(env, &map, AT_completion, completion_value(env, ck, cr));
        } else {
            const char *m = weida_mqtt_event_error_message(e, &len);
            put(env, &map, AT_kind, AT_abandoned);
            put(env, &map, AT_cause, m ? text_out(env, m, len) : binary_out(env, NULL, 0));
        }
    } else if (kind == WEIDA_MQTT_EVENT_DISCONNECTED) {
        int code = weida_mqtt_event_error_code(e);
        ERL_NIF_TERM error = enif_make_new_map(env);
        put(env, &error, A_code, code_term(env, code ? code : WEIDA_MQTT_ENOT_CONNECTED));
        const char *m = weida_mqtt_event_error_message(e, &len);
        put(env, &error, A_message,
            m ? text_out(env, m, len) : text0_out(env, weida_mqtt_strerror(WEIDA_MQTT_ENOT_CONNECTED)));
        put(env, &error, AT_reason, enif_make_int(env, weida_mqtt_event_error_reason(e)));
        int os = weida_mqtt_event_error_os_code(e);
        if (os != 0)
            put(env, &error, AT_os_code, enif_make_int(env, os));
        put(env, &map, AT_kind, AT_disconnected);
        put(env, &map, AT_error, error);
    } else {
        put(env, &map, AT_kind, enif_make_int(env, kind));
    }
    weida_mqtt_event_drop(e);
    return ok_tuple(env, map);
}

/* Copies reason codes into a list and drops them. */
static ERL_NIF_TERM codes_value(ErlNifEnv *env, weida_mqtt_reason_codes *c) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_mqtt_reason_codes_len(c); i-- > 0;)
        list = enif_make_list_cell(env, enif_make_int(env, weida_mqtt_reason_codes_at(c, i)), list);
    weida_mqtt_reason_codes_drop(c);
    return list;
}

/* Copies a subscriptions snapshot into a list of maps and drops it. */
static ERL_NIF_TERM records_value(ErlNifEnv *env, weida_mqtt_subscriptions *s) {
    ERL_NIF_TERM list = enif_make_list(env, 0);
    for (size_t i = weida_mqtt_subscriptions_len(s); i-- > 0;) {
        ERL_NIF_TERM map = enif_make_new_map(env);
        size_t len = 0;
        const char *f = weida_mqtt_subscriptions_filter(s, i, &len);
        put(env, &map, AT_filter, f ? text_out(env, f, len) : binary_out(env, NULL, 0));
        put(env, &map, AT_maximum_qos, enif_make_int(env, weida_mqtt_subscriptions_maximum_qos(s, i)));
        put(env, &map, AT_no_local, bool_out(weida_mqtt_subscriptions_no_local(s, i) == 1));
        put(env, &map, AT_retain_as_published,
            bool_out(weida_mqtt_subscriptions_retain_as_published(s, i) == 1));
        put(env, &map, AT_retain_handling, enif_make_int(env, weida_mqtt_subscriptions_retain_handling(s, i)));
        uint32_t identifier = 0;
        int present = weida_mqtt_subscriptions_identifier(s, i, &identifier);
        put(env, &map, AT_subscription_id, optional_out(present, enif_make_uint(env, identifier)));
        put(env, &map, AT_granted, enif_make_int(env, weida_mqtt_subscriptions_granted(s, i)));
        list = enif_make_list_cell(env, map, list);
    }
    weida_mqtt_subscriptions_drop(s);
    return list;
}

/* Copies what the server declared into a map and drops it. */
static ERL_NIF_TERM server_limits_value(ErlNifEnv *env, weida_mqtt_server_limits *s) {
    ERL_NIF_TERM map = enif_make_new_map(env);
    size_t len = 0;
    put(env, &map, AT_maximum_qos, enif_make_int(env, weida_mqtt_server_limits_maximum_qos(s)));
    put(env, &map, AT_retain_available, bool_out(weida_mqtt_server_limits_retain_available(s) == 1));
    put(env, &map, AT_receive_maximum, enif_make_uint(env, weida_mqtt_server_limits_receive_maximum(s)));
    uint32_t packet_size = 0;
    int present = weida_mqtt_server_limits_maximum_packet_size(s, &packet_size);
    put(env, &map, AT_maximum_packet_size, optional_out(present, enif_make_uint(env, packet_size)));
    put(env, &map, AT_topic_alias_maximum,
        enif_make_uint(env, weida_mqtt_server_limits_topic_alias_maximum(s)));
    put(env, &map, AT_wildcard_subscription_available,
        bool_out(weida_mqtt_server_limits_wildcard_subscription_available(s) == 1));
    put(env, &map, AT_subscription_identifiers_available,
        bool_out(weida_mqtt_server_limits_subscription_identifiers_available(s) == 1));
    put(env, &map, AT_shared_subscription_available,
        bool_out(weida_mqtt_server_limits_shared_subscription_available(s) == 1));
    uint64_t keep_alive = 0;
    present = weida_mqtt_server_limits_server_keep_alive_us(s, &keep_alive);
    put(env, &map, AT_server_keep_alive_us, u64_or_undefined(env, present, keep_alive));
    uint64_t expiry = 0;
    present = weida_mqtt_server_limits_session_expiry_interval_us(s, &expiry);
    put(env, &map, AT_session_expiry_interval_us, u64_or_undefined(env, present, expiry));
    const char *t = weida_mqtt_server_limits_assigned_client_identifier(s, &len);
    put(env, &map, AT_assigned_client_identifier, text_out(env, t, len));
    t = weida_mqtt_server_limits_response_information(s, &len);
    put(env, &map, AT_response_information, text_out(env, t, len));
    t = weida_mqtt_server_limits_server_reference(s, &len);
    put(env, &map, AT_server_reference, text_out(env, t, len));
    t = weida_mqtt_server_limits_reason_string(s, &len);
    put(env, &map, AT_reason_string, text_out(env, t, len));
    put(env, &map, AT_send_packet_ceiling,
        enif_make_uint(env, weida_mqtt_server_limits_send_packet_ceiling(s)));
    weida_mqtt_server_limits_drop(s);
    return map;
}

/* ---- values in: maps the module weida_mqtt checked and normalized ---- */

/* A key used when the value is created, not by a setter. */
#define OPTION_SKIP(setter, ...) rc = 0;

/* A list of {Name, Value} User Property pairs, each appended in order. */
#define OPTION_PAIRS(setter, ...) \
    ERL_NIF_TERM l_ = v_, p_; \
    rc = enif_is_list(env, l_) ? 0 : OPTIONS_BADARG; \
    while (rc == 0 && enif_get_list_cell(env, l_, &p_, &l_)) { \
        const ERL_NIF_TERM *kv_; \
        int n_ = 0; \
        char *pk_ = NULL, *pv_ = NULL; \
        if (enif_get_tuple(env, p_, &n_, &kv_) && n_ == 2 && get_text(env, kv_[0], &pk_) && \
            get_text(env, kv_[1], &pv_)) \
            rc = option_rc(setter(target, pk_, pv_)); \
        else \
            rc = OPTIONS_BADARG; \
        if (pk_) \
            enif_free(pk_); \
        if (pv_) \
            enif_free(pv_); \
    }

/* `true` for a UTF-8 payload, `false` for unspecified. */
#define OPTION_UTF8(setter, ...) \
    int b_ = 0; \
    rc = get_bool(env, v_, &b_) \
             ? option_rc(setter(target, b_ ? WEIDA_MQTT_PAYLOAD_FORMAT_UTF8 \
                                           : WEIDA_MQTT_PAYLOAD_FORMAT_UNSPECIFIED)) \
             : OPTIONS_BADARG;

static int build_will(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_will **out);
static int build_tls(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_tls_client **out);

/* A Will map, built, set and dropped. */
#define OPTION_WILL(setter, ...) \
    weida_mqtt_will *w_ = NULL; \
    rc = build_will(env, v_, &w_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, w_)); \
        weida_mqtt_will_drop(w_); \
    }

/* A TLS map, built, set and dropped. */
#define OPTION_TLS(setter, ...) \
    weida_mqtt_tls_client *t_ = NULL; \
    rc = build_tls(env, v_, &t_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, t_)); \
        weida_mqtt_tls_client_drop(t_); \
    }

#define LIMITS(X) \
    X(U16, receive_maximum, weida_mqtt_limits_set_receive_maximum) \
    X(U32, maximum_packet_size, weida_mqtt_limits_set_maximum_packet_size) \
    X(U16, topic_alias_maximum, weida_mqtt_limits_set_topic_alias_maximum) \
    X(U64, max_subscription_ids, weida_mqtt_limits_set_max_subscription_identifiers) \
    X(U64, max_user_properties, weida_mqtt_limits_set_max_user_properties) \
    X(U64, incoming_queue, weida_mqtt_limits_set_incoming_queue) \
    X(U64, incoming_queue_bytes, weida_mqtt_limits_set_incoming_queue_bytes) \
    X(U64, max_inflight, weida_mqtt_limits_set_max_inflight) \
    X(U64, max_inflight_bytes, weida_mqtt_limits_set_max_inflight_bytes) \
    X(U64, max_alias_bytes, weida_mqtt_limits_set_max_alias_bytes) \
    X(U64, max_addresses, weida_mqtt_limits_set_max_addresses)
APPLY_OPTIONS(apply_limits, weida_mqtt_limits, LIMITS)

#define WILL(X) \
    X(TEXT, topic, weida_mqtt_will_set_topic) \
    X(BYTES, payload, weida_mqtt_will_set_payload) \
    X(INT, qos, weida_mqtt_will_set_qos) \
    X(BOOL, retain, weida_mqtt_will_set_retain) \
    X(I64, delay_ms, weida_mqtt_will_set_delay_ms) \
    X(I64, message_expiry_ms, weida_mqtt_will_set_message_expiry_ms) \
    X(TEXT, content_type, weida_mqtt_will_set_content_type) \
    X(TEXT, response_topic, weida_mqtt_will_set_response_topic) \
    X(BYTES, correlation_data, weida_mqtt_will_set_correlation_data)
APPLY_OPTIONS(apply_will, weida_mqtt_will, WILL)

#define CONNECT_OPTIONS(X) \
    X(SKIP, client_id, -) \
    X(BOOL, clean_start, weida_mqtt_connect_options_set_clean_start) \
    X(U64, keep_alive_ms, weida_mqtt_connect_options_set_keep_alive_ms) \
    X(I64, session_expiry_ms, weida_mqtt_connect_options_set_session_expiry_ms) \
    X(BOOL, request_response_information, weida_mqtt_connect_options_set_request_response_information) \
    X(BOOL, request_problem_information, weida_mqtt_connect_options_set_request_problem_information) \
    X(TEXT, user_name, weida_mqtt_connect_options_set_user_name) \
    X(BYTES, password, weida_mqtt_connect_options_set_password) \
    X(TEXT, authentication_method, weida_mqtt_connect_options_set_authentication_method) \
    X(BYTES, authentication_data, weida_mqtt_connect_options_set_authentication_data) \
    X(WILL, will, weida_mqtt_connect_options_set_will) \
    X(TLS, tls, weida_mqtt_connect_options_set_tls) \
    X(PAIRS, user_properties, weida_mqtt_connect_options_add_user_property) \
    X(U64, connect_timeout_ms, weida_mqtt_connect_options_set_connect_timeout_ms) \
    X(I64, ping_timeout_ms, weida_mqtt_connect_options_set_ping_timeout_ms) \
    X(I64, write_timeout_ms, weida_mqtt_connect_options_set_write_timeout_ms)
APPLY_OPTIONS(apply_connect_options, weida_mqtt_connect_options, CONNECT_OPTIONS)

#define MESSAGE(X) \
    X(SKIP, topic, -) \
    X(SKIP, payload, -) \
    X(INT, qos, weida_mqtt_message_set_qos) \
    X(BOOL, retain, weida_mqtt_message_set_retain) \
    X(UTF8, payload_format_utf8, weida_mqtt_message_set_payload_format) \
    X(I64, message_expiry_ms, weida_mqtt_message_set_message_expiry_ms) \
    X(TEXT, content_type, weida_mqtt_message_set_content_type) \
    X(TEXT, response_topic, weida_mqtt_message_set_response_topic) \
    X(BYTES, correlation_data, weida_mqtt_message_set_correlation_data) \
    X(PAIRS, user_properties, weida_mqtt_message_add_user_property)
APPLY_OPTIONS(apply_message, weida_mqtt_message, MESSAGE)

#define SUBSCRIPTION(X) \
    X(SKIP, filter, -) \
    X(SKIP, qos, -) \
    X(BOOL, no_local, weida_mqtt_subscription_set_no_local) \
    X(BOOL, retain_as_published, weida_mqtt_subscription_set_retain_as_published) \
    X(INT, retain_handling, weida_mqtt_subscription_set_retain_handling)
APPLY_OPTIONS(apply_subscription, weida_mqtt_subscription, SUBSCRIPTION)

/* Each builder returns 0 with *out set, OPTIONS_BADARG for a term of the
 * wrong shape, or the negative status of the library call that refused,
 * whose record is this thread's; *out is NULL then. */

static int build_limits(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_limits **out) {
    weida_mqtt_limits *l = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_limits_new(&l);
    if (rc < 0)
        return rc;
    rc = apply_limits(env, map, l);
    if (rc != 0) {
        weida_mqtt_limits_drop(l);
        return rc;
    }
    *out = l;
    return 0;
}

static int build_will(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_will **out) {
    weida_mqtt_will *w = NULL;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_will_new(&w);
    if (rc < 0)
        return rc;
    rc = apply_will(env, map, w);
    if (rc != 0) {
        weida_mqtt_will_drop(w);
        return rc;
    }
    *out = w;
    return 0;
}

/* One trust anchor: {pem, Bytes} or {path, File}. */
static int add_anchor(ErlNifEnv *env, const weida_mqtt_tls_client *b, ERL_NIF_TERM t) {
    const ERL_NIF_TERM *pair;
    int n = 0;
    if (!enif_get_tuple(env, t, &n, &pair) || n != 2)
        return OPTIONS_BADARG;
    if (enif_is_identical(pair[0], AT_pem)) {
        ErlNifBinary pem;
        if (!get_bytes(env, pair[1], &pem))
            return OPTIONS_BADARG;
        return option_rc(weida_mqtt_tls_client_add_anchors_pem(b, pem.data, pem.size));
    }
    if (enif_is_identical(pair[0], AT_path)) {
        char *path = NULL;
        if (!get_text(env, pair[1], &path))
            return OPTIONS_BADARG;
        int rc = option_rc(weida_mqtt_tls_client_add_anchors_path(b, path));
        enif_free(path);
        return rc;
    }
    return OPTIONS_BADARG;
}

/* #{ca => [Anchor], identity => {ChainPem, KeyPem}, server_name => Text,
 * verify => Boolean}, every key optional. */
static int build_tls(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_tls_client **out) {
    weida_mqtt_tls_client *b = NULL;
    ERL_NIF_TERM v, head, list;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_tls_client_new(&b);
    if (rc < 0)
        return rc;
    rc = 0;
    if (enif_get_map_value(env, map, AT_ca, &list)) {
        if (!enif_is_list(env, list))
            rc = OPTIONS_BADARG;
        while (rc == 0 && enif_get_list_cell(env, list, &head, &list))
            rc = add_anchor(env, b, head);
    }
    if (rc == 0 && enif_get_map_value(env, map, AT_identity, &v)) {
        const ERL_NIF_TERM *pair;
        int n = 0;
        ErlNifBinary chain, key;
        if (!enif_get_tuple(env, v, &n, &pair) || n != 2 || !get_bytes(env, pair[0], &chain) ||
            !get_bytes(env, pair[1], &key))
            rc = OPTIONS_BADARG;
        else
            rc = option_rc(
                weida_mqtt_tls_client_set_identity_pem(b, chain.data, chain.size, key.data, key.size));
    }
    if (rc == 0 && enif_get_map_value(env, map, AT_server_name, &v)) {
        char *name = NULL;
        if (!get_text(env, v, &name)) {
            rc = OPTIONS_BADARG;
        } else {
            rc = option_rc(weida_mqtt_tls_client_set_server_name(b, name));
            enif_free(name);
        }
    }
    if (rc == 0 && enif_get_map_value(env, map, AT_verify, &v)) {
        int verify = 1;
        if (!get_bool(env, v, &verify))
            rc = OPTIONS_BADARG;
        else
            rc = option_rc(weida_mqtt_tls_client_set_verify(
                b, verify ? WEIDA_MQTT_TLS_VERIFY_PEER : WEIDA_MQTT_TLS_VERIFY_NONE));
    }
    if (rc != 0) {
        weida_mqtt_tls_client_drop(b);
        return rc;
    }
    *out = b;
    return 0;
}

/* The connect options of `map` (the CONNECT_OPTIONS keys) with the limits of
 * `limits` (the LIMITS keys). */
static int build_options(ErlNifEnv *env, ERL_NIF_TERM map, ERL_NIF_TERM limits,
                         weida_mqtt_connect_options **out) {
    weida_mqtt_connect_options *o = NULL;
    char *id = NULL;
    ERL_NIF_TERM v;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    if (enif_get_map_value(env, map, AT_client_id, &v) && !get_text(env, v, &id))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_connect_options_new(id ? id : "", &o);
    if (id)
        enif_free(id);
    if (rc < 0)
        return rc;
    rc = apply_connect_options(env, map, o);
    if (rc == 0) {
        weida_mqtt_limits *l = NULL;
        rc = build_limits(env, limits, &l);
        if (rc == 0) {
            rc = option_rc(weida_mqtt_connect_options_set_limits(o, l));
            weida_mqtt_limits_drop(l);
        }
    }
    if (rc != 0) {
        weida_mqtt_connect_options_drop(o);
        return rc;
    }
    *out = o;
    return 0;
}

/* #{topic := Text, payload := Bytes, ...}: the MESSAGE keys. */
static int build_message(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_message **out) {
    weida_mqtt_message *m = NULL;
    ERL_NIF_TERM v;
    char *topic = NULL;
    ErlNifBinary payload;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_payload, &v) ||
        !get_bytes(env, v, &payload) || !enif_get_map_value(env, map, AT_topic, &v) ||
        !get_text(env, v, &topic))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_message_new(topic, payload.data, payload.size, &m);
    enif_free(topic);
    if (rc < 0)
        return rc;
    rc = apply_message(env, map, m);
    if (rc != 0) {
        weida_mqtt_message_drop(m);
        return rc;
    }
    *out = m;
    return 0;
}

/* #{filter := Text, qos := 0..2, ...}: the SUBSCRIPTION keys. */
static int build_subscription(ErlNifEnv *env, ERL_NIF_TERM map, weida_mqtt_subscription **out) {
    weida_mqtt_subscription *s = NULL;
    ERL_NIF_TERM v;
    char *filter = NULL;
    int qos = 0;
    *out = NULL;
    if (!enif_is_map(env, map) || !enif_get_map_value(env, map, AT_qos, &v) ||
        !enif_get_int(env, v, &qos) || !enif_get_map_value(env, map, AT_filter, &v) ||
        !get_text(env, v, &filter))
        return OPTIONS_BADARG;
    int rc = weida_mqtt_subscription_new(filter, qos, &s);
    enif_free(filter);
    if (rc < 0)
        return rc;
    rc = apply_subscription(env, map, s);
    if (rc != 0) {
        weida_mqtt_subscription_drop(s);
        return rc;
    }
    *out = s;
    return 0;
}

/* What a NIF returns for a builder's status other than 0. */
static ERL_NIF_TERM refused(ErlNifEnv *env, int rc) {
    return rc == OPTIONS_BADARG ? enif_make_badarg(env) : fail(env, rc);
}

/* ---- the library and its constants ---- */

#define CONSTANT(c) {"WEIDA_MQTT_" #c, (int64_t)(WEIDA_MQTT_##c)},

/* Every constant of weida_mqtt.h by name (R7), in the header's order. */
static const struct {
    const char *name;
    int64_t value;
} CONSTANTS[] = {
    CONSTANT(AUTH_CHALLENGE) CONSTANT(AUTH_FINISH) CONSTANT(ECONNECTION_REFUSED)
    CONSTANT(ESERVER_DISCONNECTED) CONSTANT(ECONNECTION_CLOSED) CONSTANT(EUNAVAILABLE)
    CONSTANT(EUNEXPECTED_PACKET) CONSTANT(EAUTHENTICATION_METHOD_MISMATCH)
    CONSTANT(EAUTHENTICATION_FAILED) CONSTANT(ESESSION_PRESENT_WITHOUT_STATE)
    CONSTANT(EQUOTA_EXHAUSTED) CONSTANT(ERECEIVE_MAXIMUM_EXCEEDED) CONSTANT(EINVALID_TOPIC)
    CONSTANT(EACKNOWLEDGEMENT_LENGTH_MISMATCH) CONSTANT(EPROTOCOL) CONSTANT(EENCODE)
    CONSTANT(ECONFIGURATION) CONSTANT(ETIMEOUT) CONSTANT(ENOT_CONNECTED) CONSTANT(EIO)
    CONSTANT(ERUNTIME) CONSTANT(EVENT_DISCONNECTED) CONSTANT(EVENT_DELIVERED)
    CONSTANT(EVENT_COMPLETED) CONSTANT(EVENT_ABANDONED) CONSTANT(EVENT_UNKNOWN)
    CONSTANT(DEFAULT_RECEIVE_MAXIMUM) CONSTANT(DEFAULT_TOPIC_ALIAS_MAXIMUM)
    CONSTANT(MAX_PACKET_SIZE) CONSTANT(MAX_TOPIC_BYTES) CONSTANT(MAX_KEEP_ALIVE_MS)
    CONSTANT(MAX_INTERVAL_MS) CONSTANT(MAX_TIMEOUT_MS) CONSTANT(EAGAIN) CONSTANT(EINTR)
    CONSTANT(EINVAL) CONSTANT(ECLOSED) CONSTANT(EPANIC) CONSTANT(POLLIN)
    CONSTANT(ORIGIN_RETAINED) CONSTANT(ORIGIN_LIVE) CONSTANT(ORIGIN_UNKNOWABLE)
    CONSTANT(TLS_VERIFY_PEER) CONSTANT(TLS_VERIFY_NONE) CONSTANT(QOS_AT_MOST_ONCE)
    CONSTANT(QOS_AT_LEAST_ONCE) CONSTANT(QOS_EXACTLY_ONCE)
    CONSTANT(RETAIN_HANDLING_SEND_AT_SUBSCRIBE) CONSTANT(RETAIN_HANDLING_SEND_IF_NEW)
    CONSTANT(RETAIN_HANDLING_DO_NOT_SEND) CONSTANT(PAYLOAD_FORMAT_UNSPECIFIED)
    CONSTANT(PAYLOAD_FORMAT_UTF8) CONSTANT(COMPLETION_SENT) CONSTANT(COMPLETION_ACKNOWLEDGED)
    CONSTANT(COMPLETION_REFUSED) CONSTANT(COMPLETION_COMPLETE) CONSTANT(RESUMPTION_RESUMED)
    CONSTANT(RESUMPTION_FRESH) CONSTANT(RESUMPTION_DISCARDED) CONSTANT(FEATURE_RETAIN)
    CONSTANT(FEATURE_QOS_0) CONSTANT(FEATURE_QOS_1) CONSTANT(FEATURE_QOS_2)
    CONSTANT(FEATURE_WILDCARD_SUBSCRIPTION) CONSTANT(FEATURE_SUBSCRIPTION_IDENTIFIER)
    CONSTANT(FEATURE_SHARED_SUBSCRIPTION) CONSTANT(FEATURE_TOPIC_ALIAS)
    CONSTANT(CONNECT_SUCCESS) CONSTANT(CONNECT_UNSPECIFIED_ERROR)
    CONSTANT(CONNECT_MALFORMED_PACKET) CONSTANT(CONNECT_PROTOCOL_ERROR)
    CONSTANT(CONNECT_IMPLEMENTATION_SPECIFIC_ERROR) CONSTANT(CONNECT_UNSUPPORTED_PROTOCOL_VERSION)
    CONSTANT(CONNECT_CLIENT_IDENTIFIER_NOT_VALID) CONSTANT(CONNECT_BAD_USER_NAME_OR_PASSWORD)
    CONSTANT(CONNECT_NOT_AUTHORIZED) CONSTANT(CONNECT_SERVER_UNAVAILABLE)
    CONSTANT(CONNECT_SERVER_BUSY) CONSTANT(CONNECT_BANNED)
    CONSTANT(CONNECT_BAD_AUTHENTICATION_METHOD) CONSTANT(CONNECT_TOPIC_NAME_INVALID)
    CONSTANT(CONNECT_PACKET_TOO_LARGE) CONSTANT(CONNECT_QUOTA_EXCEEDED)
    CONSTANT(CONNECT_PAYLOAD_FORMAT_INVALID) CONSTANT(CONNECT_RETAIN_NOT_SUPPORTED)
    CONSTANT(CONNECT_QOS_NOT_SUPPORTED) CONSTANT(CONNECT_USE_ANOTHER_SERVER)
    CONSTANT(CONNECT_SERVER_MOVED) CONSTANT(CONNECT_CONNECTION_RATE_EXCEEDED)
    CONSTANT(PUBACK_SUCCESS) CONSTANT(PUBACK_NO_MATCHING_SUBSCRIBERS)
    CONSTANT(PUBACK_UNSPECIFIED_ERROR) CONSTANT(PUBACK_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(PUBACK_NOT_AUTHORIZED) CONSTANT(PUBACK_TOPIC_NAME_INVALID)
    CONSTANT(PUBACK_PACKET_IDENTIFIER_IN_USE) CONSTANT(PUBACK_QUOTA_EXCEEDED)
    CONSTANT(PUBACK_PAYLOAD_FORMAT_INVALID) CONSTANT(PUBREL_SUCCESS)
    CONSTANT(PUBREL_PACKET_IDENTIFIER_NOT_FOUND) CONSTANT(SUBACK_GRANTED_QOS_0)
    CONSTANT(SUBACK_GRANTED_QOS_1) CONSTANT(SUBACK_GRANTED_QOS_2) CONSTANT(SUBACK_UNSPECIFIED_ERROR)
    CONSTANT(SUBACK_IMPLEMENTATION_SPECIFIC_ERROR) CONSTANT(SUBACK_NOT_AUTHORIZED)
    CONSTANT(SUBACK_TOPIC_FILTER_INVALID) CONSTANT(SUBACK_PACKET_IDENTIFIER_IN_USE)
    CONSTANT(SUBACK_QUOTA_EXCEEDED) CONSTANT(SUBACK_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED)
    CONSTANT(SUBACK_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED)
    CONSTANT(SUBACK_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED) CONSTANT(UNSUBACK_SUCCESS)
    CONSTANT(UNSUBACK_NO_SUBSCRIPTION_EXISTED) CONSTANT(UNSUBACK_UNSPECIFIED_ERROR)
    CONSTANT(UNSUBACK_IMPLEMENTATION_SPECIFIC_ERROR) CONSTANT(UNSUBACK_NOT_AUTHORIZED)
    CONSTANT(UNSUBACK_TOPIC_FILTER_INVALID) CONSTANT(UNSUBACK_PACKET_IDENTIFIER_IN_USE)
    CONSTANT(DISCONNECT_NORMAL_DISCONNECTION) CONSTANT(DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE)
    CONSTANT(DISCONNECT_UNSPECIFIED_ERROR) CONSTANT(DISCONNECT_MALFORMED_PACKET)
    CONSTANT(DISCONNECT_PROTOCOL_ERROR) CONSTANT(DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(DISCONNECT_NOT_AUTHORIZED) CONSTANT(DISCONNECT_SERVER_BUSY)
    CONSTANT(DISCONNECT_SERVER_SHUTTING_DOWN) CONSTANT(DISCONNECT_KEEP_ALIVE_TIMEOUT)
    CONSTANT(DISCONNECT_SESSION_TAKEN_OVER) CONSTANT(DISCONNECT_TOPIC_FILTER_INVALID)
    CONSTANT(DISCONNECT_TOPIC_NAME_INVALID) CONSTANT(DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED)
    CONSTANT(DISCONNECT_TOPIC_ALIAS_INVALID) CONSTANT(DISCONNECT_PACKET_TOO_LARGE)
    CONSTANT(DISCONNECT_MESSAGE_RATE_TOO_HIGH) CONSTANT(DISCONNECT_QUOTA_EXCEEDED)
    CONSTANT(DISCONNECT_ADMINISTRATIVE_ACTION) CONSTANT(DISCONNECT_PAYLOAD_FORMAT_INVALID)
    CONSTANT(DISCONNECT_RETAIN_NOT_SUPPORTED) CONSTANT(DISCONNECT_QOS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_USE_ANOTHER_SERVER) CONSTANT(DISCONNECT_SERVER_MOVED)
    CONSTANT(DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_CONNECTION_RATE_EXCEEDED) CONSTANT(DISCONNECT_MAXIMUM_CONNECT_TIME)
    CONSTANT(DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED)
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

/* ---- context ---- */

NIF(nif_context_owned) {
    uint64_t threads = 0;
    weida_mqtt_context *out = NULL;
    if (!get_u64(env, argv[0], &threads))
        return enif_make_badarg(env);
    int rc = weida_mqtt_context_owned(threads, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_context, out);
}

/* ---- the authentication queue ---- */

NIF(nif_auth_queue_new) {
    uint64_t bound = 0;
    weida_mqtt_auth_queue *out = NULL;
    if (!get_u64(env, argv[0], &bound))
        return enif_make_badarg(env);
    int rc = weida_mqtt_auth_queue_new(bound, &out);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_auth_queue, out);
}

/* auth_queue_recv(Q) -> {ok, Request} | again | {error, _} */
NIF(nif_auth_queue_recv) {
    struct handle *h = handle_arg(env, argv[0], K_auth_queue);
    weida_mqtt_auth_request *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_mqtt_auth_queue_recv(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_auth_request, out);
}

/* auth_request_kind(R) -> challenge | finish */
NIF(nif_auth_request_kind) {
    struct handle *h = handle_arg(env, argv[0], K_auth_request);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int kind = weida_mqtt_auth_request_kind(h->ptr);
    unlock(h);
    if (kind == WEIDA_MQTT_AUTH_CHALLENGE)
        return AT_challenge;
    if (kind == WEIDA_MQTT_AUTH_FINISH)
        return AT_finish;
    return enif_make_int(env, kind);
}

/* auth_request_data(R) -> Bytes | undefined */
NIF(nif_auth_request_data) {
    struct handle *h = handle_arg(env, argv[0], K_auth_request);
    size_t len = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    const uint8_t *data = weida_mqtt_auth_request_data(h->ptr, &len);
    ERL_NIF_TERM v = bytes_out(env, data, len);
    unlock(h);
    return v;
}

ACT_BYTES(nif_auth_request_answer, auth_request, weida_mqtt_auth_request_answer)
ACT1(nif_auth_request_refuse, auth_request, weida_mqtt_auth_request_refuse)

/* ---- connecting ---- */

/* client_connect_full(Ctx, Address, Options, Limits, Session | undefined,
 * Queue | undefined) -> {ok, Op} */
NIF(nif_client_connect_full) {
    struct handle *hs[3] = {handle_arg(env, argv[0], K_context), NULL, NULL};
    char *address = NULL;
    if (!hs[0])
        return enif_make_badarg(env);
    if (!enif_is_identical(argv[4], A_undefined) && !(hs[1] = handle_arg(env, argv[4], K_session)))
        return enif_make_badarg(env);
    if (!enif_is_identical(argv[5], A_undefined) && !(hs[2] = handle_arg(env, argv[5], K_auth_queue)))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &address))
        return enif_make_badarg(env);
    weida_mqtt_connect_options *o = NULL;
    int rc = build_options(env, argv[2], argv[3], &o);
    if (rc != 0) {
        enif_free(address);
        return refused(env, rc);
    }
    if (!lock_all(hs, 3)) {
        enif_free(address);
        weida_mqtt_connect_options_drop(o);
        return closed(env);
    }
    weida_mqtt_client_connect_op *op = NULL;
    rc = weida_mqtt_client_connect_full(hs[0]->ptr, address, o, hs[1] ? hs[1]->ptr : NULL,
                                        hs[2] ? hs[2]->ptr : NULL, &op);
    unlock_all(hs, 3);
    enif_free(address);
    weida_mqtt_connect_options_drop(o);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_client_connect_op, op);
}

/* client_connect_op_wait(Op) -> {ok, {Client, Events}} | again | {error, _} */
NIF(nif_client_connect_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_client_connect_op);
    weida_mqtt_client *client = NULL;
    weida_mqtt_events *events = NULL;
    ERL_NIF_TERM c, e;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_mqtt_client_connect_op_wait(h->ptr, 0, &client, &events);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (!new_handle(env, K_client, client, &c)) {
        weida_mqtt_events_drop(events);
        return enif_raise_exception(env, A_enomem);
    }
    if (!new_handle(env, K_events, events, &e))
        return enif_raise_exception(env, A_enomem);
    return ok_tuple(env, enif_make_tuple2(env, c, e));
}

/* ---- the client ---- */

TEXT_GETTER(nif_client_client_id, client, client_id)
TEXT_GETTER(nif_client_response_information, client, response_information)
FROM1(nif_client_session, client, weida_mqtt_client_session, session)

/* `<t>_<x>(H) -> boolean()`: an int function answering 1 or 0. */
#define BOOL_GETTER(name, t, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_mqtt_##t##_##x(h->ptr); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return bool_out(rc == 1); \
    }

BOOL_GETTER(nif_client_session_present, client, session_present)
BOOL_GETTER(nif_client_is_encrypted, client, is_encrypted)

/* client_keep_alive_us(C) -> Microseconds | undefined (the mechanism off) */
NIF(nif_client_keep_alive_us) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    uint64_t us = 0;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_mqtt_client_keep_alive_us(h->ptr, &us);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return u64_or_undefined(env, rc, us);
}

/* client_resumption(C) -> resumed | fresh | discarded */
NIF(nif_client_resumption) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int r = weida_mqtt_client_resumption(h->ptr);
    unlock(h);
    switch (r) {
    case WEIDA_MQTT_RESUMPTION_RESUMED:
        return AT_resumed;
    case WEIDA_MQTT_RESUMPTION_FRESH:
        return AT_fresh;
    case WEIDA_MQTT_RESUMPTION_DISCARDED:
        return AT_discarded;
    default:
        return enif_make_int(env, r);
    }
}

/* client_response_topic(C, Suffix) -> {ok, Topic} | none | {error, _} */
NIF(nif_client_response_topic) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    char *suffix = NULL;
    weida_mqtt_text *t = NULL;
    if (!h || !get_text(env, argv[1], &suffix))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        enif_free(suffix);
        return closed(env);
    }
    int rc = weida_mqtt_client_response_topic(h->ptr, suffix, &t);
    unlock(h);
    enif_free(suffix);
    if (rc < 0)
        return fail(env, rc);
    if (rc == 0)
        return A_none;
    size_t len = 0;
    const char *s = weida_mqtt_text_data(t, &len);
    ERL_NIF_TERM v = ok_tuple(env, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    weida_mqtt_text_drop(t);
    return v;
}

/* `<t>_<x>(H) -> {ok, Value}`: a snapshot handle, copied out and dropped. */
#define SNAPSHOT(name, t, x, type, value) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        type *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_mqtt_##t##_##x(h->ptr, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, value(env, out)); \
    }

SNAPSHOT(nif_client_server_limits, client, server_limits, weida_mqtt_server_limits, server_limits_value)
SNAPSHOT(nif_client_subscriptions, client, subscriptions, weida_mqtt_subscriptions, records_value)
SNAPSHOT(nif_session_subscriptions, session, subscriptions, weida_mqtt_subscriptions, records_value)

/* ---- operations ---- */

/* client_publish(C, Message) -> {ok, Op} */
NIF(nif_client_publish) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    weida_mqtt_message *m = NULL;
    if (!h)
        return enif_make_badarg(env);
    int rc = build_message(env, argv[1], &m);
    if (rc != 0)
        return refused(env, rc);
    if (!lock_live(h)) {
        weida_mqtt_message_drop(m);
        return closed(env);
    }
    weida_mqtt_client_publish_op *op = NULL;
    rc = weida_mqtt_client_publish(h->ptr, m, &op);
    unlock(h);
    weida_mqtt_message_drop(m);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_client_publish_op, op);
}

/* client_publish_op_wait(Op) -> {ok, Completion} | again | {error, _} */
NIF(nif_client_publish_op_wait) {
    struct handle *h = handle_arg(env, argv[0], K_client_publish_op);
    int kind = 0, reason = -1;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_mqtt_client_publish_op_wait(h->ptr, 0, &kind, &reason);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_tuple(env, completion_value(env, kind, reason));
}

NIF(nif_completion_is_error) {
    int reason = 0;
    if (!enif_get_int(env, argv[0], &reason))
        return enif_make_badarg(env);
    return bool_out(weida_mqtt_completion_is_error(reason) == 1);
}

/* client_subscribe_with(C, [Subscription], Identifier) -> {ok, Op};
 * Identifier negative for none. */
NIF(nif_client_subscribe_with) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    int64_t identifier = -1;
    unsigned n = 0;
    if (!h || !get_i64(env, argv[2], &identifier) || !enif_get_list_length(env, argv[1], &n))
        return enif_make_badarg(env);
    weida_mqtt_subscription **subs = enif_alloc(sizeof *subs * (n ? n : 1));
    if (!subs)
        return enif_raise_exception(env, A_enomem);
    unsigned built = 0;
    int rc = 0;
    ERL_NIF_TERM head, list = argv[1];
    while (rc == 0 && built < n && enif_get_list_cell(env, list, &head, &list)) {
        rc = build_subscription(env, head, &subs[built]);
        if (rc == 0)
            built++;
    }
    ERL_NIF_TERM result;
    if (rc != 0) {
        result = refused(env, rc);
    } else if (!lock_live(h)) {
        result = closed(env);
    } else {
        weida_mqtt_client_subscribe_op *op = NULL;
        rc = weida_mqtt_client_subscribe_with(h->ptr, (const weida_mqtt_subscription *const *)subs, n,
                                              identifier, &op);
        unlock(h);
        result = rc < 0 ? fail(env, rc) : ok_handle(env, K_client_subscribe_op, op);
    }
    for (unsigned i = 0; i < built; i++)
        weida_mqtt_subscription_drop(subs[i]);
    enif_free(subs);
    return result;
}

/* `<t>_wait(Op) -> {ok, [Code]} | again | {error, _}` */
#define CODES_WAIT(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        weida_mqtt_reason_codes *out = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = weida_mqtt_##t##_wait(h->ptr, 0, &out); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_tuple(env, codes_value(env, out)); \
    }

CODES_WAIT(nif_client_subscribe_op_wait, client_subscribe_op)
CODES_WAIT(nif_client_unsubscribe_op_wait, client_unsubscribe_op)

/* client_unsubscribe(C, [Filter]) -> {ok, Op} */
NIF(nif_client_unsubscribe) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    char **filters = NULL;
    unsigned n = 0;
    if (!h || !get_texts(env, argv[1], &filters, &n))
        return enif_make_badarg(env);
    if (!lock_live(h)) {
        free_texts(filters, n);
        return closed(env);
    }
    weida_mqtt_client_unsubscribe_op *op = NULL;
    int rc = weida_mqtt_client_unsubscribe(h->ptr, (const char *const *)filters, n, &op);
    unlock(h);
    free_texts(filters, n);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_client_unsubscribe_op, op);
}

FROM1(nif_client_ping, client, weida_mqtt_client_ping, client_ping_op)
OP_WAIT0(nif_client_ping_op_wait, client_ping_op)
FROM1(nif_client_reauthenticate, client, weida_mqtt_client_reauthenticate, client_reauthenticate_op)
OP_WAIT0(nif_client_reauthenticate_op_wait, client_reauthenticate_op)
OP_WAIT0(nif_client_disconnect_op_wait, client_disconnect_op)

/* client_disconnect_with(C, ReasonCode, SessionExpiryMs) -> {ok, Op};
 * SessionExpiryMs negative for none. */
NIF(nif_client_disconnect_with) {
    struct handle *h = handle_arg(env, argv[0], K_client);
    int reason = 0;
    int64_t expiry = -1;
    if (!h || !enif_get_int(env, argv[1], &reason) || !get_i64(env, argv[2], &expiry))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    weida_mqtt_client_disconnect_op *op = NULL;
    int rc = weida_mqtt_client_disconnect_with(h->ptr, reason, expiry, &op);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_client_disconnect_op, op);
}

/* ---- events ---- */

/* events_next(E) -> {ok, Event} | eof | again | {error, _}: eof once the
 * connection task finished and every event was taken. */
NIF(nif_events_next) {
    struct handle *h = handle_arg(env, argv[0], K_events);
    weida_mqtt_event *out = NULL;
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    int rc = weida_mqtt_events_next(h->ptr, 0, &out);
    unlock(h);
    if (rc < 0)
        return fail(env, rc);
    if (!out)
        return A_eof;
    return event_value(env, out);
}

/* ---- values a caller builds ---- */

/* connect_options_validate(Options, Limits) -> ok | {error, _} */
NIF(nif_connect_options_validate) {
    weida_mqtt_connect_options *o = NULL;
    int rc = build_options(env, argv[0], argv[1], &o);
    if (rc != 0)
        return refused(env, rc);
    rc = weida_mqtt_connect_options_validate(o);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : A_ok;
    weida_mqtt_connect_options_drop(o);
    return result;
}

/* subscription_is_shared(Subscription) -> boolean() | {error, _} */
NIF(nif_subscription_is_shared) {
    weida_mqtt_subscription *s = NULL;
    int rc = build_subscription(env, argv[0], &s);
    if (rc != 0)
        return refused(env, rc);
    rc = weida_mqtt_subscription_is_shared(s);
    ERL_NIF_TERM result = rc < 0 ? fail(env, rc) : bool_out(rc == 1);
    weida_mqtt_subscription_drop(s);
    return result;
}

/* ---- sessions ---- */

/* session_new(ClientId, Limits) -> {ok, Session}: the limits validated
 * first, as a connect's options are. */
NIF(nif_session_new) {
    char *id = NULL;
    weida_mqtt_limits *l = NULL;
    weida_mqtt_session *out = NULL;
    if (!get_text(env, argv[0], &id))
        return enif_make_badarg(env);
    int rc = build_limits(env, argv[1], &l);
    if (rc != 0) {
        enif_free(id);
        return refused(env, rc);
    }
    rc = weida_mqtt_limits_validate(l);
    if (rc >= 0)
        rc = weida_mqtt_session_new(id, l, &out);
    enif_free(id);
    weida_mqtt_limits_drop(l);
    if (rc < 0)
        return fail(env, rc);
    return ok_handle(env, K_session, out);
}

TEXT_GETTER(nif_session_client_id, session, client_id)
BOOL_GETTER(nif_session_is_empty, session, is_empty)
ACT1(nif_session_clear, session, weida_mqtt_session_clear)

/* `session_<x>(S) -> non_neg_integer()`: a count or a quota. */
#define COUNT_GETTER(name, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_session); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        uint64_t n = (uint64_t)weida_mqtt_session_##x(h->ptr); \
        unlock(h); \
        return enif_make_uint64(env, n); \
    }

COUNT_GETTER(nif_session_in_flight, in_flight)
COUNT_GETTER(nif_session_awaiting_pubrel, awaiting_pubrel)
COUNT_GETTER(nif_session_send_quota, send_quota)
COUNT_GETTER(nif_session_receive_maximum, receive_maximum)

/* ---- topics ---- */

NIF(nif_check_topic_filter) {
    char *filter = NULL;
    if (!get_text(env, argv[0], &filter))
        return enif_make_badarg(env);
    int rc = weida_mqtt_check_topic_filter(filter);
    enif_free(filter);
    return rc < 0 ? fail(env, rc) : A_ok;
}

NIF(nif_check_topic_name) {
    char *topic = NULL;
    int allow_empty = 0;
    if (!get_bool(env, argv[1], &allow_empty) || !get_text(env, argv[0], &topic))
        return enif_make_badarg(env);
    int rc = weida_mqtt_check_topic_name(topic, allow_empty);
    enif_free(topic);
    return rc < 0 ? fail(env, rc) : A_ok;
}

NIF(nif_matches) {
    char *filter = NULL, *topic = NULL;
    if (!get_text(env, argv[0], &filter))
        return enif_make_badarg(env);
    if (!get_text(env, argv[1], &topic)) {
        enif_free(filter);
        return enif_make_badarg(env);
    }
    int rc = weida_mqtt_matches(filter, topic);
    enif_free(filter);
    enif_free(topic);
    return rc < 0 ? fail(env, rc) : bool_out(rc == 1);
}

/* split_shared(Filter) -> {ok, #{name, filter}} | none | {error, _} */
NIF(nif_split_shared) {
    char *filter = NULL;
    weida_mqtt_shared *out = NULL;
    if (!get_text(env, argv[0], &filter))
        return enif_make_badarg(env);
    int rc = weida_mqtt_split_shared(filter, &out);
    enif_free(filter);
    if (rc < 0)
        return fail(env, rc);
    if (rc == 0)
        return A_none;
    size_t len = 0;
    ERL_NIF_TERM map = enif_make_new_map(env);
    const char *s = weida_mqtt_shared_name(out, &len);
    put(env, &map, AT_name, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    s = weida_mqtt_shared_filter(out, &len);
    put(env, &map, AT_filter, s ? text_out(env, s, len) : binary_out(env, NULL, 0));
    weida_mqtt_shared_drop(out);
    return ok_tuple(env, map);
}

/* ---- the table ---- */

static ErlNifFunc nif_funcs[] = {
    SHARED_FUNCS,
    {"constants", 0, nif_constants, 0},
    {"context_owned", 1, nif_context_owned, 0},
    {"auth_queue_new", 1, nif_auth_queue_new, 0},
    {"auth_queue_recv", 1, nif_auth_queue_recv, 0},
    {"auth_request_kind", 1, nif_auth_request_kind, 0},
    {"auth_request_data", 1, nif_auth_request_data, 0},
    {"auth_request_answer", 2, nif_auth_request_answer, 0},
    {"auth_request_refuse", 1, nif_auth_request_refuse, 0},
    {"client_connect_full", 6, nif_client_connect_full, 0},
    {"client_connect_op_wait", 1, nif_client_connect_op_wait, 0},
    {"client_client_id", 1, nif_client_client_id, 0},
    {"client_response_information", 1, nif_client_response_information, 0},
    {"client_response_topic", 2, nif_client_response_topic, 0},
    {"client_session_present", 1, nif_client_session_present, 0},
    {"client_is_encrypted", 1, nif_client_is_encrypted, 0},
    {"client_keep_alive_us", 1, nif_client_keep_alive_us, 0},
    {"client_resumption", 1, nif_client_resumption, 0},
    {"client_session", 1, nif_client_session, 0},
    {"client_subscriptions", 1, nif_client_subscriptions, 0},
    {"client_server_limits", 1, nif_client_server_limits, 0},
    {"client_publish", 2, nif_client_publish, 0},
    {"client_publish_op_wait", 1, nif_client_publish_op_wait, 0},
    {"completion_is_error", 1, nif_completion_is_error, 0},
    {"client_subscribe_with", 3, nif_client_subscribe_with, 0},
    {"client_subscribe_op_wait", 1, nif_client_subscribe_op_wait, 0},
    {"client_unsubscribe", 2, nif_client_unsubscribe, 0},
    {"client_unsubscribe_op_wait", 1, nif_client_unsubscribe_op_wait, 0},
    {"client_ping", 1, nif_client_ping, 0},
    {"client_ping_op_wait", 1, nif_client_ping_op_wait, 0},
    {"client_disconnect_with", 3, nif_client_disconnect_with, 0},
    {"client_disconnect_op_wait", 1, nif_client_disconnect_op_wait, 0},
    {"client_reauthenticate", 1, nif_client_reauthenticate, 0},
    {"client_reauthenticate_op_wait", 1, nif_client_reauthenticate_op_wait, 0},
    {"events_next", 1, nif_events_next, 0},
    {"connect_options_validate", 2, nif_connect_options_validate, 0},
    {"subscription_is_shared", 1, nif_subscription_is_shared, 0},
    {"session_new", 2, nif_session_new, 0},
    {"session_client_id", 1, nif_session_client_id, 0},
    {"session_is_empty", 1, nif_session_is_empty, 0},
    {"session_in_flight", 1, nif_session_in_flight, 0},
    {"session_awaiting_pubrel", 1, nif_session_awaiting_pubrel, 0},
    {"session_send_quota", 1, nif_session_send_quota, 0},
    {"session_receive_maximum", 1, nif_session_receive_maximum, 0},
    {"session_clear", 1, nif_session_clear, 0},
    {"session_subscriptions", 1, nif_session_subscriptions, 0},
    {"check_topic_filter", 1, nif_check_topic_filter, 0},
    {"check_topic_name", 2, nif_check_topic_name, 0},
    {"matches", 2, nif_matches, 0},
    {"split_shared", 1, nif_split_shared, 0},
};

SHARED_INIT(weida_mqtt_nif, nif_funcs)
