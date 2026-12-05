/*
 * The Node-API module over libweida_amqp (docs/libraries/amqp-js.md): one JS
 * function per weida_amqp.h function the package uses, named camelCase
 * without the `weida_amqp_` prefix (the `_get_` of `link_get_state`,
 * `session_get_state` and `connection_get_options` kept).
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter; an
 * accessor of a link or a session that answers EAGAIN while an operation of
 * the same object runs returns `AGAIN` too, and lib/index.js asks again.
 * Any other failure throws an instance of the class registered with
 * setErrorClass (AmqpError), carrying the thread-local record read in the
 * same call (R9) and the kind of failure it is, the name of the Python
 * package's exception class (classify below).
 *
 * What a call hands out and the package only reads (a delivery, an outcome,
 * a terminus the peer sent, a snapshot, an event, the sections of a decoded
 * message) is copied out into plain JS values at once and dropped. The
 * handle wrapper, the error object, the value conversions and the exports
 * every addon has are crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(t) \
    static void drop_##t(void *p) { weida_amqp_##t##_drop(p); }
DROP(context)
DROP(tls_client)
DROP(connection_options)
DROP(session_options)
DROP(link_options)
DROP(source)
DROP(target)
DROP(message)
DROP(outcome)
DROP(connection)
DROP(session)
DROP(link)
DROP(connection_connect_op)
DROP(connection_begin_op)
DROP(connection_close_op)
DROP(connection_closed_op)
DROP(session_attach_op)
DROP(session_flow_op)
DROP(session_end_op)
DROP(link_grant_credit_op)
DROP(link_drain_op)
DROP(link_stop_op)
DROP(link_replenish_session_window_op)
DROP(link_accept_op)
DROP(link_reject_op)
DROP(link_release_op)
DROP(link_modify_op)
DROP(link_settle_op)
DROP(link_settled_op)
DROP(link_send_op)
DROP(link_send_payload_op)
DROP(link_detach_op)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_AMQP_##c: \
        return "WEIDA_AMQP_" #c;
        NAME(EIO)
        NAME(ERUNTIME)
        NAME(EDECODE)
        NAME(EENCODE)
        NAME(EBAD_PROTOCOL_HEADER)
        NAME(ESECURITY_LAYER_REQUIRED)
        NAME(EVERSION_MISMATCH)
        NAME(ESASL)
        NAME(ENO_SHARED_SASL_MECHANISM)
        NAME(ETLS)
        NAME(ECONNECTION_CLOSED)
        NAME(ELOCAL)
        NAME(EIDLE_TIMEOUT)
        NAME(EWRITE_TIMEOUT)
        NAME(EHANDSHAKE_TIMEOUT)
        NAME(ECONNECTION_GONE)
        NAME(ECONFIGURATION)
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

/* The 28 error conditions of Part 2 sections 2.8.15 to 2.8.18 and Part 4
 * section 4.5.8: the name of the Python package's exception class for each
 * (weida_amqp/_errors.py, CONDITIONS) and its symbol. */
static const struct condition_kind {
    const char *kind;
    const char *symbol;
} CONDITION_KINDS[] = {
    {"InternalError", "amqp:internal-error"},
    {"NotFound", "amqp:not-found"},
    {"UnauthorizedAccess", "amqp:unauthorized-access"},
    {"DecodeError", "amqp:decode-error"},
    {"ResourceLimitExceeded", "amqp:resource-limit-exceeded"},
    {"NotAllowed", "amqp:not-allowed"},
    {"InvalidField", "amqp:invalid-field"},
    {"NotImplemented", "amqp:not-implemented"},
    {"ResourceLocked", "amqp:resource-locked"},
    {"PreconditionFailed", "amqp:precondition-failed"},
    {"ResourceDeleted", "amqp:resource-deleted"},
    {"IllegalState", "amqp:illegal-state"},
    {"FrameSizeTooSmall", "amqp:frame-size-too-small"},
    {"ConnectionForced", "amqp:connection:forced"},
    {"ConnectionFramingError", "amqp:connection:framing-error"},
    {"ConnectionRedirect", "amqp:connection:redirect"},
    {"SessionWindowViolation", "amqp:session:window-violation"},
    {"SessionErrantLink", "amqp:session:errant-link"},
    {"SessionHandleInUse", "amqp:session:handle-in-use"},
    {"SessionUnattachedHandle", "amqp:session:unattached-handle"},
    {"LinkDetachForced", "amqp:link:detach-forced"},
    {"LinkTransferLimitExceeded", "amqp:link:transfer-limit-exceeded"},
    {"LinkMessageSizeExceeded", "amqp:link:message-size-exceeded"},
    {"LinkRedirect", "amqp:link:redirect"},
    {"LinkStolen", "amqp:link:stolen"},
    {"TransactionUnknownId", "amqp:transaction:unknown-id"},
    {"TransactionRollback", "amqp:transaction:rollback"},
    {"TransactionTimeout", "amqp:transaction:timeout"},
};

#define CONDITION_COUNT (sizeof CONDITION_KINDS / sizeof CONDITION_KINDS[0])

/* The kind of a library code: the Python class of its variant, or of the
 * ABI's own code; "AmqpError" for a code this package does not know. */
static const char *plain_kind(int code) {
    switch (code) {
#define PLAIN(c, n) \
    case WEIDA_AMQP_##c: \
        return n;
        PLAIN(EIO, "Io")
        PLAIN(ERUNTIME, "Runtime")
        PLAIN(EDECODE, "Decode")
        PLAIN(EENCODE, "Encode")
        PLAIN(EBAD_PROTOCOL_HEADER, "BadProtocolHeader")
        PLAIN(ESECURITY_LAYER_REQUIRED, "SecurityLayerRequired")
        PLAIN(EVERSION_MISMATCH, "VersionMismatch")
        PLAIN(ESASL, "Sasl")
        PLAIN(ENO_SHARED_SASL_MECHANISM, "NoSharedSaslMechanism")
        PLAIN(ETLS, "Tls")
        PLAIN(ECONNECTION_CLOSED, "Closed")
        PLAIN(ELOCAL, "Local")
        PLAIN(EIDLE_TIMEOUT, "IdleTimeout")
        PLAIN(EWRITE_TIMEOUT, "WriteTimeout")
        PLAIN(EHANDSHAKE_TIMEOUT, "HandshakeTimeout")
        PLAIN(ECONNECTION_GONE, "ConnectionGone")
        PLAIN(ECONFIGURATION, "Configuration")
        /* The caller's own wait giving up. */
        PLAIN(EAGAIN, "Timeout")
        PLAIN(EINTR, "Interrupted")
        PLAIN(EINVAL, "InvalidArgument")
        /* A handle that was dropped: not Closed, the peer closing. */
        PLAIN(ECLOSED, "HandleClosed")
        PLAIN(EPANIC, "Panic")
#undef PLAIN
    default:
        return "AmqpError";
    }
}

/* The kind of the failure `code` (positive) that came with the AMQP
 * condition `condition` (NULL for none): a condition of the specification's
 * table wins where the code is how a condition reaches a caller (the peer
 * closing, or this client closing with one), because it is the part a
 * program can branch on; any other symbol leaves the kind of the code. */
static const char *classify(int code, const char *condition) {
    if (condition && (code == WEIDA_AMQP_ECONNECTION_CLOSED || code == WEIDA_AMQP_ELOCAL)) {
        for (size_t i = 0; i < CONDITION_COUNT; i++)
            if (strcmp(CONDITION_KINDS[i].symbol, condition) == 0)
                return CONDITION_KINDS[i].kind;
    }
    return plain_kind(code);
}

/* The error of `code` with what its record said: `message`, the condition
 * (NULL for none), the SASL code (negative for none) and the OS error (0
 * for none). */
static napi_value build(napi_env env, int code, int reason, napi_value message,
                        const char *condition, int os_code) {
    struct field fields[] = {
        {"kind", js_string(env, classify(code, condition), NAPI_AUTO_LENGTH)},
        {"condition", js_string(env, condition, NAPI_AUTO_LENGTH)},
        {"reasonCode", code == WEIDA_AMQP_ESASL && reason >= 0 ? js_int64(env, reason) : js_null(env)},
        {"osCode", code == WEIDA_AMQP_EIO && os_code != 0 ? js_int64(env, os_code) : js_null(env)},
    };
    return error_new(env, code, code_name(code), message, fields, sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_amqp's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). The
 * ABI's own codes record nothing, so their record is not read: it would show
 * an earlier failure of this thread. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *condition = NULL;
    int reason = -1, os_code = 0;
    if (record && code < ABI_EAGAIN) {
        message = weida_amqp_last_error_message();
        condition = weida_amqp_last_error_condition();
        reason = weida_amqp_last_error_reason();
        os_code = weida_amqp_last_error_os_code();
    }
    if (!message)
        message = weida_amqp_strerror(code);
    return build(env, code, reason, js_string(env, message, NAPI_AUTO_LENGTH), condition, os_code);
}

/* `errorWith(code, reason, message, condition, osCode)`: the error of a
 * failure recorded as these values (the Python package's `_errors.build`):
 * `reason` a SASL code or null, `condition` a symbol or null. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(5);
    int32_t code = 0, reason = -1, os_code = 0;
    char *condition = NULL;
    napi_valuetype type;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    if (napi_typeof(env, argv[1], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_null && type != napi_undefined && !get_i32(env, argv[1], &reason))
        return NULL;
    if (napi_typeof(env, argv[2], &type) != napi_ok || type != napi_string)
        return throw_type(env, "expected a message");
    if (napi_typeof(env, argv[4], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_undefined && !get_i32(env, argv[4], &os_code))
        return NULL;
    if (napi_typeof(env, argv[3], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_null && type != napi_undefined) {
        if (type != napi_string)
            return throw_type(env, "expected a condition or null");
        condition = get_string(env, argv[3]);
        if (!condition)
            return NULL;
    }
    napi_value err = build(env, code < 0 ? -code : code, reason, argv[2], condition, os_code);
    free(condition);
    return err;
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

/* A 64-bit count as a number where it is a safe integer, else a BigInt. */
static napi_value u64_value(napi_env env, uint64_t n) {
    return n <= 9007199254740991ULL ? js_int64(env, (int64_t)n) : optional_u64(env, 1, n);
}

/* Bytes a getter returned (R7): a copy, or null for NULL. */
static napi_value optional_bytes(napi_env env, const uint8_t *data, size_t len) {
    return data ? bytes_value(env, data, len) : js_null(env);
}

/* A tri-state an ABI getter returns (1, 0, negative for none). */
static napi_value tristate(napi_env env, int v) {
    return v < 0 ? js_null(env) : js_bool(env, v == 1);
}

/* The strings of a list getter of `t` (`_<item>_count`, `_<item>_at`). */
#define STRINGS(name, t, item) \
    static napi_value name(napi_env env, const weida_amqp_##t *h) { \
        size_t n = weida_amqp_##t##_##item##_count(h); \
        napi_value arr = new_array(env, n); \
        for (size_t i = 0; arr && i < n; i++) { \
            size_t len = 0; \
            const char *s = weida_amqp_##t##_##item##_at(h, i, &len); \
            if (!push(env, arr, i, js_string(env, s ? s : "", s ? len : 0))) \
                return NULL; \
        } \
        return arr; \
    }
STRINGS(source_capabilities, source, capability)
STRINGS(source_outcomes, source, outcome)
STRINGS(target_capabilities, target, capability)
STRINGS(remote_offered, remote_open, offered_capability)
STRINGS(remote_desired, remote_open, desired_capability)
STRINGS(negotiated_offered, negotiated, remote_offered_capability)
STRINGS(options_offered, connection_options, offered_capability)
STRINGS(options_desired, connection_options, desired_capability)
STRINGS(link_options_offered, link_options, offered_capability)
STRINGS(link_options_desired, link_options, desired_capability)

/* Copies a condition out into `{ name, description }` and drops it. */
static napi_value condition_value(napi_env env, weida_amqp_condition *c) {
    size_t len = 0;
    napi_value obj = new_object(env);
    const char *name = weida_amqp_condition_name(c, &len);
    bool ok = obj && set(env, obj, "name", js_string(env, name ? name : "", name ? len : 0));
    if (ok) {
        napi_value description = js_null(env);
        if (weida_amqp_condition_has_description(c) == 1) {
            const char *d = weida_amqp_condition_description(c, &len);
            description = js_string(env, d ? d : "", d ? len : 0);
        }
        ok = set(env, obj, "description", description) != NULL;
    }
    weida_amqp_condition_drop(c);
    return ok ? obj : NULL;
}

/* The condition a getter writes when it answers 1, or null. */
#define CONDITION_OF(name, t, f) \
    static napi_value name(napi_env env, const weida_amqp_##t *h) { \
        weida_amqp_condition *c = NULL; \
        int rc = weida_amqp_##t##_##f(h, &c); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return rc == 1 && c ? condition_value(env, c) : js_null(env); \
    }
CONDITION_OF(state_condition, state, condition)
CONDITION_OF(session_state_condition, session_state, condition)
CONDITION_OF(link_state_condition, link_state, condition)
CONDITION_OF(outcome_error, outcome, error)
CONDITION_OF(link_event_condition, link_event, condition)
CONDITION_OF(session_event_condition, session_event, condition)

/* An outcome read field by field, without dropping it. */
static napi_value outcome_fields(napi_env env, const weida_amqp_outcome *o) {
    size_t len = 0;
    napi_value obj = new_object(env);
    const char *name = weida_amqp_outcome_name(o);
    const uint8_t *annotations = weida_amqp_outcome_message_annotations(o, &len);
    if (!obj || !set(env, obj, "kind", js_int64(env, weida_amqp_outcome_kind(o))) ||
        !set(env, obj, "name", js_string(env, name ? name : "", NAPI_AUTO_LENGTH)) ||
        !set(env, obj, "mayBeRedelivered", js_bool(env, weida_amqp_outcome_may_be_redelivered(o) == 1)) ||
        !set(env, obj, "incrementsDeliveryCount",
             js_bool(env, weida_amqp_outcome_increments_delivery_count(o) == 1)) ||
        !set(env, obj, "deliveryFailed", tristate(env, weida_amqp_outcome_delivery_failed(o))) ||
        !set(env, obj, "undeliverableHere", tristate(env, weida_amqp_outcome_undeliverable_here(o))) ||
        !set(env, obj, "messageAnnotations", optional_bytes(env, annotations, len)) ||
        !set(env, obj, "error", outcome_error(env, o)))
        return NULL;
    return obj;
}

/* Copies an outcome out and drops it. */
static napi_value outcome_value(napi_env env, void *p) {
    weida_amqp_outcome *o = p;
    napi_value v = outcome_fields(env, o);
    weida_amqp_outcome_drop(o);
    return v;
}

/* The fields a source and a target share. */
#define TERMINUS(name, t, capabilities) \
    static bool name(napi_env env, napi_value obj, const weida_amqp_##t *h) { \
        size_t len = 0; \
        const char *address = weida_amqp_##t##_address(h, &len); \
        if (!set(env, obj, "address", js_string(env, address, len)) || \
            !set(env, obj, "durable", js_int64(env, weida_amqp_##t##_durable(h))) || \
            !set(env, obj, "expiryPolicy", js_int64(env, weida_amqp_##t##_expiry_policy(h))) || \
            !set(env, obj, "timeout", js_int64(env, weida_amqp_##t##_timeout(h))) || \
            !set(env, obj, "dynamic", js_bool(env, weida_amqp_##t##_dynamic(h) == 1))) \
            return false; \
        const uint8_t *properties = weida_amqp_##t##_dynamic_node_properties(h, &len); \
        return set(env, obj, "dynamicNodeProperties", optional_bytes(env, properties, len)) && \
               set(env, obj, "capabilities", capabilities(env, h)); \
    }
TERMINUS(source_common, source, source_capabilities)
TERMINUS(target_common, target, target_capabilities)

/* Copies a source out into a plain object and drops it. */
static napi_value source_value(napi_env env, void *p) {
    weida_amqp_source *s = p;
    size_t len = 0;
    napi_value obj = new_object(env);
    bool ok = obj && source_common(env, obj, s) &&
              set(env, obj, "distributionMode", js_int64(env, weida_amqp_source_distribution_mode(s)));
    if (ok) {
        const uint8_t *filter = weida_amqp_source_filter(s, &len);
        ok = set(env, obj, "filter", optional_bytes(env, filter, len)) != NULL;
    }
    if (ok) {
        const uint8_t *outcome = weida_amqp_source_default_outcome(s, &len);
        ok = set(env, obj, "defaultOutcome", optional_bytes(env, outcome, len)) &&
             set(env, obj, "outcomes", source_outcomes(env, s));
    }
    weida_amqp_source_drop(s);
    return ok ? obj : NULL;
}

/* Copies a target out into a plain object and drops it. */
static napi_value target_value(napi_env env, void *p) {
    weida_amqp_target *t = p;
    napi_value obj = new_object(env);
    bool ok = obj && target_common(env, obj, t);
    weida_amqp_target_drop(t);
    return ok ? obj : NULL;
}

/* A terminus a getter writes when it answers 1, copied out, or null. */
#define TERMINUS_OF(name, t, f, u) \
    static napi_value name(napi_env env, const weida_amqp_##t *h) { \
        weida_amqp_##u *out = NULL; \
        int rc = weida_amqp_##t##_##f(h, &out); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return rc == 1 && out ? u##_value(env, out) : js_null(env); \
    }
TERMINUS_OF(negotiated_source, negotiated, remote_source, source)
TERMINUS_OF(negotiated_target, negotiated, remote_target, target)
TERMINUS_OF(link_options_source_value, link_options, source, source)
TERMINUS_OF(link_options_target_value, link_options, target, target)

/* Copies what the answering `attach` said out and drops it. */
static napi_value negotiated_value(napi_env env, void *p) {
    weida_amqp_negotiated *n = p;
    napi_value obj = new_object(env);
    int64_t size = obj ? weida_amqp_negotiated_remote_max_message_size(n) : -1;
    bool ok = obj &&
              set(env, obj, "sndSettleMode", js_int64(env, weida_amqp_negotiated_snd_settle_mode(n))) &&
              set(env, obj, "rcvSettleMode", js_int64(env, weida_amqp_negotiated_rcv_settle_mode(n))) &&
              set(env, obj, "remoteSource", negotiated_source(env, n)) &&
              set(env, obj, "remoteTarget", negotiated_target(env, n)) &&
              set(env, obj, "maxMessageSize", size < 0 ? js_null(env) : u64_value(env, (uint64_t)size)) &&
              set(env, obj, "offeredCapabilities", negotiated_offered(env, n));
    weida_amqp_negotiated_drop(n);
    return ok ? obj : NULL;
}

/* Copies a credit snapshot out and drops it. */
static napi_value credit_value(napi_env env, void *p) {
    weida_amqp_credit *c = p;
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "role", js_int64(env, weida_amqp_credit_role(c))) &&
              set(env, obj, "deliveryCount", js_int64(env, weida_amqp_credit_delivery_count(c))) &&
              set(env, obj, "linkCredit", js_int64(env, weida_amqp_credit_link_credit(c))) &&
              set(env, obj, "available", js_int64(env, weida_amqp_credit_available(c))) &&
              set(env, obj, "drain", js_bool(env, weida_amqp_credit_drain(c) == 1)) &&
              set(env, obj, "deliveryLimit", js_int64(env, weida_amqp_credit_delivery_limit(c))) &&
              set(env, obj, "maySend", js_bool(env, weida_amqp_credit_may_send(c) == 1));
    weida_amqp_credit_drop(c);
    return ok ? obj : NULL;
}

/* Copies a session's six flow-control variables out and drops them. */
static napi_value windows_value(napi_env env, void *p) {
    weida_amqp_windows *w = p;
    uint32_t wire = 0;
    napi_value obj = new_object(env);
    int has_wire = weida_amqp_windows_wire_next_incoming_id(w, &wire);
    bool ok = obj && set(env, obj, "nextIncomingId", js_int64(env, weida_amqp_windows_next_incoming_id(w))) &&
              set(env, obj, "incomingWindow", js_int64(env, weida_amqp_windows_incoming_window(w))) &&
              set(env, obj, "nextOutgoingId", js_int64(env, weida_amqp_windows_next_outgoing_id(w))) &&
              set(env, obj, "outgoingWindow", js_int64(env, weida_amqp_windows_outgoing_window(w))) &&
              set(env, obj, "remoteIncomingWindow",
                  js_int64(env, weida_amqp_windows_remote_incoming_window(w))) &&
              set(env, obj, "remoteOutgoingWindow",
                  js_int64(env, weida_amqp_windows_remote_outgoing_window(w))) &&
              set(env, obj, "seenRemoteBegin", js_bool(env, weida_amqp_windows_seen_remote_begin(w) == 1)) &&
              set(env, obj, "maySend", js_bool(env, weida_amqp_windows_may_send(w) == 1)) &&
              set(env, obj, "wireNextIncomingId", optional_u32(env, has_wire, wire));
    weida_amqp_windows_drop(w);
    return ok ? obj : NULL;
}

/* Copies what the peer said in its `open` out and drops it. */
static napi_value remote_value(napi_env env, weida_amqp_remote_open *r) {
    size_t len = 0;
    napi_value obj = new_object(env);
    int64_t idle = weida_amqp_remote_open_idle_time_out_ms(r);
    const char *container = weida_amqp_remote_open_container_id(r, &len);
    bool ok = obj && set(env, obj, "containerId", js_string(env, container, len));
    if (ok) {
        const char *hostname = weida_amqp_remote_open_hostname(r, &len);
        ok = set(env, obj, "hostname", js_string(env, hostname, len)) &&
             set(env, obj, "maxFrameSize", js_int64(env, weida_amqp_remote_open_max_frame_size(r))) &&
             set(env, obj, "channelMax", js_int64(env, weida_amqp_remote_open_channel_max(r))) &&
             set(env, obj, "idleTimeOutMs", idle < 0 ? js_null(env) : js_int64(env, idle)) &&
             set(env, obj, "offeredCapabilities", remote_offered(env, r)) &&
             set(env, obj, "desiredCapabilities", remote_desired(env, r)) &&
             set(env, obj, "outgoingFrameSize",
                 js_int64(env, weida_amqp_remote_open_outgoing_frame_size(r)));
    }
    weida_amqp_remote_open_drop(r);
    return ok ? obj : NULL;
}

/* Copies a connection's state out (`{ kind, usable, condition, failure }`)
 * and drops it. */
static napi_value state_value(napi_env env, void *p) {
    weida_amqp_state *s = p;
    size_t len = 0;
    napi_value obj = new_object(env);
    const char *failure = weida_amqp_state_failure(s, &len);
    bool ok = obj && set(env, obj, "kind", js_int64(env, weida_amqp_state_kind(s))) &&
              set(env, obj, "usable", js_bool(env, weida_amqp_state_is_usable(s) == 1)) &&
              set(env, obj, "failure", js_string(env, failure, len)) &&
              set(env, obj, "condition", state_condition(env, s));
    weida_amqp_state_drop(s);
    return ok ? obj : NULL;
}

static napi_value session_state_value(napi_env env, void *p) {
    weida_amqp_session_state *s = p;
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "kind", js_int64(env, weida_amqp_session_state_kind(s))) &&
              set(env, obj, "usable", js_bool(env, weida_amqp_session_state_is_usable(s) == 1)) &&
              set(env, obj, "discarding", js_bool(env, weida_amqp_session_state_is_discarding(s) == 1)) &&
              set(env, obj, "condition", session_state_condition(env, s));
    weida_amqp_session_state_drop(s);
    return ok ? obj : NULL;
}

static napi_value link_state_value(napi_env env, void *p) {
    weida_amqp_link_state *s = p;
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "kind", js_int64(env, weida_amqp_link_state_kind(s))) &&
              set(env, obj, "usable", js_bool(env, weida_amqp_link_state_is_usable(s) == 1)) &&
              set(env, obj, "condition", link_state_condition(env, s));
    weida_amqp_link_state_drop(s);
    return ok ? obj : NULL;
}

/* Copies a delivery out into a plain object and drops it. */
static napi_value delivery_value(napi_env env, void *p) {
    weida_amqp_delivery *d = p;
    size_t len = 0;
    napi_value obj = new_object(env);
    const uint8_t *tag = weida_amqp_delivery_tag(d, &len);
    bool ok = obj && set(env, obj, "deliveryId", js_int64(env, weida_amqp_delivery_id(d))) &&
              set(env, obj, "deliveryTag", bytes_value(env, tag, tag ? len : 0)) &&
              set(env, obj, "messageFormat", js_int64(env, weida_amqp_delivery_message_format(d))) &&
              set(env, obj, "settled", js_bool(env, weida_amqp_delivery_settled(d) == 1)) &&
              set(env, obj, "handle", js_int64(env, weida_amqp_delivery_handle(d)));
    if (ok) {
        const uint8_t *payload = weida_amqp_delivery_payload(d, &len);
        ok = set(env, obj, "payload", bytes_value(env, payload, payload ? len : 0)) != NULL;
    }
    weida_amqp_delivery_drop(d);
    return ok ? obj : NULL;
}

/* Copies what a finished send reports out and drops it. */
static napi_value sent_value(napi_env env, void *p) {
    weida_amqp_sent *s = p;
    size_t len = 0;
    napi_value obj = new_object(env);
    const uint8_t *tag = weida_amqp_sent_delivery_tag(s, &len);
    bool ok = obj && set(env, obj, "deliveryId", js_int64(env, weida_amqp_sent_delivery_id(s))) &&
              set(env, obj, "deliveryTag", bytes_value(env, tag, tag ? len : 0)) &&
              set(env, obj, "frames", u64_value(env, weida_amqp_sent_frames(s))) &&
              set(env, obj, "settled", js_bool(env, weida_amqp_sent_settled(s) == 1));
    weida_amqp_sent_drop(s);
    return ok ? obj : NULL;
}

/* An outcome a pending entry's getter writes when it answers 1, or null. */
#define PENDING_OUTCOME(name, f) \
    static napi_value name(napi_env env, const weida_amqp_pending *h) { \
        weida_amqp_outcome *o = NULL; \
        int rc = weida_amqp_pending_##f(h, &o); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return rc == 1 && o ? outcome_value(env, o) : js_null(env); \
    }
PENDING_OUTCOME(pending_ours, ours)
PENDING_OUTCOME(pending_theirs, theirs)

/* Copies the deliveries a link holds state for out and drops the list. */
static napi_value unsettled_value(napi_env env, void *p) {
    weida_amqp_unsettled *u = p;
    size_t n = weida_amqp_unsettled_len(u);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        weida_amqp_pending *e = NULL;
        size_t len = 0;
        int rc = weida_amqp_unsettled_at(u, i, &e);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
            break;
        }
        napi_value entry = new_object(env);
        const uint8_t *tag = weida_amqp_pending_delivery_tag(e, &len);
        ok = entry && set(env, entry, "deliveryId", js_int64(env, weida_amqp_pending_delivery_id(e))) &&
             set(env, entry, "deliveryTag", bytes_value(env, tag, tag ? len : 0)) &&
             set(env, entry, "ours", pending_ours(env, e)) &&
             set(env, entry, "theirs", pending_theirs(env, e)) &&
             set(env, entry, "settledHere", js_bool(env, weida_amqp_pending_settled_here(e) == 1)) &&
             set(env, entry, "settledThere", js_bool(env, weida_amqp_pending_settled_there(e) == 1)) &&
             push(env, arr, i, entry);
        weida_amqp_pending_drop(e);
    }
    weida_amqp_unsettled_drop(u);
    return ok ? arr : NULL;
}

/* The error of an event kind this package does not know. */
static napi_value unknown_event(napi_env env, const char *what, int kind) {
    char text[200];
    snprintf(text, sizeof text,
             "this package does not know the %s event kind %d; weida-amqp (JavaScript) is older than "
             "libweida_amqp",
             what, kind);
    napi_value err = build(env, WEIDA_AMQP_ECONFIGURATION, -1, js_string(env, text, NAPI_AUTO_LENGTH),
                           NULL, 0);
    if (err)
        napi_throw(env, err);
    return NULL;
}

/* Copies a link event out into `{ kind, ... }` and drops it: a delivery as
 * `delivery`, an outcome as `deliveryId`, `outcome` and `settled`, a flow
 * as `credit`, the detach as `condition`. */
static napi_value link_event_value(napi_env env, void *p) {
    weida_amqp_link_event *e = p;
    int kind = weida_amqp_link_event_kind(e);
    napi_value obj = NULL;
    bool ok = false;
    switch (kind) {
    case WEIDA_AMQP_LINK_EVENT_DELIVERY: {
        weida_amqp_delivery *d = NULL;
        int rc = weida_amqp_link_event_delivery(e, &d);
        napi_value delivery = rc == 1 && d ? delivery_value(env, d) : NULL;
        obj = delivery ? new_object(env) : NULL;
        ok = obj && set(env, obj, "kind", js_string(env, "delivery", NAPI_AUTO_LENGTH)) &&
             set(env, obj, "delivery", delivery);
        break;
    }
    case WEIDA_AMQP_LINK_EVENT_OUTCOME: {
        uint32_t id = 0;
        int settled = 0;
        weida_amqp_outcome *o = NULL;
        int rc = weida_amqp_link_event_outcome(e, &id, &o, &settled);
        napi_value outcome = rc == 1 && o ? outcome_value(env, o) : NULL;
        obj = outcome ? new_object(env) : NULL;
        ok = obj && set(env, obj, "kind", js_string(env, "outcome", NAPI_AUTO_LENGTH)) &&
             set(env, obj, "deliveryId", js_int64(env, id)) && set(env, obj, "outcome", outcome) &&
             set(env, obj, "settled", js_bool(env, settled == 1));
        break;
    }
    case WEIDA_AMQP_LINK_EVENT_FLOW: {
        weida_amqp_credit *c = NULL;
        int rc = weida_amqp_link_event_credit(e, &c);
        napi_value credit = rc == 1 && c ? credit_value(env, c) : NULL;
        obj = credit ? new_object(env) : NULL;
        ok = obj && set(env, obj, "kind", js_string(env, "flow", NAPI_AUTO_LENGTH)) &&
             set(env, obj, "credit", credit);
        break;
    }
    case WEIDA_AMQP_LINK_EVENT_DETACHED:
        obj = new_object(env);
        ok = obj && set(env, obj, "kind", js_string(env, "detached", NAPI_AUTO_LENGTH)) &&
             set(env, obj, "condition", link_event_condition(env, e));
        break;
    default:
        weida_amqp_link_event_drop(e);
        return unknown_event(env, "link", kind);
    }
    weida_amqp_link_event_drop(e);
    return ok ? obj : throw_napi(env);
}

/* Copies a session event out into `{ kind: "ended", condition }` and drops
 * it. */
static napi_value session_event_value(napi_env env, void *p) {
    weida_amqp_session_event *e = p;
    int kind = weida_amqp_session_event_kind(e);
    if (kind != WEIDA_AMQP_SESSION_EVENT_ENDED) {
        weida_amqp_session_event_drop(e);
        return unknown_event(env, "session", kind);
    }
    napi_value obj = new_object(env);
    bool ok = obj && set(env, obj, "kind", js_string(env, "ended", NAPI_AUTO_LENGTH)) &&
              set(env, obj, "condition", session_event_condition(env, e));
    weida_amqp_session_event_drop(e);
    return ok ? obj : NULL;
}

/* A message-id or correlation-id as `{ kind, value }` (value a BigInt, a
 * 16-byte Uint8Array, a Uint8Array or a string), or NULL for none. */
#define IDENTIFIER(name, which) \
    static napi_value name(napi_env env, const weida_amqp_message *m) { \
        int kind = weida_amqp_message_##which##_kind(m); \
        napi_value value = NULL; \
        size_t len = 0; \
        if (kind < 0) \
            return js_null(env); \
        if (kind == WEIDA_AMQP_MESSAGE_ID_ULONG) { \
            uint64_t v = 0; \
            int rc = weida_amqp_message_##which##_ulong(m, &v); \
            value = rc < 0 ? throw_rc(env, rc) : optional_u64(env, 1, v); \
        } else if (kind == WEIDA_AMQP_MESSAGE_ID_UUID) { \
            uint8_t v[16]; \
            int rc = weida_amqp_message_##which##_uuid(m, v); \
            value = rc < 0 ? throw_rc(env, rc) : bytes_value(env, v, 16); \
        } else if (kind == WEIDA_AMQP_MESSAGE_ID_BINARY) { \
            const uint8_t *b = weida_amqp_message_##which##_binary(m, &len); \
            value = bytes_value(env, b, b ? len : 0); \
        } else { \
            const char *s = weida_amqp_message_##which##_string(m, &len); \
            value = js_string(env, s ? s : "", s ? len : 0); \
        } \
        napi_value obj = value ? new_object(env) : NULL; \
        if (!obj || !set(env, obj, "kind", js_int64(env, kind)) || !set(env, obj, "value", value)) \
            return NULL; \
        return obj; \
    }
IDENTIFIER(message_id_value, message_id)
IDENTIFIER(correlation_id_value, correlation_id)

/* `obj[key] = v` where `v` is not null; false with an exception pending. */
static bool set_present(napi_env env, napi_value obj, const char *key, napi_value v) {
    napi_valuetype type;
    if (!v || napi_typeof(env, v, &type) != napi_ok) {
        throw_napi(env);
        return false;
    }
    return type == napi_null || set(env, obj, key, v) != NULL;
}

/* The `properties` section of `m`, only the fields present. */
static napi_value properties_value(napi_env env, const weida_amqp_message *m) {
    size_t len = 0;
    int64_t stamp = 0;
    uint32_t sequence = 0;
    napi_value obj = new_object(env);
    const uint8_t *user = weida_amqp_message_user_id(m, &len);
    bool ok = obj && set_present(env, obj, "messageId", message_id_value(env, m)) &&
              set_present(env, obj, "correlationId", correlation_id_value(env, m)) &&
              set_present(env, obj, "userId", optional_bytes(env, user, len));
#define TEXT(key, f) \
    if (ok) { \
        const char *s = weida_amqp_message_##f(m, &len); \
        ok = set_present(env, obj, key, js_string(env, s, len)); \
    }
    TEXT("to", to)
    TEXT("subject", subject)
    TEXT("replyTo", reply_to)
    TEXT("contentType", content_type)
    TEXT("contentEncoding", content_encoding)
    TEXT("groupId", group_id)
    TEXT("replyToGroupId", reply_to_group_id)
#undef TEXT
#define STAMP(key, f) \
    if (ok) { \
        int rc = weida_amqp_message_##f(m, &stamp); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        ok = rc != 1 || set(env, obj, key, js_int64(env, stamp)); \
    }
    STAMP("absoluteExpiryTime", absolute_expiry_time)
    STAMP("creationTime", creation_time)
#undef STAMP
    if (ok) {
        int rc = weida_amqp_message_group_sequence(m, &sequence);
        if (rc < 0)
            return throw_rc(env, rc);
        ok = rc != 1 || set(env, obj, "groupSequence", js_int64(env, sequence));
    }
    return ok ? obj : NULL;
}

/* The sections of a message, read from the handle: the header as its five
 * fields, `properties` as the fields present, the application properties as
 * `[key, encoded]` pairs in order, annotations and the footer as encoded
 * maps, and the body as its kind and the octets of each section (`data`) or
 * the encoding of each (`amqp-value`, `amqp-sequence`). */
static napi_value sections_value(napi_env env, const weida_amqp_message *m) {
    size_t len = 0;
    napi_value obj = new_object(env), header, body, sections, application;
    bool ok = obj != NULL;
    if (ok && weida_amqp_message_has_header(m) == 1) {
        int64_t ttl = weida_amqp_message_ttl_ms(m);
        header = new_object(env);
        ok = header && set(env, header, "durable", js_bool(env, weida_amqp_message_durable(m) == 1)) &&
             set(env, header, "priority", js_int64(env, weida_amqp_message_priority(m))) &&
             set(env, header, "ttlMs", ttl < 0 ? js_null(env) : js_int64(env, ttl)) &&
             set(env, header, "firstAcquirer", js_bool(env, weida_amqp_message_first_acquirer(m) == 1)) &&
             set(env, header, "deliveryCount", js_int64(env, weida_amqp_message_delivery_count(m))) &&
             set(env, obj, "header", header);
    } else {
        ok = ok && set(env, obj, "header", js_null(env));
    }
    ok = ok && set(env, obj, "properties", properties_value(env, m));
    if (ok && weida_amqp_message_has_application_properties(m) == 1) {
        size_t n = weida_amqp_message_property_count(m);
        application = new_array(env, n);
        ok = application != NULL;
        for (size_t i = 0; ok && i < n; i++) {
            size_t key_len = 0;
            const char *key = weida_amqp_message_property_key(m, i, &key_len);
            const uint8_t *encoded = weida_amqp_message_property_encoded(m, i, &len);
            napi_value pair = new_array(env, 2);
            ok = pair && push(env, pair, 0, js_string(env, key ? key : "", key ? key_len : 0)) &&
                 push(env, pair, 1, optional_bytes(env, encoded, len)) && push(env, application, i, pair);
        }
        ok = ok && set(env, obj, "applicationProperties", application);
    } else {
        ok = ok && set(env, obj, "applicationProperties", js_null(env));
    }
#define MAP(key, f) \
    if (ok) { \
        const uint8_t *encoded = weida_amqp_message_##f(m, &len); \
        ok = set(env, obj, key, optional_bytes(env, encoded, len)) != NULL; \
    }
    MAP("deliveryAnnotations", delivery_annotations)
    MAP("messageAnnotations", message_annotations)
    MAP("footer", footer)
#undef MAP
    if (ok) {
        int kind = weida_amqp_message_body_kind(m);
        size_t n = weida_amqp_message_body_count(m);
        body = new_object(env);
        sections = new_array(env, n);
        ok = body && sections && set(env, body, "kind", js_int64(env, kind));
        for (size_t i = 0; ok && i < n; i++) {
            const uint8_t *data = kind == WEIDA_AMQP_BODY_DATA
                                      ? weida_amqp_message_body_data(m, i, &len)
                                      : weida_amqp_message_body_encoded(m, i, &len);
            ok = push(env, sections, i, bytes_value(env, data, data ? len : 0));
        }
        ok = ok && set(env, body, "sections", sections) && set(env, obj, "body", body);
    }
    return ok ? obj : NULL;
}

/* What a connection options handle holds, every getter by name. */
static napi_value options_fields(napi_env env, const weida_amqp_connection_options *o) {
    size_t len = 0;
    uint32_t advertised = 0;
    napi_value obj = new_object(env);
    int64_t idle = weida_amqp_connection_options_idle_time_out_ms(o);
    int has_advertised = weida_amqp_connection_options_advertised_idle_time_out_ms(o, &advertised);
    const char *mechanism = weida_amqp_connection_options_sasl_mechanism(o);
    bool ok = obj != NULL;
#define TEXT(key, f) \
    if (ok) { \
        const char *s = weida_amqp_connection_options_##f(o, &len); \
        ok = set(env, obj, key, js_string(env, s, len)) != NULL; \
    }
    TEXT("containerId", container_id)
    TEXT("hostname", hostname)
    TEXT("tlsServerName", tls_server_name)
    TEXT("saslUsername", sasl_username)
    TEXT("saslAuthzid", sasl_authzid)
#undef TEXT
    ok = ok &&
         set(env, obj, "maxFrameSize", js_int64(env, weida_amqp_connection_options_max_frame_size(o))) &&
         set(env, obj, "channelMax", js_int64(env, weida_amqp_connection_options_channel_max(o))) &&
         set(env, obj, "idleTimeOutMs", idle < 0 ? js_null(env) : js_int64(env, idle)) &&
         set(env, obj, "offeredCapabilities", options_offered(env, o)) &&
         set(env, obj, "desiredCapabilities", options_desired(env, o)) &&
         set(env, obj, "tlsMode", js_int64(env, weida_amqp_connection_options_tls_mode(o))) &&
         set(env, obj, "handshakeTimeoutMs",
             u64_value(env, weida_amqp_connection_options_handshake_timeout_ms(o))) &&
         set(env, obj, "closeBudgetMs", u64_value(env, weida_amqp_connection_options_close_budget_ms(o))) &&
         set(env, obj, "writeTimeoutMs", u64_value(env, weida_amqp_connection_options_write_timeout_ms(o))) &&
         set(env, obj, "maxResolvedAddresses",
             u64_value(env, weida_amqp_connection_options_max_resolved_addresses(o))) &&
         set(env, obj, "saslMechanism", js_string(env, mechanism, NAPI_AUTO_LENGTH)) &&
         set(env, obj, "hasTls", js_bool(env, weida_amqp_connection_options_has_tls(o) == 1)) &&
         set(env, obj, "advertisedIdleTimeOutMs", optional_u32(env, has_advertised, advertised)) &&
         set(env, obj, "maxSessions", js_int64(env, weida_amqp_connection_options_max_sessions(o)));
    return ok ? obj : NULL;
}

/* ---- function shapes ---- */

/* `<t>_new() -> handle` */
#define NEW0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        (void)info; \
        weida_amqp_##t *out = NULL; \
        int rc = weida_amqp_##t##_new(&out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t); \
    }

/* `<t>_<f>(h) -> undefined`: a call answering 0. */
#define CALL0(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: an integer up to `max`. */
#define SET_U64(js, t, x, ctype, max) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        uint64_t v = 0; \
        if (!h || !get_u64(env, argv[1], max, &v)) \
            return NULL; \
        int rc = weida_amqp_##t##_set_##x(h, (ctype)v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: a signed 64-bit value, negative for none (R7). */
#define SET_I64(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        int64_t v = 0; \
        if (!h || !get_i64(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_amqp_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: a constant or a tri-state, range-checked by C. */
#define SET_INT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        int32_t v = 0; \
        if (!h || !get_i32(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_amqp_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, bool)` (R7 flags) */
#define SET_FLAG(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        int v = 0; \
        if (!h || !get_flag(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_amqp_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, string)` */
#define TEXT_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        char *s = get_string(env, argv[1]); \
        if (!s) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, string | null)`: null is none (R7). */
#define TEXT_OPT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        char *s = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_optional_string(env, argv[1], &s)) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, Uint8Array)`: bytes, or an encoded value, copied by C. */
#define BYTES_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, data, len); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, other)`: a nested value, copied by C. */
#define HANDLE_ARG(js, t, f, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const weida_amqp_##u *p = live(env, argv[1], drop_##u); \
        if (!p) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, p); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h) -> number`: a value, never a failure. */
#define NUMBER_OUT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        return js_int64(env, (int64_t)weida_amqp_##t##_##f(h)); \
    }

/* `<t>_<f>(h) -> bytes`: what `_encode` writes, copied out. */
#define ENCODE(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_bytes *out = NULL; \
        size_t len = 0; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_encode(h, &out); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        const uint8_t *data = weida_amqp_bytes_data(out, &len); \
        napi_value v = bytes_value(env, data, data ? len : 0); \
        weida_amqp_bytes_drop(out); \
        return v; \
    }

/* `<t>_decode(bytes) -> object`: decoded, copied out and dropped. */
#define DECODE(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        weida_amqp_##t *out = NULL; \
        if (!get_bytes(env, argv[0], &data, &len)) \
            return NULL; \
        int rc = weida_amqp_##t##_decode(data, len, &out); \
        return rc < 0 ? throw_rc(env, rc) : t##_value(env, out); \
    }

/* `<t>_fd(h) -> number`, an op's or an event take's descriptor */
#define FD(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_amqp_##t *p = live(env, argv[0], drop_##t); \
        int64_t fd = -1; \
        if (!p) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(p, &fd); \
        return rc < 0 ? throw_rc(env, rc) : js_int64(env, fd); \
    }

/* `<op>_wait(op) -> true | AGAIN` */
#define WAIT0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_amqp_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        return outcome(env, weida_amqp_##t##_wait(p, 0), NULL, NULL); \
    }

/* `<op>_wait(op) -> handle | AGAIN`: the handle the op yields, of kind `u`. */
#define WAIT_HANDLE(js, t, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_##u *out = NULL; \
        const weida_amqp_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        int rc = weida_amqp_##t##_wait(p, 0, &out); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##u); \
    }

/* `<op>_wait(op) -> value | AGAIN`: what the op yields, copied out. */
#define WAIT_VALUE(js, t, u, value) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_##u *out = NULL; \
        const weida_amqp_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        return outcome(env, weida_amqp_##t##_wait(p, 0, &out), value, out); \
    }

/* `<t>_<f>(h) -> value | null | AGAIN`: an accessor that answers EAGAIN
 * while an operation of the object runs, writing a handle (or none). */
#define READ_OUT(js, t, f, u, value) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_##u *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, &out); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return out ? value(env, out) : js_null(env); \
    }

/* `<t>_<f>(h) -> number | null | AGAIN`: 1 and the value, or 0 for none. */
#define READ_NUMBER(js, t, f, ctype) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        ctype out = 0; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, &out); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return rc == 1 ? js_int64(env, out) : js_null(env); \
    }

/* `<t>_<f>(h) -> boolean | AGAIN` */
#define READ_BOOL(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        return rc < 0 ? throw_rc(env, rc) : js_bool(env, rc == 1); \
    }

/* `<t>_next_<x>(h) -> value | null | AGAIN`: a try of an event take; null
 * once the object has ended and everything queued was taken. */
#define NEXT(js, t, f, u, value) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_##u *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, 0, &out); \
        if (rc == -ABI_EAGAIN) \
            return again(env); \
        if (rc < 0) \
            return throw_rc(env, rc); \
        return out ? value(env, out) : js_null(env); \
    }

/* `<t>_<f>(h) -> op` */
#define START0(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        weida_amqp_##t##_##f##_op *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_##f##_op); \
    }

/* `<t>_<f>(h, n) -> op`: a delivery-id or a credit. */
#define START_U32(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        uint64_t n = 0; \
        weida_amqp_##t##_##f##_op *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_u64(env, argv[1], UINT32_MAX, &n)) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, (uint32_t)n, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_##f##_op); \
    }

/* `<t>_<f>(h, other) -> op` */
#define START_HANDLE(js, t, f, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        weida_amqp_##t##_##f##_op *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const weida_amqp_##u *p = live(env, argv[1], drop_##u); \
        if (!p) \
            return NULL; \
        int rc = weida_amqp_##t##_##f(h, p, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_##f##_op); \
    }

/* `<t>_<f>(h, condition | null, description | null) -> op`: a close, an
 * end. */
#define START_CONDITION(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        char *condition = NULL, *description = NULL; \
        weida_amqp_##t##_##f##_op *out = NULL; \
        const weida_amqp_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_optional_string(env, argv[1], &condition)) \
            return NULL; \
        if (!get_optional_string(env, argv[2], &description)) { \
            free(condition); \
            return NULL; \
        } \
        int rc = weida_amqp_##t##_##f(h, condition, description, &out); \
        free(condition); \
        free(description); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t##_##f##_op); \
    }

/* ---- the functions ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_amqp_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_amqp_strerror(code), NAPI_AUTO_LENGTH);
}

static napi_value unmapped_channel_condition(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_amqp_unmapped_channel_condition(), NAPI_AUTO_LENGTH);
}

/* context */

static napi_value context_owned(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t threads = 0;
    weida_amqp_context *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &threads))
        return NULL;
    int rc = weida_amqp_context_owned(threads, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context);
}

/* TLS */

NEW0(tls_client_new, tls_client)
BYTES_ARG(tls_client_add_anchors_pem, tls_client, add_anchors_pem)
TEXT_ARG(tls_client_add_anchors_path, tls_client, add_anchors_path)
TEXT_ARG(tls_client_set_server_name, tls_client, set_server_name)
SET_INT(tls_client_set_verify, tls_client, verify)

/* `tlsClientSetIdentityPem(b, chain, key)` */
static napi_value tls_client_set_identity_pem(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *chain = NULL, *key = NULL;
    size_t chain_len = 0, key_len = 0;
    const weida_amqp_tls_client *b = live(env, argv[0], drop_tls_client);
    if (!b || !get_bytes(env, argv[1], &chain, &chain_len) || !get_bytes(env, argv[2], &key, &key_len))
        return NULL;
    int rc = weida_amqp_tls_client_set_identity_pem(b, chain, chain_len, key, key_len);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* connection options */

static napi_value connection_options_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_amqp_connection_options *out = NULL;
    char *container_id = get_string(env, argv[0]);
    if (!container_id)
        return NULL;
    int rc = weida_amqp_connection_options_new(container_id, &out);
    free(container_id);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_options);
}

TEXT_OPT(connection_options_set_hostname, connection_options, set_hostname)
SET_U64(connection_options_set_max_frame_size, connection_options, max_frame_size, uint32_t, UINT32_MAX)
SET_U64(connection_options_set_channel_max, connection_options, channel_max, uint16_t, UINT16_MAX)
SET_I64(connection_options_set_idle_time_out_ms, connection_options, idle_time_out_ms)
SET_U64(connection_options_set_handshake_timeout_ms, connection_options, handshake_timeout_ms, uint64_t,
        UINT64_MAX)
SET_U64(connection_options_set_close_budget_ms, connection_options, close_budget_ms, uint64_t, UINT64_MAX)
SET_U64(connection_options_set_write_timeout_ms, connection_options, write_timeout_ms, uint64_t, UINT64_MAX)
SET_U64(connection_options_set_max_resolved_addresses, connection_options, max_resolved_addresses, uint64_t,
        UINT64_MAX)
TEXT_ARG(connection_options_add_offered_capability, connection_options, add_offered_capability)
TEXT_ARG(connection_options_add_desired_capability, connection_options, add_desired_capability)
CALL0(connection_options_set_sasl_none, connection_options, set_sasl_none)
CALL0(connection_options_set_sasl_anonymous, connection_options, set_sasl_anonymous)
TEXT_OPT(connection_options_set_sasl_external, connection_options, set_sasl_external)
HANDLE_ARG(connection_options_set_tls, connection_options, set_tls, tls_client)
SET_INT(connection_options_set_tls_mode, connection_options, tls_mode)
TEXT_ARG(connection_options_set_tls_server_name, connection_options, set_tls_server_name)
CALL0(connection_options_validate, connection_options, validate)

/* `connectionOptionsSetSaslPlain(o, username, password)` */
static napi_value connection_options_set_sasl_plain(napi_env env, napi_callback_info info) {
    ARGS(3);
    const weida_amqp_connection_options *o = live(env, argv[0], drop_connection_options);
    if (!o)
        return NULL;
    char *user = get_string(env, argv[1]);
    if (!user)
        return NULL;
    char *password = get_string(env, argv[2]);
    if (!password) {
        free(user);
        return NULL;
    }
    int rc = weida_amqp_connection_options_set_sasl_plain(o, user, password);
    free(user);
    free(password);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `connectionOptionsRead(o) -> object`: every getter of the builder. */
static napi_value connection_options_read(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_amqp_connection_options *o = live(env, argv[0], drop_connection_options);
    return o ? options_fields(env, o) : NULL;
}

/* connecting */

/* `connectionConnect(ctx, host, port, options) -> op` */
static napi_value connection_connect(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t port = 0;
    weida_amqp_connection_connect_op *out = NULL;
    const weida_amqp_context *ctx = live(env, argv[0], drop_context);
    if (!ctx || !get_u64(env, argv[2], UINT16_MAX, &port))
        return NULL;
    const weida_amqp_connection_options *options = live(env, argv[3], drop_connection_options);
    if (!options)
        return NULL;
    char *host = get_string(env, argv[1]);
    if (!host)
        return NULL;
    int rc = weida_amqp_connection_connect(ctx, host, (uint16_t)port, options, &out);
    free(host);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_connect_op);
}

FD(connection_connect_op_fd, connection_connect_op, fd)
WAIT_HANDLE(connection_connect_op_wait, connection_connect_op, connection)

/* the connection */

/* `connectionBegin(conn, options | null) -> op` */
static napi_value connection_begin(napi_env env, napi_callback_info info) {
    ARGS(2);
    void *options = NULL;
    weida_amqp_connection_begin_op *out = NULL;
    const weida_amqp_connection *c = live(env, argv[0], drop_connection);
    if (!c || !optional(env, argv[1], drop_session_options, &options))
        return NULL;
    int rc = weida_amqp_connection_begin(c, options, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connection_begin_op);
}

FD(connection_begin_op_fd, connection_begin_op, fd)
WAIT_HANDLE(connection_begin_op_wait, connection_begin_op, session)
START_CONDITION(connection_close, connection, close)
FD(connection_close_op_fd, connection_close_op, fd)
WAIT0(connection_close_op_wait, connection_close_op)
START0(connection_closed, connection, closed)
FD(connection_closed_op_fd, connection_closed_op, fd)
WAIT_VALUE(connection_closed_op_wait, connection_closed_op, state, state_value)

static napi_value connection_state(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_amqp_state *out = NULL;
    const weida_amqp_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_amqp_connection_state(c, &out);
    return rc < 0 ? throw_rc(env, rc) : state_value(env, out);
}

static napi_value connection_remote(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_amqp_remote_open *out = NULL;
    const weida_amqp_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_amqp_connection_remote(c, &out);
    return rc < 0 ? throw_rc(env, rc) : remote_value(env, out);
}

static napi_value connection_get_options(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_amqp_connection_options *out = NULL;
    const weida_amqp_connection *c = live(env, argv[0], drop_connection);
    if (!c)
        return NULL;
    int rc = weida_amqp_connection_get_options(c, &out);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value v = options_fields(env, out);
    weida_amqp_connection_options_drop(out);
    return v;
}

/* session options */

NEW0(session_options_new, session_options)
SET_U64(session_options_set_incoming_window, session_options, incoming_window, uint32_t, UINT32_MAX)
SET_U64(session_options_set_outgoing_window, session_options, outgoing_window, uint32_t, UINT32_MAX)
SET_U64(session_options_set_handle_max, session_options, handle_max, uint32_t, UINT32_MAX)
TEXT_ARG(session_options_add_offered_capability, session_options, add_offered_capability)
TEXT_ARG(session_options_add_desired_capability, session_options, add_desired_capability)

/* termini */

NEW0(source_new, source)
TEXT_ARG(source_set_address, source, set_address)
SET_INT(source_set_durable, source, durable)
SET_INT(source_set_expiry_policy, source, expiry_policy)
SET_U64(source_set_timeout, source, timeout, uint32_t, UINT32_MAX)
SET_FLAG(source_set_dynamic, source, dynamic)
BYTES_ARG(source_set_dynamic_node_properties, source, set_dynamic_node_properties)
SET_INT(source_set_distribution_mode, source, distribution_mode)
BYTES_ARG(source_set_filter, source, set_filter)
BYTES_ARG(source_set_default_outcome, source, set_default_outcome)
TEXT_ARG(source_add_outcome, source, add_outcome)
TEXT_ARG(source_add_capability, source, add_capability)
ENCODE(source_encode, source)
DECODE(source_decode, source)

NEW0(target_new, target)
TEXT_ARG(target_set_address, target, set_address)
SET_INT(target_set_durable, target, durable)
SET_INT(target_set_expiry_policy, target, expiry_policy)
SET_U64(target_set_timeout, target, timeout, uint32_t, UINT32_MAX)
SET_FLAG(target_set_dynamic, target, dynamic)
BYTES_ARG(target_set_dynamic_node_properties, target, set_dynamic_node_properties)
TEXT_ARG(target_add_capability, target, add_capability)
ENCODE(target_encode, target)
DECODE(target_decode, target)

/* link options */

/* `linkOptionsSender(name, target | null)`, `linkOptionsReceiver(name,
 * source | null)` */
#define LINK_OPTIONS(js, f, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        void *terminus = NULL; \
        weida_amqp_link_options *out = NULL; \
        if (!optional(env, argv[1], drop_##u, &terminus)) \
            return NULL; \
        char *name = get_string(env, argv[0]); \
        if (!name) \
            return NULL; \
        int rc = weida_amqp_link_options_##f(name, terminus, &out); \
        free(name); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_options); \
    }
LINK_OPTIONS(link_options_sender, sender, target)
LINK_OPTIONS(link_options_receiver, receiver, source)

HANDLE_ARG(link_options_set_source, link_options, set_source, source)
HANDLE_ARG(link_options_set_target, link_options, set_target, target)
SET_INT(link_options_set_snd_settle_mode, link_options, snd_settle_mode)
SET_INT(link_options_set_rcv_settle_mode, link_options, rcv_settle_mode)
SET_I64(link_options_set_max_message_size, link_options, max_message_size)
SET_U64(link_options_set_initial_delivery_count, link_options, initial_delivery_count, uint32_t, UINT32_MAX)
TEXT_ARG(link_options_add_offered_capability, link_options, add_offered_capability)
TEXT_ARG(link_options_add_desired_capability, link_options, add_desired_capability)
CALL0(link_options_validate, link_options, validate)

/* `linkOptionsRead(o) -> object`: every getter of the builder. */
static napi_value link_options_read(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_amqp_link_options *o = live(env, argv[0], drop_link_options);
    if (!o)
        return NULL;
    int64_t size = weida_amqp_link_options_max_message_size(o);
    const char *name = weida_amqp_link_options_name(o, &len);
    napi_value obj = new_object(env);
    if (!obj || !set(env, obj, "name", js_string(env, name, len)) ||
        !set(env, obj, "role", js_int64(env, weida_amqp_link_options_role(o))) ||
        !set(env, obj, "sndSettleMode", js_int64(env, weida_amqp_link_options_snd_settle_mode(o))) ||
        !set(env, obj, "rcvSettleMode", js_int64(env, weida_amqp_link_options_rcv_settle_mode(o))) ||
        !set(env, obj, "initialDeliveryCount",
             js_int64(env, weida_amqp_link_options_initial_delivery_count(o))) ||
        !set(env, obj, "maxMessageSize", size < 0 ? js_null(env) : u64_value(env, (uint64_t)size)) ||
        !set(env, obj, "offeredCapabilities", link_options_offered(env, o)) ||
        !set(env, obj, "desiredCapabilities", link_options_desired(env, o)) ||
        !set(env, obj, "source", link_options_source_value(env, o)) ||
        !set(env, obj, "target", link_options_target_value(env, o)))
        return NULL;
    return obj;
}

/* the session */

START_HANDLE(session_attach, session, attach, link_options)
FD(session_attach_op_fd, session_attach_op, fd)
WAIT_HANDLE(session_attach_op_wait, session_attach_op, link)

/* `sessionFlow(s, echo) -> op` */
static napi_value session_flow(napi_env env, napi_callback_info info) {
    ARGS(2);
    int echo = 0;
    weida_amqp_session_flow_op *out = NULL;
    const weida_amqp_session *s = live(env, argv[0], drop_session);
    if (!s || !get_flag(env, argv[1], &echo))
        return NULL;
    int rc = weida_amqp_session_flow(s, echo, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_session_flow_op);
}

FD(session_flow_op_fd, session_flow_op, fd)
WAIT0(session_flow_op_wait, session_flow_op)
START_CONDITION(session_end, session, end)
FD(session_end_op_fd, session_end_op, fd)
WAIT0(session_end_op_wait, session_end_op)
NUMBER_OUT(session_outgoing_channel, session, outgoing_channel)
READ_NUMBER(session_incoming_channel, session, incoming_channel, uint16_t)
READ_OUT(session_get_state, session, get_state, session_state, session_state_value)
READ_OUT(session_windows, session, windows, windows, windows_value)
READ_BOOL(session_may_send, session, may_send)
FD(session_events_fd, session, events_fd)
NEXT(session_next_event, session, next_event, session_event, session_event_value)

/* messages */

/* `messageNewData(bytes)`, `messageNewValue(encoded)` */
#define MESSAGE_NEW(js, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        weida_amqp_message *out = NULL; \
        if (!get_bytes(env, argv[0], &data, &len)) \
            return NULL; \
        int rc = weida_amqp_message_##f(data, len, &out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_message); \
    }
MESSAGE_NEW(message_new_data, new_data)
MESSAGE_NEW(message_new_value, new_value)

SET_FLAG(message_set_durable, message, durable)
SET_U64(message_set_priority, message, priority, uint8_t, UINT8_MAX)
SET_I64(message_set_ttl_ms, message, ttl_ms)
SET_FLAG(message_set_first_acquirer, message, first_acquirer)
SET_U64(message_set_delivery_count, message, delivery_count, uint32_t, UINT32_MAX)
TEXT_ARG(message_set_to, message, set_to)
TEXT_ARG(message_set_subject, message, set_subject)
TEXT_ARG(message_set_reply_to, message, set_reply_to)
TEXT_ARG(message_set_content_type, message, set_content_type)
TEXT_ARG(message_set_content_encoding, message, set_content_encoding)
TEXT_ARG(message_set_group_id, message, set_group_id)
TEXT_ARG(message_set_reply_to_group_id, message, set_reply_to_group_id)
BYTES_ARG(message_set_user_id, message, set_user_id)
SET_I64(message_set_absolute_expiry_time, message, absolute_expiry_time)
SET_I64(message_set_creation_time, message, creation_time)
SET_U64(message_set_group_sequence, message, group_sequence, uint32_t, UINT32_MAX)
SET_U64(message_set_message_id_ulong, message, message_id_ulong, uint64_t, UINT64_MAX)
BYTES_ARG(message_set_message_id_binary, message, set_message_id_binary)
TEXT_ARG(message_set_message_id_string, message, set_message_id_string)
SET_U64(message_set_correlation_id_ulong, message, correlation_id_ulong, uint64_t, UINT64_MAX)
BYTES_ARG(message_set_correlation_id_binary, message, set_correlation_id_binary)
TEXT_ARG(message_set_correlation_id_string, message, set_correlation_id_string)
BYTES_ARG(message_set_delivery_annotations, message, set_delivery_annotations)
BYTES_ARG(message_set_message_annotations, message, set_message_annotations)
BYTES_ARG(message_set_footer, message, set_footer)
ENCODE(message_encode, message)

/* `messageSet<Message|Correlation>IdUuid(m, bytes)`: the uuid's 16 octets. */
#define SET_UUID(js, which) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_amqp_message *m = live(env, argv[0], drop_message); \
        if (!m || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        if (len != 16) \
            return throw_range(env, "a uuid is 16 octets"); \
        int rc = weida_amqp_message_set_##which##_uuid(m, data); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }
SET_UUID(message_set_message_id_uuid, message_id)
SET_UUID(message_set_correlation_id_uuid, correlation_id)

/* `messageSetPropertyEncoded(m, key, encoded)` */
static napi_value message_set_property_encoded(napi_env env, napi_callback_info info) {
    ARGS(3);
    const uint8_t *data = NULL;
    size_t len = 0;
    const weida_amqp_message *m = live(env, argv[0], drop_message);
    if (!m || !get_bytes(env, argv[2], &data, &len))
        return NULL;
    char *key = get_string(env, argv[1]);
    if (!key)
        return NULL;
    int rc = weida_amqp_message_set_property_encoded(m, key, data, len);
    free(key);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `messageDecode(bytes) -> sections`: the sections of the message the
 * octets encode, and where the bare message lies in them. */
static napi_value message_decode(napi_env env, napi_callback_info info) {
    ARGS(1);
    const uint8_t *data = NULL;
    size_t len = 0, bare_offset = 0, bare_len = 0, used = 0;
    weida_amqp_message *m = NULL;
    if (!get_bytes(env, argv[0], &data, &len))
        return NULL;
    int rc = weida_amqp_message_decode(data, len, &m, &bare_offset, &bare_len, &used);
    if (rc < 0)
        return throw_rc(env, rc);
    napi_value obj = sections_value(env, m);
    weida_amqp_message_drop(m);
    if (!obj || !set(env, obj, "bareOffset", u64_value(env, bare_offset)) ||
        !set(env, obj, "bareLength", u64_value(env, bare_len)) || !set(env, obj, "used", u64_value(env, used)))
        return NULL;
    return obj;
}

/* outcomes */

static napi_value outcome_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t kind = 0;
    weida_amqp_outcome *out = NULL;
    if (!get_i32(env, argv[0], &kind))
        return NULL;
    int rc = weida_amqp_outcome_new(kind, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_outcome);
}

/* `outcomeSetError(o, name, description | null)` */
static napi_value outcome_set_error(napi_env env, napi_callback_info info) {
    ARGS(3);
    char *description = NULL;
    const weida_amqp_outcome *o = live(env, argv[0], drop_outcome);
    if (!o)
        return NULL;
    char *name = get_string(env, argv[1]);
    if (!name)
        return NULL;
    if (!get_optional_string(env, argv[2], &description)) {
        free(name);
        return NULL;
    }
    int rc = weida_amqp_outcome_set_error(o, name, description);
    free(name);
    free(description);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

SET_INT(outcome_set_delivery_failed, outcome, delivery_failed)
SET_INT(outcome_set_undeliverable_here, outcome, undeliverable_here)
BYTES_ARG(outcome_set_message_annotations, outcome, set_message_annotations)

/* `outcomeRead(o) -> object`: what an outcome holds, the handle kept. */
static napi_value outcome_read(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_amqp_outcome *o = live(env, argv[0], drop_outcome);
    return o ? outcome_fields(env, o) : NULL;
}

/* the link: operations */

START_U32(link_grant_credit, link, grant_credit)
FD(link_grant_credit_op_fd, link_grant_credit_op, fd)
WAIT0(link_grant_credit_op_wait, link_grant_credit_op)
START0(link_drain, link, drain)
FD(link_drain_op_fd, link_drain_op, fd)
WAIT0(link_drain_op_wait, link_drain_op)
START0(link_stop, link, stop)
FD(link_stop_op_fd, link_stop_op, fd)
WAIT0(link_stop_op_wait, link_stop_op)
START0(link_replenish_session_window, link, replenish_session_window)
FD(link_replenish_session_window_op_fd, link_replenish_session_window_op, fd)
WAIT0(link_replenish_session_window_op_wait, link_replenish_session_window_op)
START_U32(link_accept, link, accept)
FD(link_accept_op_fd, link_accept_op, fd)
WAIT0(link_accept_op_wait, link_accept_op)
START_U32(link_release, link, release)
FD(link_release_op_fd, link_release_op, fd)
WAIT0(link_release_op_wait, link_release_op)

/* `linkReject(l, id, condition | null, description | null) -> op` */
static napi_value link_reject(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t id = 0;
    char *condition = NULL, *description = NULL;
    weida_amqp_link_reject_op *out = NULL;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l || !get_u64(env, argv[1], UINT32_MAX, &id) || !get_optional_string(env, argv[2], &condition))
        return NULL;
    if (!get_optional_string(env, argv[3], &description)) {
        free(condition);
        return NULL;
    }
    int rc = weida_amqp_link_reject(l, (uint32_t)id, condition, description, &out);
    free(condition);
    free(description);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_reject_op);
}

FD(link_reject_op_fd, link_reject_op, fd)
WAIT0(link_reject_op_wait, link_reject_op)

/* `linkModify(l, id, deliveryFailed, undeliverableHere) -> op`: each flag
 * 1, 0 or negative for none. */
static napi_value link_modify(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t id = 0;
    int32_t failed = -1, undeliverable = -1;
    weida_amqp_link_modify_op *out = NULL;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l || !get_u64(env, argv[1], UINT32_MAX, &id) || !get_i32(env, argv[2], &failed) ||
        !get_i32(env, argv[3], &undeliverable))
        return NULL;
    int rc = weida_amqp_link_modify(l, (uint32_t)id, failed, undeliverable, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_modify_op);
}

FD(link_modify_op_fd, link_modify_op, fd)
WAIT0(link_modify_op_wait, link_modify_op)

/* `linkSettle(l, first, last, outcome) -> op` */
static napi_value link_settle(napi_env env, napi_callback_info info) {
    ARGS(4);
    uint64_t first = 0, last = 0;
    weida_amqp_link_settle_op *out = NULL;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l || !get_u64(env, argv[1], UINT32_MAX, &first) || !get_u64(env, argv[2], UINT32_MAX, &last))
        return NULL;
    const weida_amqp_outcome *o = live(env, argv[3], drop_outcome);
    if (!o)
        return NULL;
    int rc = weida_amqp_link_settle(l, (uint32_t)first, (uint32_t)last, o, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_settle_op);
}

FD(link_settle_op_fd, link_settle_op, fd)
WAIT0(link_settle_op_wait, link_settle_op)
START_U32(link_settled, link, settled)
FD(link_settled_op_fd, link_settled_op, fd)
WAIT_VALUE(link_settled_op_wait, link_settled_op, outcome, outcome_value)
START_HANDLE(link_send, link, send, message)
FD(link_send_op_fd, link_send_op, fd)
WAIT_VALUE(link_send_op_wait, link_send_op, sent, sent_value)

/* `linkSendPayload(l, octets) -> op`: an encoded message as it is. */
static napi_value link_send_payload(napi_env env, napi_callback_info info) {
    ARGS(2);
    const uint8_t *data = NULL;
    size_t len = 0;
    weida_amqp_link_send_payload_op *out = NULL;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l || !get_bytes(env, argv[1], &data, &len))
        return NULL;
    int rc = weida_amqp_link_send_payload(l, data, len, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_send_payload_op);
}

FD(link_send_payload_op_fd, link_send_payload_op, fd)
WAIT_VALUE(link_send_payload_op_wait, link_send_payload_op, sent, sent_value)

/* `linkDetach(l, closed, condition | null, description | null) -> op` */
static napi_value link_detach(napi_env env, napi_callback_info info) {
    ARGS(4);
    int closed = 1;
    char *condition = NULL, *description = NULL;
    weida_amqp_link_detach_op *out = NULL;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l || !get_flag(env, argv[1], &closed) || !get_optional_string(env, argv[2], &condition))
        return NULL;
    if (!get_optional_string(env, argv[3], &description)) {
        free(condition);
        return NULL;
    }
    int rc = weida_amqp_link_detach(l, closed, condition, description, &out);
    free(condition);
    free(description);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_link_detach_op);
}

FD(link_detach_op_fd, link_detach_op, fd)
WAIT0(link_detach_op_wait, link_detach_op)

/* the link: accessors and the event take */

static napi_value link_name(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_amqp_link *l = live(env, argv[0], drop_link);
    if (!l)
        return NULL;
    const char *name = weida_amqp_link_name(l, &len);
    return js_string(env, name ? name : "", name ? len : 0);
}

NUMBER_OUT(link_role, link, role)
NUMBER_OUT(link_output_handle, link, output_handle)
READ_NUMBER(link_input_handle, link, input_handle, uint32_t)
READ_OUT(link_get_state, link, get_state, link_state, link_state_value)
READ_OUT(link_negotiated, link, negotiated, negotiated, negotiated_value)
READ_OUT(link_remote_source, link, remote_source, source, source_value)
READ_OUT(link_remote_target, link, remote_target, target, target_value)
READ_OUT(link_credit, link, credit, credit, credit_value)
READ_BOOL(link_may_send, link, may_send)
READ_OUT(link_unsettled, link, unsettled, unsettled, unsettled_value)
FD(link_events_fd, link, events_fd)
NEXT(link_next_event, link, next_event, link_event, link_event_value)
NEXT(link_next_delivery, link, next_delivery, delivery, delivery_value)

/* `CONDITIONS`: the kind of each of the 28 conditions and its symbol,
 * frozen. */
static napi_value conditions(napi_env env) {
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
    for (size_t i = 0; i < CONDITION_COUNT; i++)
        if (!set(env, obj, CONDITION_KINDS[i].kind,
                 js_string(env, CONDITION_KINDS[i].symbol, NAPI_AUTO_LENGTH)))
            return NULL;
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* `CONSTANTS`: the constants of weida_amqp.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj = new_object(env);
    if (!obj)
        return NULL;
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_AMQP_" #c, js_int64(env, WEIDA_AMQP_##c))) \
        return NULL;
    CONSTANT(EIO)
    CONSTANT(ERUNTIME)
    CONSTANT(EDECODE)
    CONSTANT(EENCODE)
    CONSTANT(EBAD_PROTOCOL_HEADER)
    CONSTANT(ESECURITY_LAYER_REQUIRED)
    CONSTANT(EVERSION_MISMATCH)
    CONSTANT(ESASL)
    CONSTANT(ENO_SHARED_SASL_MECHANISM)
    CONSTANT(ETLS)
    CONSTANT(ECONNECTION_CLOSED)
    CONSTANT(ELOCAL)
    CONSTANT(EIDLE_TIMEOUT)
    CONSTANT(EWRITE_TIMEOUT)
    CONSTANT(EHANDSHAKE_TIMEOUT)
    CONSTANT(ECONNECTION_GONE)
    CONSTANT(ECONFIGURATION)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(SOURCE_DESCRIPTOR)
    CONSTANT(TARGET_DESCRIPTOR)
    CONSTANT(TLS_VERIFY_PEER)
    CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(TLS_MODE_NONE)
    CONSTANT(TLS_MODE_LAYERED)
    CONSTANT(TLS_MODE_DIRECT)
    CONSTANT(ROLE_SENDER)
    CONSTANT(ROLE_RECEIVER)
    CONSTANT(SND_SETTLE_MODE_UNSETTLED)
    CONSTANT(SND_SETTLE_MODE_SETTLED)
    CONSTANT(SND_SETTLE_MODE_MIXED)
    CONSTANT(RCV_SETTLE_MODE_FIRST)
    CONSTANT(RCV_SETTLE_MODE_SECOND)
    CONSTANT(DURABILITY_NONE)
    CONSTANT(DURABILITY_CONFIGURATION)
    CONSTANT(DURABILITY_UNSETTLED_STATE)
    CONSTANT(EXPIRY_POLICY_LINK_DETACH)
    CONSTANT(EXPIRY_POLICY_SESSION_END)
    CONSTANT(EXPIRY_POLICY_CONNECTION_CLOSE)
    CONSTANT(EXPIRY_POLICY_NEVER)
    CONSTANT(DISTRIBUTION_MODE_MOVE)
    CONSTANT(DISTRIBUTION_MODE_COPY)
    CONSTANT(SASL_CODE_OK)
    CONSTANT(SASL_CODE_AUTH)
    CONSTANT(SASL_CODE_SYS)
    CONSTANT(SASL_CODE_SYS_PERM)
    CONSTANT(SASL_CODE_SYS_TEMP)
    CONSTANT(OUTCOME_ACCEPTED)
    CONSTANT(OUTCOME_REJECTED)
    CONSTANT(OUTCOME_RELEASED)
    CONSTANT(OUTCOME_MODIFIED)
    CONSTANT(SETTLEMENT_NOTHING)
    CONSTANT(SETTLEMENT_SETTLED)
    CONSTANT(SETTLEMENT_PROVISIONAL)
    CONSTANT(SETTLEMENT_PROGRESS)
    CONSTANT(CONNECTION_STATE_OPEN)
    CONSTANT(CONNECTION_STATE_CLOSING)
    CONSTANT(CONNECTION_STATE_CLOSED)
    CONSTANT(CONNECTION_STATE_FAILED)
    CONSTANT(SESSION_STATE_BEGINNING)
    CONSTANT(SESSION_STATE_BEGUN)
    CONSTANT(SESSION_STATE_ENDING)
    CONSTANT(SESSION_STATE_DISCARDING)
    CONSTANT(SESSION_STATE_ENDED)
    CONSTANT(LINK_STATE_ATTACHING)
    CONSTANT(LINK_STATE_ATTACHED)
    CONSTANT(LINK_STATE_DETACHING)
    CONSTANT(LINK_STATE_DETACHED)
    CONSTANT(LINK_EVENT_DELIVERY)
    CONSTANT(LINK_EVENT_OUTCOME)
    CONSTANT(LINK_EVENT_FLOW)
    CONSTANT(LINK_EVENT_DETACHED)
    CONSTANT(SESSION_EVENT_ENDED)
    CONSTANT(VALUE_NULL)
    CONSTANT(VALUE_BOOLEAN)
    CONSTANT(VALUE_UBYTE)
    CONSTANT(VALUE_USHORT)
    CONSTANT(VALUE_UINT)
    CONSTANT(VALUE_ULONG)
    CONSTANT(VALUE_BYTE)
    CONSTANT(VALUE_SHORT)
    CONSTANT(VALUE_INT)
    CONSTANT(VALUE_LONG)
    CONSTANT(VALUE_FLOAT)
    CONSTANT(VALUE_DOUBLE)
    CONSTANT(VALUE_DECIMAL32)
    CONSTANT(VALUE_DECIMAL64)
    CONSTANT(VALUE_DECIMAL128)
    CONSTANT(VALUE_CHAR)
    CONSTANT(VALUE_TIMESTAMP)
    CONSTANT(VALUE_UUID)
    CONSTANT(VALUE_BINARY)
    CONSTANT(VALUE_STRING)
    CONSTANT(VALUE_SYMBOL)
    CONSTANT(VALUE_LIST)
    CONSTANT(VALUE_MAP)
    CONSTANT(VALUE_ARRAY)
    CONSTANT(VALUE_DESCRIBED)
    CONSTANT(MESSAGE_ID_ULONG)
    CONSTANT(MESSAGE_ID_UUID)
    CONSTANT(MESSAGE_ID_BINARY)
    CONSTANT(MESSAGE_ID_STRING)
    CONSTANT(BODY_EMPTY)
    CONSTANT(BODY_DATA)
    CONSTANT(BODY_SEQUENCE)
    CONSTANT(BODY_VALUE)
    CONSTANT(DEFAULT_MAX_FRAME_SIZE)
    CONSTANT(DEFAULT_IDLE_TIME_OUT_MS)
    CONSTANT(DEFAULT_CHANNEL_MAX)
    CONSTANT(DEFAULT_HANDSHAKE_TIMEOUT_MS)
    CONSTANT(DEFAULT_CLOSE_BUDGET_MS)
    CONSTANT(DEFAULT_WRITE_TIMEOUT_MS)
    CONSTANT(DEFAULT_MAX_RESOLVED_ADDRESSES)
    CONSTANT(MAX_TIMEOUT_MS)
    CONSTANT(PORT)
    CONSTANT(SECURE_PORT)
    CONSTANT(DEFAULT_HANDLE_MAX)
    CONSTANT(DEFAULT_WINDOW)
    CONSTANT(DEFAULT_MAX_MESSAGE_SIZE)
    CONSTANT(MAX_QUEUED_REPORTS)
    CONSTANT(DEFAULT_MAX_UNSETTLED)
    CONSTANT(OUTGOING_QUEUE)
    CONSTANT(MIN_KEEPALIVE_MS)
    CONSTANT(SASL_MAX_ROUNDS)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* Loading the module calls nothing of libweida_amqp: lib/native.js calls
 * `load` first (load.c). */
NAPI_MODULE_INIT() {
    napi_value constants_obj, conditions_obj;
    if (!addon_init(env, exports))
        return NULL;
    constants_obj = constants(env);
    if (!constants_obj)
        return NULL;
    conditions_obj = conditions(env);
    if (!conditions_obj)
        return NULL;

    napi_property_descriptor props[] = {
        {"CONSTANTS", NULL, NULL, NULL, NULL, constants_obj, napi_enumerable, NULL},
        {"CONDITIONS", NULL, NULL, NULL, NULL, conditions_obj, napi_enumerable, NULL},
        FN("version", version),
        FN("strerror", strerror_),
        FN("errorWith", error_with),
        FN("unmappedChannelCondition", unmapped_channel_condition),
        FN("contextOwned", context_owned),
        FN("tlsClientNew", tls_client_new),
        FN("tlsClientAddAnchorsPem", tls_client_add_anchors_pem),
        FN("tlsClientAddAnchorsPath", tls_client_add_anchors_path),
        FN("tlsClientSetIdentityPem", tls_client_set_identity_pem),
        FN("tlsClientSetServerName", tls_client_set_server_name),
        FN("tlsClientSetVerify", tls_client_set_verify),
        FN("connectionOptionsNew", connection_options_new),
        FN("connectionOptionsSetHostname", connection_options_set_hostname),
        FN("connectionOptionsSetMaxFrameSize", connection_options_set_max_frame_size),
        FN("connectionOptionsSetChannelMax", connection_options_set_channel_max),
        FN("connectionOptionsSetIdleTimeOutMs", connection_options_set_idle_time_out_ms),
        FN("connectionOptionsSetHandshakeTimeoutMs", connection_options_set_handshake_timeout_ms),
        FN("connectionOptionsSetCloseBudgetMs", connection_options_set_close_budget_ms),
        FN("connectionOptionsSetWriteTimeoutMs", connection_options_set_write_timeout_ms),
        FN("connectionOptionsSetMaxResolvedAddresses", connection_options_set_max_resolved_addresses),
        FN("connectionOptionsAddOfferedCapability", connection_options_add_offered_capability),
        FN("connectionOptionsAddDesiredCapability", connection_options_add_desired_capability),
        FN("connectionOptionsSetSaslNone", connection_options_set_sasl_none),
        FN("connectionOptionsSetSaslAnonymous", connection_options_set_sasl_anonymous),
        FN("connectionOptionsSetSaslPlain", connection_options_set_sasl_plain),
        FN("connectionOptionsSetSaslExternal", connection_options_set_sasl_external),
        FN("connectionOptionsSetTls", connection_options_set_tls),
        FN("connectionOptionsSetTlsMode", connection_options_set_tls_mode),
        FN("connectionOptionsSetTlsServerName", connection_options_set_tls_server_name),
        FN("connectionOptionsValidate", connection_options_validate),
        FN("connectionOptionsRead", connection_options_read),
        FN("connectionConnect", connection_connect),
        FN("connectionConnectOpFd", connection_connect_op_fd),
        FN("connectionConnectOpWait", connection_connect_op_wait),
        FN("connectionBegin", connection_begin),
        FN("connectionBeginOpFd", connection_begin_op_fd),
        FN("connectionBeginOpWait", connection_begin_op_wait),
        FN("connectionClose", connection_close),
        FN("connectionCloseOpFd", connection_close_op_fd),
        FN("connectionCloseOpWait", connection_close_op_wait),
        FN("connectionClosed", connection_closed),
        FN("connectionClosedOpFd", connection_closed_op_fd),
        FN("connectionClosedOpWait", connection_closed_op_wait),
        FN("connectionState", connection_state),
        FN("connectionRemote", connection_remote),
        FN("connectionGetOptions", connection_get_options),
        FN("sessionOptionsNew", session_options_new),
        FN("sessionOptionsSetIncomingWindow", session_options_set_incoming_window),
        FN("sessionOptionsSetOutgoingWindow", session_options_set_outgoing_window),
        FN("sessionOptionsSetHandleMax", session_options_set_handle_max),
        FN("sessionOptionsAddOfferedCapability", session_options_add_offered_capability),
        FN("sessionOptionsAddDesiredCapability", session_options_add_desired_capability),
        FN("sourceNew", source_new),
        FN("sourceSetAddress", source_set_address),
        FN("sourceSetDurable", source_set_durable),
        FN("sourceSetExpiryPolicy", source_set_expiry_policy),
        FN("sourceSetTimeout", source_set_timeout),
        FN("sourceSetDynamic", source_set_dynamic),
        FN("sourceSetDynamicNodeProperties", source_set_dynamic_node_properties),
        FN("sourceSetDistributionMode", source_set_distribution_mode),
        FN("sourceSetFilter", source_set_filter),
        FN("sourceSetDefaultOutcome", source_set_default_outcome),
        FN("sourceAddOutcome", source_add_outcome),
        FN("sourceAddCapability", source_add_capability),
        FN("sourceEncode", source_encode),
        FN("sourceDecode", source_decode),
        FN("targetNew", target_new),
        FN("targetSetAddress", target_set_address),
        FN("targetSetDurable", target_set_durable),
        FN("targetSetExpiryPolicy", target_set_expiry_policy),
        FN("targetSetTimeout", target_set_timeout),
        FN("targetSetDynamic", target_set_dynamic),
        FN("targetSetDynamicNodeProperties", target_set_dynamic_node_properties),
        FN("targetAddCapability", target_add_capability),
        FN("targetEncode", target_encode),
        FN("targetDecode", target_decode),
        FN("linkOptionsSender", link_options_sender),
        FN("linkOptionsReceiver", link_options_receiver),
        FN("linkOptionsSetSource", link_options_set_source),
        FN("linkOptionsSetTarget", link_options_set_target),
        FN("linkOptionsSetSndSettleMode", link_options_set_snd_settle_mode),
        FN("linkOptionsSetRcvSettleMode", link_options_set_rcv_settle_mode),
        FN("linkOptionsSetMaxMessageSize", link_options_set_max_message_size),
        FN("linkOptionsSetInitialDeliveryCount", link_options_set_initial_delivery_count),
        FN("linkOptionsAddOfferedCapability", link_options_add_offered_capability),
        FN("linkOptionsAddDesiredCapability", link_options_add_desired_capability),
        FN("linkOptionsValidate", link_options_validate),
        FN("linkOptionsRead", link_options_read),
        FN("sessionAttach", session_attach),
        FN("sessionAttachOpFd", session_attach_op_fd),
        FN("sessionAttachOpWait", session_attach_op_wait),
        FN("sessionFlow", session_flow),
        FN("sessionFlowOpFd", session_flow_op_fd),
        FN("sessionFlowOpWait", session_flow_op_wait),
        FN("sessionEnd", session_end),
        FN("sessionEndOpFd", session_end_op_fd),
        FN("sessionEndOpWait", session_end_op_wait),
        FN("sessionOutgoingChannel", session_outgoing_channel),
        FN("sessionIncomingChannel", session_incoming_channel),
        FN("sessionGetState", session_get_state),
        FN("sessionWindows", session_windows),
        FN("sessionMaySend", session_may_send),
        FN("sessionEventsFd", session_events_fd),
        FN("sessionNextEvent", session_next_event),
        FN("messageNewData", message_new_data),
        FN("messageNewValue", message_new_value),
        FN("messageSetDurable", message_set_durable),
        FN("messageSetPriority", message_set_priority),
        FN("messageSetTtlMs", message_set_ttl_ms),
        FN("messageSetFirstAcquirer", message_set_first_acquirer),
        FN("messageSetDeliveryCount", message_set_delivery_count),
        FN("messageSetTo", message_set_to),
        FN("messageSetSubject", message_set_subject),
        FN("messageSetReplyTo", message_set_reply_to),
        FN("messageSetContentType", message_set_content_type),
        FN("messageSetContentEncoding", message_set_content_encoding),
        FN("messageSetGroupId", message_set_group_id),
        FN("messageSetReplyToGroupId", message_set_reply_to_group_id),
        FN("messageSetUserId", message_set_user_id),
        FN("messageSetAbsoluteExpiryTime", message_set_absolute_expiry_time),
        FN("messageSetCreationTime", message_set_creation_time),
        FN("messageSetGroupSequence", message_set_group_sequence),
        FN("messageSetMessageIdUlong", message_set_message_id_ulong),
        FN("messageSetMessageIdUuid", message_set_message_id_uuid),
        FN("messageSetMessageIdBinary", message_set_message_id_binary),
        FN("messageSetMessageIdString", message_set_message_id_string),
        FN("messageSetCorrelationIdUlong", message_set_correlation_id_ulong),
        FN("messageSetCorrelationIdUuid", message_set_correlation_id_uuid),
        FN("messageSetCorrelationIdBinary", message_set_correlation_id_binary),
        FN("messageSetCorrelationIdString", message_set_correlation_id_string),
        FN("messageSetPropertyEncoded", message_set_property_encoded),
        FN("messageSetDeliveryAnnotations", message_set_delivery_annotations),
        FN("messageSetMessageAnnotations", message_set_message_annotations),
        FN("messageSetFooter", message_set_footer),
        FN("messageEncode", message_encode),
        FN("messageDecode", message_decode),
        FN("outcomeNew", outcome_new),
        FN("outcomeSetError", outcome_set_error),
        FN("outcomeSetDeliveryFailed", outcome_set_delivery_failed),
        FN("outcomeSetUndeliverableHere", outcome_set_undeliverable_here),
        FN("outcomeSetMessageAnnotations", outcome_set_message_annotations),
        FN("outcomeRead", outcome_read),
        FN("linkGrantCredit", link_grant_credit),
        FN("linkGrantCreditOpFd", link_grant_credit_op_fd),
        FN("linkGrantCreditOpWait", link_grant_credit_op_wait),
        FN("linkDrain", link_drain),
        FN("linkDrainOpFd", link_drain_op_fd),
        FN("linkDrainOpWait", link_drain_op_wait),
        FN("linkStop", link_stop),
        FN("linkStopOpFd", link_stop_op_fd),
        FN("linkStopOpWait", link_stop_op_wait),
        FN("linkReplenishSessionWindow", link_replenish_session_window),
        FN("linkReplenishSessionWindowOpFd", link_replenish_session_window_op_fd),
        FN("linkReplenishSessionWindowOpWait", link_replenish_session_window_op_wait),
        FN("linkAccept", link_accept),
        FN("linkAcceptOpFd", link_accept_op_fd),
        FN("linkAcceptOpWait", link_accept_op_wait),
        FN("linkReject", link_reject),
        FN("linkRejectOpFd", link_reject_op_fd),
        FN("linkRejectOpWait", link_reject_op_wait),
        FN("linkRelease", link_release),
        FN("linkReleaseOpFd", link_release_op_fd),
        FN("linkReleaseOpWait", link_release_op_wait),
        FN("linkModify", link_modify),
        FN("linkModifyOpFd", link_modify_op_fd),
        FN("linkModifyOpWait", link_modify_op_wait),
        FN("linkSettle", link_settle),
        FN("linkSettleOpFd", link_settle_op_fd),
        FN("linkSettleOpWait", link_settle_op_wait),
        FN("linkSettled", link_settled),
        FN("linkSettledOpFd", link_settled_op_fd),
        FN("linkSettledOpWait", link_settled_op_wait),
        FN("linkSend", link_send),
        FN("linkSendOpFd", link_send_op_fd),
        FN("linkSendOpWait", link_send_op_wait),
        FN("linkSendPayload", link_send_payload),
        FN("linkSendPayloadOpFd", link_send_payload_op_fd),
        FN("linkSendPayloadOpWait", link_send_payload_op_wait),
        FN("linkDetach", link_detach),
        FN("linkDetachOpFd", link_detach_op_fd),
        FN("linkDetachOpWait", link_detach_op_wait),
        FN("linkName", link_name),
        FN("linkRole", link_role),
        FN("linkOutputHandle", link_output_handle),
        FN("linkInputHandle", link_input_handle),
        FN("linkGetState", link_get_state),
        FN("linkNegotiated", link_negotiated),
        FN("linkRemoteSource", link_remote_source),
        FN("linkRemoteTarget", link_remote_target),
        FN("linkCredit", link_credit),
        FN("linkMaySend", link_may_send),
        FN("linkUnsettled", link_unsettled),
        FN("linkEventsFd", link_events_fd),
        FN("linkNextEvent", link_next_event),
        FN("linkNextDelivery", link_next_delivery),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
