/*
 * The Node-API module over libweida_mqtt (docs/libraries/mqtt-js.md): one JS
 * function per weida_mqtt.h function the package uses, named camelCase
 * without the `weida_mqtt_` prefix. The connect, subscribe and disconnect
 * variants are the `_full`, `_with` and `_with` functions, which take what
 * the others leave out as NULL or -1.
 *
 * Every call passes timeout_ms = 0, so the JS thread never blocks: a try or
 * an op wait that would block returns the frozen `AGAIN` object, and
 * lib/shared/wait.js watches the handle's descriptor through the waiter. Any
 * other failure throws an instance of the class registered with
 * setErrorClass (MqttError), carrying the thread-local record read in the
 * same call (R9) and the kind of failure it is, the name of the Python
 * package's exception class (classify below).
 *
 * What a call hands out and the package only reads (an event, a delivery,
 * the server's limits, reason codes, a subscriptions snapshot, a text) is
 * copied out into plain JS values at once and dropped. The handle wrapper,
 * the error object, the value conversions and the exports every addon has
 * are crates/js/shared/src/shared.c's.
 */
#include "addon.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---- handles ---- */

#define DROP(t) \
    static void drop_##t(void *p) { weida_mqtt_##t##_drop(p); }
DROP(auth_queue)
DROP(auth_request)
DROP(client_connect_op)
DROP(client)
DROP(client_publish_op)
DROP(client_subscribe_op)
DROP(client_unsubscribe_op)
DROP(client_ping_op)
DROP(client_disconnect_op)
DROP(client_reauthenticate_op)
DROP(context)
DROP(events)
DROP(limits)
DROP(message)
DROP(will)
DROP(connect_options)
DROP(session)
DROP(subscription)
DROP(tls_client)

/* ---- errors ---- */

/* The R9 constant name of a status code (positive), or NULL. */
static const char *code_name(int code) {
    switch (code) {
#define NAME(c) \
    case WEIDA_MQTT_##c: \
        return "WEIDA_MQTT_" #c;
        NAME(ECONNECTION_REFUSED)
        NAME(ESERVER_DISCONNECTED)
        NAME(ECONNECTION_CLOSED)
        NAME(EUNAVAILABLE)
        NAME(EUNEXPECTED_PACKET)
        NAME(EAUTHENTICATION_METHOD_MISMATCH)
        NAME(EAUTHENTICATION_FAILED)
        NAME(ESESSION_PRESENT_WITHOUT_STATE)
        NAME(EQUOTA_EXHAUSTED)
        NAME(ERECEIVE_MAXIMUM_EXCEEDED)
        NAME(EINVALID_TOPIC)
        NAME(EACKNOWLEDGEMENT_LENGTH_MISMATCH)
        NAME(EPROTOCOL)
        NAME(EENCODE)
        NAME(ECONFIGURATION)
        NAME(ETIMEOUT)
        NAME(ENOT_CONNECTED)
        NAME(EIO)
        NAME(ERUNTIME)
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
 * it (weida_mqtt/_errors.py), and the MQTT reason byte that class carries
 * (-1 for none). */
struct kind {
    const char *name;
    int byte;
};

#define KIND(prefix, c, n) \
    case WEIDA_MQTT_##prefix##_##c: \
        return (struct kind){n, WEIDA_MQTT_##prefix##_##c};

static const struct kind UNSPECIFIED = {"UnspecifiedError", 0x80};

/* A CONNACK code's kind; a byte no class names is UnspecifiedError. */
static struct kind connect_kind(int reason) {
    switch (reason) {
        KIND(CONNECT, SUCCESS, "Success")
        KIND(CONNECT, UNSPECIFIED_ERROR, "UnspecifiedError")
        KIND(CONNECT, MALFORMED_PACKET, "MalformedPacket")
        KIND(CONNECT, PROTOCOL_ERROR, "ProtocolError")
        KIND(CONNECT, IMPLEMENTATION_SPECIFIC_ERROR, "ImplementationSpecificError")
        KIND(CONNECT, UNSUPPORTED_PROTOCOL_VERSION, "UnsupportedProtocolVersion")
        KIND(CONNECT, CLIENT_IDENTIFIER_NOT_VALID, "ClientIdentifierNotValid")
        KIND(CONNECT, BAD_USER_NAME_OR_PASSWORD, "BadUserNameOrPassword")
        KIND(CONNECT, NOT_AUTHORIZED, "NotAuthorized")
        KIND(CONNECT, SERVER_UNAVAILABLE, "ServerUnavailable")
        KIND(CONNECT, SERVER_BUSY, "ServerBusy")
        KIND(CONNECT, BANNED, "Banned")
        KIND(CONNECT, BAD_AUTHENTICATION_METHOD, "BadAuthenticationMethod")
        KIND(CONNECT, TOPIC_NAME_INVALID, "TopicNameInvalid")
        KIND(CONNECT, PACKET_TOO_LARGE, "PacketTooLarge")
        KIND(CONNECT, QUOTA_EXCEEDED, "QuotaExceeded")
        KIND(CONNECT, PAYLOAD_FORMAT_INVALID, "PayloadFormatInvalid")
        KIND(CONNECT, RETAIN_NOT_SUPPORTED, "RetainNotSupported")
        KIND(CONNECT, QOS_NOT_SUPPORTED, "QosNotSupported")
        KIND(CONNECT, USE_ANOTHER_SERVER, "UseAnotherServer")
        KIND(CONNECT, SERVER_MOVED, "ServerMoved")
        KIND(CONNECT, CONNECTION_RATE_EXCEEDED, "ConnectionRateExceeded")
    default:
        return UNSPECIFIED;
    }
}

/* A DISCONNECT code's kind; `fallback` for a byte no class names. */
static struct kind disconnect_kind(int reason, struct kind fallback) {
    switch (reason) {
        KIND(DISCONNECT, NORMAL_DISCONNECTION, "NormalDisconnection")
        KIND(DISCONNECT, DISCONNECT_WITH_WILL_MESSAGE, "DisconnectWithWillMessage")
        KIND(DISCONNECT, UNSPECIFIED_ERROR, "UnspecifiedError")
        KIND(DISCONNECT, MALFORMED_PACKET, "MalformedPacket")
        KIND(DISCONNECT, PROTOCOL_ERROR, "ProtocolError")
        KIND(DISCONNECT, IMPLEMENTATION_SPECIFIC_ERROR, "ImplementationSpecificError")
        KIND(DISCONNECT, NOT_AUTHORIZED, "NotAuthorized")
        KIND(DISCONNECT, SERVER_BUSY, "ServerBusy")
        KIND(DISCONNECT, SERVER_SHUTTING_DOWN, "ServerShuttingDown")
        KIND(DISCONNECT, KEEP_ALIVE_TIMEOUT, "KeepAliveTimeout")
        KIND(DISCONNECT, SESSION_TAKEN_OVER, "SessionTakenOver")
        KIND(DISCONNECT, TOPIC_FILTER_INVALID, "TopicFilterInvalid")
        KIND(DISCONNECT, TOPIC_NAME_INVALID, "TopicNameInvalid")
        KIND(DISCONNECT, RECEIVE_MAXIMUM_EXCEEDED, "ReceiveMaximumExceeded")
        KIND(DISCONNECT, TOPIC_ALIAS_INVALID, "TopicAliasInvalid")
        KIND(DISCONNECT, PACKET_TOO_LARGE, "PacketTooLarge")
        KIND(DISCONNECT, MESSAGE_RATE_TOO_HIGH, "MessageRateTooHigh")
        KIND(DISCONNECT, QUOTA_EXCEEDED, "QuotaExceeded")
        KIND(DISCONNECT, ADMINISTRATIVE_ACTION, "AdministrativeAction")
        KIND(DISCONNECT, PAYLOAD_FORMAT_INVALID, "PayloadFormatInvalid")
        KIND(DISCONNECT, RETAIN_NOT_SUPPORTED, "RetainNotSupported")
        KIND(DISCONNECT, QOS_NOT_SUPPORTED, "QosNotSupported")
        KIND(DISCONNECT, USE_ANOTHER_SERVER, "UseAnotherServer")
        KIND(DISCONNECT, SERVER_MOVED, "ServerMoved")
        KIND(DISCONNECT, SHARED_SUBSCRIPTIONS_NOT_SUPPORTED, "SharedSubscriptionsNotSupported")
        KIND(DISCONNECT, CONNECTION_RATE_EXCEEDED, "ConnectionRateExceeded")
        KIND(DISCONNECT, MAXIMUM_CONNECT_TIME, "MaximumConnectTime")
        KIND(DISCONNECT, SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED,
             "SubscriptionIdentifiersNotSupported")
        KIND(DISCONNECT, WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED, "WildcardSubscriptionsNotSupported")
    default:
        return fallback;
    }
}

/* The kind of the failure `code` (positive) that came with the MQTT reason
 * byte `reason` (-1, or 0 from the record, for none where 0 is no code):
 * a refused connect is its CONNACK code's, a server DISCONNECT its
 * DISCONNECT code's, a refused feature the code the server would have sent,
 * a protocol failure the code this client would send. */
static struct kind classify(int code, int reason) {
    switch (code) {
    case WEIDA_MQTT_ECONNECTION_REFUSED:
        return connect_kind(reason);
    case WEIDA_MQTT_ESERVER_DISCONNECTED:
        return disconnect_kind(reason, UNSPECIFIED);
    case WEIDA_MQTT_EUNAVAILABLE:
        switch (reason) {
        case WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED:
        case WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED:
        case WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED:
        case WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED:
        case WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED:
        case WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID:
            return disconnect_kind(reason, UNSPECIFIED);
        default:
            return (struct kind){"Configuration", -1};
        }
    case WEIDA_MQTT_EPROTOCOL: {
        const struct kind protocol = {"ProtocolError", WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR};
        return reason > 0 ? disconnect_kind(reason, protocol) : protocol;
    }
#define PLAIN(c, n) \
    case WEIDA_MQTT_##c: \
        return (struct kind){n, -1};
        PLAIN(ECONNECTION_CLOSED, "ConnectionClosed")
        PLAIN(EUNEXPECTED_PACKET, "UnexpectedPacket")
        PLAIN(EAUTHENTICATION_METHOD_MISMATCH, "AuthenticationMethodMismatch")
        PLAIN(EAUTHENTICATION_FAILED, "AuthenticationFailed")
        PLAIN(ESESSION_PRESENT_WITHOUT_STATE, "SessionPresentWithoutState")
        PLAIN(EQUOTA_EXHAUSTED, "QuotaExhausted")
        PLAIN(EINVALID_TOPIC, "InvalidTopic")
        PLAIN(EACKNOWLEDGEMENT_LENGTH_MISMATCH, "AcknowledgementLengthMismatch")
        PLAIN(EENCODE, "EncodeError")
        PLAIN(ECONFIGURATION, "Configuration")
        PLAIN(ETIMEOUT, "Timeout")
        PLAIN(ENOT_CONNECTED, "NotConnected")
        PLAIN(EIO, "Io")
        PLAIN(ERUNTIME, "Runtime")
        /* The caller's own wait giving up is what Timeout means to the
         * caller of a receive with a deadline. */
        PLAIN(EAGAIN, "Timeout")
        PLAIN(EINTR, "Interrupted")
        PLAIN(EINVAL, "InvalidArgument")
        PLAIN(ECLOSED, "Closed")
        PLAIN(EPANIC, "Panic")
#undef PLAIN
    case WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED:
        return (struct kind){"ReceiveMaximumExceeded", WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED};
    default:
        return (struct kind){"MqttError", -1};
    }
}

/* The error of `code` with what its record or event said: `message`,
 * `condition` (a string or null), the reason byte (as classify takes it) and
 * the OS error (0 for none). */
static napi_value build(napi_env env, int code, int reason, napi_value message,
                        napi_value condition, int os_code) {
    struct kind k = classify(code, reason);
    struct field fields[] = {
        {"kind", js_string(env, k.name, NAPI_AUTO_LENGTH)},
        {"reasonCode", k.byte < 0 ? js_null(env) : js_int64(env, k.byte)},
        {"condition", condition},
        {"osCode", code == WEIDA_MQTT_EIO && os_code != 0 ? js_int64(env, os_code) : js_null(env)},
    };
    return error_new(env, code, code_name(code), message, fields, sizeof fields / sizeof fields[0]);
}

/* The error object of `code` (positive): libweida_mqtt's record of the call
 * that just failed when `record`, read before any JS runs (shared.h). The
 * ABI's own codes record nothing, so their record is not read: it would show
 * an earlier failure of this thread. */
napi_value make_error(napi_env env, int code, bool record) {
    const char *message = NULL, *condition = NULL;
    int reason = -1, os_code = 0;
    if (record && code < ABI_EAGAIN) {
        message = weida_mqtt_last_error_message();
        condition = weida_mqtt_last_error_condition();
        reason = weida_mqtt_last_error_reason();
        os_code = weida_mqtt_last_error_os_code();
    }
    if (!message)
        message = weida_mqtt_strerror(code);
    return build(env, code, reason, js_string(env, message, NAPI_AUTO_LENGTH),
                 js_string(env, condition, NAPI_AUTO_LENGTH), os_code);
}

/* `errorWith(code, reason, message, condition, osCode)`: the error of a
 * failure recorded as these values (the Python package's `_errors.build`):
 * `reason` a byte or null, `condition` a string or null. */
static napi_value error_with(napi_env env, napi_callback_info info) {
    ARGS(5);
    int32_t code = 0, reason = -1, os_code = 0;
    napi_valuetype type;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    if (napi_typeof(env, argv[1], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_null && type != napi_undefined && !get_i32(env, argv[1], &reason))
        return NULL;
    if (napi_typeof(env, argv[2], &type) != napi_ok || type != napi_string)
        return throw_type(env, "expected a message");
    napi_value condition = argv[3];
    if (napi_typeof(env, condition, &type) != napi_ok)
        return throw_napi(env);
    if (type == napi_undefined)
        condition = js_null(env);
    else if (type != napi_null && type != napi_string)
        return throw_type(env, "expected a condition or null");
    if (napi_typeof(env, argv[4], &type) != napi_ok)
        return throw_napi(env);
    if (type != napi_undefined && !get_i32(env, argv[4], &os_code))
        return NULL;
    return build(env, code < 0 ? -code : code, reason, argv[2], condition, os_code);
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

/* Copies a delivery out into a plain object and drops it. */
static napi_value delivery_value(napi_env env, weida_mqtt_delivery *d) {
    napi_value obj = NULL, props = NULL, ids = NULL;
    size_t len = 0;
    uint16_t packet_id = 0;
    int format = 0;
    uint64_t expiry = 0;
    bool ok = napi_create_object(env, &obj) == napi_ok;
    if (!ok) {
        weida_mqtt_delivery_drop(d);
        return throw_napi(env);
    }
    const char *s = weida_mqtt_delivery_topic(d, &len);
    ok = set(env, obj, "topic", js_string(env, s ? s : "", s ? len : 0));
    const uint8_t *b = weida_mqtt_delivery_payload(d, &len);
    ok = ok && set(env, obj, "payload", bytes_value(env, b, b ? len : 0));
    ok = ok && set(env, obj, "qos", js_int64(env, weida_mqtt_delivery_qos(d)));
    ok = ok && set(env, obj, "retain", js_bool(env, weida_mqtt_delivery_retain(d) == 1));
    ok = ok && set(env, obj, "dup", js_bool(env, weida_mqtt_delivery_dup(d) == 1));
    ok = ok && set(env, obj, "packetId",
                   weida_mqtt_delivery_packet_id(d, &packet_id) == 1 ? js_int64(env, packet_id)
                                                                     : js_null(env));
    napi_value origins = new_array(env, 2);
    ok = ok && origins && push(env, origins, 0, js_int64(env, weida_mqtt_delivery_origin(d, 0))) &&
         push(env, origins, 1, js_int64(env, weida_mqtt_delivery_origin(d, 1))) &&
         set(env, obj, "origins", origins);
    ok = ok && set(env, obj, "payloadFormat",
                   weida_mqtt_delivery_payload_format(d, &format) == 1 ? js_int64(env, format)
                                                                       : js_null(env));
    ok = ok && set(env, obj, "messageExpiryUs",
                   weida_mqtt_delivery_message_expiry_us(d, &expiry) == 1
                       ? js_int64(env, (int64_t)expiry)
                       : js_null(env));
    s = weida_mqtt_delivery_content_type(d, &len);
    ok = ok && set(env, obj, "contentType", js_string(env, s, len));
    s = weida_mqtt_delivery_response_topic(d, &len);
    ok = ok && set(env, obj, "responseTopic", js_string(env, s, len));
    b = weida_mqtt_delivery_correlation_data(d, &len);
    ok = ok && set(env, obj, "correlationData", b ? bytes_value(env, b, len) : js_null(env));
    size_t n = weida_mqtt_delivery_user_property_count(d);
    props = ok ? new_array(env, n) : NULL;
    ok = ok && props;
    for (size_t i = 0; ok && i < n; i++) {
        size_t klen = 0, vlen = 0;
        const char *key = weida_mqtt_delivery_user_property_key(d, i, &klen);
        const char *value = weida_mqtt_delivery_user_property_value(d, i, &vlen);
        napi_value pair = new_array(env, 2);
        ok = pair && push(env, pair, 0, js_string(env, key ? key : "", key ? klen : 0)) &&
             push(env, pair, 1, js_string(env, value ? value : "", value ? vlen : 0)) &&
             push(env, props, i, pair);
    }
    ok = ok && set(env, obj, "userProperties", props);
    n = weida_mqtt_delivery_subscription_identifier_count(d);
    ids = ok ? new_array(env, n) : NULL;
    ok = ok && ids;
    for (size_t i = 0; ok && i < n; i++)
        ok = push(env, ids, i, js_int64(env, weida_mqtt_delivery_subscription_identifier(d, i)));
    ok = ok && set(env, obj, "subscriptionIds", ids);
    ok = ok && set(env, obj, "truncated", js_bool(env, weida_mqtt_delivery_truncated(d) == 1));
    weida_mqtt_delivery_drop(d);
    return ok ? obj : NULL;
}

/* The event kinds the package knows, by name. */
static const char *event_name(int kind) {
    switch (kind) {
    case WEIDA_MQTT_EVENT_DISCONNECTED:
        return "disconnected";
    case WEIDA_MQTT_EVENT_DELIVERED:
        return "delivered";
    case WEIDA_MQTT_EVENT_COMPLETED:
        return "completed";
    case WEIDA_MQTT_EVENT_ABANDONED:
        return "abandoned";
    default:
        return NULL;
    }
}

/* Copies an event out into `{ kind, ... }` and drops it: a delivery as
 * `delivery`, a completion as `packetId`, `completion` ({ kind, reason }),
 * an abandoned message as `packetId` and `cause`, the end as `error`. An
 * event this package does not know throws ECONFIGURATION saying so. */
static napi_value event_value(napi_env env, weida_mqtt_event *e) {
    napi_value obj = NULL;
    int kind = weida_mqtt_event_kind(e);
    const char *name = event_name(kind);
    size_t len = 0;
    uint16_t packet_id = 0;
    bool ok;
    if (!name) {
        char text[160];
        snprintf(text, sizeof text,
                 "this package does not know the event kind %d; weida-mqtt (JavaScript) is "
                 "older than libweida_mqtt",
                 kind);
        weida_mqtt_event_drop(e);
        napi_value err = build(env, WEIDA_MQTT_ECONFIGURATION, -1,
                               js_string(env, text, NAPI_AUTO_LENGTH), js_null(env), 0);
        if (err)
            napi_throw(env, err);
        return NULL;
    }
    if (napi_create_object(env, &obj) != napi_ok) {
        weida_mqtt_event_drop(e);
        return throw_napi(env);
    }
    ok = set(env, obj, "kind", js_string(env, name, NAPI_AUTO_LENGTH));
    if (ok && kind == WEIDA_MQTT_EVENT_DELIVERED) {
        weida_mqtt_delivery *d = NULL;
        int rc = weida_mqtt_event_take_delivery(e, &d);
        if (rc < 0) {
            throw_rc(env, rc);
            ok = false;
        } else {
            ok = set(env, obj, "delivery", delivery_value(env, d));
        }
    } else if (ok && kind == WEIDA_MQTT_EVENT_COMPLETED) {
        int ckind = 0, reason = -1;
        napi_value completion = NULL;
        weida_mqtt_event_packet_id(e, &packet_id);
        weida_mqtt_event_completion(e, &ckind, &reason);
        ok = set(env, obj, "packetId", js_int64(env, packet_id)) &&
             napi_create_object(env, &completion) == napi_ok &&
             set(env, completion, "kind", js_int64(env, ckind)) &&
             set(env, completion, "reason", js_int64(env, reason)) &&
             set(env, obj, "completion", completion);
    } else if (ok && kind == WEIDA_MQTT_EVENT_ABANDONED) {
        const char *cause = weida_mqtt_event_error_message(e, &len);
        weida_mqtt_event_packet_id(e, &packet_id);
        ok = set(env, obj, "packetId", js_int64(env, packet_id)) &&
             set(env, obj, "cause", js_string(env, cause ? cause : "", cause ? len : 0));
    } else if (ok) {
        /* The end: with the server's reason code where it sent DISCONNECT,
         * NotConnected for an orderly end. */
        int code = weida_mqtt_event_error_code(e);
        const char *message = weida_mqtt_event_error_message(e, &len);
        ok = set(env, obj, "error",
                 build(env, code ? code : WEIDA_MQTT_ENOT_CONNECTED,
                       weida_mqtt_event_error_reason(e),
                       js_string(env, message ? message : "", message ? len : 0), js_null(env),
                       weida_mqtt_event_error_os_code(e)));
    }
    weida_mqtt_event_drop(e);
    return ok ? obj : NULL;
}

/* Copies reason codes out into an array of numbers and drops them. */
static napi_value codes_value(napi_env env, void *ptr) {
    weida_mqtt_reason_codes *c = ptr;
    size_t n = weida_mqtt_reason_codes_len(c);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++)
        ok = push(env, arr, i, js_int64(env, weida_mqtt_reason_codes_at(c, i)));
    weida_mqtt_reason_codes_drop(c);
    return ok ? arr : NULL;
}

/* Copies a subscriptions snapshot out into an array of plain objects and
 * drops it. */
static napi_value subscriptions_value(napi_env env, weida_mqtt_subscriptions *s) {
    size_t n = weida_mqtt_subscriptions_len(s);
    napi_value arr = new_array(env, n);
    bool ok = arr != NULL;
    for (size_t i = 0; ok && i < n; i++) {
        napi_value entry = NULL;
        size_t len = 0;
        uint32_t identifier = 0;
        const char *filter = weida_mqtt_subscriptions_filter(s, i, &len);
        int has = weida_mqtt_subscriptions_identifier(s, i, &identifier);
        ok = napi_create_object(env, &entry) == napi_ok &&
             set(env, entry, "filter", js_string(env, filter ? filter : "", filter ? len : 0)) &&
             set(env, entry, "maximumQos", js_int64(env, weida_mqtt_subscriptions_maximum_qos(s, i))) &&
             set(env, entry, "noLocal", js_bool(env, weida_mqtt_subscriptions_no_local(s, i) == 1)) &&
             set(env, entry, "retainAsPublished",
                 js_bool(env, weida_mqtt_subscriptions_retain_as_published(s, i) == 1)) &&
             set(env, entry, "retainHandling",
                 js_int64(env, weida_mqtt_subscriptions_retain_handling(s, i))) &&
             set(env, entry, "identifier", optional_u32(env, has, identifier)) &&
             set(env, entry, "granted", js_int64(env, weida_mqtt_subscriptions_granted(s, i))) &&
             push(env, arr, i, entry);
        if (!ok)
            throw_napi(env);
    }
    weida_mqtt_subscriptions_drop(s);
    return ok ? arr : NULL;
}

/* Copies what the server declared out into a plain object and drops it. */
static napi_value server_limits_value(napi_env env, weida_mqtt_server_limits *s) {
    napi_value obj = NULL;
    uint32_t packet_size = 0;
    uint64_t keep_alive = 0, expiry = 0;
    size_t len = 0;
    const char *t;
    bool ok = napi_create_object(env, &obj) == napi_ok;
    ok = ok && set(env, obj, "maximumQos", js_int64(env, weida_mqtt_server_limits_maximum_qos(s)));
    ok = ok && set(env, obj, "retainAvailable",
                   js_bool(env, weida_mqtt_server_limits_retain_available(s) == 1));
    ok = ok && set(env, obj, "receiveMaximum",
                   js_int64(env, weida_mqtt_server_limits_receive_maximum(s)));
    ok = ok && set(env, obj, "maximumPacketSize",
                   weida_mqtt_server_limits_maximum_packet_size(s, &packet_size) == 1
                       ? js_int64(env, packet_size)
                       : js_null(env));
    ok = ok && set(env, obj, "topicAliasMaximum",
                   js_int64(env, weida_mqtt_server_limits_topic_alias_maximum(s)));
    ok = ok && set(env, obj, "wildcardSubscriptionAvailable",
                   js_bool(env, weida_mqtt_server_limits_wildcard_subscription_available(s) == 1));
    ok = ok && set(env, obj, "subscriptionIdentifiersAvailable",
                   js_bool(env, weida_mqtt_server_limits_subscription_identifiers_available(s) == 1));
    ok = ok && set(env, obj, "sharedSubscriptionAvailable",
                   js_bool(env, weida_mqtt_server_limits_shared_subscription_available(s) == 1));
    ok = ok && set(env, obj, "serverKeepAliveUs",
                   weida_mqtt_server_limits_server_keep_alive_us(s, &keep_alive) == 1
                       ? js_int64(env, (int64_t)keep_alive)
                       : js_null(env));
    ok = ok && set(env, obj, "sessionExpiryIntervalUs",
                   weida_mqtt_server_limits_session_expiry_interval_us(s, &expiry) == 1
                       ? js_int64(env, (int64_t)expiry)
                       : js_null(env));
    t = weida_mqtt_server_limits_assigned_client_identifier(s, &len);
    ok = ok && set(env, obj, "assignedClientIdentifier", js_string(env, t, len));
    t = weida_mqtt_server_limits_response_information(s, &len);
    ok = ok && set(env, obj, "responseInformation", js_string(env, t, len));
    t = weida_mqtt_server_limits_server_reference(s, &len);
    ok = ok && set(env, obj, "serverReference", js_string(env, t, len));
    t = weida_mqtt_server_limits_reason_string(s, &len);
    ok = ok && set(env, obj, "reasonString", js_string(env, t, len));
    ok = ok && set(env, obj, "sendPacketCeiling",
                   js_int64(env, weida_mqtt_server_limits_send_packet_ceiling(s)));
    weida_mqtt_server_limits_drop(s);
    return ok ? obj : throw_napi(env);
}

/* ---- function shapes ---- */

/* `<t>_new() -> handle` */
#define NEW0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        (void)info; \
        weida_mqtt_##t *out = NULL; \
        int rc = weida_mqtt_##t##_new(&out); \
        return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_##t); \
    }

/* `<t>_<f>(h) -> undefined`: a call answering 0. */
#define CALL0(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_mqtt_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: an integer up to `max`. */
#define SET_U64(js, t, x, ctype, max) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        uint64_t v = 0; \
        if (!h || !get_u64(env, argv[1], max, &v)) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, (ctype)v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: milliseconds, negative for none (R7). */
#define SET_I64(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        int64_t v = 0; \
        if (!h || !get_i64(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, n)`: a constant or a QoS, range-checked by C. */
#define SET_INT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        int32_t v = 0; \
        if (!h || !get_i32(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, bool)` (R7 flags) */
#define SET_FLAG(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        int v = 0; \
        if (!h || !get_flag(env, argv[1], &v)) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, v); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, string)` */
#define TEXT_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        char *s = get_string(env, argv[1]); \
        if (!s) \
            return NULL; \
        int rc = weida_mqtt_##t##_##f(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, string | null)`: null is none (R7). */
#define SET_TEXT_OPT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        char *s = NULL; \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_optional_string(env, argv[1], &s)) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, s); \
        free(s); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, Uint8Array)`: bytes, copied by C. */
#define BYTES_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const uint8_t *data = NULL; \
        size_t len = 0; \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h || !get_bytes(env, argv[1], &data, &len)) \
            return NULL; \
        int rc = weida_mqtt_##t##_##f(h, data, len); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h, key, value)`: a User Property. */
#define PAIR_ARG(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(3); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        char *key = get_string(env, argv[1]); \
        if (!key) \
            return NULL; \
        char *value = get_string(env, argv[2]); \
        if (!value) { \
            free(key); \
            return NULL; \
        } \
        int rc = weida_mqtt_##t##_##f(h, key, value); \
        free(key); \
        free(value); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_set_<x>(h, u)`: a nested value, copied by C. */
#define SET_HANDLE(js, t, x, u) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(2); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        const weida_mqtt_##u *p = live(env, argv[1], drop_##u); \
        if (!p) \
            return NULL; \
        int rc = weida_mqtt_##t##_set_##x(h, p); \
        return rc < 0 ? throw_rc(env, rc) : js_undefined(env); \
    }

/* `<t>_<f>(h) -> boolean`: a getter answering 1 or 0. */
#define BOOL_OUT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        int rc = weida_mqtt_##t##_##f(h); \
        return rc < 0 ? throw_rc(env, rc) : js_bool(env, rc == 1); \
    }

/* `<t>_<f>(h) -> number`: a count or a code, never a failure. */
#define NUMBER_OUT(js, t, f) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        if (!h) \
            return NULL; \
        return js_int64(env, (int64_t)weida_mqtt_##t##_##f(h)); \
    }

/* `<t>_<x>(h) -> string | null` (R7 strings out) */
#define STRING_OUT(js, t, x) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *h = live(env, argv[0], drop_##t); \
        size_t len = 0; \
        if (!h) \
            return NULL; \
        const char *s = weida_mqtt_##t##_##x(h, &len); \
        return js_string(env, s, len); \
    }

/* `<t>_fd(h) -> number` */
#define FD(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *p = live(env, argv[0], drop_##t); \
        int64_t fd = -1; \
        if (!p) \
            return NULL; \
        int rc = weida_mqtt_##t##_fd(p, &fd); \
        return rc < 0 ? throw_rc(env, rc) : js_int64(env, fd); \
    }

/* `<op>_wait(op) -> true | AGAIN` */
#define WAIT0(js, t) \
    static napi_value js(napi_env env, napi_callback_info info) { \
        ARGS(1); \
        const weida_mqtt_##t *p = live(env, argv[0], drop_##t); \
        if (!p) \
            return NULL; \
        return outcome(env, weida_mqtt_##t##_wait(p, 0), NULL, NULL); \
    }

/* ---- the functions ---- */

static napi_value version(napi_env env, napi_callback_info info) {
    (void)info;
    return js_string(env, weida_mqtt_version(), NAPI_AUTO_LENGTH);
}

static napi_value strerror_(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t code = 0;
    if (!get_i32(env, argv[0], &code))
        return NULL;
    return js_string(env, weida_mqtt_strerror(code), NAPI_AUTO_LENGTH);
}

/* context */

static napi_value context_owned(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t threads = 0;
    weida_mqtt_context *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &threads))
        return NULL;
    int rc = weida_mqtt_context_owned(threads, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_context);
}

/* the authentication queue */

static napi_value auth_queue_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t bound = 0;
    weida_mqtt_auth_queue *out = NULL;
    if (!get_u64(env, argv[0], UINT64_MAX, &bound))
        return NULL;
    int rc = weida_mqtt_auth_queue_new(bound, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_auth_queue);
}

FD(auth_queue_fd, auth_queue)

/* `authQueueRecv(q) -> request | AGAIN` */
static napi_value auth_queue_recv(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_auth_request *out = NULL;
    const weida_mqtt_auth_queue *q = live(env, argv[0], drop_auth_queue);
    if (!q)
        return NULL;
    int rc = weida_mqtt_auth_queue_recv(q, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_auth_request);
}

static napi_value auth_request_kind(napi_env env, napi_callback_info info) {
    ARGS(1);
    const weida_mqtt_auth_request *r = live(env, argv[0], drop_auth_request);
    if (!r)
        return NULL;
    int kind = weida_mqtt_auth_request_kind(r);
    return kind < 0 ? throw_rc(env, kind) : js_int64(env, kind);
}

static napi_value auth_request_data(napi_env env, napi_callback_info info) {
    ARGS(1);
    size_t len = 0;
    const weida_mqtt_auth_request *r = live(env, argv[0], drop_auth_request);
    if (!r)
        return NULL;
    const uint8_t *data = weida_mqtt_auth_request_data(r, &len);
    return data ? bytes_value(env, data, len) : js_null(env);
}

BYTES_ARG(auth_request_answer, auth_request, answer)
CALL0(auth_request_refuse, auth_request, refuse)

/* connecting */

/* `clientConnectFull(ctx, address, options, session | null, queue | null) -> op` */
static napi_value client_connect_full(napi_env env, napi_callback_info info) {
    ARGS(5);
    void *session = NULL, *queue = NULL;
    const weida_mqtt_context *ctx = live(env, argv[0], drop_context);
    if (!ctx)
        return NULL;
    const weida_mqtt_connect_options *options = live(env, argv[2], drop_connect_options);
    if (!options || !optional(env, argv[3], drop_session, &session) ||
        !optional(env, argv[4], drop_auth_queue, &queue))
        return NULL;
    char *address = get_string(env, argv[1]);
    if (!address)
        return NULL;
    weida_mqtt_client_connect_op *out = NULL;
    int rc = weida_mqtt_client_connect_full(ctx, address, options, session, queue, &out);
    free(address);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_connect_op);
}

FD(client_connect_op_fd, client_connect_op)

/* `clientConnectOpWait(op) -> { client, events } | AGAIN` */
static napi_value client_connect_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_client *client = NULL;
    weida_mqtt_events *events = NULL;
    napi_value obj = NULL, v_client, v_events;
    const weida_mqtt_client_connect_op *op = live(env, argv[0], drop_client_connect_op);
    if (!op)
        return NULL;
    int rc = weida_mqtt_client_connect_op_wait(op, 0, &client, &events);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    if (napi_create_object(env, &obj) != napi_ok) {
        weida_mqtt_client_drop(client);
        weida_mqtt_events_drop(events);
        return throw_napi(env);
    }
    v_client = wrap(env, client, drop_client);
    if (!v_client) {
        weida_mqtt_events_drop(events);
        return NULL;
    }
    v_events = wrap(env, events, drop_events);
    if (!v_events || !set(env, obj, "client", v_client) || !set(env, obj, "events", v_events))
        return NULL;
    return obj;
}

/* the client */

static napi_value client_server_limits(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_server_limits *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_server_limits(c, &out);
    return rc < 0 ? throw_rc(env, rc) : server_limits_value(env, out);
}

BOOL_OUT(client_session_present, client, session_present)
STRING_OUT(client_client_id, client, client_id)
STRING_OUT(client_response_information, client, response_information)
BOOL_OUT(client_is_encrypted, client, is_encrypted)

/* `clientResponseTopic(c, suffix) -> string | null` */
static napi_value client_response_topic(napi_env env, napi_callback_info info) {
    ARGS(2);
    weida_mqtt_text *out = NULL;
    size_t len = 0;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    char *suffix = get_string(env, argv[1]);
    if (!suffix)
        return NULL;
    int rc = weida_mqtt_client_response_topic(c, suffix, &out);
    free(suffix);
    if (rc < 0)
        return throw_rc(env, rc);
    if (rc == 0)
        return js_null(env);
    const char *text = weida_mqtt_text_data(out, &len);
    napi_value v = js_string(env, text ? text : "", text ? len : 0);
    weida_mqtt_text_drop(out);
    return v;
}

/* `clientKeepAliveUs(c) -> number | null` (null: the mechanism is off) */
static napi_value client_keep_alive_us(napi_env env, napi_callback_info info) {
    ARGS(1);
    uint64_t us = 0;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_keep_alive_us(c, &us);
    if (rc < 0)
        return throw_rc(env, rc);
    return rc == 1 ? js_int64(env, (int64_t)us) : js_null(env);
}

NUMBER_OUT(client_resumption, client, resumption)

static napi_value client_session(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_session *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_session(c, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_session);
}

static napi_value client_subscriptions(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_subscriptions *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_subscriptions(c, &out);
    return rc < 0 ? throw_rc(env, rc) : subscriptions_value(env, out);
}

/* operations */

static napi_value client_publish(napi_env env, napi_callback_info info) {
    ARGS(2);
    weida_mqtt_client_publish_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    const weida_mqtt_message *m = live(env, argv[1], drop_message);
    if (!m)
        return NULL;
    int rc = weida_mqtt_client_publish(c, m, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_publish_op);
}

FD(client_publish_op_fd, client_publish_op)

/* `clientPublishOpWait(op) -> { kind, reason } | AGAIN` */
static napi_value client_publish_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    int kind = 0, reason = -1;
    napi_value obj;
    const weida_mqtt_client_publish_op *op = live(env, argv[0], drop_client_publish_op);
    if (!op)
        return NULL;
    int rc = weida_mqtt_client_publish_op_wait(op, 0, &kind, &reason);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
    if (!set(env, obj, "kind", js_int64(env, kind)) || !set(env, obj, "reason", js_int64(env, reason)))
        return NULL;
    return obj;
}

static napi_value completion_is_error(napi_env env, napi_callback_info info) {
    ARGS(1);
    int32_t reason = -1;
    if (!get_i32(env, argv[0], &reason))
        return NULL;
    return js_bool(env, weida_mqtt_completion_is_error(reason) == 1);
}

/* `clientSubscribeWith(c, subscriptions, identifier) -> op`: `identifier`
 * negative for none. */
static napi_value client_subscribe_with(napi_env env, napi_callback_info info) {
    ARGS(3);
    uint32_t n = 0;
    int64_t identifier = -1;
    weida_mqtt_client_subscribe_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c || !array_length(env, argv[1], &n, "expected an array of subscriptions") ||
        !get_i64(env, argv[2], &identifier))
        return NULL;
    const weida_mqtt_subscription **subs = n ? calloc(n, sizeof *subs) : NULL;
    if (n && !subs) {
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        napi_value item;
        if (napi_get_element(env, argv[1], i, &item) != napi_ok) {
            free((void *)subs);
            return throw_napi(env);
        }
        subs[i] = live(env, item, drop_subscription);
        if (!subs[i]) {
            free((void *)subs);
            return NULL;
        }
    }
    int rc = weida_mqtt_client_subscribe_with(c, subs, n, identifier, &out);
    free((void *)subs);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_subscribe_op);
}

FD(client_subscribe_op_fd, client_subscribe_op)

static napi_value client_subscribe_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_reason_codes *out = NULL;
    const weida_mqtt_client_subscribe_op *op = live(env, argv[0], drop_client_subscribe_op);
    if (!op)
        return NULL;
    int rc = weida_mqtt_client_subscribe_op_wait(op, 0, &out);
    return outcome(env, rc, codes_value, out);
}

/* `clientUnsubscribe(c, filters) -> op` */
static napi_value client_unsubscribe(napi_env env, napi_callback_info info) {
    ARGS(2);
    uint32_t n = 0, got = 0;
    int rc = 0;
    weida_mqtt_client_unsubscribe_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c || !array_length(env, argv[1], &n, "expected an array of filters"))
        return NULL;
    char **filters = n ? calloc(n, sizeof *filters) : NULL;
    if (n && !filters) {
        napi_throw_error(env, NULL, "out of memory");
        return NULL;
    }
    for (; got < n; got++) {
        napi_value item;
        if (napi_get_element(env, argv[1], got, &item) != napi_ok) {
            throw_napi(env);
            break;
        }
        filters[got] = get_string(env, item);
        if (!filters[got])
            break;
    }
    if (got == n)
        rc = weida_mqtt_client_unsubscribe(c, (const char *const *)filters, n, &out);
    for (uint32_t i = 0; i < got; i++)
        free(filters[i]);
    free(filters);
    if (got != n)
        return NULL;
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_unsubscribe_op);
}

FD(client_unsubscribe_op_fd, client_unsubscribe_op)

static napi_value client_unsubscribe_op_wait(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_reason_codes *out = NULL;
    const weida_mqtt_client_unsubscribe_op *op = live(env, argv[0], drop_client_unsubscribe_op);
    if (!op)
        return NULL;
    int rc = weida_mqtt_client_unsubscribe_op_wait(op, 0, &out);
    return outcome(env, rc, codes_value, out);
}

static napi_value client_ping(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_client_ping_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_ping(c, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_ping_op);
}

FD(client_ping_op_fd, client_ping_op)
WAIT0(client_ping_op_wait, client_ping_op)

/* `clientDisconnectWith(c, reasonCode, sessionExpiryMs) -> op`: the expiry
 * negative for none. */
static napi_value client_disconnect_with(napi_env env, napi_callback_info info) {
    ARGS(3);
    int32_t reason = 0;
    int64_t expiry = -1;
    weida_mqtt_client_disconnect_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c || !get_i32(env, argv[1], &reason) || !get_i64(env, argv[2], &expiry))
        return NULL;
    int rc = weida_mqtt_client_disconnect_with(c, reason, expiry, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_disconnect_op);
}

FD(client_disconnect_op_fd, client_disconnect_op)
WAIT0(client_disconnect_op_wait, client_disconnect_op)

static napi_value client_reauthenticate(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_client_reauthenticate_op *out = NULL;
    const weida_mqtt_client *c = live(env, argv[0], drop_client);
    if (!c)
        return NULL;
    int rc = weida_mqtt_client_reauthenticate(c, &out);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_client_reauthenticate_op);
}

FD(client_reauthenticate_op_fd, client_reauthenticate_op)
WAIT0(client_reauthenticate_op_wait, client_reauthenticate_op)

/* events */

FD(events_fd, events)

/* `eventsNext(e) -> event | null | AGAIN`: null once the connection task
 * has finished and every event was taken. */
static napi_value events_next(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_event *out = NULL;
    const weida_mqtt_events *e = live(env, argv[0], drop_events);
    if (!e)
        return NULL;
    int rc = weida_mqtt_events_next(e, 0, &out);
    if (rc == -ABI_EAGAIN)
        return again(env);
    if (rc < 0)
        return throw_rc(env, rc);
    return out ? event_value(env, out) : js_null(env);
}

/* limits */

NEW0(limits_new, limits)
SET_U64(limits_set_receive_maximum, limits, receive_maximum, uint16_t, UINT16_MAX)
SET_U64(limits_set_maximum_packet_size, limits, maximum_packet_size, uint32_t, UINT32_MAX)
SET_U64(limits_set_topic_alias_maximum, limits, topic_alias_maximum, uint16_t, UINT16_MAX)
SET_U64(limits_set_max_subscription_identifiers, limits, max_subscription_identifiers, uint64_t,
        UINT64_MAX)
SET_U64(limits_set_max_user_properties, limits, max_user_properties, uint64_t, UINT64_MAX)
SET_U64(limits_set_incoming_queue, limits, incoming_queue, uint64_t, UINT64_MAX)
SET_U64(limits_set_incoming_queue_bytes, limits, incoming_queue_bytes, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_inflight, limits, max_inflight, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_inflight_bytes, limits, max_inflight_bytes, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_alias_bytes, limits, max_alias_bytes, uint64_t, UINT64_MAX)
SET_U64(limits_set_max_addresses, limits, max_addresses, uint64_t, UINT64_MAX)

/* messages */

/* `messageNew(topic, payload) -> handle` */
static napi_value message_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    const uint8_t *data = NULL;
    size_t len = 0;
    weida_mqtt_message *out = NULL;
    if (!get_bytes(env, argv[1], &data, &len))
        return NULL;
    char *topic = get_string(env, argv[0]);
    if (!topic)
        return NULL;
    int rc = weida_mqtt_message_new(topic, data, len, &out);
    free(topic);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_message);
}

SET_INT(message_set_qos, message, qos)
SET_FLAG(message_set_retain, message, retain)
SET_INT(message_set_payload_format, message, payload_format)
SET_I64(message_set_message_expiry_ms, message, message_expiry_ms)
SET_TEXT_OPT(message_set_content_type, message, content_type)
SET_TEXT_OPT(message_set_response_topic, message, response_topic)
BYTES_ARG(message_set_correlation_data, message, set_correlation_data)
PAIR_ARG(message_add_user_property, message, add_user_property)

/* the Will */

NEW0(will_new, will)
TEXT_ARG(will_set_topic, will, set_topic)
BYTES_ARG(will_set_payload, will, set_payload)
SET_INT(will_set_qos, will, qos)
SET_FLAG(will_set_retain, will, retain)
SET_I64(will_set_delay_ms, will, delay_ms)
SET_I64(will_set_message_expiry_ms, will, message_expiry_ms)
SET_TEXT_OPT(will_set_content_type, will, content_type)
SET_TEXT_OPT(will_set_response_topic, will, response_topic)
BYTES_ARG(will_set_correlation_data, will, set_correlation_data)

/* connect options */

static napi_value connect_options_new(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_connect_options *out = NULL;
    char *client_id = get_string(env, argv[0]);
    if (!client_id)
        return NULL;
    int rc = weida_mqtt_connect_options_new(client_id, &out);
    free(client_id);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_connect_options);
}

SET_FLAG(connect_options_set_clean_start, connect_options, clean_start)
SET_U64(connect_options_set_keep_alive_ms, connect_options, keep_alive_ms, uint64_t, UINT64_MAX)
SET_I64(connect_options_set_session_expiry_ms, connect_options, session_expiry_ms)
SET_FLAG(connect_options_set_request_response_information, connect_options,
         request_response_information)
SET_FLAG(connect_options_set_request_problem_information, connect_options,
         request_problem_information)
SET_TEXT_OPT(connect_options_set_user_name, connect_options, user_name)
BYTES_ARG(connect_options_set_password, connect_options, set_password)
SET_TEXT_OPT(connect_options_set_authentication_method, connect_options, authentication_method)
BYTES_ARG(connect_options_set_authentication_data, connect_options, set_authentication_data)
SET_HANDLE(connect_options_set_will, connect_options, will, will)
SET_HANDLE(connect_options_set_tls, connect_options, tls, tls_client)
PAIR_ARG(connect_options_add_user_property, connect_options, add_user_property)
SET_HANDLE(connect_options_set_limits, connect_options, limits, limits)
SET_U64(connect_options_set_connect_timeout_ms, connect_options, connect_timeout_ms, uint64_t,
        UINT64_MAX)
SET_I64(connect_options_set_ping_timeout_ms, connect_options, ping_timeout_ms)
SET_I64(connect_options_set_write_timeout_ms, connect_options, write_timeout_ms)
CALL0(connect_options_validate, connect_options, validate)

/* sessions */

/* `sessionNew(clientId, limits | null) -> handle` */
static napi_value session_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    void *limits = NULL;
    weida_mqtt_session *out = NULL;
    if (!optional(env, argv[1], drop_limits, &limits))
        return NULL;
    char *client_id = get_string(env, argv[0]);
    if (!client_id)
        return NULL;
    int rc = weida_mqtt_session_new(client_id, limits, &out);
    free(client_id);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_session);
}

STRING_OUT(session_client_id, session, client_id)
BOOL_OUT(session_is_empty, session, is_empty)
NUMBER_OUT(session_in_flight, session, in_flight)
NUMBER_OUT(session_awaiting_pubrel, session, awaiting_pubrel)
NUMBER_OUT(session_send_quota, session, send_quota)
NUMBER_OUT(session_receive_maximum, session, receive_maximum)
CALL0(session_clear, session, clear)

static napi_value session_subscriptions(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_subscriptions *out = NULL;
    const weida_mqtt_session *s = live(env, argv[0], drop_session);
    if (!s)
        return NULL;
    int rc = weida_mqtt_session_subscriptions(s, &out);
    return rc < 0 ? throw_rc(env, rc) : subscriptions_value(env, out);
}

/* subscriptions */

/* `subscriptionNew(filter, maximumQos) -> handle` */
static napi_value subscription_new(napi_env env, napi_callback_info info) {
    ARGS(2);
    int32_t qos = 0;
    weida_mqtt_subscription *out = NULL;
    if (!get_i32(env, argv[1], &qos))
        return NULL;
    char *filter = get_string(env, argv[0]);
    if (!filter)
        return NULL;
    int rc = weida_mqtt_subscription_new(filter, qos, &out);
    free(filter);
    return rc < 0 ? throw_rc(env, rc) : wrap(env, out, drop_subscription);
}

SET_FLAG(subscription_set_no_local, subscription, no_local)
SET_FLAG(subscription_set_retain_as_published, subscription, retain_as_published)
SET_INT(subscription_set_retain_handling, subscription, retain_handling)
BOOL_OUT(subscription_is_shared, subscription, is_shared)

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
    const weida_mqtt_tls_client *b = live(env, argv[0], drop_tls_client);
    if (!b || !get_bytes(env, argv[1], &chain, &chain_len) ||
        !get_bytes(env, argv[2], &key, &key_len))
        return NULL;
    int rc = weida_mqtt_tls_client_set_identity_pem(b, chain, chain_len, key, key_len);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* topics */

/* `checkTopicFilter(filter)`: throws the rule a filter breaks. */
static napi_value check_topic_filter(napi_env env, napi_callback_info info) {
    ARGS(1);
    char *filter = get_string(env, argv[0]);
    if (!filter)
        return NULL;
    int rc = weida_mqtt_check_topic_filter(filter);
    free(filter);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `checkTopicName(topic, allowEmpty)` */
static napi_value check_topic_name(napi_env env, napi_callback_info info) {
    ARGS(2);
    int allow_empty = 0;
    if (!get_flag(env, argv[1], &allow_empty))
        return NULL;
    char *topic = get_string(env, argv[0]);
    if (!topic)
        return NULL;
    int rc = weida_mqtt_check_topic_name(topic, allow_empty);
    free(topic);
    return rc < 0 ? throw_rc(env, rc) : js_undefined(env);
}

/* `matches(filter, topic) -> boolean` */
static napi_value matches(napi_env env, napi_callback_info info) {
    ARGS(2);
    char *filter = get_string(env, argv[0]);
    if (!filter)
        return NULL;
    char *topic = get_string(env, argv[1]);
    if (!topic) {
        free(filter);
        return NULL;
    }
    int rc = weida_mqtt_matches(filter, topic);
    free(filter);
    free(topic);
    return rc < 0 ? throw_rc(env, rc) : js_bool(env, rc == 1);
}

/* `splitShared(filter) -> { name, filter } | null` */
static napi_value split_shared(napi_env env, napi_callback_info info) {
    ARGS(1);
    weida_mqtt_shared *out = NULL;
    size_t name_len = 0, filter_len = 0;
    napi_value obj;
    char *filter = get_string(env, argv[0]);
    if (!filter)
        return NULL;
    int rc = weida_mqtt_split_shared(filter, &out);
    free(filter);
    if (rc < 0)
        return throw_rc(env, rc);
    if (rc == 0)
        return js_null(env);
    const char *name = weida_mqtt_shared_name(out, &name_len);
    const char *shared = weida_mqtt_shared_filter(out, &filter_len);
    bool ok = napi_create_object(env, &obj) == napi_ok &&
              set(env, obj, "name", js_string(env, name ? name : "", name ? name_len : 0)) &&
              set(env, obj, "filter", js_string(env, shared ? shared : "", shared ? filter_len : 0));
    weida_mqtt_shared_drop(out);
    return ok ? obj : throw_napi(env);
}

/* `CONSTANTS`: the constants of weida_mqtt.h by name (R7), frozen. */
static napi_value constants(napi_env env) {
    napi_value obj;
    if (napi_create_object(env, &obj) != napi_ok)
        return throw_napi(env);
#define CONSTANT(c) \
    if (!set(env, obj, "WEIDA_MQTT_" #c, js_int64(env, WEIDA_MQTT_##c))) \
        return NULL;
    CONSTANT(AUTH_CHALLENGE)
    CONSTANT(AUTH_FINISH)
    CONSTANT(ECONNECTION_REFUSED)
    CONSTANT(ESERVER_DISCONNECTED)
    CONSTANT(ECONNECTION_CLOSED)
    CONSTANT(EUNAVAILABLE)
    CONSTANT(EUNEXPECTED_PACKET)
    CONSTANT(EAUTHENTICATION_METHOD_MISMATCH)
    CONSTANT(EAUTHENTICATION_FAILED)
    CONSTANT(ESESSION_PRESENT_WITHOUT_STATE)
    CONSTANT(EQUOTA_EXHAUSTED)
    CONSTANT(ERECEIVE_MAXIMUM_EXCEEDED)
    CONSTANT(EINVALID_TOPIC)
    CONSTANT(EACKNOWLEDGEMENT_LENGTH_MISMATCH)
    CONSTANT(EPROTOCOL)
    CONSTANT(EENCODE)
    CONSTANT(ECONFIGURATION)
    CONSTANT(ETIMEOUT)
    CONSTANT(ENOT_CONNECTED)
    CONSTANT(EIO)
    CONSTANT(ERUNTIME)
    CONSTANT(EVENT_DISCONNECTED)
    CONSTANT(EVENT_DELIVERED)
    CONSTANT(EVENT_COMPLETED)
    CONSTANT(EVENT_ABANDONED)
    CONSTANT(EVENT_UNKNOWN)
    CONSTANT(DEFAULT_RECEIVE_MAXIMUM)
    CONSTANT(DEFAULT_TOPIC_ALIAS_MAXIMUM)
    CONSTANT(MAX_PACKET_SIZE)
    CONSTANT(MAX_TOPIC_BYTES)
    CONSTANT(MAX_KEEP_ALIVE_MS)
    CONSTANT(MAX_INTERVAL_MS)
    CONSTANT(MAX_TIMEOUT_MS)
    CONSTANT(EAGAIN)
    CONSTANT(EINTR)
    CONSTANT(EINVAL)
    CONSTANT(ECLOSED)
    CONSTANT(EPANIC)
    CONSTANT(POLLIN)
    CONSTANT(ORIGIN_RETAINED)
    CONSTANT(ORIGIN_LIVE)
    CONSTANT(ORIGIN_UNKNOWABLE)
    CONSTANT(TLS_VERIFY_PEER)
    CONSTANT(TLS_VERIFY_NONE)
    CONSTANT(QOS_AT_MOST_ONCE)
    CONSTANT(QOS_AT_LEAST_ONCE)
    CONSTANT(QOS_EXACTLY_ONCE)
    CONSTANT(RETAIN_HANDLING_SEND_AT_SUBSCRIBE)
    CONSTANT(RETAIN_HANDLING_SEND_IF_NEW)
    CONSTANT(RETAIN_HANDLING_DO_NOT_SEND)
    CONSTANT(PAYLOAD_FORMAT_UNSPECIFIED)
    CONSTANT(PAYLOAD_FORMAT_UTF8)
    CONSTANT(COMPLETION_SENT)
    CONSTANT(COMPLETION_ACKNOWLEDGED)
    CONSTANT(COMPLETION_REFUSED)
    CONSTANT(COMPLETION_COMPLETE)
    CONSTANT(RESUMPTION_RESUMED)
    CONSTANT(RESUMPTION_FRESH)
    CONSTANT(RESUMPTION_DISCARDED)
    CONSTANT(FEATURE_RETAIN)
    CONSTANT(FEATURE_QOS_0)
    CONSTANT(FEATURE_QOS_1)
    CONSTANT(FEATURE_QOS_2)
    CONSTANT(FEATURE_WILDCARD_SUBSCRIPTION)
    CONSTANT(FEATURE_SUBSCRIPTION_IDENTIFIER)
    CONSTANT(FEATURE_SHARED_SUBSCRIPTION)
    CONSTANT(FEATURE_TOPIC_ALIAS)
    CONSTANT(CONNECT_SUCCESS)
    CONSTANT(CONNECT_UNSPECIFIED_ERROR)
    CONSTANT(CONNECT_MALFORMED_PACKET)
    CONSTANT(CONNECT_PROTOCOL_ERROR)
    CONSTANT(CONNECT_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(CONNECT_UNSUPPORTED_PROTOCOL_VERSION)
    CONSTANT(CONNECT_CLIENT_IDENTIFIER_NOT_VALID)
    CONSTANT(CONNECT_BAD_USER_NAME_OR_PASSWORD)
    CONSTANT(CONNECT_NOT_AUTHORIZED)
    CONSTANT(CONNECT_SERVER_UNAVAILABLE)
    CONSTANT(CONNECT_SERVER_BUSY)
    CONSTANT(CONNECT_BANNED)
    CONSTANT(CONNECT_BAD_AUTHENTICATION_METHOD)
    CONSTANT(CONNECT_TOPIC_NAME_INVALID)
    CONSTANT(CONNECT_PACKET_TOO_LARGE)
    CONSTANT(CONNECT_QUOTA_EXCEEDED)
    CONSTANT(CONNECT_PAYLOAD_FORMAT_INVALID)
    CONSTANT(CONNECT_RETAIN_NOT_SUPPORTED)
    CONSTANT(CONNECT_QOS_NOT_SUPPORTED)
    CONSTANT(CONNECT_USE_ANOTHER_SERVER)
    CONSTANT(CONNECT_SERVER_MOVED)
    CONSTANT(CONNECT_CONNECTION_RATE_EXCEEDED)
    CONSTANT(PUBACK_SUCCESS)
    CONSTANT(PUBACK_NO_MATCHING_SUBSCRIBERS)
    CONSTANT(PUBACK_UNSPECIFIED_ERROR)
    CONSTANT(PUBACK_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(PUBACK_NOT_AUTHORIZED)
    CONSTANT(PUBACK_TOPIC_NAME_INVALID)
    CONSTANT(PUBACK_PACKET_IDENTIFIER_IN_USE)
    CONSTANT(PUBACK_QUOTA_EXCEEDED)
    CONSTANT(PUBACK_PAYLOAD_FORMAT_INVALID)
    CONSTANT(PUBREL_SUCCESS)
    CONSTANT(PUBREL_PACKET_IDENTIFIER_NOT_FOUND)
    CONSTANT(SUBACK_GRANTED_QOS_0)
    CONSTANT(SUBACK_GRANTED_QOS_1)
    CONSTANT(SUBACK_GRANTED_QOS_2)
    CONSTANT(SUBACK_UNSPECIFIED_ERROR)
    CONSTANT(SUBACK_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(SUBACK_NOT_AUTHORIZED)
    CONSTANT(SUBACK_TOPIC_FILTER_INVALID)
    CONSTANT(SUBACK_PACKET_IDENTIFIER_IN_USE)
    CONSTANT(SUBACK_QUOTA_EXCEEDED)
    CONSTANT(SUBACK_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED)
    CONSTANT(SUBACK_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED)
    CONSTANT(SUBACK_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED)
    CONSTANT(UNSUBACK_SUCCESS)
    CONSTANT(UNSUBACK_NO_SUBSCRIPTION_EXISTED)
    CONSTANT(UNSUBACK_UNSPECIFIED_ERROR)
    CONSTANT(UNSUBACK_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(UNSUBACK_NOT_AUTHORIZED)
    CONSTANT(UNSUBACK_TOPIC_FILTER_INVALID)
    CONSTANT(UNSUBACK_PACKET_IDENTIFIER_IN_USE)
    CONSTANT(DISCONNECT_NORMAL_DISCONNECTION)
    CONSTANT(DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE)
    CONSTANT(DISCONNECT_UNSPECIFIED_ERROR)
    CONSTANT(DISCONNECT_MALFORMED_PACKET)
    CONSTANT(DISCONNECT_PROTOCOL_ERROR)
    CONSTANT(DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR)
    CONSTANT(DISCONNECT_NOT_AUTHORIZED)
    CONSTANT(DISCONNECT_SERVER_BUSY)
    CONSTANT(DISCONNECT_SERVER_SHUTTING_DOWN)
    CONSTANT(DISCONNECT_KEEP_ALIVE_TIMEOUT)
    CONSTANT(DISCONNECT_SESSION_TAKEN_OVER)
    CONSTANT(DISCONNECT_TOPIC_FILTER_INVALID)
    CONSTANT(DISCONNECT_TOPIC_NAME_INVALID)
    CONSTANT(DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED)
    CONSTANT(DISCONNECT_TOPIC_ALIAS_INVALID)
    CONSTANT(DISCONNECT_PACKET_TOO_LARGE)
    CONSTANT(DISCONNECT_MESSAGE_RATE_TOO_HIGH)
    CONSTANT(DISCONNECT_QUOTA_EXCEEDED)
    CONSTANT(DISCONNECT_ADMINISTRATIVE_ACTION)
    CONSTANT(DISCONNECT_PAYLOAD_FORMAT_INVALID)
    CONSTANT(DISCONNECT_RETAIN_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_QOS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_USE_ANOTHER_SERVER)
    CONSTANT(DISCONNECT_SERVER_MOVED)
    CONSTANT(DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_CONNECTION_RATE_EXCEEDED)
    CONSTANT(DISCONNECT_MAXIMUM_CONNECT_TIME)
    CONSTANT(DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED)
    CONSTANT(DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED)
#undef CONSTANT
    if (napi_object_freeze(env, obj) != napi_ok)
        return throw_napi(env);
    return obj;
}

/* ---- the module ---- */

/* Loading the module calls nothing of libweida_mqtt: lib/native.js calls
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
        FN("contextOwned", context_owned),
        FN("authQueueNew", auth_queue_new),
        FN("authQueueFd", auth_queue_fd),
        FN("authQueueRecv", auth_queue_recv),
        FN("authRequestKind", auth_request_kind),
        FN("authRequestData", auth_request_data),
        FN("authRequestAnswer", auth_request_answer),
        FN("authRequestRefuse", auth_request_refuse),
        FN("clientConnectFull", client_connect_full),
        FN("clientConnectOpFd", client_connect_op_fd),
        FN("clientConnectOpWait", client_connect_op_wait),
        FN("clientServerLimits", client_server_limits),
        FN("clientSessionPresent", client_session_present),
        FN("clientClientId", client_client_id),
        FN("clientResponseInformation", client_response_information),
        FN("clientResponseTopic", client_response_topic),
        FN("clientIsEncrypted", client_is_encrypted),
        FN("clientKeepAliveUs", client_keep_alive_us),
        FN("clientResumption", client_resumption),
        FN("clientSession", client_session),
        FN("clientSubscriptions", client_subscriptions),
        FN("clientPublish", client_publish),
        FN("clientPublishOpFd", client_publish_op_fd),
        FN("clientPublishOpWait", client_publish_op_wait),
        FN("completionIsError", completion_is_error),
        FN("clientSubscribeWith", client_subscribe_with),
        FN("clientSubscribeOpFd", client_subscribe_op_fd),
        FN("clientSubscribeOpWait", client_subscribe_op_wait),
        FN("clientUnsubscribe", client_unsubscribe),
        FN("clientUnsubscribeOpFd", client_unsubscribe_op_fd),
        FN("clientUnsubscribeOpWait", client_unsubscribe_op_wait),
        FN("clientPing", client_ping),
        FN("clientPingOpFd", client_ping_op_fd),
        FN("clientPingOpWait", client_ping_op_wait),
        FN("clientDisconnectWith", client_disconnect_with),
        FN("clientDisconnectOpFd", client_disconnect_op_fd),
        FN("clientDisconnectOpWait", client_disconnect_op_wait),
        FN("clientReauthenticate", client_reauthenticate),
        FN("clientReauthenticateOpFd", client_reauthenticate_op_fd),
        FN("clientReauthenticateOpWait", client_reauthenticate_op_wait),
        FN("eventsFd", events_fd),
        FN("eventsNext", events_next),
        FN("limitsNew", limits_new),
        FN("limitsSetReceiveMaximum", limits_set_receive_maximum),
        FN("limitsSetMaximumPacketSize", limits_set_maximum_packet_size),
        FN("limitsSetTopicAliasMaximum", limits_set_topic_alias_maximum),
        FN("limitsSetMaxSubscriptionIdentifiers", limits_set_max_subscription_identifiers),
        FN("limitsSetMaxUserProperties", limits_set_max_user_properties),
        FN("limitsSetIncomingQueue", limits_set_incoming_queue),
        FN("limitsSetIncomingQueueBytes", limits_set_incoming_queue_bytes),
        FN("limitsSetMaxInflight", limits_set_max_inflight),
        FN("limitsSetMaxInflightBytes", limits_set_max_inflight_bytes),
        FN("limitsSetMaxAliasBytes", limits_set_max_alias_bytes),
        FN("limitsSetMaxAddresses", limits_set_max_addresses),
        FN("messageNew", message_new),
        FN("messageSetQos", message_set_qos),
        FN("messageSetRetain", message_set_retain),
        FN("messageSetPayloadFormat", message_set_payload_format),
        FN("messageSetMessageExpiryMs", message_set_message_expiry_ms),
        FN("messageSetContentType", message_set_content_type),
        FN("messageSetResponseTopic", message_set_response_topic),
        FN("messageSetCorrelationData", message_set_correlation_data),
        FN("messageAddUserProperty", message_add_user_property),
        FN("willNew", will_new),
        FN("willSetTopic", will_set_topic),
        FN("willSetPayload", will_set_payload),
        FN("willSetQos", will_set_qos),
        FN("willSetRetain", will_set_retain),
        FN("willSetDelayMs", will_set_delay_ms),
        FN("willSetMessageExpiryMs", will_set_message_expiry_ms),
        FN("willSetContentType", will_set_content_type),
        FN("willSetResponseTopic", will_set_response_topic),
        FN("willSetCorrelationData", will_set_correlation_data),
        FN("connectOptionsNew", connect_options_new),
        FN("connectOptionsSetCleanStart", connect_options_set_clean_start),
        FN("connectOptionsSetKeepAliveMs", connect_options_set_keep_alive_ms),
        FN("connectOptionsSetSessionExpiryMs", connect_options_set_session_expiry_ms),
        FN("connectOptionsSetRequestResponseInformation",
           connect_options_set_request_response_information),
        FN("connectOptionsSetRequestProblemInformation",
           connect_options_set_request_problem_information),
        FN("connectOptionsSetUserName", connect_options_set_user_name),
        FN("connectOptionsSetPassword", connect_options_set_password),
        FN("connectOptionsSetAuthenticationMethod", connect_options_set_authentication_method),
        FN("connectOptionsSetAuthenticationData", connect_options_set_authentication_data),
        FN("connectOptionsSetWill", connect_options_set_will),
        FN("connectOptionsSetTls", connect_options_set_tls),
        FN("connectOptionsAddUserProperty", connect_options_add_user_property),
        FN("connectOptionsSetLimits", connect_options_set_limits),
        FN("connectOptionsSetConnectTimeoutMs", connect_options_set_connect_timeout_ms),
        FN("connectOptionsSetPingTimeoutMs", connect_options_set_ping_timeout_ms),
        FN("connectOptionsSetWriteTimeoutMs", connect_options_set_write_timeout_ms),
        FN("connectOptionsValidate", connect_options_validate),
        FN("sessionNew", session_new),
        FN("sessionClientId", session_client_id),
        FN("sessionIsEmpty", session_is_empty),
        FN("sessionInFlight", session_in_flight),
        FN("sessionAwaitingPubrel", session_awaiting_pubrel),
        FN("sessionSendQuota", session_send_quota),
        FN("sessionReceiveMaximum", session_receive_maximum),
        FN("sessionClear", session_clear),
        FN("sessionSubscriptions", session_subscriptions),
        FN("subscriptionNew", subscription_new),
        FN("subscriptionSetNoLocal", subscription_set_no_local),
        FN("subscriptionSetRetainAsPublished", subscription_set_retain_as_published),
        FN("subscriptionSetRetainHandling", subscription_set_retain_handling),
        FN("subscriptionIsShared", subscription_is_shared),
        FN("tlsClientNew", tls_client_new),
        FN("tlsClientAddAnchorsPem", tls_client_add_anchors_pem),
        FN("tlsClientAddAnchorsPath", tls_client_add_anchors_path),
        FN("tlsClientSetIdentityPem", tls_client_set_identity_pem),
        FN("tlsClientSetServerName", tls_client_set_server_name),
        FN("tlsClientSetVerify", tls_client_set_verify),
        FN("checkTopicFilter", check_topic_filter),
        FN("checkTopicName", check_topic_name),
        FN("matches", matches),
        FN("splitShared", split_shared),
    };
    if (napi_define_properties(env, exports, sizeof props / sizeof props[0], props) != napi_ok)
        return throw_napi(env);
    return exports;
}
