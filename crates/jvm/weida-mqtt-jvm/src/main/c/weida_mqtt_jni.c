/*
 * weida_mqtt_jni.c: the JNI glue of weida-mqtt for the JVM and Android
 * (docs/libraries/mqtt-jvm.md). Every static native method of
 * net.doodleshnookie.weida.mqtt.Native is one function here, over one or a
 * few functions of weida_mqtt.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida_mqtt:
 * glue.h includes the loader stub weida_mqtt_dyn.h, and every weida_mqtt_
 * call goes through the table `load` fills from libweida_mqtt or
 * libweida_full.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_MQTT_EAGAIN is returned, not
 * thrown: a native returning a handle or an object returns 0 or null, one
 * returning nothing 0 (again) or 1 (done). Any other failure throws an
 * MqttException built from the thread-local record (docs/c/README.md R9),
 * read in the same native call that failed.
 *
 * A value the package only reads (a delivery, an event, the server's
 * limits, reason codes, a subscriptions snapshot, a text) is copied into a
 * Java object in the same call and dropped; the classes made here are named
 * in glue_init and kept for R8 by src/main/consumer-rules.pro. A value the
 * caller builds (a message, a subscription, a Will, TLS terms, limits,
 * connect options) is built by one call from its fields and dropped by the
 * Java layer through its kind once the call that needs it returned.
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first
 * (crates/jvm/shared/README.md, "A JNI library's C side").
 */
#include "glue.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define PENDING() ((*env)->ExceptionCheck(env))

/* What eventsNext answers when the connection task finished and every
 * event was taken (Taken.END). */
#define TAKEN_END (-2)

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass exception_class;
static jmethodID exception_init;
static jclass delivery_class;
static jmethodID delivery_init;
static jclass taken_class;
static jmethodID taken_init;
static jclass record_class;
static jmethodID record_init;
static jclass limits_class;
static jmethodID limits_init;

static jclass global_class(JNIEnv *env, const char *name) {
    jclass local = (*env)->FindClass(env, name);
    if (!local)
        return NULL;
    jclass global = (*env)->NewGlobalRef(env, local);
    (*env)->DeleteLocalRef(env, local);
    return global;
}

static bool constructor(JNIEnv *env, jclass *cls, jmethodID *init, const char *name,
                        const char *signature) {
    *cls = global_class(env, name);
    if (!*cls)
        return false;
    *init = (*env)->GetMethodID(env, *cls, "<init>", signature);
    return *init != NULL;
}

/* Runs in JNI_OnLoad, before `load` opened the library. GetMethodID
 * initializes each class it is asked about, so none of these classes may
 * need the library in its static initializer (Delivery and Taken keep their
 * constants in holder classes). */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    return string_class &&
           /* (int errno, String message, int reason, String condition, int osCode) */
           constructor(env, &exception_class, &exception_init,
                       "net/doodleshnookie/weida/mqtt/MqttException",
                       "(ILjava/lang/String;ILjava/lang/String;I)V") &&
           /* (String topic, byte[] payload, int qos, boolean retain, boolean dup,
            *  int packetId, int origin, int originAsPublished, int payloadFormat,
            *  long messageExpiryUs, String contentType, String responseTopic,
            *  byte[] correlationData, String[] userProperties,
            *  int[] subscriptionIds, boolean truncated) */
           constructor(env, &delivery_class, &delivery_init,
                       "net/doodleshnookie/weida/mqtt/Delivery",
                       "(Ljava/lang/String;[BIZZIIIIJLjava/lang/String;Ljava/lang/String;[B"
                       "[Ljava/lang/String;[IZ)V") &&
           /* (int kind, Delivery delivery, int packetId, int completionKind,
            *  int completionReason, String cause, MqttException error) */
           constructor(env, &taken_class, &taken_init, "net/doodleshnookie/weida/mqtt/Taken",
                       "(ILnet/doodleshnookie/weida/mqtt/Delivery;IIILjava/lang/String;"
                       "Lnet/doodleshnookie/weida/mqtt/MqttException;)V") &&
           /* (String filter, int maximumQos, boolean noLocal,
            *  boolean retainAsPublished, int retainHandling, long identifier,
            *  int granted) */
           constructor(env, &record_class, &record_init,
                       "net/doodleshnookie/weida/mqtt/SubscriptionRecord",
                       "(Ljava/lang/String;IZZIJI)V") &&
           /* (int maximumQos, boolean retainAvailable, int receiveMaximum,
            *  long maximumPacketSize, int topicAliasMaximum,
            *  boolean wildcardSubscriptionAvailable,
            *  boolean subscriptionIdentifiersAvailable,
            *  boolean sharedSubscriptionAvailable, long serverKeepAliveUs,
            *  long sessionExpiryIntervalUs, String assignedClientIdentifier,
            *  String responseInformation, String serverReference,
            *  String reasonString, long sendPacketCeiling) */
           constructor(env, &limits_class, &limits_init,
                       "net/doodleshnookie/weida/mqtt/ServerLimits",
                       "(IZIJIZZZJJLjava/lang/String;Ljava/lang/String;Ljava/lang/String;"
                       "Ljava/lang/String;J)V");
}

/* ---- errors ---- */

/* A new MqttException, or NULL with an exception pending. */
static jobject exception_new(JNIEnv *env, int code, int reason, jstring message,
                             jstring condition, int os_code) {
    return (*env)->NewObject(env, exception_class, exception_init, (jint)code, message,
                             (jint)reason, condition, (jint)os_code);
}

/* The record of the call that just failed is read only for the library's
 * own codes: the ABI's codes (EAGAIN to EPANIC) record nothing, and their
 * record would show an earlier failure of this thread. */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *condition = NULL;
    int reason = -1, os_code = 0;
    if (!message && record && code < ABI_EAGAIN) {
        message = weida_mqtt_last_error_message();
        condition = weida_mqtt_last_error_condition();
        reason = weida_mqtt_last_error_reason();
        os_code = weida_mqtt_last_error_os_code();
    }
    if (!message)
        message = weida_mqtt_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jcondition = cstring(env, condition);
    if (PENDING())
        return;
    jobject e = exception_new(env, code, reason, jmessage, jcondition, os_code);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- byte arrays in ---- */

/* Byte arrays held for one call into the library, which copies what it
 * keeps: a null array is none (NULL, R7), an empty one a non-NULL pointer of
 * length 0. Every length is read when the array is added, before any is
 * held; between held_take and held_release the glue calls no JNI function
 * (the library calls in between never block). */
#define HELD_MAX 2

struct held {
    int n;
    jbyteArray array[HELD_MAX];
    jsize len[HELD_MAX];
    void *critical[HELD_MAX];
    const uint8_t *data[HELD_MAX];
};

static const uint8_t EMPTY[1];

/* Adds `array` (null for none); its index in the held arrays. */
static int held_add(JNIEnv *env, struct held *h, jbyteArray array) {
    int i = h->n++;
    h->array[i] = array;
    h->len[i] = array ? (*env)->GetArrayLength(env, array) : 0;
    h->critical[i] = NULL;
    h->data[i] = NULL;
    return i;
}

static void held_release(JNIEnv *env, struct held *h) {
    for (int i = h->n - 1; i >= 0; i--) {
        if (h->critical[i]) {
            (*env)->ReleasePrimitiveArrayCritical(env, h->array[i], h->critical[i], JNI_ABORT);
            h->critical[i] = NULL;
        }
    }
}

/* Holds every added array; false with an exception pending, none held. */
static bool held_take(JNIEnv *env, struct held *h) {
    for (int i = 0; i < h->n; i++) {
        if (!h->array[i])
            continue;
        if (h->len[i] == 0) {
            h->data[i] = EMPTY;
            continue;
        }
        h->critical[i] = (*env)->GetPrimitiveArrayCritical(env, h->array[i], NULL);
        if (!h->critical[i]) {
            held_release(env, h);
            throw_oom(env);
            return false;
        }
        h->data[i] = (const uint8_t *)h->critical[i];
    }
    return true;
}

/* ---- values out ---- */

/* string_of of a text that may be NULL as the empty string. */
static jstring text_of(JNIEnv *env, const char *text, size_t len) {
    return string_of(env, text ? text : "", text ? len : 0);
}

/* Copies a delivery into a Delivery and drops it; NULL with an exception
 * pending. */
static jobject delivery_value(JNIEnv *env, weida_mqtt_delivery *d) {
    jobject result = NULL;
    jstring topic = NULL, content_type = NULL, response_topic = NULL;
    jbyteArray payload = NULL, correlation = NULL;
    jobjectArray properties = NULL;
    jintArray identifiers = NULL;
    size_t len = 0;

    const char *s = weida_mqtt_delivery_topic(d, &len);
    topic = text_of(env, s, len);
    if (PENDING())
        goto out;
    const uint8_t *b = weida_mqtt_delivery_payload(d, &len);
    payload = bytes_of(env, b, b ? len : 0);
    if (PENDING())
        goto out;
    uint16_t packet_id = 0;
    int has_packet_id = weida_mqtt_delivery_packet_id(d, &packet_id);
    jint packet = has_packet_id == 1 ? (jint)packet_id : -1;
    int format = 0;
    int has_format = weida_mqtt_delivery_payload_format(d, &format);
    jint payload_format = has_format == 1 ? (jint)format : -1;
    uint64_t expiry = 0;
    int has_expiry = weida_mqtt_delivery_message_expiry_us(d, &expiry);
    jlong expiry_us = has_expiry == 1 ? (jlong)expiry : -1;
    s = weida_mqtt_delivery_content_type(d, &len);
    content_type = string_of(env, s, len);
    if (PENDING())
        goto out;
    s = weida_mqtt_delivery_response_topic(d, &len);
    response_topic = string_of(env, s, len);
    if (PENDING())
        goto out;
    b = weida_mqtt_delivery_correlation_data(d, &len);
    if (b) {
        correlation = bytes_of(env, b, len);
        if (PENDING())
            goto out;
    }

    size_t count = weida_mqtt_delivery_user_property_count(d);
    properties = (*env)->NewObjectArray(env, (jsize)(2 * count), string_class, NULL);
    if (!properties) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < count; i++) {
        for (int half = 0; half < 2; half++) {
            const char *t = half ? weida_mqtt_delivery_user_property_value(d, i, &len)
                                 : weida_mqtt_delivery_user_property_key(d, i, &len);
            jstring item = text_of(env, t, len);
            if (!item)
                goto out;
            (*env)->SetObjectArrayElement(env, properties, (jsize)(2 * i + (size_t)half), item);
            (*env)->DeleteLocalRef(env, item);
        }
    }

    count = weida_mqtt_delivery_subscription_identifier_count(d);
    identifiers = (*env)->NewIntArray(env, (jsize)count);
    if (!identifiers) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < count; i++) {
        jint id = (jint)weida_mqtt_delivery_subscription_identifier(d, i);
        (*env)->SetIntArrayRegion(env, identifiers, (jsize)i, 1, &id);
    }

    result = (*env)->NewObject(
        env, delivery_class, delivery_init, topic, payload, (jint)weida_mqtt_delivery_qos(d),
        (jboolean)(weida_mqtt_delivery_retain(d) == 1), (jboolean)(weida_mqtt_delivery_dup(d) == 1),
        packet, (jint)weida_mqtt_delivery_origin(d, 0), (jint)weida_mqtt_delivery_origin(d, 1),
        payload_format, expiry_us, content_type, response_topic, correlation, properties,
        identifiers, (jboolean)(weida_mqtt_delivery_truncated(d) == 1));
out:
    weida_mqtt_delivery_drop(d);
    return result;
}

/* Copies an event into a Taken and drops it; NULL with an exception
 * pending. An event kind this package does not know goes to Java as it is
 * (Taken refuses it). */
static jobject event_value(JNIEnv *env, weida_mqtt_event *e) {
    jobject result = NULL, delivery = NULL, error = NULL;
    jstring cause = NULL;
    jint packet = -1, completion_kind = -1, completion_reason = -1;
    size_t len = 0;
    int kind = weida_mqtt_event_kind(e);
    if (kind == WEIDA_MQTT_EVENT_DELIVERED) {
        weida_mqtt_delivery *d = NULL;
        int rc = weida_mqtt_event_take_delivery(e, &d);
        if (!check(env, rc))
            goto out;
        delivery = delivery_value(env, d);
        if (!delivery)
            goto out;
    } else if (kind == WEIDA_MQTT_EVENT_COMPLETED || kind == WEIDA_MQTT_EVENT_ABANDONED) {
        uint16_t packet_id = 0;
        int has_packet_id = weida_mqtt_event_packet_id(e, &packet_id);
        packet = has_packet_id == 1 ? (jint)packet_id : -1;
        if (kind == WEIDA_MQTT_EVENT_COMPLETED) {
            int ck = -1, cr = -1;
            weida_mqtt_event_completion(e, &ck, &cr);
            completion_kind = ck;
            completion_reason = cr;
        } else {
            const char *m = weida_mqtt_event_error_message(e, &len);
            cause = text_of(env, m, len);
            if (!cause)
                goto out;
        }
    } else if (kind == WEIDA_MQTT_EVENT_DISCONNECTED) {
        /* The end: with the server's reason code where it sent DISCONNECT,
         * NotConnected for an orderly end. */
        int code = weida_mqtt_event_error_code(e);
        const char *m = weida_mqtt_event_error_message(e, &len);
        jstring message = text_of(env, m, len);
        if (!message)
            goto out;
        error = exception_new(env, code ? code : WEIDA_MQTT_ENOT_CONNECTED,
                              weida_mqtt_event_error_reason(e), message, NULL,
                              weida_mqtt_event_error_os_code(e));
        if (!error)
            goto out;
    }
    result = (*env)->NewObject(env, taken_class, taken_init, (jint)kind, delivery, packet,
                               completion_kind, completion_reason, cause, error);
out:
    weida_mqtt_event_drop(e);
    return result;
}

/* Copies reason codes into an int[] and drops them; NULL with an exception
 * pending. */
static jintArray codes_value(JNIEnv *env, weida_mqtt_reason_codes *c) {
    size_t n = weida_mqtt_reason_codes_len(c);
    jintArray out = (*env)->NewIntArray(env, (jsize)n);
    if (!out) {
        throw_oom(env);
    } else {
        for (size_t i = 0; i < n; i++) {
            jint code = (jint)weida_mqtt_reason_codes_at(c, i);
            (*env)->SetIntArrayRegion(env, out, (jsize)i, 1, &code);
        }
    }
    weida_mqtt_reason_codes_drop(c);
    return out;
}

/* Copies a subscriptions snapshot into a SubscriptionRecord[] and drops
 * it; NULL with an exception pending. */
static jobjectArray records_value(JNIEnv *env, weida_mqtt_subscriptions *s) {
    size_t n = weida_mqtt_subscriptions_len(s);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, record_class, NULL);
    if (!out) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        size_t len = 0;
        const char *f = weida_mqtt_subscriptions_filter(s, i, &len);
        jstring filter = text_of(env, f, len);
        if (!filter)
            goto fail;
        uint32_t identifier = 0;
        int has_identifier = weida_mqtt_subscriptions_identifier(s, i, &identifier);
        jlong id = has_identifier == 1 ? (jlong)identifier : -1;
        jobject record = (*env)->NewObject(
            env, record_class, record_init, filter, (jint)weida_mqtt_subscriptions_maximum_qos(s, i),
            (jboolean)(weida_mqtt_subscriptions_no_local(s, i) == 1),
            (jboolean)(weida_mqtt_subscriptions_retain_as_published(s, i) == 1),
            (jint)weida_mqtt_subscriptions_retain_handling(s, i), id,
            (jint)weida_mqtt_subscriptions_granted(s, i));
        (*env)->DeleteLocalRef(env, filter);
        if (!record)
            goto fail;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, record);
        (*env)->DeleteLocalRef(env, record);
    }
    goto out;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
out:
    weida_mqtt_subscriptions_drop(s);
    return out;
}

/* Copies what the server declared into a ServerLimits and drops it; NULL
 * with an exception pending. */
static jobject server_limits_value(JNIEnv *env, weida_mqtt_server_limits *s) {
    jobject result = NULL;
    jstring assigned = NULL, information = NULL, reference = NULL, reason = NULL;
    size_t len = 0;
    uint32_t packet_size = 0;
    int has_packet_size = weida_mqtt_server_limits_maximum_packet_size(s, &packet_size);
    jlong maximum_packet_size = has_packet_size == 1 ? (jlong)packet_size : -1;
    uint64_t keep_alive = 0;
    int has_keep_alive = weida_mqtt_server_limits_server_keep_alive_us(s, &keep_alive);
    jlong keep_alive_us = has_keep_alive == 1 ? (jlong)keep_alive : -1;
    uint64_t expiry = 0;
    int has_expiry = weida_mqtt_server_limits_session_expiry_interval_us(s, &expiry);
    jlong expiry_us = has_expiry == 1 ? (jlong)expiry : -1;
    const char *t = weida_mqtt_server_limits_assigned_client_identifier(s, &len);
    assigned = string_of(env, t, len);
    if (PENDING())
        goto out;
    t = weida_mqtt_server_limits_response_information(s, &len);
    information = string_of(env, t, len);
    if (PENDING())
        goto out;
    t = weida_mqtt_server_limits_server_reference(s, &len);
    reference = string_of(env, t, len);
    if (PENDING())
        goto out;
    t = weida_mqtt_server_limits_reason_string(s, &len);
    reason = string_of(env, t, len);
    if (PENDING())
        goto out;
    result = (*env)->NewObject(
        env, limits_class, limits_init, (jint)weida_mqtt_server_limits_maximum_qos(s),
        (jboolean)(weida_mqtt_server_limits_retain_available(s) == 1),
        (jint)weida_mqtt_server_limits_receive_maximum(s), maximum_packet_size,
        (jint)weida_mqtt_server_limits_topic_alias_maximum(s),
        (jboolean)(weida_mqtt_server_limits_wildcard_subscription_available(s) == 1),
        (jboolean)(weida_mqtt_server_limits_subscription_identifiers_available(s) == 1),
        (jboolean)(weida_mqtt_server_limits_shared_subscription_available(s) == 1), keep_alive_us,
        expiry_us, assigned, information, reference, reason,
        (jlong)weida_mqtt_server_limits_send_packet_ceiling(s));
out:
    weida_mqtt_server_limits_drop(s);
    return result;
}

/* ---- the library, its codes and constants --------------------------- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_mqtt_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_mqtt_strerror(code));
}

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

NATIVE(jobjectArray, constantNames)(ENV) {
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)CONSTANT_COUNT, string_class, NULL);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < CONSTANT_COUNT; i++) {
        jstring name = cstring(env, CONSTANTS[i].name);
        if (!name)
            return NULL;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, name);
        (*env)->DeleteLocalRef(env, name);
    }
    return out;
}

NATIVE(jlongArray, constantValues)(ENV) {
    jlong values[CONSTANT_COUNT];
    for (size_t i = 0; i < CONSTANT_COUNT; i++)
        values[i] = (jlong)CONSTANTS[i].value;
    jlongArray out = (*env)->NewLongArray(env, (jsize)CONSTANT_COUNT);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    (*env)->SetLongArrayRegion(env, out, 0, (jsize)CONSTANT_COUNT, values);
    return out;
}

/* ---- context --------------------------------------------------------- */

NATIVE(jlong, contextOwned)(ENV, jlong threads) {
    weida_mqtt_context *out = NULL;
    int rc = weida_mqtt_context_owned((uint64_t)threads, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* ---- the authentication queue ---------------------------------------- */

NATIVE(jlong, authQueueNew)(ENV, jlong bound_ms) {
    weida_mqtt_auth_queue *out = NULL;
    int rc = weida_mqtt_auth_queue_new((uint64_t)bound_ms, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The next request, 0 for again. */
NATIVE(jlong, authQueueRecv)(ENV, jlong q) {
    weida_mqtt_auth_request *out = NULL;
    int rc = weida_mqtt_auth_queue_recv(PTR(const weida_mqtt_auth_queue, q), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, authRequestKind)(ENV, jlong r) {
    return weida_mqtt_auth_request_kind(PTR(const weida_mqtt_auth_request, r));
}

/* The server's Authentication Data, null when it sent none. */
NATIVE(jbyteArray, authRequestData)(ENV, jlong r) {
    size_t len = 0;
    const uint8_t *data = weida_mqtt_auth_request_data(PTR(const weida_mqtt_auth_request, r), &len);
    return data ? bytes_of(env, data, len) : NULL;
}

NATIVE(void, authRequestAnswer)(ENV, jlong r, jbyteArray data) {
    struct held h = {0};
    int d = held_add(env, &h, data);
    if (!held_take(env, &h))
        return;
    int rc = weida_mqtt_auth_request_answer(PTR(const weida_mqtt_auth_request, r), h.data[d],
                                            (size_t)h.len[d]);
    held_release(env, &h);
    check(env, rc);
}

NATIVE(void, authRequestRefuse)(ENV, jlong r) {
    check(env, weida_mqtt_auth_request_refuse(PTR(const weida_mqtt_auth_request, r)));
}

/* ---- connecting ------------------------------------------------------ */

/* `session` and `queue` 0 for none. */
NATIVE(jlong, clientConnectFull)(ENV, jlong ctx, jstring address, jlong options, jlong session,
                                 jlong queue) {
    char *a;
    if (!utf8_of(env, address, &a))
        return 0;
    weida_mqtt_client_connect_op *out = NULL;
    int rc = weida_mqtt_client_connect_full(
        PTR(const weida_mqtt_context, ctx), a, PTR(const weida_mqtt_connect_options, options),
        PTR(const weida_mqtt_session, session), PTR(const weida_mqtt_auth_queue, queue), &out);
    free(a);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* 1 with the client in out[0] and the events in out[1], 0 for again. */
NATIVE(jint, clientConnectOpWait)(ENV, jlong op, jlongArray out) {
    weida_mqtt_client *client = NULL;
    weida_mqtt_events *events = NULL;
    int rc = weida_mqtt_client_connect_op_wait(PTR(const weida_mqtt_client_connect_op, op), 0,
                                               &client, &events);
    if (!settled(env, rc))
        return 0;
    jlong handles[2];
    handles[0] = HANDLE(client);
    handles[1] = HANDLE(events);
    (*env)->SetLongArrayRegion(env, out, 0, 2, handles);
    return 1;
}

/* ---- the client ------------------------------------------------------ */

NATIVE(jstring, clientClientId)(ENV, jlong c) {
    size_t len = 0;
    const char *s = weida_mqtt_client_client_id(PTR(const weida_mqtt_client, c), &len);
    return text_of(env, s, len);
}

NATIVE(jboolean, clientSessionPresent)(ENV, jlong c) {
    int rc = weida_mqtt_client_session_present(PTR(const weida_mqtt_client, c));
    return check(env, rc) && rc == 1;
}

NATIVE(jstring, clientResponseInformation)(ENV, jlong c) {
    size_t len = 0;
    const char *s = weida_mqtt_client_response_information(PTR(const weida_mqtt_client, c), &len);
    return string_of(env, s, len);
}

/* A Response Topic under the server's namespace, null where it offered
 * none. */
NATIVE(jstring, clientResponseTopic)(ENV, jlong c, jstring suffix) {
    char *s;
    if (!utf8_of(env, suffix, &s))
        return NULL;
    weida_mqtt_text *out = NULL;
    int rc = weida_mqtt_client_response_topic(PTR(const weida_mqtt_client, c), s, &out);
    free(s);
    if (!check(env, rc) || rc == 0)
        return NULL;
    size_t len = 0;
    const char *t = weida_mqtt_text_data(out, &len);
    jstring topic = text_of(env, t, len);
    weida_mqtt_text_drop(out);
    return topic;
}

NATIVE(jboolean, clientIsEncrypted)(ENV, jlong c) {
    int rc = weida_mqtt_client_is_encrypted(PTR(const weida_mqtt_client, c));
    return check(env, rc) && rc == 1;
}

/* The Keep Alive in force in microseconds, -1 when the mechanism is off. */
NATIVE(jlong, clientKeepAliveUs)(ENV, jlong c) {
    uint64_t us = 0;
    int rc = weida_mqtt_client_keep_alive_us(PTR(const weida_mqtt_client, c), &us);
    if (!check(env, rc) || rc != 1)
        return -1;
    return (jlong)us;
}

NATIVE(jint, clientResumption)(ENV, jlong c) {
    return weida_mqtt_client_resumption(PTR(const weida_mqtt_client, c));
}

NATIVE(jlong, clientSession)(ENV, jlong c) {
    weida_mqtt_session *out = NULL;
    int rc = weida_mqtt_client_session(PTR(const weida_mqtt_client, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jobjectArray, clientSubscriptions)(ENV, jlong c) {
    weida_mqtt_subscriptions *out = NULL;
    int rc = weida_mqtt_client_subscriptions(PTR(const weida_mqtt_client, c), &out);
    return check(env, rc) ? records_value(env, out) : NULL;
}

NATIVE(jobject, clientServerLimits)(ENV, jlong c) {
    weida_mqtt_server_limits *out = NULL;
    int rc = weida_mqtt_client_server_limits(PTR(const weida_mqtt_client, c), &out);
    return check(env, rc) ? server_limits_value(env, out) : NULL;
}

/* ---- operations ------------------------------------------------------ */

NATIVE(jlong, clientPublish)(ENV, jlong c, jlong message) {
    weida_mqtt_client_publish_op *out = NULL;
    int rc = weida_mqtt_client_publish(PTR(const weida_mqtt_client, c),
                                       PTR(const weida_mqtt_message, message), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* 1 with the completion's kind in out[0] and its reason code (-1 for none)
 * in out[1], 0 for again. */
NATIVE(jint, clientPublishOpWait)(ENV, jlong op, jintArray out) {
    int kind = 0, reason = -1;
    int rc = weida_mqtt_client_publish_op_wait(PTR(const weida_mqtt_client_publish_op, op), 0, &kind,
                                               &reason);
    if (!settled(env, rc))
        return 0;
    jint values[2];
    values[0] = kind;
    values[1] = reason;
    (*env)->SetIntArrayRegion(env, out, 0, 2, values);
    return 1;
}

NATIVE(jboolean, completionIsError)(ENV, jint reason) {
    return weida_mqtt_completion_is_error(reason) == 1;
}

/* `identifier` negative for none. */
NATIVE(jlong, clientSubscribeWith)(ENV, jlong c, jlongArray subscriptions, jlong identifier) {
    jsize n = (*env)->GetArrayLength(env, subscriptions);
    const weida_mqtt_subscription **list = NULL;
    if (n > 0) {
        list = calloc((size_t)n, sizeof *list);
        if (!list) {
            throw_oom(env);
            return 0;
        }
        jlong *handles = (*env)->GetLongArrayElements(env, subscriptions, NULL);
        if (!handles) {
            free((void *)list);
            return 0;
        }
        for (jsize i = 0; i < n; i++)
            list[i] = PTR(const weida_mqtt_subscription, handles[i]);
        (*env)->ReleaseLongArrayElements(env, subscriptions, handles, JNI_ABORT);
    }
    weida_mqtt_client_subscribe_op *out = NULL;
    int rc = weida_mqtt_client_subscribe_with(PTR(const weida_mqtt_client, c),
                                              (const weida_mqtt_subscription *const *)list,
                                              (size_t)n, (int64_t)identifier, &out);
    free((void *)list);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The granted codes, one per filter in order; null for again. */
NATIVE(jintArray, clientSubscribeOpWait)(ENV, jlong op) {
    weida_mqtt_reason_codes *out = NULL;
    int rc = weida_mqtt_client_subscribe_op_wait(PTR(const weida_mqtt_client_subscribe_op, op), 0,
                                                 &out);
    if (!settled(env, rc))
        return NULL;
    return codes_value(env, out);
}

NATIVE(jlong, clientUnsubscribe)(ENV, jlong c, jobjectArray filters) {
    char **list;
    jsize n;
    if (!utf8_array(env, filters, &list, &n))
        return 0;
    weida_mqtt_client_unsubscribe_op *out = NULL;
    int rc = weida_mqtt_client_unsubscribe(PTR(const weida_mqtt_client, c),
                                           (const char *const *)list, (size_t)n, &out);
    free_strings(list, n);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The codes, one per filter in order; null for again. */
NATIVE(jintArray, clientUnsubscribeOpWait)(ENV, jlong op) {
    weida_mqtt_reason_codes *out = NULL;
    int rc = weida_mqtt_client_unsubscribe_op_wait(PTR(const weida_mqtt_client_unsubscribe_op, op),
                                                   0, &out);
    if (!settled(env, rc))
        return NULL;
    return codes_value(env, out);
}

NATIVE(jlong, clientPing)(ENV, jlong c) {
    weida_mqtt_client_ping_op *out = NULL;
    int rc = weida_mqtt_client_ping(PTR(const weida_mqtt_client, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, clientPingOpWait)(ENV, jlong op) {
    int rc = weida_mqtt_client_ping_op_wait(PTR(const weida_mqtt_client_ping_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

/* `session_expiry_ms` negative for none. */
NATIVE(jlong, clientDisconnectWith)(ENV, jlong c, jint reason, jlong session_expiry_ms) {
    weida_mqtt_client_disconnect_op *out = NULL;
    int rc = weida_mqtt_client_disconnect_with(PTR(const weida_mqtt_client, c), reason,
                                               (int64_t)session_expiry_ms, &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, clientDisconnectOpWait)(ENV, jlong op) {
    int rc = weida_mqtt_client_disconnect_op_wait(PTR(const weida_mqtt_client_disconnect_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

NATIVE(jlong, clientReauthenticate)(ENV, jlong c) {
    weida_mqtt_client_reauthenticate_op *out = NULL;
    int rc = weida_mqtt_client_reauthenticate(PTR(const weida_mqtt_client, c), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, clientReauthenticateOpWait)(ENV, jlong op) {
    int rc = weida_mqtt_client_reauthenticate_op_wait(
        PTR(const weida_mqtt_client_reauthenticate_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

/* ---- events ---------------------------------------------------------- */

/* The next event as a Taken (kind TAKEN_END once the connection task
 * finished and every event was taken); null for again. */
NATIVE(jobject, eventsNext)(ENV, jlong e) {
    weida_mqtt_event *out = NULL;
    int rc = weida_mqtt_events_next(PTR(const weida_mqtt_events, e), 0, &out);
    if (!settled(env, rc))
        return NULL;
    if (!out)
        return (*env)->NewObject(env, taken_class, taken_init, (jint)TAKEN_END, (jobject)NULL,
                                 (jint)-1, (jint)-1, (jint)-1, (jstring)NULL, (jobject)NULL);
    return event_value(env, out);
}

/* ---- values a caller builds ------------------------------------------ */

/* The limits of `values`, in this order, each -1 for the library's
 * default: receive maximum, maximum packet size, topic alias maximum, max
 * subscription identifiers, max user properties, incoming queue, incoming
 * queue bytes, max in flight, max in-flight bytes, max alias bytes, max
 * addresses. */
NATIVE(jlong, limitsNew)(ENV, jlongArray values) {
    jlong v[11];
    (*env)->GetLongArrayRegion(env, values, 0, 11, v);
    if (PENDING())
        return 0;
    weida_mqtt_limits *l = NULL;
    int rc = weida_mqtt_limits_new(&l);
    if (!check(env, rc))
        return 0;
    if (v[0] >= 0)
        rc = weida_mqtt_limits_set_receive_maximum(l, (uint16_t)v[0]);
    if (rc >= 0 && v[1] >= 0)
        rc = weida_mqtt_limits_set_maximum_packet_size(l, (uint32_t)v[1]);
    if (rc >= 0 && v[2] >= 0)
        rc = weida_mqtt_limits_set_topic_alias_maximum(l, (uint16_t)v[2]);
    if (rc >= 0 && v[3] >= 0)
        rc = weida_mqtt_limits_set_max_subscription_identifiers(l, (uint64_t)v[3]);
    if (rc >= 0 && v[4] >= 0)
        rc = weida_mqtt_limits_set_max_user_properties(l, (uint64_t)v[4]);
    if (rc >= 0 && v[5] >= 0)
        rc = weida_mqtt_limits_set_incoming_queue(l, (uint64_t)v[5]);
    if (rc >= 0 && v[6] >= 0)
        rc = weida_mqtt_limits_set_incoming_queue_bytes(l, (uint64_t)v[6]);
    if (rc >= 0 && v[7] >= 0)
        rc = weida_mqtt_limits_set_max_inflight(l, (uint64_t)v[7]);
    if (rc >= 0 && v[8] >= 0)
        rc = weida_mqtt_limits_set_max_inflight_bytes(l, (uint64_t)v[8]);
    if (rc >= 0 && v[9] >= 0)
        rc = weida_mqtt_limits_set_max_alias_bytes(l, (uint64_t)v[9]);
    if (rc >= 0 && v[10] >= 0)
        rc = weida_mqtt_limits_set_max_addresses(l, (uint64_t)v[10]);
    if (!check(env, rc)) {
        weida_mqtt_limits_drop(l);
        return 0;
    }
    return HANDLE(l);
}

/* `expiry_ms` -1 for none; `content_type`, `response_topic` and
 * `correlation` null for none; `properties` the User Property pairs as
 * name, value, name, value. */
NATIVE(jlong, messageNew)(ENV, jstring topic, jbyteArray payload, jint qos, jboolean retain,
                          jboolean utf8, jlong expiry_ms, jstring content_type,
                          jstring response_topic, jbyteArray correlation,
                          jobjectArray properties) {
    char *t = NULL, *ct = NULL, *rt = NULL;
    char **props = NULL;
    jsize nprops = 0;
    weida_mqtt_message *m = NULL;
    struct held h = {0};
    jlong result = 0;
    if (!utf8_of(env, topic, &t) || !utf8_of(env, content_type, &ct) ||
        !utf8_of(env, response_topic, &rt) || !utf8_array(env, properties, &props, &nprops))
        goto out;
    int p = held_add(env, &h, payload);
    int cd = held_add(env, &h, correlation);
    if (!held_take(env, &h))
        goto out;
    int rc = weida_mqtt_message_new(t, h.data[p], (size_t)h.len[p], &m);
    if (rc >= 0)
        rc = weida_mqtt_message_set_qos(m, qos);
    if (rc >= 0)
        rc = weida_mqtt_message_set_retain(m, retain ? 1 : 0);
    if (rc >= 0 && utf8)
        rc = weida_mqtt_message_set_payload_format(m, WEIDA_MQTT_PAYLOAD_FORMAT_UTF8);
    if (rc >= 0)
        rc = weida_mqtt_message_set_message_expiry_ms(m, (int64_t)expiry_ms);
    if (rc >= 0)
        rc = weida_mqtt_message_set_content_type(m, ct);
    if (rc >= 0)
        rc = weida_mqtt_message_set_response_topic(m, rt);
    if (rc >= 0 && h.data[cd])
        rc = weida_mqtt_message_set_correlation_data(m, h.data[cd], (size_t)h.len[cd]);
    for (jsize i = 0; rc >= 0 && i + 1 < nprops; i += 2)
        rc = weida_mqtt_message_add_user_property(m, props[i], props[i + 1]);
    held_release(env, &h);
    if (check(env, rc))
        result = HANDLE(m);
    else if (m)
        weida_mqtt_message_drop(m);
out:
    free(t);
    free(ct);
    free(rt);
    free_strings(props, nprops);
    return result;
}

/* `delay_ms` and `expiry_ms` -1 for none; `content_type`, `response_topic`
 * and `correlation` null for none. */
NATIVE(jlong, willNew)(ENV, jstring topic, jbyteArray payload, jint qos, jboolean retain,
                       jlong delay_ms, jlong expiry_ms, jstring content_type,
                       jstring response_topic, jbyteArray correlation) {
    char *t = NULL, *ct = NULL, *rt = NULL;
    weida_mqtt_will *w = NULL;
    struct held h = {0};
    jlong result = 0;
    if (!utf8_of(env, topic, &t) || !utf8_of(env, content_type, &ct) ||
        !utf8_of(env, response_topic, &rt))
        goto out;
    int p = held_add(env, &h, payload);
    int cd = held_add(env, &h, correlation);
    if (!held_take(env, &h))
        goto out;
    int rc = weida_mqtt_will_new(&w);
    if (rc >= 0)
        rc = weida_mqtt_will_set_topic(w, t);
    if (rc >= 0)
        rc = weida_mqtt_will_set_payload(w, h.data[p], (size_t)h.len[p]);
    if (rc >= 0)
        rc = weida_mqtt_will_set_qos(w, qos);
    if (rc >= 0)
        rc = weida_mqtt_will_set_retain(w, retain ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_will_set_delay_ms(w, (int64_t)delay_ms);
    if (rc >= 0)
        rc = weida_mqtt_will_set_message_expiry_ms(w, (int64_t)expiry_ms);
    if (rc >= 0)
        rc = weida_mqtt_will_set_content_type(w, ct);
    if (rc >= 0)
        rc = weida_mqtt_will_set_response_topic(w, rt);
    if (rc >= 0 && h.data[cd])
        rc = weida_mqtt_will_set_correlation_data(w, h.data[cd], (size_t)h.len[cd]);
    held_release(env, &h);
    if (check(env, rc))
        result = HANDLE(w);
    else if (w)
        weida_mqtt_will_drop(w);
out:
    free(t);
    free(ct);
    free(rt);
    return result;
}

NATIVE(jlong, subscriptionNew)(ENV, jstring filter, jint qos, jboolean no_local,
                               jboolean retain_as_published, jint retain_handling) {
    char *f;
    if (!utf8_of(env, filter, &f))
        return 0;
    weida_mqtt_subscription *s = NULL;
    int rc = weida_mqtt_subscription_new(f, qos, &s);
    free(f);
    if (rc >= 0)
        rc = weida_mqtt_subscription_set_no_local(s, no_local ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_subscription_set_retain_as_published(s, retain_as_published ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_subscription_set_retain_handling(s, retain_handling);
    if (!check(env, rc)) {
        if (s)
            weida_mqtt_subscription_drop(s);
        return 0;
    }
    return HANDLE(s);
}

NATIVE(jboolean, subscriptionIsShared)(ENV, jlong s) {
    int rc = weida_mqtt_subscription_is_shared(PTR(const weida_mqtt_subscription, s));
    return check(env, rc) && rc == 1;
}

/* The anchors in order: anchor i is the file paths[i] where that is not
 * null, else the PEM bytes pems[i]. `chain` and `key` null for no identity,
 * `server_name` null for the host of the address. */
NATIVE(jlong, tlsClientNew)(ENV, jobjectArray pems, jobjectArray paths, jbyteArray chain,
                            jbyteArray key, jstring server_name, jboolean verify) {
    weida_mqtt_tls_client *b = NULL;
    int rc = weida_mqtt_tls_client_new(&b);
    if (!check(env, rc))
        return 0;
    jsize n = (*env)->GetArrayLength(env, paths);
    for (jsize i = 0; rc >= 0 && i < n; i++) {
        jstring path = (jstring)(*env)->GetObjectArrayElement(env, paths, i);
        if (PENDING())
            goto pending;
        if (path) {
            char *p;
            bool ok = utf8_of(env, path, &p);
            (*env)->DeleteLocalRef(env, path);
            if (!ok)
                goto pending;
            rc = weida_mqtt_tls_client_add_anchors_path(b, p);
            free(p);
            continue;
        }
        jbyteArray pem = (jbyteArray)(*env)->GetObjectArrayElement(env, pems, i);
        if (PENDING())
            goto pending;
        struct held h = {0};
        int k = held_add(env, &h, pem);
        if (!held_take(env, &h)) {
            (*env)->DeleteLocalRef(env, pem);
            goto pending;
        }
        rc = weida_mqtt_tls_client_add_anchors_pem(b, h.data[k], (size_t)h.len[k]);
        held_release(env, &h);
        (*env)->DeleteLocalRef(env, pem);
    }
    if (rc >= 0 && chain) {
        struct held h = {0};
        int c = held_add(env, &h, chain);
        int k = held_add(env, &h, key);
        if (!held_take(env, &h))
            goto pending;
        rc = weida_mqtt_tls_client_set_identity_pem(b, h.data[c], (size_t)h.len[c], h.data[k],
                                                    (size_t)h.len[k]);
        held_release(env, &h);
    }
    if (rc >= 0 && server_name) {
        char *s;
        if (!utf8_of(env, server_name, &s))
            goto pending;
        rc = weida_mqtt_tls_client_set_server_name(b, s);
        free(s);
    }
    if (rc >= 0)
        rc = weida_mqtt_tls_client_set_verify(b, verify ? WEIDA_MQTT_TLS_VERIFY_PEER
                                                        : WEIDA_MQTT_TLS_VERIFY_NONE);
    if (!check(env, rc)) {
        weida_mqtt_tls_client_drop(b);
        return 0;
    }
    return HANDLE(b);
pending:
    weida_mqtt_tls_client_drop(b);
    return 0;
}

/* `session_expiry_ms` and `ping_timeout_ms` -1 for none (sent as such);
 * `connect_timeout_ms` and `write_timeout_ms` -1 for the library's
 * default (not set); `user_name`, `password`, `method` and `data` null for
 * none; `will`, `tls` 0 for none; `properties` the User Property pairs as
 * name, value, name, value. */
NATIVE(jlong, connectOptionsNew)(ENV, jstring client_id, jboolean clean_start, jlong keep_alive_ms,
                                 jlong session_expiry_ms, jboolean request_response_information,
                                 jboolean request_problem_information, jstring user_name,
                                 jbyteArray password, jstring method, jbyteArray data,
                                 jobjectArray properties, jlong will, jlong tls, jlong limits,
                                 jlong connect_timeout_ms, jlong ping_timeout_ms,
                                 jlong write_timeout_ms) {
    char *id = NULL, *user = NULL, *m = NULL;
    char **props = NULL;
    jsize nprops = 0;
    weida_mqtt_connect_options *o = NULL;
    struct held h = {0};
    jlong result = 0;
    if (!utf8_of(env, client_id, &id) || !utf8_of(env, user_name, &user) ||
        !utf8_of(env, method, &m) || !utf8_array(env, properties, &props, &nprops))
        goto out;
    int pw = held_add(env, &h, password);
    int ad = held_add(env, &h, data);
    if (!held_take(env, &h))
        goto out;
    int rc = weida_mqtt_connect_options_new(id, &o);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_clean_start(o, clean_start ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_keep_alive_ms(o, (uint64_t)keep_alive_ms);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_session_expiry_ms(o, (int64_t)session_expiry_ms);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_request_response_information(
            o, request_response_information ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_request_problem_information(
            o, request_problem_information ? 1 : 0);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_user_name(o, user);
    if (rc >= 0 && h.data[pw])
        rc = weida_mqtt_connect_options_set_password(o, h.data[pw], (size_t)h.len[pw]);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_authentication_method(o, m);
    if (rc >= 0 && h.data[ad])
        rc = weida_mqtt_connect_options_set_authentication_data(o, h.data[ad], (size_t)h.len[ad]);
    for (jsize i = 0; rc >= 0 && i + 1 < nprops; i += 2)
        rc = weida_mqtt_connect_options_add_user_property(o, props[i], props[i + 1]);
    if (rc >= 0 && will)
        rc = weida_mqtt_connect_options_set_will(o, PTR(const weida_mqtt_will, will));
    if (rc >= 0 && tls)
        rc = weida_mqtt_connect_options_set_tls(o, PTR(const weida_mqtt_tls_client, tls));
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_limits(o, PTR(const weida_mqtt_limits, limits));
    if (rc >= 0 && connect_timeout_ms >= 0)
        rc = weida_mqtt_connect_options_set_connect_timeout_ms(o, (uint64_t)connect_timeout_ms);
    if (rc >= 0)
        rc = weida_mqtt_connect_options_set_ping_timeout_ms(o, (int64_t)ping_timeout_ms);
    if (rc >= 0 && write_timeout_ms >= 0)
        rc = weida_mqtt_connect_options_set_write_timeout_ms(o, (int64_t)write_timeout_ms);
    held_release(env, &h);
    if (check(env, rc))
        result = HANDLE(o);
    else if (o)
        weida_mqtt_connect_options_drop(o);
out:
    free(id);
    free(user);
    free(m);
    free_strings(props, nprops);
    return result;
}

NATIVE(void, connectOptionsValidate)(ENV, jlong o) {
    check(env, weida_mqtt_connect_options_validate(PTR(const weida_mqtt_connect_options, o)));
}

/* ---- sessions -------------------------------------------------------- */

NATIVE(jlong, sessionNew)(ENV, jstring client_id, jlong limits) {
    char *id;
    if (!utf8_of(env, client_id, &id))
        return 0;
    weida_mqtt_session *out = NULL;
    int rc = weida_mqtt_session_new(id, PTR(const weida_mqtt_limits, limits), &out);
    free(id);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jstring, sessionClientId)(ENV, jlong s) {
    size_t len = 0;
    const char *t = weida_mqtt_session_client_id(PTR(const weida_mqtt_session, s), &len);
    return text_of(env, t, len);
}

NATIVE(jboolean, sessionIsEmpty)(ENV, jlong s) {
    int rc = weida_mqtt_session_is_empty(PTR(const weida_mqtt_session, s));
    return check(env, rc) && rc == 1;
}

NATIVE(jlong, sessionInFlight)(ENV, jlong s) {
    return (jlong)weida_mqtt_session_in_flight(PTR(const weida_mqtt_session, s));
}

NATIVE(jlong, sessionAwaitingPubrel)(ENV, jlong s) {
    return (jlong)weida_mqtt_session_awaiting_pubrel(PTR(const weida_mqtt_session, s));
}

NATIVE(jint, sessionSendQuota)(ENV, jlong s) {
    return (jint)weida_mqtt_session_send_quota(PTR(const weida_mqtt_session, s));
}

NATIVE(jint, sessionReceiveMaximum)(ENV, jlong s) {
    return (jint)weida_mqtt_session_receive_maximum(PTR(const weida_mqtt_session, s));
}

NATIVE(void, sessionClear)(ENV, jlong s) {
    check(env, weida_mqtt_session_clear(PTR(const weida_mqtt_session, s)));
}

NATIVE(jobjectArray, sessionSubscriptions)(ENV, jlong s) {
    weida_mqtt_subscriptions *out = NULL;
    int rc = weida_mqtt_session_subscriptions(PTR(const weida_mqtt_session, s), &out);
    return check(env, rc) ? records_value(env, out) : NULL;
}

/* ---- topics ---------------------------------------------------------- */

NATIVE(void, checkTopicFilter)(ENV, jstring filter) {
    char *f;
    if (!utf8_of(env, filter, &f))
        return;
    int rc = weida_mqtt_check_topic_filter(f);
    free(f);
    check(env, rc);
}

NATIVE(void, checkTopicName)(ENV, jstring topic, jboolean allow_empty) {
    char *t;
    if (!utf8_of(env, topic, &t))
        return;
    int rc = weida_mqtt_check_topic_name(t, allow_empty ? 1 : 0);
    free(t);
    check(env, rc);
}

NATIVE(jboolean, matches)(ENV, jstring filter, jstring topic) {
    char *f;
    if (!utf8_of(env, filter, &f))
        return JNI_FALSE;
    char *t;
    if (!utf8_of(env, topic, &t)) {
        free(f);
        return JNI_FALSE;
    }
    int rc = weida_mqtt_matches(f, t);
    free(f);
    free(t);
    return check(env, rc) && rc == 1;
}

/* {ShareName, filter} of a Shared Subscription's filter, null for one that
 * is not shared. */
NATIVE(jobjectArray, splitShared)(ENV, jstring filter) {
    char *f;
    if (!utf8_of(env, filter, &f))
        return NULL;
    weida_mqtt_shared *out = NULL;
    int rc = weida_mqtt_split_shared(f, &out);
    free(f);
    if (!check(env, rc) || rc == 0)
        return NULL;
    jobjectArray parts = NULL;
    size_t len = 0;
    const char *name = weida_mqtt_shared_name(out, &len);
    jstring jname = text_of(env, name, len);
    if (!jname)
        goto out;
    const char *shared = weida_mqtt_shared_filter(out, &len);
    jstring jfilter = text_of(env, shared, len);
    if (!jfilter)
        goto out;
    parts = (*env)->NewObjectArray(env, 2, string_class, NULL);
    if (!parts) {
        throw_oom(env);
        goto out;
    }
    (*env)->SetObjectArrayElement(env, parts, 0, jname);
    (*env)->SetObjectArrayElement(env, parts, 1, jfilter);
out:
    weida_mqtt_shared_drop(out);
    return parts;
}
