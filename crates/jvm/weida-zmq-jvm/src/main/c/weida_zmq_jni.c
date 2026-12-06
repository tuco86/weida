/*
 * weida_zmq_jni.c: the JNI glue of weida-zmq for the JVM and Android
 * (docs/libraries/zmq-jvm.md). Every static native method of
 * net.doodleshnookie.weida.zmq.Native is one function here, over one or a
 * few functions of weida_zmq.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida_zmq:
 * glue.h includes the loader stub weida_zmq_dyn.h, and every weida_zmq_
 * call goes through the table `load` fills from libweida_zmq or
 * libweida_full.
 *
 * The eleven socket types and the ten halves of a split share their
 * shapes (an endpoint surface, a receive, three kinds of send,
 * subscriptions, a split, a device end), so a native of a shape takes the
 * port, the index of the type in PORTS below (Native.ports() hands the
 * Java side their names, so neither side numbers them by hand), and
 * switches over the types that have it.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_ZMQ_EAGAIN with no errno name is
 * "not ready" for a try or an op wait, which returns its "again" value
 * (zmq_settled); the library's own EAGAIN (an expired ZMQ_RCVTIMEO or
 * ZMQ_SNDTIMEO, a full queue under ZMQ_DONTWAIT, a monitor that dropped
 * events) carries the errno name "EAGAIN" and is thrown. For a plain call
 * (connect, subscribe, the start of a bind or a send, ...) the nameless
 * EAGAIN means an op in flight holds the socket (docs/c/zmq.md, "Sockets
 * and threads"), and it is thrown too: the Java layer calls again. Any
 * failure throws a ZmqException carrying the thread-local record of the
 * call that failed (R9), read in the same native call: every failure of
 * this library records, the ABI's own codes included.
 *
 * What a call hands out and the package only reads (a message, an
 * endpoint, a peer list, an event, routing keys, a ZAP request or reply) is
 * copied into Java values in the same call and dropped; the classes made
 * here are named in glue_init and kept for R8 by
 * src/main/consumer-rules.pro. Plain numbers cross as long[] (what a
 * publish reached, what a disconnect discarded, a device's counters).
 *
 * Every library call that writes through an out-pointer is a statement of
 * its own, and what it wrote is read after it: C leaves the order of an
 * argument list unspecified, and gcc on x86-64 reads such a value first
 * (crates/jvm/shared/README.md, "A JNI library's C side").
 */
#include "glue.h"

#include <stdlib.h>
#include <string.h>

#define PENDING() ((*env)->ExceptionCheck(env))

/* ---- the ports: the socket types and the halves, by shape ---- */

/* Every port, in the order of its index; Native.ports() names them. */
#define PORTS(X)                                                                                  \
    X(req_socket)                                                                                 \
    X(rep_socket)                                                                                 \
    X(dealer_socket)                                                                              \
    X(router_socket)                                                                              \
    X(pub_socket)                                                                                 \
    X(sub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xsub_socket)                                                                                \
    X(push_socket)                                                                                \
    X(pull_socket)                                                                                \
    X(pair_socket)                                                                                \
    X(dealer_send)                                                                                \
    X(dealer_recv)                                                                                \
    X(router_send)                                                                                \
    X(router_recv)                                                                                \
    X(pair_send)                                                                                  \
    X(pair_recv)                                                                                  \
    X(xpub_publish)                                                                               \
    X(xpub_recv)                                                                                  \
    X(xsub_send)                                                                                  \
    X(xsub_recv)

#define PORT_ENUM(t) PORT_##t,
enum port { PORTS(PORT_ENUM) PORT_COUNT };
#undef PORT_ENUM

/* The eleven socket types: the endpoint surface. */
#define SOCKETS(X)                                                                                \
    X(req_socket)                                                                                 \
    X(rep_socket)                                                                                 \
    X(dealer_socket)                                                                              \
    X(router_socket)                                                                              \
    X(pub_socket)                                                                                 \
    X(sub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xsub_socket)                                                                                \
    X(push_socket)                                                                                \
    X(pull_socket)                                                                                \
    X(pair_socket)

/* Those that receive: a descriptor (the kind tables') and a receive try. */
#define RECEIVERS(X)                                                                              \
    X(req_socket)                                                                                 \
    X(rep_socket)                                                                                 \
    X(dealer_socket)                                                                              \
    X(router_socket)                                                                              \
    X(sub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xsub_socket)                                                                                \
    X(pull_socket)                                                                                \
    X(pair_socket)                                                                                \
    X(dealer_recv)                                                                                \
    X(router_recv)                                                                                \
    X(pair_recv)                                                                                  \
    X(xpub_recv)                                                                                  \
    X(xsub_recv)

/* The send that waits for room rather than discarding: an op whose wait
 * yields nothing, and ZMQ_DONTWAIT's try. */
#define TRANSMITTERS(X)                                                                           \
    X(req_socket)                                                                                 \
    X(dealer_socket)                                                                              \
    X(push_socket)                                                                                \
    X(pair_socket)                                                                                \
    X(dealer_send)                                                                                \
    X(pair_send)

/* The send that drops and says so: an op whose wait writes WEIDA_ZMQ_SENT_*. */
#define REPORTERS(X)                                                                              \
    X(rep_socket)                                                                                 \
    X(router_socket)                                                                              \
    X(router_send)

/* ZMQ_DONTWAIT's form of a reporting send (not REP's). */
#define REPORTERS_NOW(X)                                                                          \
    X(router_socket)                                                                              \
    X(router_send)

/* The publish, which never waits for room: PUB's and XPUB's `publish`,
 * XSUB's `send`. */
#define PUBLISHERS(X)                                                                             \
    X(pub_socket, publish)                                                                        \
    X(xpub_socket, publish)                                                                       \
    X(xpub_publish, publish)                                                                      \
    X(xsub_socket, send)                                                                          \
    X(xsub_send, send)

#define SUBSCRIBERS(X)                                                                            \
    X(sub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xsub_socket)                                                                                \
    X(xpub_recv)                                                                                  \
    X(xsub_send)

/* The prefixes a SUB or XSUB holds. */
#define SUBSCRIPTION_LISTS(X)                                                                     \
    X(sub_socket)                                                                                 \
    X(xsub_socket)                                                                                \
    X(xsub_send)

/* A publisher's view of its subscribers. */
#define SUBSCRIBER_COUNTS(X)                                                                      \
    X(pub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xpub_publish)

/* ROUTER's routing table. */
#define ROUTING_TABLES(X)                                                                         \
    X(router_socket)                                                                              \
    X(router_send)                                                                                \
    X(router_recv)

/* XPUB's receive for a forwarding device, and its refusal. */
#define FORWARDERS(X)                                                                             \
    X(xpub_socket)                                                                                \
    X(xpub_recv)

/* The types whose two directions are independent, with their halves. */
#define SPLITTERS(X)                                                                              \
    X(dealer_socket, dealer_send, dealer_recv)                                                    \
    X(router_socket, router_send, router_recv)                                                    \
    X(pair_socket, pair_send, pair_recv)                                                          \
    X(xpub_socket, xpub_publish, xpub_recv)                                                       \
    X(xsub_socket, xsub_send, xsub_recv)

/* The device ends: every socket type but REQ and REP. */
#define DEVICES(X)                                                                                \
    X(dealer_socket)                                                                              \
    X(router_socket)                                                                              \
    X(pub_socket)                                                                                 \
    X(sub_socket)                                                                                 \
    X(xpub_socket)                                                                                \
    X(xsub_socket)                                                                                \
    X(push_socket)                                                                                \
    X(pull_socket)                                                                                \
    X(pair_socket)

/* A port that lacks what a native asks of it: a mistake of the Java layer,
 * which calls each native for the ports that have it only. */
static void no_such(JNIEnv *env, const char *what) {
    char message[96];
    strcpy(message, "this socket type has no ");
    strncat(message, what, sizeof message - strlen(message) - 1);
    throw_code(env, ABI_EINVAL, message);
}

/* ---- the classes the glue makes values of ---- */

static jclass string_class;
static jclass bytes_class;
static jclass exception_class;
static jmethodID exception_init;
static jclass peer_class;
static jmethodID peer_init;
static jclass event_class;
static jmethodID event_init;
static jclass key_class;
static jmethodID key_init;
static jclass request_class;
static jmethodID request_init;
static jclass reply_class;
static jmethodID reply_init;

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
 * need the library in its static initializer. */
bool glue_init(JNIEnv *env) {
    string_class = global_class(env, "java/lang/String");
    bytes_class = global_class(env, "[B");
    return string_class && bytes_class &&
           /* (int errno, String message, String zmqErrno) */
           constructor(env, &exception_class, &exception_init,
                       "net/doodleshnookie/weida/zmq/ZmqException",
                       "(ILjava/lang/String;Ljava/lang/String;)V") &&
           /* (long id, boolean connected, boolean announced, long attempts,
            *  String endpoint, byte[] identity, String userId, long uid,
            *  long gid, long pid) */
           constructor(env, &peer_class, &peer_init, "net/doodleshnookie/weida/zmq/Peer",
                       "(JZZJLjava/lang/String;[BLjava/lang/String;JJJ)V") &&
           /* (int id, String endpoint, String reason, long value) */
           constructor(env, &event_class, &event_init, "net/doodleshnookie/weida/zmq/MonitorEvent",
                       "(ILjava/lang/String;Ljava/lang/String;J)V") &&
           /* (byte[] key, boolean generated) */
           constructor(env, &key_class, &key_init, "net/doodleshnookie/weida/zmq/RoutingKey",
                       "([BZ)V") &&
           /* (byte[] requestId, String domain, String address, byte[] identity,
            *  String mechanism, byte[][] credentials, byte[] username,
            *  byte[] password, long uid, long gid, long pid) */
           constructor(env, &request_class, &request_init,
                       "net/doodleshnookie/weida/zmq/ZapRequest",
                       "([BLjava/lang/String;Ljava/lang/String;[BLjava/lang/String;[[B[B[BJJJ)V") &&
           /* (byte[] requestId, int status, String text, String userId,
            *  byte[] metadata, byte[][] frames) */
           constructor(env, &reply_class, &reply_init, "net/doodleshnookie/weida/zmq/ZapReply",
                       "([BILjava/lang/String;Ljava/lang/String;[B[[B)V");
}

/* ---- errors ---- */

/* Every failure of libweida_zmq records, the ABI's own codes included, so
 * the record is the failing call's: its text and libzmq's errno name of the
 * failure (NULL for a failure of the ABI's own, and for an EAGAIN that is
 * not the library's). */
void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *zmq_errno = NULL;
    if (!message && record) {
        message = weida_zmq_last_error_message();
        zmq_errno = weida_zmq_last_error_errno();
    }
    if (!message)
        message = weida_zmq_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if (PENDING())
        return;
    jstring jerrno = cstring(env, zmq_errno);
    if (PENDING())
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage, jerrno);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* What a try or an op wait returned: false and nothing thrown for
 * -WEIDA_ZMQ_EAGAIN with no errno name (not ready yet: the native returns
 * its "again" value); the library's own EAGAIN, which names its errno, and
 * every other failure are thrown. The shared `settled` takes every EAGAIN
 * for "not ready", which would wait on an expired ZMQ_RCVTIMEO for ever. */
static bool zmq_settled(JNIEnv *env, int rc) {
    if (rc == -WEIDA_ZMQ_EAGAIN && weida_zmq_last_error_errno() == NULL)
        return false;
    return check(env, rc);
}

/* ---- values in ---- */

/* A message handle of the frames `frames` (byte[][]), which the caller
 * drops; NULL with an exception pending. The library copies each frame. */
static weida_zmq_message *message_of(JNIEnv *env, jobjectArray frames) {
    weida_zmq_message *m = NULL;
    int rc = weida_zmq_message_new(&m);
    if (!check(env, rc))
        return NULL;
    jsize n = (*env)->GetArrayLength(env, frames);
    for (jsize i = 0; i < n; i++) {
        jbyteArray frame = (jbyteArray)(*env)->GetObjectArrayElement(env, frames, i);
        if (PENDING())
            goto fail;
        struct held h = {0};
        int f = held_add(env, &h, frame);
        if (!held_take(env, &h)) {
            (*env)->DeleteLocalRef(env, frame);
            goto fail;
        }
        rc = weida_zmq_message_add_frame(m, h.data[f], (size_t)h.len[f]);
        held_release(env, &h);
        (*env)->DeleteLocalRef(env, frame);
        if (!check(env, rc))
            goto fail;
    }
    return m;
fail:
    weida_zmq_message_drop(m);
    return NULL;
}

/* ---- values out ---- */

/* Copies a message into a byte[][] and drops it; NULL with an exception
 * pending. */
static jobjectArray frames_value(JNIEnv *env, weida_zmq_message *m) {
    size_t n = weida_zmq_message_len(m);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, bytes_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    for (size_t i = 0; i < n; i++) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_message_frame_data(m, i, &len);
        jbyteArray frame = bytes_of(env, data, data ? len : 0);
        if (!frame) {
            (*env)->DeleteLocalRef(env, out);
            out = NULL;
            goto done;
        }
        (*env)->SetObjectArrayElement(env, out, (jsize)i, frame);
        (*env)->DeleteLocalRef(env, frame);
    }
done:
    weida_zmq_message_drop(m);
    return out;
}

/* Copies a byte list into a byte[][] and drops it. */
static jobjectArray byte_list_value(JNIEnv *env, weida_zmq_byte_list *l) {
    size_t n = weida_zmq_byte_list_len(l);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, bytes_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    for (size_t i = 0; i < n; i++) {
        size_t len = 0;
        const uint8_t *data = weida_zmq_byte_list_at(l, i, &len);
        jbyteArray item = bytes_of(env, data, data ? len : 0);
        if (!item) {
            (*env)->DeleteLocalRef(env, out);
            out = NULL;
            goto done;
        }
        (*env)->SetObjectArrayElement(env, out, (jsize)i, item);
        (*env)->DeleteLocalRef(env, item);
    }
done:
    weida_zmq_byte_list_drop(l);
    return out;
}

/* The text of an endpoint, which is dropped. */
static jstring endpoint_value(JNIEnv *env, weida_zmq_endpoint *e) {
    size_t len = 0;
    const char *s = weida_zmq_endpoint_text(e, &len);
    jstring text = string_of(env, s ? s : "", s ? len : 0);
    weida_zmq_endpoint_drop(e);
    return text;
}

/* One peer as a Peer; the peer is the caller's to drop. NULL with an
 * exception pending. */
static jobject peer_value(JNIEnv *env, const weida_zmq_peer *p) {
    jobject result = NULL;
    jstring endpoint = NULL, user = NULL;
    jbyteArray identity = NULL;
    weida_zmq_endpoint *e = NULL;
    size_t len = 0;
    uint64_t id = weida_zmq_peer_id(p);
    int connected = weida_zmq_peer_connected(p);
    int announced = weida_zmq_peer_announced(p);
    uint64_t attempts = weida_zmq_peer_attempts(p);
    int rc = weida_zmq_peer_endpoint(p, &e);
    if (!check(env, rc))
        return NULL;
    if (rc == 1) {
        endpoint = endpoint_value(env, e);
        if (!endpoint)
            goto out;
    }
    const uint8_t *ident = weida_zmq_peer_identity(p, &len);
    if (ident) {
        identity = bytes_of(env, ident, len);
        if (!identity)
            goto out;
    }
    const char *u = weida_zmq_peer_user_id(p, &len);
    if (u) {
        user = string_of(env, u, len);
        if (!user)
            goto out;
    }
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    rc = weida_zmq_peer_credentials(p, &uid, &gid, &pid);
    if (!check(env, rc))
        goto out;
    jlong juid = -1, jgid = -1, jpid = -1;
    if (rc == 1) {
        juid = (jlong)uid;
        jgid = (jlong)gid;
        jpid = (jlong)pid;
    }
    result = (*env)->NewObject(env, peer_class, peer_init, (jlong)id, (jboolean)(connected == 1),
                               (jboolean)(announced == 1), (jlong)attempts, endpoint, identity, user,
                               juid, jgid, jpid);
out:
    if (endpoint)
        (*env)->DeleteLocalRef(env, endpoint);
    if (identity)
        (*env)->DeleteLocalRef(env, identity);
    if (user)
        (*env)->DeleteLocalRef(env, user);
    return result;
}

/* Copies a peer list into a Peer[] and drops it. */
static jobjectArray peers_value(JNIEnv *env, weida_zmq_peers *l) {
    size_t n = weida_zmq_peers_len(l);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, peer_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    for (size_t i = 0; i < n; i++) {
        weida_zmq_peer *p = NULL;
        int rc = weida_zmq_peers_at(l, i, &p);
        if (!check(env, rc))
            goto fail;
        jobject peer = peer_value(env, p);
        weida_zmq_peer_drop(p);
        if (!peer)
            goto fail;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, peer);
        (*env)->DeleteLocalRef(env, peer);
    }
    goto done;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
done:
    weida_zmq_peers_drop(l);
    return out;
}

/* Copies routing keys into a RoutingKey[] and drops them. */
static jobjectArray routing_keys_value(JNIEnv *env, weida_zmq_routing_keys *l) {
    size_t n = weida_zmq_routing_keys_len(l);
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)n, key_class, NULL);
    if (!out) {
        throw_oom(env);
        goto done;
    }
    for (size_t i = 0; i < n; i++) {
        weida_zmq_routing_key *k = NULL;
        int rc = weida_zmq_routing_keys_at(l, i, &k);
        if (!check(env, rc))
            goto fail;
        size_t len = 0;
        const uint8_t *data = weida_zmq_routing_key_data(k, &len);
        jbyteArray bytes = bytes_of(env, data, data ? len : 0);
        int generated = weida_zmq_routing_key_is_generated(k);
        weida_zmq_routing_key_drop(k);
        if (!bytes)
            goto fail;
        jobject key = (*env)->NewObject(env, key_class, key_init, bytes, (jboolean)(generated == 1));
        (*env)->DeleteLocalRef(env, bytes);
        if (!key)
            goto fail;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, key);
        (*env)->DeleteLocalRef(env, key);
    }
    goto done;
fail:
    (*env)->DeleteLocalRef(env, out);
    out = NULL;
done:
    weida_zmq_routing_keys_drop(l);
    return out;
}

/* Copies a monitor event into a MonitorEvent and drops it. */
static jobject event_value(JNIEnv *env, weida_zmq_monitor_event *e) {
    jobject result = NULL;
    jstring endpoint = NULL, reason = NULL;
    size_t endpoint_len = 0, reason_len = 0;
    uint16_t id = weida_zmq_monitor_event_id(e);
    uint32_t value = weida_zmq_monitor_event_value(e);
    const char *where = weida_zmq_monitor_event_endpoint(e, &endpoint_len);
    const char *why = weida_zmq_monitor_event_reason(e, &reason_len);
    endpoint = string_of(env, where ? where : "", where ? endpoint_len : 0);
    if (!endpoint)
        goto out;
    reason = string_of(env, why ? why : "", why ? reason_len : 0);
    if (!reason)
        goto out;
    result = (*env)->NewObject(env, event_class, event_init, (jint)id, endpoint, reason, (jlong)value);
out:
    if (endpoint)
        (*env)->DeleteLocalRef(env, endpoint);
    if (reason)
        (*env)->DeleteLocalRef(env, reason);
    weida_zmq_monitor_event_drop(e);
    return result;
}

/* A device's counters as a long[9]: libzmq's eight and `refused`. */
static jlongArray statistics_value(JNIEnv *env, const weida_zmq_proxy_statistics *s) {
    jlong values[9];
    values[0] = (jlong)s->frontend_in_messages;
    values[1] = (jlong)s->frontend_in_bytes;
    values[2] = (jlong)s->frontend_out_messages;
    values[3] = (jlong)s->frontend_out_bytes;
    values[4] = (jlong)s->backend_in_messages;
    values[5] = (jlong)s->backend_in_bytes;
    values[6] = (jlong)s->backend_out_messages;
    values[7] = (jlong)s->backend_out_bytes;
    values[8] = (jlong)s->refused;
    jlongArray out = (*env)->NewLongArray(env, 9);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    (*env)->SetLongArrayRegion(env, out, 0, 9, values);
    return out;
}

/* `n` numbers as a long[]. */
static jlongArray longs_value(JNIEnv *env, const jlong *values, jsize n) {
    jlongArray out = (*env)->NewLongArray(env, n);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    (*env)->SetLongArrayRegion(env, out, 0, n, values);
    return out;
}

/* Zeroes `n` bytes of a secret in a way the compiler keeps. */
static void wipe(void *p, size_t n) {
    volatile uint8_t *v = p;
    while (n--)
        *v++ = 0;
}

/* ---- the library, its codes and constants ---- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_zmq_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_zmq_strerror(code));
}

NATIVE(jstring, zapEndpoint)(ENV) {
    return cstring(env, weida_zmq_zap_endpoint());
}

NATIVE(jstring, steerCommand)(ENV, jint steer) {
    const char *word = weida_zmq_steer_command(steer);
    if (!word) {
        throw_code(env, ABI_EINVAL, "no such control command");
        return NULL;
    }
    return cstring(env, word);
}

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

/* The names of `count` entries as a String[]. */
static jobjectArray names_value(JNIEnv *env, const char *const *names, size_t count) {
    jobjectArray out = (*env)->NewObjectArray(env, (jsize)count, string_class, NULL);
    if (!out) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < count; i++) {
        jstring name = cstring(env, names[i]);
        if (!name)
            return NULL;
        (*env)->SetObjectArrayElement(env, out, (jsize)i, name);
        (*env)->DeleteLocalRef(env, name);
    }
    return out;
}

NATIVE(jobjectArray, constantNames)(ENV) {
    const char *names[CONSTANT_COUNT];
    for (size_t i = 0; i < CONSTANT_COUNT; i++)
        names[i] = CONSTANTS[i].name;
    return names_value(env, names, CONSTANT_COUNT);
}

NATIVE(jlongArray, constantValues)(ENV) {
    jlong values[CONSTANT_COUNT];
    for (size_t i = 0; i < CONSTANT_COUNT; i++)
        values[i] = (jlong)CONSTANTS[i].value;
    return longs_value(env, values, (jsize)CONSTANT_COUNT);
}

NATIVE(jobjectArray, ports)(ENV) {
#define PORT_NAME(t) #t,
    static const char *const names[PORT_COUNT] = {PORTS(PORT_NAME)};
#undef PORT_NAME
    return names_value(env, names, PORT_COUNT);
}

/* ---- the option table ---- */

NATIVE(jint, optionCount)(ENV) {
    return (jint)weida_zmq_option_count();
}

NATIVE(jstring, optionName)(ENV, jint index) {
    size_t len = 0;
    const char *s = weida_zmq_option_name((size_t)index, &len);
    return s ? string_of(env, s, len) : NULL;
}

NATIVE(jint, optionScope)(ENV, jint index) {
    int scope = weida_zmq_option_scope((size_t)index);
    return check(env, scope) ? scope : -1;
}

NATIVE(jboolean, optionHonoured)(ENV, jint index) {
    int honoured = weida_zmq_option_honoured((size_t)index);
    return check(env, honoured) && honoured == 1;
}

NATIVE(jstring, optionBinding)(ENV, jint index) {
    size_t len = 0;
    const char *s = weida_zmq_option_binding((size_t)index, &len);
    return s ? string_of(env, s, len) : NULL;
}

NATIVE(jint, optionRefusalKind)(ENV, jint index) {
    int kind = weida_zmq_option_refusal_kind((size_t)index);
    return check(env, kind) ? kind : -1;
}

NATIVE(jstring, optionRefusal)(ENV, jint index) {
    size_t len = 0;
    const char *s = weida_zmq_option_refusal((size_t)index, &len);
    return s ? string_of(env, s, len) : NULL;
}

/* ---- the context ---- */

/* Each value negative for the library's default; all three negative is
 * the default configuration. */
NATIVE(jlong, contextOwned)(ENV, jlong max_sockets, jlong worker_threads, jlong close_budget_ms) {
    weida_zmq_context_config *config = NULL;
    int rc = 0;
    if (max_sockets >= 0 || worker_threads >= 0 || close_budget_ms >= 0) {
        rc = weida_zmq_context_config_new(&config);
        if (rc >= 0 && max_sockets >= 0)
            rc = weida_zmq_context_config_set_max_sockets(config, (uint64_t)max_sockets);
        if (rc >= 0 && worker_threads >= 0)
            rc = weida_zmq_context_config_set_worker_threads(config, (uint64_t)worker_threads);
        if (rc >= 0 && close_budget_ms >= 0)
            rc = weida_zmq_context_config_set_close_budget_ms(config, (uint64_t)close_budget_ms);
    }
    weida_zmq_context *out = NULL;
    if (rc >= 0)
        rc = weida_zmq_context_owned(config, &out);
    bool ok = check(env, rc);
    weida_zmq_context_config_drop(config);
    return ok ? HANDLE(out) : 0;
}

NATIVE(jlong, contextClone)(ENV, jlong ctx) {
    weida_zmq_context *out = NULL;
    int rc = weida_zmq_context_clone(PTR(const weida_zmq_context, ctx), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, contextMaxSockets)(ENV, jlong ctx) {
    return (jlong)weida_zmq_context_max_sockets(PTR(const weida_zmq_context, ctx));
}

NATIVE(jlong, contextWorkerThreads)(ENV, jlong ctx) {
    return (jlong)weida_zmq_context_worker_threads(PTR(const weida_zmq_context, ctx));
}

NATIVE(jlong, contextCloseBudgetMs)(ENV, jlong ctx) {
    return (jlong)weida_zmq_context_close_budget_ms(PTR(const weida_zmq_context, ctx));
}

NATIVE(jlong, contextSocketCount)(ENV, jlong ctx) {
    return (jlong)weida_zmq_context_socket_count(PTR(const weida_zmq_context, ctx));
}

NATIVE(jboolean, contextIsTerminated)(ENV, jlong ctx) {
    return weida_zmq_context_is_terminated(PTR(const weida_zmq_context, ctx)) == 1;
}

/* Consumes `ctx` (R6): the caller passes a clone. */
NATIVE(jlong, contextShutdown)(ENV, jlong ctx) {
    weida_zmq_context_shutdown_op *out = NULL;
    int rc = weida_zmq_context_shutdown(PTR(weida_zmq_context, ctx), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The sockets still open, -1 for again. */
NATIVE(jlong, contextShutdownOpWait)(ENV, jlong op) {
    uint64_t outstanding = 0;
    int rc = weida_zmq_context_shutdown_op_wait(PTR(const weida_zmq_context_shutdown_op, op), 0,
                                                &outstanding);
    if (!zmq_settled(env, rc))
        return -1;
    return (jlong)outstanding;
}

/* ---- options ---- */

NATIVE(jlong, socketOptionsNew)(ENV) {
    weida_zmq_socket_options *out = NULL;
    int rc = weida_zmq_socket_options_new(&out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* An integer or boolean row by libzmq's name, in libzmq's units. */
NATIVE(void, socketOptionsSet)(ENV, jlong o, jstring name, jlong value) {
    char *n;
    if (!utf8_of(env, name, &n))
        return;
    int rc = weida_zmq_socket_options_set(PTR(const weida_zmq_socket_options, o), n, (int64_t)value);
    free(n);
    check(env, rc);
}

/* A byte row by libzmq's name; `value` null for none. */
NATIVE(void, socketOptionsSetBytes)(ENV, jlong o, jstring name, jbyteArray value) {
    char *n;
    if (!utf8_of(env, name, &n))
        return;
    struct held h = {0};
    int v = held_add(env, &h, value);
    if (!held_take(env, &h)) {
        free(n);
        return;
    }
    int rc = weida_zmq_socket_options_set_bytes(PTR(const weida_zmq_socket_options, o), n, h.data[v],
                                                (size_t)h.len[v]);
    held_release(env, &h);
    free(n);
    check(env, rc);
}

/* One of the library's own options, which libzmq does not have, by its
 * field name: a ceiling (a count), the subscription form (a
 * WEIDA_ZMQ_SUBSCRIPTION_FORM_* constant) or the binding of routing ids to
 * the ZAP user (0 or 1). */
NATIVE(void, socketOptionsSetOwn)(ENV, jlong o, jstring field, jlong value) {
    char *f;
    if (!utf8_of(env, field, &f))
        return;
    const weida_zmq_socket_options *options = PTR(const weida_zmq_socket_options, o);
    uint64_t count = (uint64_t)value;
    int rc = -ABI_EINVAL;
    if (strcmp(f, "maxMessageFrames") == 0)
        rc = weida_zmq_socket_options_set_max_message_frames(options, count);
    else if (strcmp(f, "maxSubscriptions") == 0)
        rc = weida_zmq_socket_options_set_max_subscriptions(options, count);
    else if (strcmp(f, "maxSubscriptionBytes") == 0)
        rc = weida_zmq_socket_options_set_max_subscription_bytes(options, count);
    else if (strcmp(f, "maxPeers") == 0)
        rc = weida_zmq_socket_options_set_max_peers(options, count);
    else if (strcmp(f, "maxResolvedAddresses") == 0)
        rc = weida_zmq_socket_options_set_max_resolved_addresses(options, count);
    else if (strcmp(f, "outgoingMaxBytes") == 0)
        rc = weida_zmq_socket_options_set_outgoing_max_bytes(options, count);
    else if (strcmp(f, "incomingMaxBytes") == 0)
        rc = weida_zmq_socket_options_set_incoming_max_bytes(options, count);
    else if (strcmp(f, "subscriptionForm") == 0)
        rc = weida_zmq_socket_options_set_subscription_form(options, (int)value);
    else if (strcmp(f, "routerBindIdentityToUser") == 0)
        rc = weida_zmq_socket_options_set_router_bind_identity_to_user(options, value ? 1 : 0);
    else {
        free(f);
        throw_code(env, ABI_EINVAL, "no such option of the library's own");
        return;
    }
    free(f);
    check(env, rc);
}

/* ---- the endpoint surface of the eleven sockets ---- */

NATIVE(jlong, socketNew)(ENV, jint port, jlong ctx, jlong options) {
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t: {                                                                              \
        weida_zmq_##t *s = NULL;                                                                  \
        rc = weida_zmq_##t##_new(PTR(const weida_zmq_context, ctx),                               \
                                 PTR(const weida_zmq_socket_options, options), &s);               \
        out = s;                                                                                  \
        break;                                                                                    \
    }
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "constructor");
        return 0;
    }
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The bind op; throws EAGAIN with no errno name while an op holds the
 * socket. */
NATIVE(jlong, socketBind)(ENV, jint port, jlong s, jstring endpoint) {
    char *e;
    if (!utf8_of(env, endpoint, &e))
        return 0;
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t: {                                                                              \
        weida_zmq_##t##_bind_op *op = NULL;                                                       \
        rc = weida_zmq_##t##_bind(PTR(const weida_zmq_##t, s), e, &op);                           \
        out = op;                                                                                 \
        break;                                                                                    \
    }
        SOCKETS(CASE)
#undef CASE
    default:
        free(e);
        no_such(env, "bind");
        return 0;
    }
    free(e);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The endpoint bound, null for again. */
NATIVE(jstring, socketBindOpWait)(ENV, jint port, jlong op) {
    weida_zmq_endpoint *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_bind_op_wait(PTR(const weida_zmq_##t##_bind_op, op), 0, &out);        \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "bind");
        return NULL;
    }
    if (!zmq_settled(env, rc))
        return NULL;
    return endpoint_value(env, out);
}

/* The plain calls of the endpoint surface taking an endpoint: connect and
 * unbind. */
#define ENDPOINT_CALL(java, f)                                                                    \
    NATIVE(void, java)(ENV, jint port, jlong s, jstring endpoint) {                               \
        char *e;                                                                                  \
        if (!utf8_of(env, endpoint, &e))                                                          \
            return;                                                                               \
        int rc = -ABI_EINVAL;                                                                    \
        switch (port) {                                                                           \
            SOCKETS(ENDPOINT_CASE_##f)                                                            \
        default:                                                                                  \
            free(e);                                                                              \
            no_such(env, #f);                                                                     \
            return;                                                                               \
        }                                                                                         \
        free(e);                                                                                  \
        check(env, rc);                                                                           \
    }
#define ENDPOINT_CASE_connect(t)                                                                  \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_connect(PTR(const weida_zmq_##t, s), e);                             \
        break;
#define ENDPOINT_CASE_unbind(t)                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_unbind(PTR(const weida_zmq_##t, s), e);                              \
        break;
ENDPOINT_CALL(socketConnect, connect)
ENDPOINT_CALL(socketUnbind, unbind)
#undef ENDPOINT_CALL
#undef ENDPOINT_CASE_connect
#undef ENDPOINT_CASE_unbind

/* {outgoing, incoming}: what the endpoint's queues held. */
NATIVE(jlongArray, socketDisconnect)(ENV, jint port, jlong s, jstring endpoint) {
    char *e;
    if (!utf8_of(env, endpoint, &e))
        return NULL;
    weida_zmq_discarded out = {0, 0};
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_disconnect(PTR(const weida_zmq_##t, s), e, &out);                    \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        free(e);
        no_such(env, "disconnect");
        return NULL;
    }
    free(e);
    if (!check(env, rc))
        return NULL;
    jlong values[2];
    values[0] = (jlong)out.outgoing;
    values[1] = (jlong)out.incoming;
    return longs_value(env, values, 2);
}

/* ZMQ_LAST_ENDPOINT, null when there has been none. */
NATIVE(jstring, socketLastEndpoint)(ENV, jint port, jlong s) {
    weida_zmq_endpoint *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_last_endpoint(PTR(const weida_zmq_##t, s), &out);                    \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "last endpoint");
        return NULL;
    }
    if (!check(env, rc) || rc == 0)
        return NULL;
    return endpoint_value(env, out);
}

NATIVE(jlong, socketPeerCount)(ENV, jint port, jlong s) {
    uint64_t out = 0;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_peer_count(PTR(const weida_zmq_##t, s), &out);                       \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "peer count");
        return 0;
    }
    if (!check(env, rc))
        return 0;
    return (jlong)out;
}

NATIVE(jobjectArray, socketConnections)(ENV, jint port, jlong s) {
    weida_zmq_peers *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_connections(PTR(const weida_zmq_##t, s), &out);                      \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "connections");
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    return peers_value(env, out);
}

NATIVE(jlong, socketMonitor)(ENV, jint port, jlong s, jint events) {
    weida_zmq_monitor *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_monitor(PTR(const weida_zmq_##t, s), (uint16_t)events, &out);       \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "monitor");
        return 0;
    }
    return check(env, rc) ? HANDLE(out) : 0;
}

/* zmq_close: takes no lock, ends what is in flight with ENOTSOCK. */
NATIVE(void, socketClose)(ENV, jint port, jlong s) {
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_close(PTR(const weida_zmq_##t, s));                                  \
        break;
        SOCKETS(CASE)
#undef CASE
    default:
        no_such(env, "close");
        return;
    }
    check(env, rc);
}

/* The device ends of up to four sockets (0 for none, a 0 end then): every
 * end made or none, so that a socket held by an op in flight (EAGAIN, thrown)
 * leaves nothing behind for the call to be repeated. */
NATIVE(jlongArray, socketAsDevices)(ENV, jintArray ports, jlongArray sockets) {
    jint p[4];
    jlong s[4];
    jlong d[4] = {0, 0, 0, 0};
    jsize n = (*env)->GetArrayLength(env, sockets);
    if (n > 4 || (*env)->GetArrayLength(env, ports) != n) {
        throw_code(env, ABI_EINVAL, "a device has at most four ends");
        return NULL;
    }
    (*env)->GetIntArrayRegion(env, ports, 0, n, p);
    (*env)->GetLongArrayRegion(env, sockets, 0, n, s);
    if (PENDING())
        return NULL;
    int rc = 0;
    bool known = true;
    for (jsize i = 0; i < n && rc >= 0 && known; i++) {
        if (!s[i])
            continue;
        weida_zmq_device *device = NULL;
        switch (p[i]) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_as_device(PTR(const weida_zmq_##t, s[i]), &device);                  \
        break;
            DEVICES(CASE)
#undef CASE
        default:
            known = false;
            break;
        }
        if (known && rc >= 0)
            d[i] = HANDLE(device);
    }
    if (!known || rc < 0) {
        if (known)
            check(env, rc);
        else
            no_such(env, "device end");
        for (jsize i = 0; i < n; i++)
            weida_zmq_device_drop(PTR(weida_zmq_device, d[i]));
        return NULL;
    }
    jlongArray out = longs_value(env, d, n);
    if (!out) {
        for (jsize i = 0; i < n; i++)
            weida_zmq_device_drop(PTR(weida_zmq_device, d[i]));
    }
    return out;
}

/* ---- the shapes of the sockets and the halves ---- */

/* The next message as byte[][], null for again. */
NATIVE(jobjectArray, portRecv)(ENV, jint port, jlong s) {
    weida_zmq_message *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_recv(PTR(const weida_zmq_##t, s), 0, &out);                          \
        break;
        RECEIVERS(CASE)
#undef CASE
    default:
        no_such(env, "receive");
        return NULL;
    }
    if (!zmq_settled(env, rc))
        return NULL;
    return frames_value(env, out);
}

/* XPUB's receive for a forwarding device, null for again. */
NATIVE(jobjectArray, portRecvForwarded)(ENV, jint port, jlong s) {
    weida_zmq_message *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_recv_forwarded(PTR(const weida_zmq_##t, s), 0, &out);                \
        break;
        FORWARDERS(CASE)
#undef CASE
    default:
        no_such(env, "forwarded receive");
        return NULL;
    }
    if (!zmq_settled(env, rc))
        return NULL;
    return frames_value(env, out);
}

/* The send op of a transmitting or a reporting port. */
NATIVE(jlong, portSend)(ENV, jint port, jlong s, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return 0;
    void *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t: {                                                                              \
        weida_zmq_##t##_send_op *op = NULL;                                                       \
        rc = weida_zmq_##t##_send(PTR(const weida_zmq_##t, s), m, &op);                           \
        out = op;                                                                                 \
        break;                                                                                    \
    }
        TRANSMITTERS(CASE)
        REPORTERS(CASE)
#undef CASE
    default:
        weida_zmq_message_drop(m);
        no_such(env, "send");
        return 0;
    }
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    return ok ? HANDLE(out) : 0;
}

/* -1 for again; else 0 for a transmitting port, the WEIDA_ZMQ_SENT_*
 * constant for a reporting one. */
NATIVE(jint, portSendOpWait)(ENV, jint port, jlong op) {
    int sent = WEIDA_ZMQ_SENT_QUEUED;
    int rc = -ABI_EINVAL;
    switch (port) {
#define TRANSMIT(t)                                                                               \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_send_op_wait(PTR(const weida_zmq_##t##_send_op, op), 0);              \
        break;
#define REPORT(t)                                                                                 \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_send_op_wait(PTR(const weida_zmq_##t##_send_op, op), 0, &sent);       \
        break;
        TRANSMITTERS(TRANSMIT)
        REPORTERS(REPORT)
#undef TRANSMIT
#undef REPORT
    default:
        no_such(env, "send");
        return -1;
    }
    if (!zmq_settled(env, rc))
        return -1;
    return sent;
}

/* ZMQ_DONTWAIT's send: 0 for a transmitting port, the WEIDA_ZMQ_SENT_*
 * constant for a reporting one. */
NATIVE(jint, portTrySend)(ENV, jint port, jlong s, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return -1;
    int sent = WEIDA_ZMQ_SENT_QUEUED;
    int rc = -ABI_EINVAL;
    switch (port) {
#define TRANSMIT(t)                                                                               \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_try_send(PTR(const weida_zmq_##t, s), m);                            \
        break;
#define REPORT(t)                                                                                 \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_try_send(PTR(const weida_zmq_##t, s), m, &sent);                     \
        break;
        TRANSMITTERS(TRANSMIT)
        REPORTERS_NOW(REPORT)
#undef TRANSMIT
#undef REPORT
    default:
        weida_zmq_message_drop(m);
        no_such(env, "send without waiting");
        return -1;
    }
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    return ok ? sent : -1;
}

/* {delivered, dropped, unmatched}. */
NATIVE(jlongArray, portPublish)(ENV, jint port, jlong s, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return NULL;
    weida_zmq_published out = {0, 0, 0};
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t, f)                                                                                \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_##f(PTR(const weida_zmq_##t, s), m, &out);                           \
        break;
        PUBLISHERS(CASE)
#undef CASE
    default:
        weida_zmq_message_drop(m);
        no_such(env, "publish");
        return NULL;
    }
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    if (!ok)
        return NULL;
    jlong values[3];
    values[0] = (jlong)out.delivered;
    values[1] = (jlong)out.dropped;
    values[2] = (jlong)out.unmatched;
    return longs_value(env, values, 3);
}

/* A subscription change: `cancel` false subscribes, true unsubscribes. */
NATIVE(void, portSubscribe)(ENV, jint port, jlong s, jbyteArray prefix, jboolean cancel) {
    struct held h = {0};
    int p = held_add(env, &h, prefix);
    if (!held_take(env, &h))
        return;
    const uint8_t *data = h.data[p];
    size_t len = (size_t)h.len[p];
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = cancel ? weida_zmq_##t##_unsubscribe(PTR(const weida_zmq_##t, s), data, len)         \
                    : weida_zmq_##t##_subscribe(PTR(const weida_zmq_##t, s), data, len);          \
        break;
        SUBSCRIBERS(CASE)
#undef CASE
    default:
        held_release(env, &h);
        no_such(env, "subscriptions");
        return;
    }
    held_release(env, &h);
    check(env, rc);
}

NATIVE(jobjectArray, portSubscriptions)(ENV, jint port, jlong s) {
    weida_zmq_byte_list *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_subscriptions(PTR(const weida_zmq_##t, s), &out);                    \
        break;
        SUBSCRIPTION_LISTS(CASE)
#undef CASE
    default:
        no_such(env, "subscription list");
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    return byte_list_value(env, out);
}

NATIVE(jlong, portSubscriberCount)(ENV, jint port, jlong s) {
    uint64_t out = 0;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_subscriber_count(PTR(const weida_zmq_##t, s), &out);                 \
        break;
        SUBSCRIBER_COUNTS(CASE)
#undef CASE
    default:
        no_such(env, "subscriber count");
        return 0;
    }
    if (!check(env, rc))
        return 0;
    return (jlong)out;
}

NATIVE(jboolean, portAnybodyWants)(ENV, jint port, jlong s, jbyteArray topic) {
    struct held h = {0};
    int t = held_add(env, &h, topic);
    if (!held_take(env, &h))
        return JNI_FALSE;
    const uint8_t *data = h.data[t];
    size_t len = (size_t)h.len[t];
    int wants = 0;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_anybody_wants(PTR(const weida_zmq_##t, s), data, len, &wants);       \
        break;
        SUBSCRIBER_COUNTS(CASE)
#undef CASE
    default:
        held_release(env, &h);
        no_such(env, "subscriber count");
        return JNI_FALSE;
    }
    held_release(env, &h);
    if (!check(env, rc))
        return JNI_FALSE;
    return wants == 1;
}

NATIVE(jobjectArray, portRoutingKeys)(ENV, jint port, jlong s) {
    weida_zmq_routing_keys *out = NULL;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_peers(PTR(const weida_zmq_##t, s), &out);                            \
        break;
        ROUTING_TABLES(CASE)
#undef CASE
    default:
        no_such(env, "routing table");
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    return routing_keys_value(env, out);
}

NATIVE(void, portRefuse)(ENV, jint port, jlong s, jstring reason) {
    char *r;
    if (!utf8_of(env, reason, &r))
        return;
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t)                                                                                   \
    case PORT_##t:                                                                                \
        rc = weida_zmq_##t##_refuse(PTR(const weida_zmq_##t, s), r);                              \
        break;
        FORWARDERS(CASE)
#undef CASE
    default:
        free(r);
        no_such(env, "refusal");
        return;
    }
    free(r);
    check(env, rc);
}

/* {sending half, receiving half}. Consumes `s` (R6) on every path, and
 * waits for an op in flight on it to end first. */
NATIVE(jlongArray, portSplit)(ENV, jint port, jlong s) {
    jlong halves[2] = {0, 0};
    jlongArray out = (*env)->NewLongArray(env, 2);
    int rc = -ABI_EINVAL;
    switch (port) {
#define CASE(t, a, b)                                                                             \
    case PORT_##t: {                                                                              \
        weida_zmq_##a *first = NULL;                                                              \
        weida_zmq_##b *second = NULL;                                                             \
        if (!out) {                                                                               \
            weida_zmq_##t##_drop(PTR(weida_zmq_##t, s));                                          \
            throw_oom(env);                                                                       \
            return NULL;                                                                          \
        }                                                                                         \
        rc = weida_zmq_##t##_split(PTR(weida_zmq_##t, s), &first, &second);                       \
        halves[0] = HANDLE(first);                                                                \
        halves[1] = HANDLE(second);                                                               \
        break;                                                                                    \
    }
        SPLITTERS(CASE)
#undef CASE
    default:
        no_such(env, "split");
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    (*env)->SetLongArrayRegion(env, out, 0, 2, halves);
    return out;
}

/* A flag written to an int: REQ's awaiting reply, REP's owing one, PAIR's
 * peer. */
#define FLAG(java, t, f)                                                                          \
    NATIVE(jboolean, java)(ENV, jlong s) {                                                        \
        int flag = 0;                                                                             \
        int rc = weida_zmq_##t##_##f(PTR(const weida_zmq_##t, s), &flag);                         \
        if (!check(env, rc))                                                                      \
            return JNI_FALSE;                                                                     \
        return flag == 1;                                                                         \
    }
FLAG(reqAwaitingReply, req_socket, awaiting_reply)
FLAG(repOwesReply, rep_socket, owes_reply)
FLAG(pairHasPeer, pair_socket, has_peer)
#undef FLAG

/* ---- monitors ---- */

/* The next event, null for again; ENOTSOCK, the end of the stream, is
 * thrown. */
NATIVE(jobject, monitorRecv)(ENV, jlong m) {
    weida_zmq_monitor_event *out = NULL;
    int rc = weida_zmq_monitor_recv(PTR(const weida_zmq_monitor, m), 0, &out);
    if (!zmq_settled(env, rc))
        return NULL;
    return event_value(env, out);
}

NATIVE(jlong, monitorResubscribe)(ENV, jlong m) {
    weida_zmq_monitor *out = NULL;
    int rc = weida_zmq_monitor_resubscribe(PTR(const weida_zmq_monitor, m), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, monitorServePair)(ENV, jlong m, jlong pair) {
    weida_zmq_monitor_serve_pair_op *out = NULL;
    int rc = weida_zmq_monitor_serve_pair(PTR(const weida_zmq_monitor, m),
                                          PTR(const weida_zmq_pair_socket, pair), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* 1 when the op ended, 0 for again. */
NATIVE(jint, monitorServePairOpWait)(ENV, jlong op) {
    int rc = weida_zmq_monitor_serve_pair_op_wait(PTR(const weida_zmq_monitor_serve_pair_op, op), 0);
    return zmq_settled(env, rc) ? 1 : 0;
}

/* libzmq's two-frame form read back. */
NATIVE(jobject, monitorEventDecode)(ENV, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return NULL;
    weida_zmq_monitor_event *out = NULL;
    int rc = weida_zmq_monitor_event_decode(m, &out);
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    return ok ? event_value(env, out) : NULL;
}

/* ---- devices ---- */

/* `capture` 0 for none. */
NATIVE(jlong, proxy)(ENV, jlong frontend, jlong backend, jlong capture) {
    weida_zmq_proxy_op *out = NULL;
    int rc = weida_zmq_proxy(PTR(const weida_zmq_device, frontend), PTR(const weida_zmq_device, backend),
                             PTR(const weida_zmq_device, capture), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* `capture` 0 for none. */
NATIVE(jlong, proxySteerable)(ENV, jlong frontend, jlong backend, jlong capture, jlong control) {
    weida_zmq_proxy_op *out = NULL;
    int rc = weida_zmq_proxy_steerable(
        PTR(const weida_zmq_device, frontend), PTR(const weida_zmq_device, backend),
        PTR(const weida_zmq_device, capture), PTR(const weida_zmq_device, control), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The counters (statistics_value), null for again. */
NATIVE(jlongArray, proxyOpWait)(ENV, jlong op) {
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    int rc = weida_zmq_proxy_op_wait(PTR(const weida_zmq_proxy_op, op), 0, &out);
    if (!zmq_settled(env, rc))
        return NULL;
    return statistics_value(env, &out);
}

/* The counters of a reply to STATISTICS. */
NATIVE(jlongArray, proxyStatisticsDecode)(ENV, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return NULL;
    weida_zmq_proxy_statistics out;
    memset(&out, 0, sizeof out);
    int rc = weida_zmq_proxy_statistics_decode(m, &out);
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    return ok ? statistics_value(env, &out) : NULL;
}

/* ---- CURVE keys ---- */

/* {public, secret}, 32 octets each. */
NATIVE(jobjectArray, curveKeypair)(ENV) {
    uint8_t public_key[WEIDA_ZMQ_CURVE_KEY_LEN], secret_key[WEIDA_ZMQ_CURVE_KEY_LEN];
    int rc = weida_zmq_curve_keypair(public_key, secret_key);
    if (!check(env, rc))
        return NULL;
    jobjectArray out = (*env)->NewObjectArray(env, 2, bytes_class, NULL);
    jbyteArray a = out ? bytes_of(env, public_key, sizeof public_key) : NULL;
    jbyteArray b = a ? bytes_of(env, secret_key, sizeof secret_key) : NULL;
    wipe(secret_key, sizeof secret_key);
    if (!b) {
        throw_oom(env);
        return NULL;
    }
    (*env)->SetObjectArrayElement(env, out, 0, a);
    (*env)->SetObjectArrayElement(env, out, 1, b);
    return out;
}

/* A key of 32 octets or 40 characters of Z85, as 32 octets. `secret`
 * derives the public key of a secret one instead. */
static jbyteArray curve_key(JNIEnv *env, jbyteArray data, bool secret) {
    uint8_t key[WEIDA_ZMQ_CURVE_KEY_LEN];
    struct held h = {0};
    int d = held_add(env, &h, data);
    if (!held_take(env, &h))
        return NULL;
    int rc = secret ? weida_zmq_curve_secret_key_public_key(h.data[d], (size_t)h.len[d], key)
                    : weida_zmq_curve_public_key_parse(h.data[d], (size_t)h.len[d], key);
    held_release(env, &h);
    if (!check(env, rc))
        return NULL;
    jbyteArray out = bytes_of(env, key, sizeof key);
    wipe(key, sizeof key);
    return out;
}

NATIVE(jbyteArray, curvePublicKeyParse)(ENV, jbyteArray data) {
    return curve_key(env, data, false);
}

NATIVE(jbyteArray, curveSecretKeyPublicKey)(ENV, jbyteArray data) {
    return curve_key(env, data, true);
}

/* The 40 characters of Z85 of a key of 32 octets. */
NATIVE(jstring, curvePublicKeyToZ85)(ENV, jbyteArray key) {
    char text[WEIDA_ZMQ_CURVE_KEY_TEXT_LEN + 1];
    struct held h = {0};
    int k = held_add(env, &h, key);
    if (!held_take(env, &h))
        return NULL;
    int rc = -ABI_EINVAL;
    if (h.len[k] == WEIDA_ZMQ_CURVE_KEY_LEN)
        rc = weida_zmq_curve_public_key_to_z85(h.data[k], text);
    held_release(env, &h);
    if (rc == -ABI_EINVAL && h.len[k] != WEIDA_ZMQ_CURVE_KEY_LEN) {
        throw_code(env, ABI_EINVAL, "a CURVE key is 32 octets");
        return NULL;
    }
    if (!check(env, rc))
        return NULL;
    jstring out = string_of(env, text, WEIDA_ZMQ_CURVE_KEY_TEXT_LEN);
    wipe(text, sizeof text);
    return out;
}

/* ---- ZAP ---- */

/* A request the library sent to a handler, as a ZapRequest. */
NATIVE(jobject, zapRequestDecode)(ENV, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return NULL;
    weida_zmq_zap_request *r = NULL;
    int rc = weida_zmq_zap_request_decode(m, &r);
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    if (!ok)
        return NULL;
    jobject result = NULL;
    jbyteArray request_id = NULL, identity = NULL, username = NULL, password = NULL;
    jstring domain = NULL, address = NULL, mechanism = NULL;
    jobjectArray credentials = NULL;
    size_t len = 0;
    const uint8_t *b = weida_zmq_zap_request_request_id(r, &len);
    request_id = bytes_of(env, b, b ? len : 0);
    if (!request_id)
        goto out;
    const char *s = weida_zmq_zap_request_domain(r, &len);
    domain = string_of(env, s ? s : "", s ? len : 0);
    if (!domain)
        goto out;
    s = weida_zmq_zap_request_address(r, &len);
    address = string_of(env, s ? s : "", s ? len : 0);
    if (!address)
        goto out;
    b = weida_zmq_zap_request_identity(r, &len);
    identity = bytes_of(env, b, b ? len : 0);
    if (!identity)
        goto out;
    s = weida_zmq_zap_request_mechanism(r, &len);
    mechanism = string_of(env, s ? s : "", s ? len : 0);
    if (!mechanism)
        goto out;
    size_t n = weida_zmq_zap_request_credential_count(r);
    credentials = (*env)->NewObjectArray(env, (jsize)n, bytes_class, NULL);
    if (!credentials) {
        throw_oom(env);
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        b = weida_zmq_zap_request_credential(r, i, &len);
        jbyteArray item = bytes_of(env, b, b ? len : 0);
        if (!item)
            goto out;
        (*env)->SetObjectArrayElement(env, credentials, (jsize)i, item);
        (*env)->DeleteLocalRef(env, item);
    }
    const uint8_t *user = NULL, *pass = NULL;
    size_t user_len = 0, pass_len = 0;
    int has_plain = weida_zmq_zap_request_plain_credentials(r, &user, &user_len, &pass, &pass_len);
    if (has_plain == 1) {
        username = bytes_of(env, user, user ? user_len : 0);
        if (!username)
            goto out;
        password = bytes_of(env, pass, pass ? pass_len : 0);
        if (!password)
            goto out;
    }
    uint32_t uid = 0, gid = 0;
    int64_t pid = -1;
    int has_principal = weida_zmq_zap_request_local_principal(r, &uid, &gid, &pid);
    jlong juid = -1, jgid = -1, jpid = -1;
    if (has_principal == 1) {
        juid = (jlong)uid;
        jgid = (jlong)gid;
        jpid = (jlong)pid;
    }
    result = (*env)->NewObject(env, request_class, request_init, request_id, domain, address, identity,
                               mechanism, credentials, username, password, juid, jgid, jpid);
out:
    weida_zmq_zap_request_drop(r);
    return result;
}

/* A reply as a ZapReply, with the frames its encoding is; the reply is
 * dropped. */
static jobject reply_value(JNIEnv *env, weida_zmq_zap_reply *r) {
    jobject result = NULL;
    jbyteArray request_id = NULL, metadata = NULL;
    jstring text = NULL, user = NULL;
    weida_zmq_message *m = NULL;
    int rc = weida_zmq_zap_reply_encode(r, &m);
    if (!check(env, rc))
        goto out;
    jobjectArray frames = frames_value(env, m);
    if (!frames)
        goto out;
    size_t len = 0;
    const uint8_t *b = weida_zmq_zap_reply_request_id(r, &len);
    request_id = bytes_of(env, b, b ? len : 0);
    if (!request_id)
        goto out;
    int status = weida_zmq_zap_reply_status(r);
    const char *s = weida_zmq_zap_reply_text(r, &len);
    text = string_of(env, s ? s : "", s ? len : 0);
    if (!text)
        goto out;
    s = weida_zmq_zap_reply_user_id(r, &len);
    user = string_of(env, s ? s : "", s ? len : 0);
    if (!user)
        goto out;
    b = weida_zmq_zap_reply_metadata(r, &len);
    if (b) {
        metadata = bytes_of(env, b, len);
        if (!metadata)
            goto out;
    }
    result = (*env)->NewObject(env, reply_class, reply_init, request_id, (jint)status, text, user,
                               metadata, frames);
out:
    weida_zmq_zap_reply_drop(r);
    return result;
}

/* A 200 for `request_id`; `metadata` null for none. */
NATIVE(jobject, zapReplyAllowed)(ENV, jbyteArray request_id, jstring user_id, jbyteArray metadata) {
    char *user;
    if (!utf8_of(env, user_id, &user))
        return NULL;
    struct held h = {0};
    int id = held_add(env, &h, request_id);
    int meta = held_add(env, &h, metadata);
    if (!held_take(env, &h)) {
        free(user);
        return NULL;
    }
    weida_zmq_zap_reply *out = NULL;
    int rc = weida_zmq_zap_reply_allowed(h.data[id], (size_t)h.len[id], user, h.data[meta],
                                         (size_t)h.len[meta], &out);
    held_release(env, &h);
    free(user);
    return check(env, rc) ? reply_value(env, out) : NULL;
}

/* A refusal of `request_id` with a WEIDA_ZMQ_ZAP_STATUS_* `status`. */
NATIVE(jobject, zapReplyRefused)(ENV, jbyteArray request_id, jint status, jstring text) {
    char *t;
    if (!utf8_of(env, text, &t))
        return NULL;
    struct held h = {0};
    int id = held_add(env, &h, request_id);
    if (!held_take(env, &h)) {
        free(t);
        return NULL;
    }
    weida_zmq_zap_reply *out = NULL;
    int rc = weida_zmq_zap_reply_refused(h.data[id], (size_t)h.len[id], status, t, &out);
    held_release(env, &h);
    free(t);
    return check(env, rc) ? reply_value(env, out) : NULL;
}

NATIVE(jobject, zapReplyDecode)(ENV, jobjectArray frames) {
    weida_zmq_message *m = message_of(env, frames);
    if (!m)
        return NULL;
    weida_zmq_zap_reply *out = NULL;
    int rc = weida_zmq_zap_reply_decode(m, &out);
    bool ok = check(env, rc);
    weida_zmq_message_drop(m);
    return ok ? reply_value(env, out) : NULL;
}
