/*
 * weida_jni.c: the JNI glue of weida for the JVM and Android
 * (docs/decisions/0046, docs/libraries/weida-jvm.md). Every static native
 * method of net.doodleshnookie.weida.Native is one function here, over one
 * or a few functions of weida.h; the overrides of weida-jvm-core's Library
 * (load, drop, fd, the waiter's) are crates/jvm/shared/src's. The same
 * source builds against a JDK's jni.h (crates/jvm/shared/build.sh) and the
 * NDK's (crates/jvm/shared/android.sh). It does not link libweida: glue.h
 * includes the loader stub weida_dyn.h, and every weida_ call goes through
 * the table `load` fills from libweida or libweida_full.
 *
 * Handles cross as jlong, the C pointer. No call blocks: every try and op
 * wait passes timeout_ms = 0, and the Java layer waits on the readiness
 * descriptors on its waiter thread. -WEIDA_EAGAIN is returned, not thrown: a
 * native returning a handle returns 0, one returning a count -1, one
 * returning nothing 0 (again) or 1 (done). Any other failure throws a
 * WeidaException built from the thread-local record (docs/c/README.md R9),
 * read in the same native call that failed.
 */
#include "glue.h"

#include <stdlib.h>
#include <string.h>

static jclass exception_class;
static jmethodID exception_init;

bool glue_init(JNIEnv *env) {
    jclass local = (*env)->FindClass(env, "net/doodleshnookie/weida/WeidaException");
    if (!local)
        return false;
    exception_class = (*env)->NewGlobalRef(env, local);
    (*env)->DeleteLocalRef(env, local);
    if (!exception_class)
        return false;
    /* (int errno, String message, int lossCause, String fingerprint,
     *  long max, int osCode) */
    exception_init = (*env)->GetMethodID(env, exception_class, "<init>",
                                         "(ILjava/lang/String;ILjava/lang/String;JI)V");
    return exception_init != NULL;
}

void throw_error(JNIEnv *env, int code, bool record, const char *message) {
    const char *fingerprint = NULL;
    int loss = 0, os_code = 0;
    int64_t max = -1;
    if (!message && record) {
        message = weida_last_error_message();
        loss = weida_last_error_loss_cause();
        fingerprint = weida_last_error_fingerprint();
        max = weida_last_error_max();
        os_code = weida_last_error_os_code();
    }
    if (!message)
        message = weida_strerror(code);
    /* Both strings become Java values before anything else can fail on this
     * thread and replace the record they point into. */
    jstring jmessage = cstring(env, message);
    if ((*env)->ExceptionCheck(env))
        return;
    jstring jfingerprint = cstring(env, fingerprint);
    if ((*env)->ExceptionCheck(env))
        return;
    jobject e = (*env)->NewObject(env, exception_class, exception_init, (jint)code, jmessage,
                                  (jint)loss, jfingerprint, (jlong)max, (jint)os_code);
    if (e)
        (*env)->Throw(env, (jthrowable)e);
}

/* ---- the library and its codes -------------------------------------- */

NATIVE(jstring, version)(ENV) {
    return cstring(env, weida_version());
}

NATIVE(jstring, strerror)(ENV, jint code) {
    return cstring(env, weida_strerror(code));
}

/* ---- runtime --------------------------------------------------------- */

NATIVE(jlong, runtimeConfigNew)(ENV) {
    weida_runtime_config *out = NULL;
    int rc = weida_runtime_config_new(&out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, runtimeConfigSetWorkerThreads)(ENV, jlong cfg, jint threads) {
    check(env, weida_runtime_config_set_worker_threads(PTR(weida_runtime_config, cfg),
                                                       (uint32_t)threads));
}

NATIVE(void, runtimeConfigSetShutdownTimeoutMs)(ENV, jlong cfg, jlong ms) {
    check(env, weida_runtime_config_set_shutdown_timeout_ms(PTR(weida_runtime_config, cfg),
                                                            (uint64_t)ms));
}

NATIVE(jlong, runtimeOwned)(ENV, jlong cfg) {
    weida_runtime *out = NULL;
    int rc = weida_runtime_owned(PTR(weida_runtime_config, cfg), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, runtimeListener)(ENV, jlong rt) {
    weida_listener *out = NULL;
    int rc = weida_runtime_listener(PTR(weida_runtime, rt), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, runtimeRequester)(ENV, jlong rt, jlong tls) {
    weida_requester *out = NULL;
    int rc = weida_runtime_requester(PTR(weida_runtime, rt), PTR(weida_client_tls, tls), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Consumes `rt`. */
NATIVE(jlong, runtimeShutdown)(ENV, jlong rt) {
    weida_runtime_shutdown_op *out = NULL;
    int rc = weida_runtime_shutdown(PTR(weida_runtime, rt), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, runtimeShutdownOpWait)(ENV, jlong op) {
    int rc = weida_runtime_shutdown_op_wait(PTR(weida_runtime_shutdown_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

/* ---- TLS values ------------------------------------------------------ */

NATIVE(jlong, trustNew)(ENV) {
    weida_trust *out = NULL;
    int rc = weida_trust_new(&out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, trustAddPin)(ENV, jlong t, jstring fingerprint) {
    char *fp;
    if (!utf8_of(env, fingerprint, &fp))
        return;
    int rc = weida_trust_add_pin(PTR(weida_trust, t), fp);
    free(fp);
    check(env, rc);
}

NATIVE(void, trustAddAnchor)(ENV, jlong t, jbyteArray pem) {
    jsize len = (*env)->GetArrayLength(env, pem);
    /* Non-blocking, and the bytes are copied before it returns. */
    jbyte *data = (*env)->GetPrimitiveArrayCritical(env, pem, NULL);
    if (!data)
        return;
    int rc = weida_trust_add_anchor(PTR(weida_trust, t), (const uint8_t *)data, (size_t)len);
    (*env)->ReleasePrimitiveArrayCritical(env, pem, data, JNI_ABORT);
    check(env, rc);
}

NATIVE(void, trustAddAnchorFile)(ENV, jlong t, jstring path) {
    char *p;
    if (!utf8_of(env, path, &p))
        return;
    int rc = weida_trust_add_anchor_file(PTR(weida_trust, t), p);
    free(p);
    check(env, rc);
}

NATIVE(jlong, identityGenerate)(ENV) {
    weida_identity *out = NULL;
    int rc = weida_identity_generate(&out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Copies a weida_pem into a new byte[] and drops it, which wipes its bytes,
 * on every path. NULL with a pending exception when memory runs out. */
static jbyteArray pem_bytes(JNIEnv *env, weida_pem *p) {
    jbyteArray out = bytes_of(env, weida_pem_data(p), weida_pem_len(p));
    weida_pem_drop(p);
    return out;
}

NATIVE(jlong, identityGenerateFor)(ENV, jobjectArray names) {
    char **c;
    jsize n;
    if (!utf8_array(env, names, &c, &n))
        return 0;
    weida_identity *out = NULL;
    int rc = weida_identity_generate_for((const char *const *)c, (size_t)n, &out);
    free_strings(c, n);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, identityFromPem)(ENV, jbyteArray cert, jbyteArray key) {
    jsize cert_len = (*env)->GetArrayLength(env, cert);
    jsize key_len = (*env)->GetArrayLength(env, key);
    /* Non-blocking, and both are copied before it returns. */
    jbyte *c = (*env)->GetPrimitiveArrayCritical(env, cert, NULL);
    if (!c)
        return 0;
    jbyte *k = (*env)->GetPrimitiveArrayCritical(env, key, NULL);
    if (!k) {
        (*env)->ReleasePrimitiveArrayCritical(env, cert, c, JNI_ABORT);
        return 0;
    }
    weida_identity *out = NULL;
    int rc = weida_identity_from_pem((const uint8_t *)c, (size_t)cert_len, (const uint8_t *)k,
                                     (size_t)key_len, &out);
    (*env)->ReleasePrimitiveArrayCritical(env, key, k, JNI_ABORT);
    (*env)->ReleasePrimitiveArrayCritical(env, cert, c, JNI_ABORT);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, identityFromPemFile)(ENV, jstring path) {
    char *p;
    if (!utf8_of(env, path, &p))
        return 0;
    weida_identity *out = NULL;
    int rc = weida_identity_from_pem_file(p, &out);
    free(p);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, identityFromPemFiles)(ENV, jstring cert, jstring key) {
    char *c;
    if (!utf8_of(env, cert, &c))
        return 0;
    char *k;
    if (!utf8_of(env, key, &k)) {
        free(c);
        return 0;
    }
    weida_identity *out = NULL;
    int rc = weida_identity_from_pem_files(c, k, &out);
    free(c);
    free(k);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jstring, identityFingerprint)(ENV, jlong id) {
    const char *out = NULL;
    int rc = weida_identity_fingerprint(PTR(weida_identity, id), &out);
    if (!check(env, rc))
        return NULL;
    return cstring(env, out);
}

NATIVE(jbyteArray, identityCertificatePem)(ENV, jlong id) {
    weida_pem *pem = NULL;
    int rc = weida_identity_certificate_pem(PTR(weida_identity, id), &pem);
    if (!check(env, rc))
        return NULL;
    return pem_bytes(env, pem);
}

NATIVE(jbyteArray, identityToPem)(ENV, jlong id) {
    weida_pem *pem = NULL;
    int rc = weida_identity_to_pem(PTR(weida_identity, id), &pem);
    if (!check(env, rc))
        return NULL;
    return pem_bytes(env, pem);
}

NATIVE(jlong, clientTlsNew)(ENV, jlong trust) {
    weida_client_tls *out = NULL;
    int rc = weida_client_tls_new(PTR(weida_trust, trust), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, clientTlsSetIdentity)(ENV, jlong tls, jlong identity) {
    check(env, weida_client_tls_set_identity(PTR(weida_client_tls, tls), PTR(weida_identity, identity)));
}

NATIVE(jlong, serverTlsNew)(ENV, jlong identity) {
    weida_server_tls *out = NULL;
    int rc = weida_server_tls_new(PTR(weida_identity, identity), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, serverTlsRequireClient)(ENV, jlong tls, jlong trust) {
    check(env, weida_server_tls_require_client(PTR(weida_server_tls, tls), PTR(weida_trust, trust)));
}

NATIVE(void, serverTlsRequireAnyKey)(ENV, jlong tls) {
    check(env, weida_server_tls_require_any_key(PTR(weida_server_tls, tls)));
}

NATIVE(jlong, transferMetaNew)(ENV) {
    weida_transfer_meta *out = NULL;
    int rc = weida_transfer_meta_new(&out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(void, transferMetaSetContentType)(ENV, jlong m, jstring content_type) {
    char *ct;
    if (!utf8_of(env, content_type, &ct))
        return;
    int rc = weida_transfer_meta_set_content_type(PTR(weida_transfer_meta, m), ct);
    free(ct);
    check(env, rc);
}

/* ---- listener and bindings ------------------------------------------- */

NATIVE(jlong, listenerBindQuic)(ENV, jlong l, jstring addr, jlong tls) {
    char *a;
    if (!utf8_of(env, addr, &a))
        return 0;
    weida_listener_bind_quic_op *out = NULL;
    int rc = weida_listener_bind_quic(PTR(weida_listener, l), a, PTR(weida_server_tls, tls), &out);
    free(a);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, listenerBindQuicOpWait)(ENV, jlong op) {
    weida_binding *out = NULL;
    int rc = weida_listener_bind_quic_op_wait(PTR(weida_listener_bind_quic_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, listenerBindInproc)(ENV, jlong l, jstring bus) {
    char *b;
    if (!utf8_of(env, bus, &b))
        return 0;
    weida_local_binding *out = NULL;
    int rc = weida_listener_bind_inproc(PTR(weida_listener, l), b, &out);
    free(b);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, listenerReplier)(ENV, jlong l, jstring path) {
    char *p;
    if (!utf8_of(env, path, &p))
        return 0;
    weida_replier *out = NULL;
    int rc = weida_listener_replier(PTR(weida_listener, l), p, &out);
    free(p);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jstring, bindingLocalAddr)(ENV, jlong b) {
    size_t len = 0;
    const char *s = weida_binding_local_addr(PTR(weida_binding, b), &len);
    return string_of(env, s, len);
}

NATIVE(jstring, localBindingBus)(ENV, jlong b) {
    size_t len = 0;
    const char *s = weida_local_binding_bus(PTR(weida_local_binding, b), &len);
    return string_of(env, s, len);
}

/* ---- replier and requests -------------------------------------------- */

NATIVE(jstring, replierPath)(ENV, jlong r) {
    size_t len = 0;
    const char *s = weida_replier_path(PTR(weida_replier, r), &len);
    return string_of(env, s, len);
}

NATIVE(jlong, replierAccept)(ENV, jlong r) {
    weida_incoming_request *out = NULL;
    int rc = weida_replier_accept(PTR(weida_replier, r), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, incomingRequestMeta)(ENV, jlong q) {
    weida_incoming_meta *out = NULL;
    int rc = weida_incoming_request_meta(PTR(weida_incoming_request, q), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, incomingRequestTakeBody)(ENV, jlong q) {
    weida_incoming_transfer *out = NULL;
    int rc = weida_incoming_request_take_body(PTR(weida_incoming_request, q), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Consumes `q`; `meta` 0 is empty metadata. */
NATIVE(jlong, incomingRequestReply)(ENV, jlong q, jlong meta) {
    weida_incoming_request_reply_op *out = NULL;
    int rc = weida_incoming_request_reply(PTR(weida_incoming_request, q),
                                          PTR(weida_transfer_meta, meta), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, incomingRequestReplyOpWait)(ENV, jlong op) {
    weida_outgoing_transfer *out = NULL;
    int rc = weida_incoming_request_reply_op_wait(PTR(weida_incoming_request_reply_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* ---- requester ------------------------------------------------------- */

NATIVE(jlong, requesterConnect)(ENV, jlong r, jstring url) {
    char *u;
    if (!utf8_of(env, url, &u))
        return 0;
    weida_requester_connect_op *out = NULL;
    int rc = weida_requester_connect(PTR(weida_requester, r), u, &out);
    free(u);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, requesterConnectOpWait)(ENV, jlong op) {
    int rc = weida_requester_connect_op_wait(PTR(weida_requester_connect_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}

NATIVE(jlong, requesterRequest)(ENV, jlong r, jbyteArray body) {
    jsize len = (*env)->GetArrayLength(env, body);
    /* Non-blocking, and the body is copied before it returns. */
    jbyte *data = (*env)->GetPrimitiveArrayCritical(env, body, NULL);
    if (!data)
        return 0;
    weida_requester_request_op *out = NULL;
    int rc = weida_requester_request(PTR(weida_requester, r), (const uint8_t *)data, (size_t)len, &out);
    (*env)->ReleasePrimitiveArrayCritical(env, body, data, JNI_ABORT);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jlong, requesterRequestOpWait)(ENV, jlong op) {
    weida_incoming_transfer *out = NULL;
    int rc = weida_requester_request_op_wait(PTR(weida_requester_request_op, op), 0, &out);
    return settled(env, rc) ? HANDLE(out) : 0;
}

/* ---- incoming metadata ----------------------------------------------- */

/* `which`: 0 endpoint, 1 content type, 2 topic, 3 peer fingerprint. */
NATIVE(jstring, incomingMetaString)(ENV, jlong m, jint which) {
    const weida_incoming_meta *meta = PTR(const weida_incoming_meta, m);
    size_t len = 0;
    const char *s = NULL;
    switch (which) {
    case 0: s = weida_incoming_meta_endpoint(meta, &len); break;
    case 1: s = weida_incoming_meta_content_type(meta, &len); break;
    case 2: s = weida_incoming_meta_topic(meta, &len); break;
    case 3: s = weida_incoming_meta_peer_fingerprint(meta, &len); break;
    default: break;
    }
    return string_of(env, s, len);
}

/* Writes content_len to out[0] and sequence to out[1]; returns which are
 * present: bit 0 content_len, bit 1 sequence. */
NATIVE(jint, incomingMetaNumbers)(ENV, jlong m, jlongArray out) {
    const weida_incoming_meta *meta = PTR(const weida_incoming_meta, m);
    uint64_t content_len = 0, sequence = 0;
    jint present = 0;
    if (weida_incoming_meta_content_len(meta, &content_len) == 1)
        present |= 1;
    if (weida_incoming_meta_sequence(meta, &sequence) == 1)
        present |= 2;
    jlong values[2] = {(jlong)content_len, (jlong)sequence};
    (*env)->SetLongArrayRegion(env, out, 0, 2, values);
    return present;
}

/* The DER of every certificate the sender presented, leaf first, as a
 * byte[][]; NULL when the chain is absent. */
NATIVE(jobjectArray, incomingMetaPeerChain)(ENV, jlong m) {
    const weida_incoming_meta *meta = PTR(const weida_incoming_meta, m);
    size_t count = 0;
    if (weida_incoming_meta_peer_chain_len(meta, &count) != 1 || count == 0)
        return NULL;
    jclass bytes = (*env)->FindClass(env, "[B");
    if (!bytes) {
        throw_oom(env);
        return NULL;
    }
    jobjectArray chain = (*env)->NewObjectArray(env, (jsize)count, bytes, NULL);
    (*env)->DeleteLocalRef(env, bytes);
    if (!chain) {
        throw_oom(env);
        return NULL;
    }
    for (size_t i = 0; i < count; i++) {
        size_t len = 0;
        const uint8_t *der = weida_incoming_meta_peer_chain_cert(meta, i, &len);
        jbyteArray copy = der ? bytes_of(env, der, len) : NULL;
        if (!copy) {
            throw_oom(env);
            (*env)->DeleteLocalRef(env, chain);
            return NULL;
        }
        (*env)->SetObjectArrayElement(env, chain, (jsize)i, copy);
        (*env)->DeleteLocalRef(env, copy);
    }
    return chain;
}

/* ---- incoming transfer ----------------------------------------------- */

NATIVE(jlong, incomingTransferMeta)(ENV, jlong t) {
    weida_incoming_meta *out = NULL;
    int rc = weida_incoming_transfer_meta(PTR(weida_incoming_transfer, t), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Reads into buf[off, off + len), len > 0: the count, 0 at the end of the
 * payload, -1 for again. */
NATIVE(jint, incomingTransferRead)(ENV, jlong t, jbyteArray buf, jint off, jint len) {
    /* Safe as a critical region: the read never blocks. */
    jbyte *data = (*env)->GetPrimitiveArrayCritical(env, buf, NULL);
    if (!data)
        return 0;
    size_t got = 0;
    int rc = weida_incoming_transfer_read(PTR(weida_incoming_transfer, t), (uint8_t *)data + off,
                                          (size_t)len, 0, &got);
    (*env)->ReleasePrimitiveArrayCritical(env, buf, data, 0);
    if (rc == -WEIDA_EAGAIN)
        return -1;
    return check(env, rc) ? (jint)got : 0;
}

/* Consumes `t`. */
NATIVE(jlong, incomingTransferCollect)(ENV, jlong t, jlong max_bytes) {
    weida_incoming_transfer_collect_op *out = NULL;
    int rc = weida_incoming_transfer_collect(PTR(weida_incoming_transfer, t), (uint64_t)max_bytes,
                                             &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* The payload, its meta handle written to meta_out[0]; NULL for again. The
 * weida_msg is dropped here. */
NATIVE(jbyteArray, incomingTransferCollectOpWait)(ENV, jlong op, jlongArray meta_out) {
    weida_msg *msg = NULL;
    int rc = weida_incoming_transfer_collect_op_wait(PTR(weida_incoming_transfer_collect_op, op), 0,
                                                     &msg);
    if (!settled(env, rc))
        return NULL;
    weida_incoming_meta *meta = NULL;
    rc = weida_msg_meta(msg, &meta);
    jbyteArray payload = rc >= 0 ? bytes_of(env, weida_msg_data(msg), weida_msg_len(msg)) : NULL;
    weida_msg_drop(msg);
    if (rc < 0) {
        throw_error(env, -rc, true, NULL);
        return NULL;
    }
    if (!payload) {
        weida_incoming_meta_drop(meta);
        return NULL;
    }
    jlong handle = HANDLE(meta);
    (*env)->SetLongArrayRegion(env, meta_out, 0, 1, &handle);
    return payload;
}

/* ---- outgoing transfer and delivery ---------------------------------- */

/* Writes from buf[off, off + len): the count taken, -1 for again. */
NATIVE(jint, outgoingTransferWrite)(ENV, jlong t, jbyteArray buf, jint off, jint len) {
    /* Safe as a critical region: the write never blocks. */
    jbyte *data = (*env)->GetPrimitiveArrayCritical(env, buf, NULL);
    if (!data)
        return 0;
    size_t took = 0;
    int rc = weida_outgoing_transfer_write(PTR(weida_outgoing_transfer, t),
                                           (const uint8_t *)data + off, (size_t)len, 0, &took);
    (*env)->ReleasePrimitiveArrayCritical(env, buf, data, JNI_ABORT);
    if (rc == -WEIDA_EAGAIN)
        return -1;
    return check(env, rc) ? (jint)took : 0;
}

/* Consumes `t`. */
NATIVE(jlong, outgoingTransferFinish)(ENV, jlong t) {
    weida_delivery *out = NULL;
    int rc = weida_outgoing_transfer_finish(PTR(weida_outgoing_transfer, t), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

/* Consumes `d`. */
NATIVE(jlong, deliveryDelivered)(ENV, jlong d) {
    weida_delivery_delivered_op *out = NULL;
    int rc = weida_delivery_delivered(PTR(weida_delivery, d), &out);
    return check(env, rc) ? HANDLE(out) : 0;
}

NATIVE(jint, deliveryDeliveredOpWait)(ENV, jlong op) {
    int rc = weida_delivery_delivered_op_wait(PTR(weida_delivery_delivered_op, op), 0);
    return settled(env, rc) ? 1 : 0;
}
