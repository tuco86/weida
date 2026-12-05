package net.doodleshnookie.weida.nats;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-nats's JNI library ({@code src/main/c/weida_nats_jni.c}) and the
 * libweida_nats it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_nats.h} or a few of them; its
 * instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}. No method blocks except {@link #poll}: every try and op wait
 * passes {@code timeout_ms = 0}. {@code -WEIDA_NATS_EAGAIN} is returned, not
 * thrown: a method returning a handle returns 0, one returning an object
 * {@code null}, one returning a status 0 (again). Any other failure throws a
 * {@link NatsException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    private Native() {
        super("weida-nats", "weida_nats");
    }

    @Override
    protected native String expectedVersion();

    @Override
    protected native void load(String path);

    @Override
    protected native void drop(int kind, long handle);

    @Override
    protected native long fd(int kind, long handle);

    @Override
    protected native long[] wakeCreate();

    @Override
    protected native void wake(long fd);

    @Override
    protected native void drain(long fd);

    @Override
    protected native int poll(long[] fds, int n, long timeoutMs, boolean[] ready);

    @Override
    protected RuntimeException error(int code) {
        return NatsException.of(code);
    }

    @Override
    protected void systemLoad(String path) {
        System.load(path);
    }

    @Override
    protected void systemLoadLibrary(String name) {
        System.loadLibrary(name);
    }

    /** Drops a handle of {@code kind} that no Java object owns: a builder, once the call that needed it returned. */
    static void release(int kind, long handle) {
        LIBRARY.drop(kind, handle);
    }

    static native String version();

    static native String strerror(int code);

    /** The name of every constant of {@code weida_nats.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    static native long contextOwned(long workerThreads);

    static native long nonceQueueNew(long boundMs);

    /** The next request, 0 for again. */
    static native long nonceQueueRecv(long queue);

    /** The nonce exactly as INFO carried it. */
    static native byte[] nonceRequestNonce(long request);

    /** {@code publicKey} {@code null} where the identity travels in a JWT. */
    static native void nonceRequestAnswer(long request, String signature, String publicKey);

    static native void nonceRequestRefuse(long request);

    /**
     * The C options of {@code values} (in the order of
     * {@link ConnectOptions}'s indices, -1 for the library's default each),
     * the strings ({@code null} for the default) and the credential form, a
     * {@code WEIDA_NATS_CREDENTIALS_*} constant: a token takes {@code first},
     * a user and password {@code first} and {@code second}, a JWT
     * {@code first} and {@code signedNonce}.
     */
    static native long connectionOptionsNew(long[] values, String name, String tlsServerName, String inboxPrefix,
            int credentials, String first, String second, boolean signedNonce);

    static native void connectionOptionsValidate(long options);

    /** The credential form the options hold, a {@code WEIDA_NATS_CREDENTIALS_*} constant. */
    static native int connectionOptionsCredentialsKind(long options);

    /** {@code tls} and {@code queue} 0 for none. */
    static native long connectionConnect(long context, String host, int port, long options, long tls, long queue);

    /** The connection, 0 for again. */
    static native long connectionConnectOpWait(long op);

    static native RemoteInfo connectionInfo(long connection);

    static native long connectionRefusals(long connection);

    static native long connectionMaxPayload(long connection);

    static native boolean connectionHeadersSupported(long connection);

    static native boolean connectionIsLameDuck(long connection);

    static native State connectionState(long connection);

    /** {@code replyTo} {@code null} and {@code headers} 0 for none. */
    static native long connectionPublish(long connection, String subject, String replyTo, long headers, byte[] payload);

    /** 1 once published, 0 for again. */
    static native int connectionPublishOpWait(long op);

    /** {@code queueGroup} {@code null} for none. */
    static native long connectionSubscribe(long connection, String subject, String queueGroup);

    /** The subscription, 0 for again. */
    static native long connectionSubscribeOpWait(long op);

    static native long connectionRequest(long connection, String subject, byte[] payload, long windowMs);

    /** The reply, {@code null} for again. */
    static native Message connectionRequestOpWait(long op);

    static native long connectionRequestMany(long connection, String subject, byte[] payload, long windowMs,
            long maxResponses);

    /** The replies in arrival order, {@code null} for again. */
    static native Message[] connectionRequestManyOpWait(long op);

    static native long connectionFlush(long connection);

    /** 1 once done, 0 for again. */
    static native int connectionFlushOpWait(long op);

    static native long connectionClose(long connection);

    /** 1 once done, 0 for again. */
    static native int connectionCloseOpWait(long op);

    static native long connectionLameDuckNotice(long connection);

    /** 1 when the notice came, 0 when the connection ended first, -1 for again. */
    static native int connectionLameDuckNoticeOpWait(long op);

    static native long connectionClosed(long connection);

    /** The state the connection left to, {@code null} for again. */
    static native State connectionClosedOpWait(long op);

    /** A block of the pairs {@code flat}: name, value, name, value. */
    static native long headersNew(String[] flat);

    static native long headersLen(long headers);

    /** 1 with the next message in {@code out[0]} ({@code null} once the subscription ended), 0 for again. */
    static native int subscriptionNext(long subscription, Object[] out);

    /** 1 once done, 0 for again. */
    static native int subscriptionUnsubscribe(long subscription);

    /** 1 once done, 0 for again. */
    static native int subscriptionUnsubscribeAfter(long subscription, long maxMsgs);

    static native long subscriptionSid(long subscription);

    static native byte[] subscriptionSubject(long subscription);

    /** The queue group's octets, {@code null} for none. */
    static native byte[] subscriptionQueueGroup(long subscription);

    static native long subscriptionDropped(long subscription);

    /** The refusal that ended the subscription, {@code null} for none. */
    static native Refusal subscriptionRefusal(long subscription);

    /** 1 with the next refusal in {@code out[0]} ({@code null} once the connection ended), 0 for again. */
    static native int refusalsNext(long refusals, Object[] out);

    static native long refusalsLost(long refusals);

    /** Anchor i is the file {@code paths[i]} where that is not {@code null}, else the PEM {@code pems[i]}. */
    static native long tlsClientNew(byte[][] pems, String[] paths, byte[] chain, byte[] key, String serverName,
            boolean verify);

    static native boolean subjectMatches(String pattern, String subject);

    static native void checkPublishSubject(String subject);

    static native void checkSubscribeSubject(String subject);

    static native void checkQueueGroup(String group);
}
