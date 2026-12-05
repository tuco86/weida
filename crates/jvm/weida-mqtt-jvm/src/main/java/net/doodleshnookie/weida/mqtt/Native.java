package net.doodleshnookie.weida.mqtt;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-mqtt's JNI library ({@code src/main/c/weida_mqtt_jni.c}) and the
 * libweida_mqtt it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_mqtt.h} or a few of them; its
 * instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}. No method blocks except {@link #poll}: every try and op wait
 * passes {@code timeout_ms = 0}. {@code -WEIDA_MQTT_EAGAIN} is returned, not
 * thrown: a method returning a handle returns 0, one returning an object
 * {@code null}, one returning nothing 0 (again) or 1 (done). Any other
 * failure throws an {@link MqttException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    private Native() {
        super("weida-mqtt", "weida_mqtt");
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
        return MqttException.of(code);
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

    /** The name of every constant of {@code weida_mqtt.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    static native long contextOwned(long workerThreads);

    static native long authQueueNew(long boundMs);

    /** The next request, 0 for again. */
    static native long authQueueRecv(long queue);

    static native int authRequestKind(long request);

    /** The server's Authentication Data, {@code null} when it sent none. */
    static native byte[] authRequestData(long request);

    static native void authRequestAnswer(long request, byte[] data);

    static native void authRequestRefuse(long request);

    /** {@code session} and {@code queue} 0 for none. */
    static native long clientConnectFull(long context, String address, long options, long session, long queue);

    /** 1 with the client in {@code out[0]} and the events in {@code out[1]}, 0 for again. */
    static native int clientConnectOpWait(long op, long[] out);

    static native String clientClientId(long client);

    static native boolean clientSessionPresent(long client);

    static native String clientResponseInformation(long client);

    /** A Response Topic under the server's namespace, {@code null} where it offered none. */
    static native String clientResponseTopic(long client, String suffix);

    static native boolean clientIsEncrypted(long client);

    /** The Keep Alive in force in microseconds, -1 when the mechanism is off. */
    static native long clientKeepAliveUs(long client);

    static native int clientResumption(long client);

    static native long clientSession(long client);

    static native SubscriptionRecord[] clientSubscriptions(long client);

    static native ServerLimits clientServerLimits(long client);

    static native long clientPublish(long client, long message);

    /** 1 with the completion's kind in {@code out[0]} and its reason code (-1 for none) in {@code out[1]}, 0 for again. */
    static native int clientPublishOpWait(long op, int[] out);

    static native boolean completionIsError(int reason);

    /** {@code identifier} negative for none. */
    static native long clientSubscribeWith(long client, long[] subscriptions, long identifier);

    /** One code per filter in order; {@code null} for again. */
    static native int[] clientSubscribeOpWait(long op);

    static native long clientUnsubscribe(long client, String[] filters);

    /** One code per filter in order; {@code null} for again. */
    static native int[] clientUnsubscribeOpWait(long op);

    static native long clientPing(long client);

    static native int clientPingOpWait(long op);

    /** {@code sessionExpiryMs} negative for none. */
    static native long clientDisconnectWith(long client, int reasonCode, long sessionExpiryMs);

    static native int clientDisconnectOpWait(long op);

    static native long clientReauthenticate(long client);

    static native int clientReauthenticateOpWait(long op);

    /** The next event ({@link Taken#END} once there is none to come); {@code null} for again. */
    static native Taken eventsNext(long events);

    /** The eleven limits of {@link ConnectOptions#buildLimits}, -1 for the library's default each. */
    static native long limitsNew(long[] values);

    /** {@code expiryMs} -1 for none; {@code properties} name, value, name, value. */
    static native long messageNew(String topic, byte[] payload, int qos, boolean retain, boolean utf8, long expiryMs,
            String contentType, String responseTopic, byte[] correlationData, String[] properties);

    /** {@code delayMs} and {@code expiryMs} -1 for none. */
    static native long willNew(String topic, byte[] payload, int qos, boolean retain, long delayMs, long expiryMs,
            String contentType, String responseTopic, byte[] correlationData);

    static native long subscriptionNew(String filter, int qos, boolean noLocal, boolean retainAsPublished,
            int retainHandling);

    static native boolean subscriptionIsShared(long subscription);

    /** Anchor i is the file {@code paths[i]} where that is not {@code null}, else the PEM {@code pems[i]}. */
    static native long tlsClientNew(byte[][] pems, String[] paths, byte[] chain, byte[] key, String serverName,
            boolean verify);

    /**
     * {@code sessionExpiryMs} and {@code pingTimeoutMs} -1 for none,
     * {@code connectTimeoutMs} and {@code writeTimeoutMs} -1 for the
     * library's default; {@code will} and {@code tls} 0 for none.
     */
    static native long connectOptionsNew(String clientId, boolean cleanStart, long keepAliveMs, long sessionExpiryMs,
            boolean requestResponseInformation, boolean requestProblemInformation, String userName, byte[] password,
            String authenticationMethod, byte[] authenticationData, String[] properties, long will, long tls,
            long limits, long connectTimeoutMs, long pingTimeoutMs, long writeTimeoutMs);

    static native void connectOptionsValidate(long options);

    static native long sessionNew(String clientId, long limits);

    static native String sessionClientId(long session);

    static native boolean sessionIsEmpty(long session);

    static native long sessionInFlight(long session);

    static native long sessionAwaitingPubrel(long session);

    static native int sessionSendQuota(long session);

    static native int sessionReceiveMaximum(long session);

    static native void sessionClear(long session);

    static native SubscriptionRecord[] sessionSubscriptions(long session);

    static native void checkTopicFilter(String filter);

    static native void checkTopicName(String topic, boolean allowEmpty);

    static native boolean matches(String filter, String topic);

    /** {ShareName, filter}, {@code null} for a filter that is not shared. */
    static native String[] splitShared(String filter);
}
