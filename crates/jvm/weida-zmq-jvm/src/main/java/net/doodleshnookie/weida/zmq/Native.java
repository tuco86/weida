package net.doodleshnookie.weida.zmq;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-zmq's JNI library ({@code src/main/c/weida_zmq_jni.c}) and the
 * libweida_zmq it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_zmq.h} or a few of them; its
 * instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}; a native of a shape the socket types and the halves share
 * takes the {@code port}, the index of the type in {@link #ports()}. No
 * method blocks except {@link #poll} and {@link #portSplit}: every try and op
 * wait passes {@code timeout_ms = 0} and returns its "again" value when it is
 * not ready (0 for a handle, {@code null} for an object, -1 for a number).
 * The start of an op and a plain call on a socket an op in flight holds
 * throw the nameless EAGAIN ({@link ZmqException#busy()}); every other
 * failure throws its {@link ZmqException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    private Native() {
        super("weida-zmq", "weida_zmq");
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
        return ZmqException.of(code);
    }

    @Override
    protected void systemLoad(String path) {
        System.load(path);
    }

    @Override
    protected void systemLoadLibrary(String name) {
        System.loadLibrary(name);
    }

    /** Drops a handle of {@code kind} that no Java object owns: a device end once its device ended. */
    static void release(int kind, long handle) {
        LIBRARY.drop(kind, handle);
    }

    // ---- the library ----

    static native String version();

    static native String strerror(int code);

    /** The name of every constant of {@code weida_zmq.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    static native String zapEndpoint();

    static native String steerCommand(int steer);

    /** The socket types and the halves by the stem of their C names, a port being its index here. */
    static native String[] ports();

    static native int optionCount();

    static native String optionName(int index);

    static native int optionScope(int index);

    static native boolean optionHonoured(int index);

    static native String optionBinding(int index);

    static native int optionRefusalKind(int index);

    static native String optionRefusal(int index);

    // ---- the context ----

    /** Each value negative for the library's default. */
    static native long contextOwned(long maxSockets, long workerThreads, long closeBudgetMs);

    static native long contextClone(long context);

    static native long contextMaxSockets(long context);

    static native long contextWorkerThreads(long context);

    static native long contextCloseBudgetMs(long context);

    static native long contextSocketCount(long context);

    static native boolean contextIsTerminated(long context);

    /** Consumes {@code context}: pass a clone. */
    static native long contextShutdown(long context);

    /** The sockets still open, -1 for again. */
    static native long contextShutdownOpWait(long op);

    // ---- options ----

    static native long socketOptionsNew();

    static native void socketOptionsSet(long options, String name, long value);

    /** {@code value} {@code null} for none. */
    static native void socketOptionsSetBytes(long options, String name, byte[] value);

    /** One of the library's own options by its field name. */
    static native void socketOptionsSetOwn(long options, String field, long value);

    // ---- the endpoint surface of the sockets ----

    /** {@code options} 0 for the defaults. */
    static native long socketNew(int port, long context, long options);

    static native long socketBind(int port, long socket, String endpoint);

    /** The endpoint bound, {@code null} for again. */
    static native String socketBindOpWait(int port, long op);

    static native void socketConnect(int port, long socket, String endpoint);

    static native void socketUnbind(int port, long socket, String endpoint);

    /** {outgoing, incoming}. */
    static native long[] socketDisconnect(int port, long socket, String endpoint);

    /** {@code null} when there has been none. */
    static native String socketLastEndpoint(int port, long socket);

    static native long socketPeerCount(int port, long socket);

    static native Peer[] socketConnections(int port, long socket);

    static native long socketMonitor(int port, long socket, int events);

    static native void socketClose(int port, long socket);

    /** The device ends of the sockets (0 for none, a 0 end then): all of them, or none. */
    static native long[] socketAsDevices(int[] ports, long[] sockets);

    // ---- the shapes ----

    /** The next message, {@code null} for again. */
    static native byte[][] portRecv(int port, long socket);

    /** XPUB's receive for a forwarding device, {@code null} for again. */
    static native byte[][] portRecvForwarded(int port, long socket);

    /** The send op of a transmitting or a reporting port. */
    static native long portSend(int port, long socket, byte[][] frames);

    /** -1 for again; 0 for a transmitting port, a {@code WEIDA_ZMQ_SENT_*} value for a reporting one. */
    static native int portSendOpWait(int port, long op);

    /** {@code ZMQ_DONTWAIT}: 0 for a transmitting port, a {@code WEIDA_ZMQ_SENT_*} value for a reporting one. */
    static native int portTrySend(int port, long socket, byte[][] frames);

    /** {delivered, dropped, unmatched}. */
    static native long[] portPublish(int port, long socket, byte[][] frames);

    /** Subscribes, or unsubscribes when {@code cancel}. */
    static native void portSubscribe(int port, long socket, byte[] prefix, boolean cancel);

    static native byte[][] portSubscriptions(int port, long socket);

    static native long portSubscriberCount(int port, long socket);

    static native boolean portAnybodyWants(int port, long socket, byte[] topic);

    static native RoutingKey[] portRoutingKeys(int port, long socket);

    static native void portRefuse(int port, long socket, String reason);

    /** {sending half, receiving half}; consumes {@code socket}, waiting for an op in flight on it first. */
    static native long[] portSplit(int port, long socket);

    static native boolean reqAwaitingReply(long socket);

    static native boolean repOwesReply(long socket);

    static native boolean pairHasPeer(long socket);

    // ---- monitors ----

    /** The next event, {@code null} for again; the end of the stream throws ENOTSOCK. */
    static native MonitorEvent monitorRecv(long monitor);

    static native long monitorResubscribe(long monitor);

    static native long monitorServePair(long monitor, long pair);

    /** 1 when the op ended, 0 for again. */
    static native int monitorServePairOpWait(long op);

    static native MonitorEvent monitorEventDecode(byte[][] frames);

    // ---- devices ----

    /** {@code capture} 0 for none. */
    static native long proxy(long frontend, long backend, long capture);

    /** {@code capture} 0 for none. */
    static native long proxySteerable(long frontend, long backend, long capture, long control);

    /** The nine counters of {@link ProxyStatistics}, {@code null} for again. */
    static native long[] proxyOpWait(long op);

    static native long[] proxyStatisticsDecode(byte[][] frames);

    // ---- CURVE keys ----

    /** {public, secret}. */
    static native byte[][] curveKeypair();

    static native byte[] curvePublicKeyParse(byte[] data);

    static native String curvePublicKeyToZ85(byte[] key);

    static native byte[] curveSecretKeyPublicKey(byte[] data);

    // ---- ZAP ----

    static native ZapRequest zapRequestDecode(byte[][] frames);

    /** {@code metadata} {@code null} for none. */
    static native ZapReply zapReplyAllowed(byte[] requestId, String userId, byte[] metadata);

    static native ZapReply zapReplyRefused(byte[] requestId, int status, String text);

    static native ZapReply zapReplyDecode(byte[][] frames);
}
