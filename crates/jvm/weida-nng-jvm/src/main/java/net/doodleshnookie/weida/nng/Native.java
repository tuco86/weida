package net.doodleshnookie.weida.nng;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-nng's JNI library ({@code src/main/c/weida_nng_jni.c}) and the
 * libweida_nng it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_nng.h} or a few of them; its
 * instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}. A native of the surface every socket type shares takes the
 * type first ({@link SocketType#dispatch}). No method blocks except
 * {@link #poll}: every try and op wait passes {@code timeout_ms = 0}.
 * {@code -WEIDA_NNG_EAGAIN} is returned, not thrown: a method returning a
 * handle returns 0, one returning an object {@code null}, one returning a
 * count -1, one returning a flag {@code false}. Any other failure throws an
 * {@link NngException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    private Native() {
        super("weida-nng", "weida_nng");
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
        return NngException.of(code);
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

    // ---- the library, its codes, constants and tables ----

    static native String version();

    static native String strerror(int code);

    /** The name of every constant of {@code weida_nng.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    /** The protocol table's constants, in its order. */
    static native int[] protocols();

    static native long optionCount();

    static native String optionName(long index);

    static native int optionScope(long index);

    static native boolean optionIsHonoured(long index);

    static native String optionNote(long index);

    /** The Rust item that honours the row, {@code null} for a refused one. */
    static native String optionHonouredBy(long index);

    /** Throws a refused row's refusal. */
    static native void optionCheck(long index);

    // ---- the context ----

    /** Each value negative for the library's default. */
    static native long contextNew(long maxSockets, long workerThreads, long closeBudgetMs);

    static native long contextSocketCount(long context);

    static native boolean contextIsClosed(long context);

    static native long contextMaxSockets(long context);

    static native long contextWorkerThreads(long context);

    static native long contextCloseBudgetUs(long context);

    static native long contextMaxInprocNameBytes(long context);

    /** Consumes the context (R6). */
    static native long contextShutdown(long context);

    /** The sockets still open when the budget ran out; -1 for again. */
    static native long contextShutdownOpWait(long op);

    // ---- options ----

    /** {@code values} in the slots of {@link SocketOptions}, each negative for the default; {@code tls} 0 for none. */
    static native long socketOptionsNew(long[] values, long tls);

    static native void socketOptionsValidate(long options);

    /** Every field into {@code out}, durations in microseconds, an unset optional -1. */
    static native void socketOptionsRead(long options, long[] out);

    /** {@code recvMaxSize} negative for the socket's own. */
    static native long endpointOptionsNew(long recvMaxSize);

    /** {@code ca}, {@code cert}, {@code key} and {@code serverName} {@code null} for none. */
    static native long tlsConfigNew(int authMode, byte[] ca, byte[] cert, byte[] key, String serverName);

    // ---- the surface of every socket ----

    /** {@code options} 0 for the defaults. */
    static native long socketNew(int type, long context, long options);

    static native long rawSocketOpen(long context, int protocol, long options);

    /** {@code options} 0 for the socket's own: the op. */
    static native long socketDial(int type, long socket, String url, long options);

    /** The URL dialled, {@code null} for again. */
    static native String socketDialOpWait(int type, long op);

    static native long socketListen(int type, long socket, String url, long options);

    /** The endpoint bound, {@code null} for again. */
    static native String socketListenOpWait(int type, long op);

    static native String socketDialNonblocking(int type, long socket, String url);

    /** {@code queue} 0 removes the gate. */
    static native void socketNotify(int type, long socket, long queue);

    static native long socketPipeCount(int type, long socket);

    static native PipeInfo[] socketPipeInfos(int type, long socket);

    static native int socketProtocol(int type, long socket);

    /** nng_close. */
    static native void socketClose(int type, long socket);

    /** A try: the next body, {@code null} for again. */
    static native byte[] socketRecv(int type, long socket);

    /** The op. */
    static native long socketSend(int type, long socket, byte[] body);

    static native boolean socketSendOpWait(int type, long op);

    static native void socketTrySend(int type, long socket, byte[] body);

    /** {queued, dropped} into {@code out}. */
    static native void socketBroadcast(int type, long socket, byte[] body, long[] out);

    static native long socketContext(int type, long socket, boolean implicit);

    // ---- what one socket type adds ----

    static native long reqResendTimeUs(long socket);

    static native long socketDropped(int type, long socket);

    static native long surveyorSurveyTimeUs(long socket);

    static native long surveyorDiscardedLate(long socket);

    static native long pair1DroppedOverTtl(long socket);

    static native long pair1MaxTtl(long socket);

    static native void subSubscribe(long socket, byte[] prefix);

    static native void subUnsubscribe(long socket, byte[] prefix);

    static native byte[][] subSubscriptions(long socket);

    static native long subDiscarded(long socket);

    // ---- contexts, named by their socket's type ----

    static native long ctxId(int type, long context);

    static native long ctxSend(int type, long context, byte[] body);

    static native boolean ctxSendOpWait(int type, long op);

    /** A try: the next body, {@code null} for again. */
    static native byte[] ctxRecv(int type, long context);

    // ---- the raw socket and the device ----

    /** A try: {@code null} for again. */
    static native Received rawSocketRecv(long socket);

    static native long rawSocketSend(long socket, byte[] header, byte[] body);

    /** The pipe, -1 for again. */
    static native long rawSocketSendOpWait(long op);

    static native long rawSocketSendTo(long socket, long pipe, byte[] header, byte[] body);

    static native boolean rawSocketSendToOpWait(long op);

    /** To every pipe, or every pipe but {@code pipe} when {@code excluding}: {queued, dropped} into {@code out}. */
    static native void rawSocketSendToAll(long socket, boolean excluding, long pipe, byte[] header, byte[] body,
            long[] out);

    static native long device(long first, long second);

    /** True with {forwarded, dropped} in {@code out}, false for again. */
    static native boolean deviceOpWait(long op, long[] out);

    // ---- the pipe-event queue ----

    static native long pipeQueueNew(long boundMs);

    /** The next event's handle, 0 for again. */
    static native long pipeQueueRecv(long queue);

    static native long pipeQueueDropped(long queue);

    static native int pipeEventKind(long event);

    static native PipeInfo pipeEventInfo(long event);

    static native void pipeEventAccept(long event);

    /** {@code cause} {@code null} for none. */
    static native void pipeEventReject(long event, String cause);
}
