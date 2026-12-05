package net.doodleshnookie.weida;

import net.doodleshnookie.weida.core.Library;

/**
 * weida's JNI library ({@code src/main/c/weida_jni.c}) and the libweida it
 * opens, the one {@link Library} of this package: its static natives are one
 * per function of {@code weida.h} or a few of them; its instance natives,
 * the overrides of {@link Library}, are the shared JNI sources'
 * (crates/jvm/shared/src). Handles are the C pointers as {@code long}. No
 * method blocks except {@link #poll}: every try and op wait passes
 * {@code timeout_ms = 0}. {@code -WEIDA_EAGAIN} is returned, not thrown: a
 * method returning a handle returns 0, one returning a count -1, one
 * returning nothing 0 (again) or 1 (done). Any other failure throws a
 * {@link WeidaException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    private Native() {
        super("weida", "weida");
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
        return WeidaException.of(code);
    }

    @Override
    protected void systemLoad(String path) {
        System.load(path);
    }

    @Override
    protected void systemLoadLibrary(String name) {
        System.loadLibrary(name);
    }

    static native String version();

    static native String strerror(int code);

    static native long runtimeConfigNew();

    static native void runtimeConfigSetWorkerThreads(long cfg, int threads);

    static native void runtimeConfigSetShutdownTimeoutMs(long cfg, long ms);

    static native long runtimeOwned(long cfg);

    static native long runtimeListener(long rt);

    static native long runtimeRequester(long rt, long tls);

    static native long runtimeShutdown(long rt);

    static native int runtimeShutdownOpWait(long op);

    static native long trustNew();

    static native void trustAddPin(long trust, String fingerprint);

    static native void trustAddAnchor(long trust, byte[] pem);

    static native void trustAddAnchorFile(long trust, String path);

    static native long identityGenerate();

    static native long identityGenerateFor(String[] names);

    static native long identityFromPem(byte[] cert, byte[] key);

    static native long identityFromPemFile(String path);

    static native long identityFromPemFiles(String certChain, String key);

    static native String identityFingerprint(long identity);

    static native byte[] identityCertificatePem(long identity);

    static native byte[] identityToPem(long identity);

    static native long clientTlsNew(long trust);

    static native void clientTlsSetIdentity(long tls, long identity);

    static native long serverTlsNew(long identity);

    static native void serverTlsRequireClient(long tls, long trust);

    static native void serverTlsRequireAnyKey(long tls);

    static native long transferMetaNew();

    static native void transferMetaSetContentType(long meta, String contentType);

    static native long listenerBindQuic(long listener, String addr, long tls);

    static native long listenerBindQuicOpWait(long op);

    static native long listenerBindInproc(long listener, String bus);

    static native long listenerReplier(long listener, String path);

    static native String bindingLocalAddr(long binding);

    static native String localBindingBus(long binding);

    static native String replierPath(long replier);

    static native long replierAccept(long replier);

    static native long incomingRequestMeta(long request);

    static native long incomingRequestTakeBody(long request);

    static native long incomingRequestReply(long request, long meta);

    static native long incomingRequestReplyOpWait(long op);

    static native long requesterConnect(long requester, String url);

    static native int requesterConnectOpWait(long op);

    static native long requesterRequest(long requester, byte[] body);

    static native long requesterRequestOpWait(long op);

    /** {@code which}: 0 endpoint, 1 content type, 2 topic, 3 peer fingerprint. */
    static native String incomingMetaString(long meta, int which);

    /** Writes content_len and sequence to {@code out}; bit 0 and bit 1 say which are present. */
    static native int incomingMetaNumbers(long meta, long[] out);

    /** The DER of each certificate the sender presented, leaf first; {@code null} when the chain is absent. */
    static native byte[][] incomingMetaPeerChain(long meta);

    static native long incomingTransferMeta(long transfer);

    static native int incomingTransferRead(long transfer, byte[] buf, int off, int len);

    static native long incomingTransferCollect(long transfer, long maxBytes);

    static native byte[] incomingTransferCollectOpWait(long op, long[] metaOut);

    static native int outgoingTransferWrite(long transfer, byte[] buf, int off, int len);

    static native long outgoingTransferFinish(long transfer);

    static native long deliveryDelivered(long delivery);

    static native int deliveryDeliveredOpWait(long op);
}
