package net.doodleshnookie.weida.http;

import net.doodleshnookie.weida.core.Library;

/**
 * weida-http's JNI library ({@code src/main/c/weida_http_jni.c}) and the
 * libweida_http it opens, the one {@link Library} of this package: its static
 * natives are one per function of {@code weida_http.h} or a few of them; its
 * instance natives, the overrides of {@link Library}, are the shared JNI
 * sources' (crates/jvm/shared/src). Handles are the C pointers as
 * {@code long}. No method blocks except {@link #poll}: every try and op wait
 * passes {@code timeout_ms = 0}. {@code -WEIDA_HTTP_EAGAIN} is returned, not
 * thrown: a method returning a handle returns 0, one returning an object
 * {@code null}, one returning whether it is done {@code false}, a bind wait
 * -1 and {@link #bodyReaderChunk} {@link #CHUNK_AGAIN}. Any other failure
 * throws an {@link HttpException}.
 */
final class Native extends Library {
    /** Loaded and opened with the first use of this class (the loader rule of {@link Library#open}). */
    static final Native LIBRARY = open(new Native());

    /** What {@link #bodyReaderChunk} answers. */
    static final int CHUNK_AGAIN = 0;
    static final int CHUNK_TAKEN = 1;
    static final int CHUNK_END = 2;

    private Native() {
        super("weida-http", "weida_http");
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
        return HttpException.of(code);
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
        if (handle != 0) {
            LIBRARY.drop(kind, handle);
        }
    }

    static native String version();

    static native String strerror(int code);

    /** The name of every constant of {@code weida_http.h}, in its order; {@link #constantValues} their values. */
    static native String[] constantNames();

    static native long[] constantValues();

    // ---- statuses, URLs, fields ----

    /** {@code code} 0 to 65535. */
    static native boolean statusIsInformational(int code);

    static native boolean statusIsSuccess(int code);

    static native boolean statusIsRedirection(int code);

    /** {host, pathAndQuery, authority}, the scheme in {@code numbers[0]} and the port in {@code numbers[1]}. */
    static native String[] urlParse(String text, int[] numbers);

    /** Throws the library's verdict on one field. */
    static native void fieldsCheck(String name, byte[] value);

    static native long fieldsBuild(String[] names, byte[][] values, boolean[] sensitive);

    // ---- limits, TLS, options ----

    /** The four limits, -1 for the library's default each. */
    static native long limitsNew(long[] values);

    /** Anchor i is the file {@code paths[i]} where that is not {@code null}, else the PEM {@code pems[i]}. */
    static native long tlsClientNew(byte[][] pems, String[] paths, byte[] chain, byte[] key, boolean verify);

    static native long tlsServerNew(byte[] chain, byte[] key, byte[][] clientCa, int clientAuth);

    /** {@code tls} and {@code limits} 0 for none, {@code protocol} -1 and each of the six values -1 for the default. */
    static native long clientOptionsNew(long tls, int protocol, long[] values, long limits);

    static native void clientOptionsValidate(long options);

    /** {@code limits} 0 for none, each of the eight values -1 for the default. */
    static native long serverOptionsNew(long[] values, long limits);

    static native void serverOptionsValidate(long options);

    // ---- the context and the client ----

    static native long contextOwned(long workerThreads);

    /** {@code options} 0 for the defaults. */
    static native long clientNew(long context, long options);

    /** {@code fields} 0 for none, {@code body} {@code null} for none. */
    static native long clientRequest(long client, String method, String url, long fields, byte[] body);

    static native long clientRequestOpWait(long op);

    static native long clientOpen(long client, String method, String url, long fields);

    static native long clientOpenOpWait(long op);

    static native long openRequestWrite(long request, byte[] data);

    static native boolean openRequestWriteOpWait(long op);

    /** {@code trailers} 0 for none. */
    static native long openRequestFinish(long request, long trailers);

    static native long openRequestFinishOpWait(long op);

    static native int responseStatus(long response);

    static native int responseVersion(long response);

    /** name, value, name, value: {@link Fields#received}'s pairs. */
    static native Object[] responseFields(long response);

    static native long responseTakeBody(long response);

    // ---- bodies that arrive ----

    /** {@link #CHUNK_TAKEN} with the chunk in {@code out[0]}, {@link #CHUNK_END}, or {@link #CHUNK_AGAIN}. */
    static native int bodyReaderChunk(long reader, byte[][] out);

    /** The declared length, -1 for none. */
    static native long bodyReaderContentLength(long reader);

    /** The trailers' pairs, {@code null} before the body ended. */
    static native Object[] bodyReaderTrailers(long reader);

    static native long bodyReaderCollect(long reader, long max);

    static native byte[] bodyReaderCollectOpWait(long op);

    // ---- the server ----

    /** {@code options} 0 for the defaults. */
    static native long serverNew(long context, long options);

    static native long serverAccept(long server);

    static native long serverBindTcp(long server, String address);

    static native long serverBindTls(long server, String address, long tls);

    static native long serverBindQuic(long server, String address, long tls);

    /** The port, the address text in {@code address[0]}; -1 for again. */
    static native int serverBindTcpOpWait(long op, String[] address);

    static native int serverBindTlsOpWait(long op, String[] address);

    static native int serverBindQuicOpWait(long op, String[] address);

    static native long serverClose(long server);

    static native boolean serverCloseOpWait(long op);

    static native String exchangeMethod(long exchange);

    static native int exchangeScheme(long exchange);

    static native String exchangeAuthority(long exchange);

    static native String exchangePath(long exchange);

    static native int exchangeVersion(long exchange);

    static native String exchangePeer(long exchange);

    static native Object[] exchangeFields(long exchange);

    static native long exchangeTakeBody(long exchange);

    /** Takes the responder (once), starts the answer and drops the responder; {@code fields} 0 for none. */
    static native long exchangeRespond(long exchange, int status, long fields);

    static native long exchangeRespondBytes(long exchange, int status, long fields, byte[] body);

    static native long responderRespondOpWait(long op);

    static native boolean responderRespondBytesOpWait(long op);

    static native long bodyWriterWrite(long writer, byte[] data);

    static native boolean bodyWriterWriteOpWait(long op);

    /** {@code trailers} 0 for none. */
    static native long bodyWriterFinish(long writer, long trailers);

    static native boolean bodyWriterFinishOpWait(long op);
}
