package net.doodleshnookie.weida.http;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * HTTP/1.1, HTTP/2 and HTTP/3 for the JVM and Android: a Java client and
 * server over libweida_http, the C ABI of the Rust weida-http library,
 * through one JNI library (docs/libraries/http-jvm.md). A {@link Client}
 * sends requests to any origin over pooled connections and completes with a
 * {@link Response} whose {@link Body} streams; a {@link Server} binds TCP,
 * TLS and QUIC listeners and hands out one {@link Exchange} per request,
 * pulled and answered once. The values a caller builds ({@link Fields},
 * {@link Url}, {@link Limits}, {@link ClientTls}, {@link ServerTls},
 * {@link ClientOptions}, {@link ServerOptions}) are refused where they are
 * built. Every failure is an {@link HttpException}, told apart by its
 * {@link HttpException#kind() kind}.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}; a closed
 * object throws {@link HttpException.Code#CLOSED} without calling C. Every
 * waiting operation exists twice: {@code xAsync(..)} returns a
 * {@link java.util.concurrent.CompletableFuture}, whose {@code cancel}
 * cancels the operation, and {@code x(.., timeout, unit)} blocks for it,
 * throwing kind {@code "Timeout"} ({@link HttpException.Code#AGAIN}) when the
 * timeout passes.
 *
 * <p>The jar carries the JNI library and libweida_http for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_http,
 * the one weida-jvm opens too. The system properties
 * {@code weida.http.jni.path} and {@code weida.http.native.path} override
 * both (docs/libraries/weida-jvm.md section 6).
 */
public final class Http {
    private Http() {}

    /** Every constant of {@code weida_http.h} by name ({@code WEIDA_HTTP_ETOO_LARGE}, ...), in the header's order, unmodifiable. */
    public static final Map<String, Long> CONSTANTS = constants();

    /** The largest head, field section or trailer section this side accepts by default, in bytes ({@link Limits}). */
    public static final long DEFAULT_MAX_HEAD_BYTES = constant("WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES");
    /** The fields in one section this side accepts by default. */
    public static final long DEFAULT_MAX_FIELDS = constant("WEIDA_HTTP_DEFAULT_MAX_FIELDS");
    /** The largest HTTP/1.1 chunk-size line this side accepts by default. */
    public static final long DEFAULT_MAX_CHUNK_LINE = constant("WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE");
    /** The largest HTTP/2 frame payload this side accepts by default: the protocol's default and minimum. */
    public static final long DEFAULT_MAX_FRAME_SIZE = constant("WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE");

    private static Map<String, Long> constants() {
        String[] names = Native.constantNames();
        long[] values = Native.constantValues();
        Map<String, Long> map = new LinkedHashMap<String, Long>();
        for (int i = 0; i < names.length; i++) {
            map.put(names[i], values[i]);
        }
        return Collections.unmodifiableMap(map);
    }

    /**
     * The value of the constant {@code name} of {@code weida_http.h}, e.g.
     * {@code constant("WEIDA_HTTP_STATUS_NOT_FOUND")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_http.h defines no constant " + name);
        }
        return value;
    }

    /** The version of the native library this package opened, which is the package's own (the loader refuses another). */
    public static String version() {
        return Native.version();
    }

    /**
     * The native library this package opened: the path of
     * weida-native-full's libweida_full (then the same file weida-jvm opened),
     * or of this package's libweida_http (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_http does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }
}
