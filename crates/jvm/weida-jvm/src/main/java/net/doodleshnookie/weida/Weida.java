package net.doodleshnookie.weida;

/**
 * weida for the JVM and Android: a Java API over libweida, the C ABI of weida,
 * through one JNI library (docs/libraries/weida-jvm.md).
 *
 * <p>Every class mirrors one C handle and is {@link AutoCloseable}; a closed or
 * consumed object throws {@link WeidaException} with
 * {@link WeidaException.Code#CLOSED} without calling C. Every waiting operation
 * exists twice: {@code xAsync(..)} returns a {@link java.util.concurrent.CompletableFuture},
 * whose {@code cancel} cancels the operation, and {@code x(.., timeout, unit)}
 * blocks for it, throwing {@code AGAIN} when the timeout passes.
 *
 * <p>The jar carries the JNI library and libweida for each platform it was
 * built on, extracted to a cache directory at first use; on Android the APK
 * carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida, and
 * the protocol packages share it. The system properties
 * {@code weida.jni.path} and {@code weida.native.path} override both
 * (docs/libraries/weida-jvm.md section 6).
 */
public final class Weida {
    private Weida() {}

    /** The version of the loaded libweida, e.g. {@code "0.1.0-alpha.11-dev"}. */
    public static String version() {
        return Native.version();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /**
     * The native library weida opened: the path of weida-native-full's
     * libweida_full, or of this package's libweida (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }
}
