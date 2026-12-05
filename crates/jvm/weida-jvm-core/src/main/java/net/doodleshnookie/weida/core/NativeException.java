package net.doodleshnookie.weida.core;

/**
 * The base of every weida package's exception (docs/c/README.md R9): a
 * failed call of a weida C library, its positive status code and the
 * library's text for the failure. Each package derives its own class, adding
 * its library's codes as an enum and its thread-local record; a caller that
 * handles every weida package alike catches this one.
 */
public abstract class NativeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The C ABI's own codes, the same in every library: nothing was ready within the timeout. */
    public static final int EAGAIN = 100;
    /** A signal reached the waiting thread. */
    public static final int EINTR = 101;
    /** A NULL, an invalid string or an out-of-range argument. */
    public static final int EINVAL = 102;
    /** The object was closed, spent or consumed. */
    public static final int ECLOSED = 103;
    /** The library caught a panic. */
    public static final int EPANIC = 104;

    private final int errno;

    protected NativeException(int errno, String message) {
        super(message);
        this.errno = errno;
    }

    /** The positive status code, e.g. a {@code WEIDA_E*} or {@code WEIDA_MQTT_E*} value. */
    public final int errno() {
        return errno;
    }
}
