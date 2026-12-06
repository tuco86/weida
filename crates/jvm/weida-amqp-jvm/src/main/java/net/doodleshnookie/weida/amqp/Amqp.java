package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * AMQP 1.0 for the JVM and Android: a Java client over libweida_amqp, the C
 * ABI of the weida-amqp client, through one JNI library
 * (docs/libraries/amqp-jvm.md). {@link #connectAsync} opens a
 * {@link Connection}; a connection begins {@link Session}s, and a session
 * attaches {@link Link}s, which send {@link Message}s and receive
 * {@link Delivery}s. The values a caller builds ({@link Message},
 * {@link Source}, {@link Target}, {@link TlsClient}, {@link ConnectOptions},
 * {@link BeginOptions}, {@link AttachOptions}, {@link Disposition}) are
 * immutable, built with a builder, and refused where they are built; the
 * ones it reads ({@link Delivery}, {@link Outcome}, {@link Credit},
 * {@link Windows}, {@link Negotiated}, {@link RemoteOpen}, ...) are copied
 * out when they arrive. {@link AmqpValue} is the codec of the values the
 * library carries encoded. Every failure is an {@link AmqpException}, told
 * apart by its {@link AmqpException#kind() kind}.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}; a closed
 * object throws {@link AmqpException.Code#CLOSED} without calling C. Every
 * waiting operation exists twice: {@code xAsync(..)} returns a
 * {@link CompletableFuture}, whose {@code cancel} cancels the operation, and
 * {@code x(.., timeout, unit)} blocks for it, throwing kind
 * {@code "Timeout"} ({@link AmqpException.Code#AGAIN}) when the timeout
 * passes.
 *
 * <p>The jar carries the JNI library and libweida_amqp for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_amqp,
 * the one weida-jvm opens too. The system properties
 * {@code weida.amqp.jni.path} and {@code weida.amqp.native.path} override
 * both (docs/libraries/weida-jvm.md section 6).
 *
 * <p>This is a client: it connects, and the peer is a broker or another
 * container that listens.
 */
public final class Amqp {
    private Amqp() {}

    /** Every constant of {@code weida_amqp.h} by name, in the header's order, unmodifiable. */
    public static final Map<String, Long> CONSTANTS = constants();

    /** {@code amqp}'s port, 5672. */
    public static final int PORT = (int) constant("WEIDA_AMQP_PORT");
    /** {@code amqps}'s port, 5671: TLS from the first octet. */
    public static final int SECURE_PORT = (int) constant("WEIDA_AMQP_SECURE_PORT");
    /** The max-frame-size a connect declares unless told otherwise. */
    public static final long DEFAULT_MAX_FRAME_SIZE = constant("WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE");
    /** The idle time-out a connect enforces unless told otherwise, in milliseconds. */
    public static final long DEFAULT_IDLE_TIME_OUT_MS = constant("WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS");
    /** The channel-max a connect declares unless told otherwise. */
    public static final int DEFAULT_CHANNEL_MAX = (int) constant("WEIDA_AMQP_DEFAULT_CHANNEL_MAX");
    /** How long the handshakes may take unless told otherwise, in milliseconds. */
    public static final long DEFAULT_HANDSHAKE_TIMEOUT_MS = constant("WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS");
    /** How long a close waits for the peer's unless told otherwise, in milliseconds. */
    public static final long DEFAULT_CLOSE_BUDGET_MS = constant("WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS");
    /** How long one write may stall unless told otherwise, in milliseconds. */
    public static final long DEFAULT_WRITE_TIMEOUT_MS = constant("WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS");
    /** How many addresses of a host are tried unless told otherwise. */
    public static final long DEFAULT_MAX_RESOLVED_ADDRESSES = constant("WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES");
    /** A session's windows unless told otherwise, in transfer frames. */
    public static final long DEFAULT_WINDOW = constant("WEIDA_AMQP_DEFAULT_WINDOW");
    /** A session's handle-max unless told otherwise. */
    public static final long DEFAULT_HANDLE_MAX = constant("WEIDA_AMQP_DEFAULT_HANDLE_MAX");
    /** A link's max-message-size unless told otherwise. */
    public static final long DEFAULT_MAX_MESSAGE_SIZE = constant("WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE");
    /** The longest handshake, close or write timeout, in milliseconds. */
    public static final long MAX_TIMEOUT_MS = constant("WEIDA_AMQP_MAX_TIMEOUT_MS");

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
     * The value of the constant {@code name} of {@code weida_amqp.h}, e.g.
     * {@code constant("WEIDA_AMQP_SASL_CODE_AUTH")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_amqp.h defines no constant " + name);
        }
        return value;
    }

    /**
     * The condition this client answers a frame on an in-range but unmapped
     * channel with ({@code amqp:not-allowed}).
     */
    public static String unmappedChannelCondition() {
        return Native.unmappedChannelCondition();
    }

    /** The version of the native library this package opened, which is the package's own (the loader refuses another). */
    public static String version() {
        return Native.version();
    }

    /**
     * The native library this package opened: the path of
     * weida-native-full's libweida_full (then the same file weida-jvm opened),
     * or of this package's libweida_amqp (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_amqp does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /** {@link #connectAsync(String, int, ConnectOptions)} with {@link ConnectOptions#defaults()}. */
    public static CompletableFuture<Connection> connectAsync(String host, int port) {
        return connectAsync(host, port, ConnectOptions.defaults());
    }

    /**
     * Opens a connection to {@code host}:{@code port}: the header exchange,
     * the TLS and SASL dialogs if they were asked for, and {@code open} on
     * channel 0; completes with the {@link Connection}. The reactor of
     * {@code workerThreads} threads is made for this connection and is the
     * connection's.
     */
    public static CompletableFuture<Connection> connectAsync(final String host, final int port,
            final ConnectOptions options) {
        Values.text("host", host);
        Values.bounded("port", port, Values.U16);
        Objects.requireNonNull(options, "options");
        return Wait.onOp(Native.LIBRARY, null, Kind.CONNECTION_CONNECT_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                long o = options.build();
                try {
                    return Native.connect(options.workerThreads(), host, port, o);
                } finally {
                    Native.release(Kind.CONNECTION_OPTIONS, o);
                }
            }

            @Override
            protected Object attempt(long op) {
                long c = Native.connectOpWait(op);
                return c == 0 ? Wait.AGAIN : new Connection(c);
            }
        });
    }

    /** {@link #connectAsync(String, int)}, waiting up to {@code timeout}. */
    public static Connection connect(String host, int port, long timeout, TimeUnit unit)
            throws InterruptedException {
        return AmqpHandle.get(connectAsync(host, port), timeout, unit);
    }

    /** {@link #connectAsync(String, int, ConnectOptions)}, waiting up to {@code timeout}. */
    public static Connection connect(String host, int port, ConnectOptions options, long timeout, TimeUnit unit)
            throws InterruptedException {
        return AmqpHandle.get(connectAsync(host, port, options), timeout, unit);
    }
}
