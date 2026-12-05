package net.doodleshnookie.weida.nats;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * Core NATS for the JVM and Android: a Java client over libweida_nats, the C
 * ABI of the weida-nats client, through one JNI library
 * (docs/libraries/nats-jvm.md). {@link #connectAsync} gets a
 * {@link Connection}: publish with optional headers, subscriptions with
 * queue groups ({@link Subscription}), request-reply with a mandatory
 * window, the server's refusals ({@link Refusals}). The values a caller
 * reads ({@link Message}, {@link RemoteInfo}, {@link State}, {@link Refusal})
 * are copied out when they arrive; the ones it builds
 * ({@link ConnectOptions}, {@link TlsConfig}) are immutable and refused
 * where they are built. Every failure is a {@link NatsException}, told
 * apart by its {@link NatsException#kind() kind}: the Python package's class
 * names, {@code "NoResponders"} and {@code "RequestTimeout"} among them.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}; a closed
 * object throws kind {@code "Closed"} without calling C. Every waiting
 * operation exists twice: {@code xAsync(..)} returns a
 * {@link CompletableFuture}, whose {@code cancel} cancels the operation, and
 * {@code x(.., timeout, unit)} blocks for it, throwing kind
 * {@code "RequestTimeout"} ({@link NatsException.Code#AGAIN}) when the
 * timeout passes.
 *
 * <p>The jar carries the JNI library and libweida_nats for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_nats,
 * the one weida-jvm opens too. The system properties
 * {@code weida.nats.jni.path} and {@code weida.nats.native.path} override
 * both (docs/libraries/weida-jvm.md section 6).
 */
public final class Nats {
    private Nats() {}

    /**
     * Every constant of {@code weida_nats.h} by name
     * ({@code WEIDA_NATS_DEFAULT_PING_INTERVAL_MS}, ...), in the header's
     * order, unmodifiable.
     */
    public static final Map<String, Long> CONSTANTS = constants();

    /** The status of the fast no-responder answer, which {@link Message#status()} carries: 503. */
    public static final int NO_RESPONDERS = (int) constant("WEIDA_NATS_NO_RESPONDERS_STATUS");
    /** The default port of a NATS server: 4222. */
    public static final int DEFAULT_PORT = (int) constant("WEIDA_NATS_PORT");
    /**
     * What an inbox subject starts with unless
     * {@link ConnectOptions.Builder#inboxPrefix} says otherwise. A literal: the
     * C header cannot carry a string constant.
     */
    public static final String INBOX_PREFIX = "_INBOX.";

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
     * The value of the constant {@code name} of {@code weida_nats.h}, e.g.
     * {@code constant("WEIDA_NATS_DEFAULT_PING_INTERVAL_MS")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_nats.h defines no constant " + name);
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
     * or of this package's libweida_nats (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_nats does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /**
     * Whether the subscription {@code pattern} selects {@code subject}, by the
     * server's own rule: {@code *} is exactly one token and {@code >} one or
     * more, last.
     */
    public static boolean matches(String pattern, String subject) {
        return Native.subjectMatches(Values.text("pattern", pattern), Values.text("subject", subject));
    }

    /**
     * Throws kind {@code "InvalidSubject"}, its
     * {@link NatsException#condition() condition} the rule, where
     * {@code subject} is not one this client will publish to: empty, an empty
     * token, whitespace, or a wildcard (wildcards are for subscriptions).
     */
    public static void checkPublishSubject(String subject) {
        Native.checkPublishSubject(Values.text("subject", subject));
    }

    /** Throws kind {@code "InvalidSubject"} where {@code subject} is not a legal subscription pattern. */
    public static void checkSubscribeSubject(String subject) {
        Native.checkSubscribeSubject(Values.text("subject", subject));
    }

    /** Throws kind {@code "InvalidSubject"} where {@code group} is not a legal queue group name. */
    public static void checkQueueGroup(String group) {
        Native.checkQueueGroup(Values.text("group", group));
    }

    /** {@link #connectAsync(String, int, ConnectOptions)} with the default options. */
    public static CompletableFuture<Connection> connectAsync(String host, int port) {
        return connectAsync(host, port, null);
    }

    /**
     * Connects to {@code host}:{@code port} and completes with a
     * {@link Connection} that owns a reactor of
     * {@link ConnectOptions#workerThreads()} threads (one by default): the
     * {@code INFO} read, the {@code CONNECT} sent and the {@code PONG} that
     * confirms it, bounded together by the handshake timeout. {@code options}
     * {@code null} are the defaults. A signer the credentials name is asked
     * on a thread of the common pool while the connect is awaited.
     * Everything this package or the library refuses is thrown here, before
     * anything is dialled; cancelling the future aborts the connect.
     */
    public static CompletableFuture<Connection> connectAsync(String host, int port, ConnectOptions options) {
        Values.text("host", host);
        Values.count("port", port, 65535);
        int threads = options != null ? options.workerThreads().orElse(1) : 1;
        return Connection.connecting(new Reactor(threads), host, port, options);
    }

    /** {@link #connectAsync(String, int, ConnectOptions)}, waiting up to {@code timeout}. */
    public static Connection connect(String host, int port, ConnectOptions options, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, connectAsync(host, port, options), timeout, unit);
    }
}
