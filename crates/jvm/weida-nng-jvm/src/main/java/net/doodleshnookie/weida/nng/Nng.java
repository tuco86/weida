package net.doodleshnookie.weida.nng;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Wait;

/**
 * nanomsg/NNG's Scalability Protocols for the JVM and Android: Java sockets
 * over libweida_nng, the C ABI of weida-nng (an SP implementation with no C
 * library of its own), through one JNI library
 * (docs/libraries/nng-jvm.md). A {@link Context} owns a reactor, the
 * {@code inproc://} namespace and the socket ceiling; the eleven protocols are
 * one class each ({@link ReqSocket}, {@link RepSocket}, {@link PushSocket},
 * {@link PullSocket}, {@link PubSocket}, {@link SubSocket},
 * {@link Pair0Socket}, {@link Pair1Socket}, {@link SurveyorSocket},
 * {@link RespondentSocket}, {@link BusSocket}), and {@link RawSocket} hands
 * the protocol header to the application; REQ, REP, SURVEYOR and RESPONDENT
 * open contexts of their own ({@link ReqContext}, {@link ReplyContext},
 * {@link SurveyContext}). A socket is opened with {@link SocketOptions}
 * ({@link Tls} for {@code tls+tcp://}), dials and listens with
 * {@link EndpointOptions}, says what it is connected to
 * ({@link PipeInfo}), and lets an application admit or refuse a connection
 * before it becomes a pipe ({@link PipeEvents}). Every failure is an
 * {@link NngException}, told apart by its {@link NngException#kind() kind}.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}; a closed
 * object throws kind {@code "Closed"} without calling C. Every waiting
 * operation exists twice: {@code xAsync(..)} returns a
 * {@link CompletableFuture}, whose {@code cancel} cancels the operation, and
 * {@code x(.., timeout, unit)} blocks for it, throwing kind
 * {@code "ETIMEDOUT"} ({@link NngException.Code#AGAIN}) when the timeout
 * passes. A payload is a {@code byte[]} both ways.
 *
 * <p>The jar carries the JNI library and libweida_nng for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_nng,
 * the one weida-jvm opens too. The system properties
 * {@code weida.nng.jni.path} and {@code weida.nng.native.path} override both
 * (docs/libraries/weida-jvm.md section 6).
 */
public final class Nng {
    private Nng() {}

    /**
     * Every constant of {@code weida_nng.h} by name ({@code
     * WEIDA_NNG_PROTOCOL_REQ}, ...), in the header's order, unmodifiable.
     */
    public static final Map<String, Long> CONSTANTS = constants();

    /** How many sockets a context admits by default. */
    public static final long DEFAULT_MAX_SOCKETS = constant("WEIDA_NNG_DEFAULT_MAX_SOCKETS");
    /** How many pipes a socket admits by default. */
    public static final long DEFAULT_MAX_PIPES = constant("WEIDA_NNG_DEFAULT_MAX_PIPES");
    /** {@code NNG_OPT_RECVMAXSZ}'s default here, 1 MiB, where NNG's is unlimited. */
    public static final long DEFAULT_RECV_MAX_SIZE = constant("WEIDA_NNG_DEFAULT_RECV_MAX_SIZE");
    /** The deepest a send or receive queue may be. */
    public static final long MAX_QUEUE_DEPTH = constant("WEIDA_NNG_MAX_QUEUE_DEPTH");
    /** NNG's own ceiling of {@code NNG_OPT_MAXTTL}. */
    public static final long NNG_MAX_TTL = constant("WEIDA_NNG_NNG_MAX_TTL");
    /** The ceiling the SP specifications allow. */
    public static final long SPEC_MAX_TTL = constant("WEIDA_NNG_SPEC_MAX_TTL");
    /** {@code NNG_MAXADDRLEN}: the longest URL. */
    public static final long NNG_MAXADDRLEN = constant("WEIDA_NNG_MAXADDRLEN");
    /** How long a context's shutdown waits for its sockets by default. */
    public static final long DEFAULT_CLOSE_BUDGET_MS = constant("WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS");
    /** A survey's deadline by default. */
    public static final long DEFAULT_SURVEY_TIME_MS = constant("WEIDA_NNG_DEFAULT_SURVEY_TIME_MS");
    /** How long a REQ waits before it sends a request again, by default. */
    public static final long DEFAULT_RESEND_TIME_MS = constant("WEIDA_NNG_DEFAULT_RESEND_TIME_MS");
    /** How long a connection may take to become a pipe by default; also an unanswered pipe question's bound. */
    public static final long DEFAULT_HANDSHAKE_TIMEOUT_MS = constant("WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS");
    /** How many events a pipe-event stream holds unread before it drops the told ones and rejects questions. */
    public static final long PIPE_QUEUE_CAPACITY = constant("WEIDA_NNG_PIPE_QUEUE_CAPACITY");

    /**
     * The eleven protocols by the name {@link NngSocket#protocol()} answers
     * and {@link RawSocket} takes, to the library's wire constant, in the
     * library's table's order, unmodifiable. PAIR v0 is {@code "pair0"},
     * where NNG says {@code "pair"}. Checked against the library's own table
     * when this class loads, so a protocol the library adds is not
     * unreachable.
     */
    public static final Map<String, Integer> PROTOCOLS = protocols();

    private static final Map<Integer, String> PROTOCOL_NAMES = names(PROTOCOLS);

    /**
     * The 50 rows of {@code nng_options(5)} as the library answers them,
     * honoured and refused, unmodifiable.
     */
    public static final List<NngOption> OPTIONS = options();

    private static final Map<String, NngOption> OPTIONS_BY_NAME = byName(OPTIONS);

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
     * The value of the constant {@code name} of {@code weida_nng.h}, e.g.
     * {@code constant("WEIDA_NNG_PROTOCOL_REQ")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_nng.h defines no constant " + name);
        }
        return value;
    }

    private static Map<String, Integer> protocols() {
        String[] names = {"pair0", "pair1", "pub", "sub", "req", "rep", "push", "pull", "surveyor", "respondent", "bus"};
        Map<Integer, String> byConstant = new HashMap<Integer, String>();
        for (String name : names) {
            byConstant.put((int) constant("WEIDA_NNG_PROTOCOL_" + name.toUpperCase(java.util.Locale.ROOT)), name);
        }
        Map<String, Integer> map = new LinkedHashMap<String, Integer>();
        Set<Integer> table = new HashSet<Integer>();
        for (int protocol : Native.protocols()) {
            table.add(protocol);
            String name = byConstant.get(protocol);
            if (name == null) {
                throw new IllegalStateException("libweida_nng has a protocol " + protocol
                        + " this package does not name; weida-nng-jvm is older than the library");
            }
            map.put(name, protocol);
        }
        if (!table.equals(byConstant.keySet())) {
            throw new IllegalStateException("libweida_nng's protocol table lacks " + byConstant.keySet());
        }
        return Collections.unmodifiableMap(map);
    }

    private static Map<Integer, String> names(Map<String, Integer> protocols) {
        Map<Integer, String> map = new HashMap<Integer, String>();
        for (Map.Entry<String, Integer> entry : protocols.entrySet()) {
            map.put(entry.getValue(), entry.getKey());
        }
        return map;
    }

    /** The name of a protocol constant, {@code null} for one the library does not have. */
    static String protocolName(int protocol) {
        return PROTOCOL_NAMES.get(protocol);
    }

    private static List<NngOption> options() {
        long n = Native.optionCount();
        List<NngOption> rows = new ArrayList<NngOption>();
        for (long i = 0; i < n; i++) {
            rows.add(NngOption.row(i));
        }
        return Collections.unmodifiableList(rows);
    }

    private static Map<String, NngOption> byName(List<NngOption> rows) {
        Map<String, NngOption> map = new HashMap<String, NngOption>();
        for (NngOption row : rows) {
            map.put(row.name(), row);
        }
        return map;
    }

    /** {@code option("NNG_OPT_RECVMAXSZ")}: one row of {@code nng_options(5)}, or {@code null} for a name NNG does not have. */
    public static NngOption option(String name) {
        return OPTIONS_BY_NAME.get(Objects.requireNonNull(name, "name"));
    }

    /** The version of the native library this package opened, which is the package's own (the loader refuses another). */
    public static String version() {
        return Native.version();
    }

    /**
     * The native library this package opened: the path of
     * weida-native-full's libweida_full (then the same file weida-jvm opened),
     * or of this package's libweida_nng (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_nng does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /**
     * {@code nng_device()}: forwards messages between two raw sockets, in
     * both directions, until either is closed, and completes with what it
     * forwarded and dropped. The tag stack passes through, and a PAIR v1
     * hop count is bounded by {@code maxTtl}. Fails kind {@code "ENOTSUP"}
     * when the protocols do not pair; cancelling the future stops the
     * forwarding.
     */
    public static CompletableFuture<Forwarding> deviceAsync(final RawSocket first, final RawSocket second) {
        Objects.requireNonNull(first, "first");
        Objects.requireNonNull(second, "second");
        return Wait.onOp(Native.LIBRARY, first, Kind.DEVICE_OP, new Wait.OpAttempt() {
            private final long[] out = new long[2];

            @Override
            protected long start() {
                long a = first.lease();
                try {
                    long b = second.lease();
                    try {
                        return Native.device(a, b);
                    } finally {
                        second.unlease();
                    }
                } finally {
                    first.unlease();
                }
            }

            @Override
            protected Object attempt(long op) {
                return Native.deviceOpWait(op, out) ? new Forwarding(out[0], out[1]) : Wait.AGAIN;
            }
        });
    }

    /** {@link #deviceAsync}, waiting up to {@code timeout}; a timeout stops the forwarding as a cancel does. */
    public static Forwarding device(RawSocket first, RawSocket second, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Wait.get(Native.LIBRARY, deviceAsync(first, second), timeout, unit);
    }
}
