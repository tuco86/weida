package net.doodleshnookie.weida.zmq;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * ZeroMQ (ZMTP 3.1) for the JVM and Android, with no libzmq: a Java API over
 * libweida_zmq, the C ABI of the weida-zmq library, through one JNI library
 * (docs/libraries/zmq-jvm.md). A {@link Context} owns a reactor; the eleven
 * socket classes ({@link ReqSocket}, {@link RepSocket},
 * {@link DealerSocket}, {@link RouterSocket}, {@link PubSocket},
 * {@link SubSocket}, {@link XPubSocket}, {@link XSubSocket},
 * {@link PushSocket}, {@link PullSocket}, {@link PairSocket}) are made on
 * one, each with the operations of its pattern only, and five of them split
 * into a sending and a receiving half. A message is a {@link Multipart};
 * options are set by libzmq's names ({@link SocketOptions},
 * {@link ContextOptions}, the table {@link #OPTIONS}); {@link CurveKey},
 * {@link RoutingId} and {@link ZapUserId} are the three identities, and a
 * ZAP handler is a {@link RepSocket} bound to {@link #ZAP_ENDPOINT}. Every
 * failure is a {@link ZmqException}, told apart by its
 * {@link ZmqException#kind() kind}, libzmq's errno name.
 *
 * <p>Every class that holds a C handle is {@link AutoCloseable}. Every
 * waiting operation exists twice: {@code xAsync(..)} returns a
 * {@link CompletableFuture}, whose {@code cancel} cancels the operation, and
 * {@code x(.., timeout, unit)} blocks for it, throwing kind {@code "EAGAIN"}
 * with {@link ZmqException#expired()} true when the timeout passes. A
 * socket's own {@code ZMQ_SNDTIMEO} and {@code ZMQ_RCVTIMEO} stay options,
 * whose expiry is the library's EAGAIN.
 *
 * <p>The jar carries the JNI library and libweida_zmq for each platform it
 * was built on, extracted to a cache directory at first use; on Android the
 * APK carries them. When weida-native-full is on the class path at this
 * package's version, its libweida_full is opened in place of libweida_zmq,
 * the one weida-jvm opens too. The system properties
 * {@code weida.zmq.jni.path} and {@code weida.zmq.native.path} override both
 * (docs/libraries/weida-jvm.md section 6).
 */
public final class Zmq {
    private Zmq() {}

    /** Every constant of {@code weida_zmq.h} by name ({@code WEIDA_ZMQ_EVENT_CONNECTED}, ...), in the header's order, unmodifiable. */
    public static final Map<String, Long> CONSTANTS = constants();

    /** {@code ZMQ_LINGER} as a finite budget, in milliseconds, where libzmq's is infinite. */
    public static final long DEFAULT_CLOSE_BUDGET_MS = constant("WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS");
    /** {@code ZMQ_MAXMSGSIZE}'s default, in bytes, where libzmq's is "no limit". */
    public static final long DEFAULT_MAX_MESSAGE_SIZE = constant("WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE");
    /** {@code ZMQ_MAX_SOCKETS}'s default. */
    public static final long DEFAULT_MAX_SOCKETS = constant("WEIDA_ZMQ_DEFAULT_MAX_SOCKETS");
    /** Where a ZAP handler binds its REP socket (27/ZAP). */
    public static final String ZAP_ENDPOINT = Native.zapEndpoint();

    /**
     * The control words of {@link #proxySteerableAsync}, each one frame of
     * libzmq's own octets to send on the control socket. The frames are
     * shared: do not change them.
     */
    public static final Multipart CONTROL_PAUSE = control("WEIDA_ZMQ_STEER_PAUSE");
    public static final Multipart CONTROL_RESUME = control("WEIDA_ZMQ_STEER_RESUME");
    public static final Multipart CONTROL_TERMINATE = control("WEIDA_ZMQ_STEER_TERMINATE");
    public static final Multipart CONTROL_STATISTICS = control("WEIDA_ZMQ_STEER_STATISTICS");

    /**
     * Every row of the library's option table (98), in its own order:
     * honoured or refused, never silently ignored. Unmodifiable.
     */
    public static final List<ZmqOption> OPTIONS = options();

    private static final Map<String, ZmqOption> BY_NAME = byName();

    private static Map<String, Long> constants() {
        String[] names = Native.constantNames();
        long[] values = Native.constantValues();
        Map<String, Long> map = new LinkedHashMap<String, Long>();
        for (int i = 0; i < names.length; i++) {
            map.put(names[i], values[i]);
        }
        return Collections.unmodifiableMap(map);
    }

    private static Multipart control(String steer) {
        return Multipart.of(Native.steerCommand((int) constant(steer)).getBytes(StandardCharsets.US_ASCII));
    }

    private static List<ZmqOption> options() {
        int count = Native.optionCount();
        List<ZmqOption> rows = new ArrayList<ZmqOption>(count);
        for (int i = 0; i < count; i++) {
            rows.add(new ZmqOption(i));
        }
        return Collections.unmodifiableList(rows);
    }

    private static Map<String, ZmqOption> byName() {
        Map<String, ZmqOption> rows = new HashMap<String, ZmqOption>();
        for (ZmqOption row : OPTIONS) {
            rows.put(row.name(), row);
        }
        return rows;
    }

    /**
     * The value of the constant {@code name} of {@code weida_zmq.h}, e.g.
     * {@code constant("WEIDA_ZMQ_EVENT_ACCEPTED")}.
     *
     * @throws IllegalArgumentException for a name the header does not define
     */
    public static long constant(String name) {
        Long value = CONSTANTS.get(name);
        if (value == null) {
            throw new IllegalArgumentException("weida_zmq.h defines no constant " + name);
        }
        return value;
    }

    /**
     * One row of the option table by libzmq's name, or {@code null} for a
     * name the table does not have, which includes libzmq's read-only
     * options, since those are not set in libzmq either.
     */
    public static ZmqOption option(String name) {
        return BY_NAME.get(name);
    }

    /** The version of the native library this package opened, which is the package's own (the loader refuses another). */
    public static String version() {
        return Native.version();
    }

    /**
     * The native library this package opened: the path of
     * weida-native-full's libweida_full (then the same file weida-jvm opened),
     * or of this package's libweida_zmq (on Android its file name).
     */
    public static String libraryPath() {
        return Native.LIBRARY.libraryPath();
    }

    /** The description of a status code, either sign; {@code "unknown error"} for one libweida_zmq does not define. */
    public static String strerror(int code) {
        return Native.strerror(code);
    }

    /** A fresh CURVE key pair, as {@code zmq_curve_keypair} makes one. */
    public static CurveKey.Pair curveKeypair() {
        return CurveKey.generate();
    }

    // ---- devices ----

    /**
     * {@code zmq_proxy}: forwards between {@code frontend} and {@code backend},
     * both directions, one message at a time, until a socket goes away (a
     * device's normal ending, which completes the future with that
     * {@link ZmqException}). Cancelling the future ends the device and gives
     * the sockets back; each socket is held meanwhile, so other calls on it
     * wait. Completes with the counters it accumulated. REQ and REP are not
     * device ends: their alternation is the application's to drive.
     */
    public static CompletableFuture<ProxyStatistics> proxyAsync(DeviceEnd frontend, DeviceEnd backend) {
        return Devices.start(frontend, backend, null, null);
    }

    /**
     * {@link #proxyAsync(DeviceEnd, DeviceEnd)} copying every message that
     * crosses, in either direction, to {@code capture} ({@code null} for
     * none): the zguide's Espresso recipe.
     */
    public static CompletableFuture<ProxyStatistics> proxyAsync(DeviceEnd frontend, DeviceEnd backend,
            DeviceEnd capture) {
        return Devices.start(frontend, backend, capture, null);
    }

    /** {@link #proxyAsync(DeviceEnd, DeviceEnd)}, ended where {@code timeout} passes. */
    public static ProxyStatistics proxy(DeviceEnd frontend, DeviceEnd backend, long timeout, TimeUnit unit)
            throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), proxyAsync(frontend, backend));
    }

    /** {@link #proxyAsync(DeviceEnd, DeviceEnd, DeviceEnd)}, ended where {@code timeout} passes. */
    public static ProxyStatistics proxy(DeviceEnd frontend, DeviceEnd backend, DeviceEnd capture, long timeout,
            TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), proxyAsync(frontend, backend, capture));
    }

    /**
     * {@code zmq_proxy_steerable}: {@link #proxyAsync(DeviceEnd, DeviceEnd)}
     * with libzmq's control socket ({@code control}, a PAIR socket, say).
     * {@link #CONTROL_PAUSE} stops reading either side, {@link #CONTROL_RESUME}
     * starts again, {@link #CONTROL_STATISTICS} replies there with the eight
     * counters ({@link ProxyStatistics#decode} reads them), and
     * {@link #CONTROL_TERMINATE} ends the proxy, which completes with its
     * counters.
     */
    public static CompletableFuture<ProxyStatistics> proxySteerableAsync(DeviceEnd frontend, DeviceEnd backend,
            DeviceEnd control) {
        return proxySteerableAsync(frontend, backend, control, null);
    }

    /** {@link #proxySteerableAsync(DeviceEnd, DeviceEnd, DeviceEnd)} with a capture socket ({@code null} for none). */
    public static CompletableFuture<ProxyStatistics> proxySteerableAsync(DeviceEnd frontend, DeviceEnd backend,
            DeviceEnd control, DeviceEnd capture) {
        if (control == null) {
            throw new NullPointerException("control");
        }
        return Devices.start(frontend, backend, capture, control);
    }

    /** {@link #proxySteerableAsync(DeviceEnd, DeviceEnd, DeviceEnd)}, ended where {@code timeout} passes. */
    public static ProxyStatistics proxySteerable(DeviceEnd frontend, DeviceEnd backend, DeviceEnd control,
            long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), proxySteerableAsync(frontend, backend, control));
    }

    /** {@link #proxySteerableAsync(DeviceEnd, DeviceEnd, DeviceEnd, DeviceEnd)}, ended where {@code timeout} passes. */
    public static ProxyStatistics proxySteerable(DeviceEnd frontend, DeviceEnd backend, DeviceEnd control,
            DeviceEnd capture, long timeout, TimeUnit unit) throws InterruptedException {
        return Values.await(Values.nanos(timeout, unit), proxySteerableAsync(frontend, backend, control, capture));
    }
}
