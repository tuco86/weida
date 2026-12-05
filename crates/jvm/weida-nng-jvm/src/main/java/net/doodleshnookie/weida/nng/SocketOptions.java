package net.doodleshnookie.weida.nng;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * What a socket is opened with: the nineteen options of the Python package's
 * {@code SocketOptions} and {@link Tls}, set one per method of the
 * {@link Builder}, every one left out the library's default. {@link
 * Builder#build()} builds the C options and runs the library's own
 * {@code validate}, so a depth past {@link Nng#MAX_QUEUE_DEPTH}, a
 * {@code maxTtl} of 0 or a zero handshake timeout fails where it is written
 * (kind {@code "EINVAL"}), not at the first send; and every getter is the
 * library's value read back, defaults included, so no default is typed
 * twice. Durations are whole milliseconds of their unit in and milliseconds
 * out; an empty {@code OptionalLong} is NNG's "wait forever" where the
 * option has one. An option a socket type does not have (a
 * {@code sendDepth} on REQ, a {@code subscribe} on anything but SUB) is
 * refused when that socket opens, by NNG's name for it. Immutable.
 *
 * <p>Twelve options are NNG's own: {@code recvMaxSize}
 * ({@code NNG_OPT_RECVMAXSZ}), {@code sendDepth} ({@code SENDBUF}),
 * {@code recvDepth} ({@code RECVBUF}), {@code sendTimeout}
 * ({@code SENDTIMEO}), {@code recvTimeout} ({@code RECVTIMEO}),
 * {@code reconnectMin} and {@code reconnectMax} ({@code RECONNMINT},
 * {@code RECONNMAXT}), {@code maxTtl} ({@code MAXTTL}), {@code resendTime}
 * ({@code REQ_RESENDTIME}), {@code surveyTime}
 * ({@code SURVEYOR_SURVEYTIME}), {@code subPreferNew} ({@code SUB_PREFNEW}),
 * {@code subscribe} ({@code SUB_SUBSCRIBE}). The other seven are bounds NNG
 * has no option for: {@code maxPipes}, {@code maxPipesPerPeer},
 * {@code maxTlsHandshakes}, {@code maxAddresses}, {@code handshakeTimeout},
 * {@code messageTimeout}, {@code idleTimeout}.
 */
public final class SocketOptions {
    // The slots of the natives' values array (O_* in weida_nng_jni.c).
    static final int RECV_MAX_SIZE = 0;
    static final int SEND_DEPTH = 1;
    static final int RECV_DEPTH = 2;
    static final int SEND_TIMEOUT = 3;
    static final int RECV_TIMEOUT = 4;
    static final int RECONNECT_MIN = 5;
    static final int RECONNECT_MAX = 6;
    static final int MAX_PIPES = 7;
    static final int HANDSHAKE_TIMEOUT = 8;
    static final int MAX_ADDRESSES = 9;
    static final int MAX_PIPES_PER_PEER = 10;
    static final int MAX_TLS_HANDSHAKES = 11;
    static final int MESSAGE_TIMEOUT = 12;
    static final int IDLE_TIMEOUT = 13;
    static final int SUB_PREFER_NEW = 14;
    static final int RESEND_TIME = 15;
    static final int MAX_TTL = 16;
    static final int SURVEY_TIME = 17;
    static final int SLOTS = 18;

    private final long[] given;
    private final long[] read;
    private final List<byte[]> subscribe;
    private final Tls tls;

    private SocketOptions(Builder b) {
        this.given = b.given.clone();
        this.subscribe = Collections.unmodifiableList(new ArrayList<byte[]>(b.subscribe));
        this.tls = b.tls;
        this.read = new long[SLOTS];
        long options = build();
        try {
            Native.socketOptionsValidate(options);
            Native.socketOptionsRead(options, read);
        } finally {
            Native.release(Kind.SOCKET_OPTIONS, options);
        }
    }

    /** Options with nothing set: the library's defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** The C options for the call that needs them; the caller drops them through {@link Kind#SOCKET_OPTIONS}. */
    long build() {
        long t = tls != null ? tls.build() : 0;
        try {
            return Native.socketOptionsNew(given, t);
        } finally {
            if (t != 0) {
                Native.release(Kind.TLS_CONFIG, t);
            }
        }
    }

    /** The largest message a peer may send, in bytes (0 is unlimited); 1 MiB by default, where NNG's is unlimited. */
    public long recvMaxSize() {
        return read[RECV_MAX_SIZE];
    }

    /** The depth of the send queue; empty where the protocol's own applies. */
    public OptionalLong sendDepth() {
        return Values.optional(read[SEND_DEPTH]);
    }

    /** The depth of the receive queue; empty where the protocol's own applies. */
    public OptionalLong recvDepth() {
        return Values.optional(read[RECV_DEPTH]);
    }

    /** How long a send may wait for room; empty waits forever, NNG's default. */
    public OptionalLong sendTimeoutMillis() {
        return Values.optional(Values.millisOfMicros(read[SEND_TIMEOUT]));
    }

    /** How long a receive may wait; empty waits forever, NNG's default. */
    public OptionalLong recvTimeoutMillis() {
        return Values.optional(Values.millisOfMicros(read[RECV_TIMEOUT]));
    }

    /** The first reconnect delay. */
    public long reconnectMinMillis() {
        return Values.millisOfMicros(read[RECONNECT_MIN]);
    }

    /** The longest reconnect delay. */
    public long reconnectMaxMillis() {
        return Values.millisOfMicros(read[RECONNECT_MAX]);
    }

    /** How many pipes the socket admits. */
    public long maxPipes() {
        return read[MAX_PIPES];
    }

    /** How long a connection may take to become a pipe. */
    public long handshakeTimeoutMillis() {
        return Values.millisOfMicros(read[HANDSHAKE_TIMEOUT]);
    }

    /** How many addresses one name may resolve to. */
    public long maxAddresses() {
        return read[MAX_ADDRESSES];
    }

    /** How many pipes one peer address may hold. */
    public long maxPipesPerPeer() {
        return read[MAX_PIPES_PER_PEER];
    }

    /** How many TLS handshakes may run at once. */
    public long maxTlsHandshakes() {
        return read[MAX_TLS_HANDSHAKES];
    }

    /** How long one message may take to arrive once it started; empty for no limit. */
    public OptionalLong messageTimeoutMillis() {
        return Values.optional(Values.millisOfMicros(read[MESSAGE_TIMEOUT]));
    }

    /** How long a pipe may stay silent; empty for no limit. */
    public OptionalLong idleTimeoutMillis() {
        return Values.optional(Values.millisOfMicros(read[IDLE_TIMEOUT]));
    }

    /** Whether a full SUB queue drops its oldest message for a new one. */
    public boolean subPreferNew() {
        return read[SUB_PREFER_NEW] == 1;
    }

    /** How long a REQ waits for a reply before it sends the request again. */
    public long resendTimeMillis() {
        return Values.millisOfMicros(read[RESEND_TIME]);
    }

    /** The hop limit of a device and of PAIR v1. */
    public long maxTtl() {
        return read[MAX_TTL];
    }

    /** A survey's deadline. */
    public long surveyTimeMillis() {
        return Values.millisOfMicros(read[SURVEY_TIME]);
    }

    /** The prefixes a SUB socket opened with these options subscribes to, in order. */
    public List<byte[]> subscribe() {
        return subscribe;
    }

    /** The TLS terms of a {@code tls+tcp://} endpoint; {@code null} for none, which refuses one. */
    public Tls tls() {
        return tls;
    }

    @Override
    public String toString() {
        return "SocketOptions(recvMaxSize=" + recvMaxSize() + ", maxPipes=" + maxPipes() + ", maxTtl=" + maxTtl()
                + ")";
    }

    /** The builder of {@link SocketOptions}: every option left out is the library's default. */
    public static final class Builder {
        private final long[] given = new long[SLOTS];
        private final List<byte[]> subscribe = new ArrayList<byte[]>();
        private Tls tls;

        private Builder() {
            Arrays.fill(given, -1);
        }

        private Builder count(int slot, String name, long value) {
            given[slot] = Values.count(name, value);
            return this;
        }

        private Builder duration(int slot, String name, long duration, TimeUnit unit) {
            given[slot] = Values.millis(name, duration, unit);
            return this;
        }

        /** {@code NNG_OPT_RECVMAXSZ}: the largest message a peer may send, in bytes; 0 is unlimited. */
        public Builder recvMaxSize(long bytes) {
            return count(RECV_MAX_SIZE, "recvMaxSize", bytes);
        }

        /** {@code NNG_OPT_SENDBUF}: the depth of the send queue, up to {@link Nng#MAX_QUEUE_DEPTH}. */
        public Builder sendDepth(long messages) {
            return count(SEND_DEPTH, "sendDepth", messages);
        }

        /** {@code NNG_OPT_RECVBUF}: the depth of the receive queue, up to {@link Nng#MAX_QUEUE_DEPTH}. */
        public Builder recvDepth(long messages) {
            return count(RECV_DEPTH, "recvDepth", messages);
        }

        /** {@code NNG_OPT_SENDTIMEO}: how long a send may wait for room; its expiry is kind {@code "ETIMEDOUT"}. */
        public Builder sendTimeout(long duration, TimeUnit unit) {
            return duration(SEND_TIMEOUT, "sendTimeout", duration, unit);
        }

        /** {@code NNG_OPT_RECVTIMEO}: how long a receive may wait; its expiry is kind {@code "ETIMEDOUT"}. */
        public Builder recvTimeout(long duration, TimeUnit unit) {
            return duration(RECV_TIMEOUT, "recvTimeout", duration, unit);
        }

        /** {@code NNG_OPT_RECONNMINT}: the first reconnect delay. */
        public Builder reconnectMin(long duration, TimeUnit unit) {
            return duration(RECONNECT_MIN, "reconnectMin", duration, unit);
        }

        /** {@code NNG_OPT_RECONNMAXT}: the longest reconnect delay. */
        public Builder reconnectMax(long duration, TimeUnit unit) {
            return duration(RECONNECT_MAX, "reconnectMax", duration, unit);
        }

        /** How many pipes the socket admits, at least 1. */
        public Builder maxPipes(long pipes) {
            return count(MAX_PIPES, "maxPipes", pipes);
        }

        /** How long a connection may take to become a pipe, more than 0. */
        public Builder handshakeTimeout(long duration, TimeUnit unit) {
            return duration(HANDSHAKE_TIMEOUT, "handshakeTimeout", duration, unit);
        }

        /** How many addresses one name may resolve to, at least 1. */
        public Builder maxAddresses(long addresses) {
            return count(MAX_ADDRESSES, "maxAddresses", addresses);
        }

        /** How many pipes one peer address may hold, at least 1. */
        public Builder maxPipesPerPeer(long pipes) {
            return count(MAX_PIPES_PER_PEER, "maxPipesPerPeer", pipes);
        }

        /** How many TLS handshakes may run at once, at least 1. */
        public Builder maxTlsHandshakes(long handshakes) {
            return count(MAX_TLS_HANDSHAKES, "maxTlsHandshakes", handshakes);
        }

        /** How long one message may take to arrive once it started, more than 0. */
        public Builder messageTimeout(long duration, TimeUnit unit) {
            return duration(MESSAGE_TIMEOUT, "messageTimeout", duration, unit);
        }

        /** How long a pipe may stay silent, more than 0. */
        public Builder idleTimeout(long duration, TimeUnit unit) {
            return duration(IDLE_TIMEOUT, "idleTimeout", duration, unit);
        }

        /** {@code NNG_OPT_SUB_PREFNEW}: whether a full SUB queue drops its oldest message for a new one. */
        public Builder subPreferNew(boolean preferNew) {
            given[SUB_PREFER_NEW] = preferNew ? 1 : 0;
            return this;
        }

        /** {@code NNG_OPT_REQ_RESENDTIME}: how long a REQ waits for a reply before it sends the request again. */
        public Builder resendTime(long duration, TimeUnit unit) {
            return duration(RESEND_TIME, "resendTime", duration, unit);
        }

        /** {@code NNG_OPT_MAXTTL}: the hop limit, 1 to {@link Nng#SPEC_MAX_TTL}. */
        public Builder maxTtl(long hops) {
            return count(MAX_TTL, "maxTtl", hops);
        }

        /** {@code NNG_OPT_SURVEYOR_SURVEYTIME}: a survey's deadline. */
        public Builder surveyTime(long duration, TimeUnit unit) {
            return duration(SURVEY_TIME, "surveyTime", duration, unit);
        }

        /**
         * {@code NNG_OPT_SUB_SUBSCRIBE}: a prefix a SUB socket subscribes to
         * when it opens, after any given before; the empty prefix admits
         * everything. Kept as given, not copied.
         */
        public Builder subscribe(byte[] prefix) {
            subscribe.add(Values.bytes("prefix", prefix));
            return this;
        }

        /** The TLS terms of a {@code tls+tcp://} endpoint; {@code null} for none. */
        public Builder tls(Tls tls) {
            this.tls = tls;
            return this;
        }

        /**
         * The options, validated by the library and read back from it.
         *
         * @throws NngException kind {@code "EINVAL"} for a configuration the library refuses
         */
        public SocketOptions build() {
            return new SocketOptions(this);
        }
    }
}
