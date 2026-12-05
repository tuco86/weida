package net.doodleshnookie.weida.http;

import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * How a client connects and what it accepts, immutable. An unset option is
 * the library's default: no TLS, {@link Protocol#AUTO}, a 10 s connect
 * timeout, a 90 s idle timeout, 4 idle connections per origin, 8 addresses,
 * a 1 MiB stream window and a 4 MiB connection window.
 *
 * <p>{@code tls} is a {@link ClientTls}; without it an {@code https} URL is
 * refused (kind {@code "Configuration"}). {@code connectTimeout} covers the
 * name lookup, the TCP connect and the TLS or QUIC handshake together; there
 * is no request timeout (the caller's is the timeout of a blocking call, or
 * cancelling a future). {@code idleTimeout} is how long an idle HTTP/1.1
 * connection is kept for reuse.
 *
 * <p>Every refusal happens at {@link Builder#build()}: the library builds
 * and validates the options, a zero count or a window outside 1 to 2^31 - 1
 * is kind {@code "Configuration"} naming the option, and TLS terms it cannot
 * use are kind {@code "Tls"}.
 */
public final class ClientOptions {
    private final ClientTls tls;
    private final Protocol protocol;
    private final long[] values;
    private final Limits limits;

    /** The options' numbers in the order the native takes them, -1 for unset. */
    private static final int CONNECT_TIMEOUT = 0;
    private static final int IDLE_TIMEOUT = 1;
    private static final int MAX_IDLE_PER_ORIGIN = 2;
    private static final int MAX_RESOLVED_ADDRESSES = 3;
    private static final int STREAM_WINDOW = 4;
    private static final int CONNECTION_WINDOW = 5;

    private ClientOptions(Builder b) {
        this.tls = b.tls;
        this.protocol = b.protocol;
        this.values = b.values.clone();
        this.limits = b.limits;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The TLS terms, {@code null} for none. */
    public ClientTls tls() {
        return tls;
    }

    /** The protocol, {@code null} for the default ({@link Protocol#AUTO}). */
    public Protocol protocol() {
        return protocol;
    }

    /** Empty where unset, here and in every getter below: the library's default. */
    public OptionalLong connectTimeoutMillis() {
        return Values.optional(values[CONNECT_TIMEOUT]);
    }

    public OptionalLong idleTimeoutMillis() {
        return Values.optional(values[IDLE_TIMEOUT]);
    }

    public OptionalLong maxIdlePerOrigin() {
        return Values.optional(values[MAX_IDLE_PER_ORIGIN]);
    }

    public OptionalLong maxResolvedAddresses() {
        return Values.optional(values[MAX_RESOLVED_ADDRESSES]);
    }

    public OptionalLong streamWindow() {
        return Values.optional(values[STREAM_WINDOW]);
    }

    public OptionalLong connectionWindow() {
        return Values.optional(values[CONNECTION_WINDOW]);
    }

    /** The limits, {@code null} for the defaults. */
    public Limits limits() {
        return limits;
    }

    /** The C options, built and set; the caller releases them with {@link Kind#CLIENT_OPTIONS}. */
    long build() {
        long t = 0;
        long l = 0;
        try {
            t = tls != null ? tls.build() : 0;
            l = Limits.build(limits);
            return Native.clientOptionsNew(t, protocol != null ? protocol.code() : -1, values, l);
        } finally {
            Native.release(Kind.TLS_CLIENT, t);
            Native.release(Kind.LIMITS, l);
        }
    }

    /** The C options of {@code options}, 0 for {@code null}. */
    static long build(ClientOptions options) {
        return options == null ? 0 : options.build();
    }

    @Override
    public String toString() {
        return "ClientOptions(protocol=" + protocol + ", tls=" + tls + ")";
    }

    /** The options of a {@link ClientOptions}, each unset (the library's default) until given. */
    public static final class Builder {
        private ClientTls tls;
        private Protocol protocol;
        private final long[] values = {-1, -1, -1, -1, -1, -1};
        private Limits limits;

        Builder() {}

        /** The TLS terms; {@code null} for none, which refuses {@code https} URLs. */
        public Builder tls(ClientTls tls) {
            this.tls = tls;
            return this;
        }

        /** The protocol; {@code null} for the default. */
        public Builder protocol(Protocol protocol) {
            this.protocol = protocol;
            return this;
        }

        /** The name lookup, the TCP connect and the TLS or QUIC handshake together, in whole milliseconds. */
        public Builder connectTimeout(long duration, TimeUnit unit) {
            values[CONNECT_TIMEOUT] = Values.millis("connectTimeout", duration, unit);
            return this;
        }

        /** How long an idle HTTP/1.1 connection is kept for reuse, in whole milliseconds. */
        public Builder idleTimeout(long duration, TimeUnit unit) {
            values[IDLE_TIMEOUT] = Values.millis("idleTimeout", duration, unit);
            return this;
        }

        /** Idle HTTP/1.1 connections kept per origin. */
        public Builder maxIdlePerOrigin(long connections) {
            values[MAX_IDLE_PER_ORIGIN] = Values.bounded("maxIdlePerOrigin", connections, Long.MAX_VALUE);
            return this;
        }

        /** How many of a name's addresses are tried; 0 is refused by the library. */
        public Builder maxResolvedAddresses(long addresses) {
            values[MAX_RESOLVED_ADDRESSES] = Values.bounded("maxResolvedAddresses", addresses, Long.MAX_VALUE);
            return this;
        }

        /** What one HTTP/2 stream may send before it is read: 1 to 2^31 - 1 for options that work. */
        public Builder streamWindow(long bytes) {
            values[STREAM_WINDOW] = Values.bounded("streamWindow", bytes, Values.U32);
            return this;
        }

        /** What one HTTP/2 connection may send before it is read: 1 to 2^31 - 1 for options that work. */
        public Builder connectionWindow(long bytes) {
            values[CONNECTION_WINDOW] = Values.bounded("connectionWindow", bytes, Values.U32);
            return this;
        }

        /** Bounds on what a server sends; {@code null} for the defaults. */
        public Builder limits(Limits limits) {
            this.limits = limits;
            return this;
        }

        /**
         * The options, validated by the library: kind {@code "Configuration"}
         * naming an option that cannot work, kind {@code "Tls"} for TLS
         * terms it cannot use (anchors read from a file are read here).
         */
        public ClientOptions build() {
            ClientOptions options = new ClientOptions(this);
            long built = options.build();
            try {
                Native.clientOptionsValidate(built);
            } finally {
                Native.release(Kind.CLIENT_OPTIONS, built);
            }
            return options;
        }
    }
}
