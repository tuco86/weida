package net.doodleshnookie.weida.http;

import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * How a server serves and what it accepts, immutable. An unset option is the
 * library's default: 1024 connections, an accept queue of 64, 100 concurrent
 * HTTP/2 streams, a 10 s header timeout, a 60 s idle timeout, a 5 s close
 * timeout, a 1 MiB stream window and a 4 MiB connection window.
 *
 * <p>{@code headerTimeout} is how long an HTTP/1.1 head, an HTTP/2 preface,
 * or a TLS or QUIC handshake may take; {@code idleTimeout} how long a
 * connection may sit idle between requests; {@code closeTimeout} how long
 * {@link Server#shutdownAsync()} waits for exchanges in flight. Every refusal
 * happens at {@link Builder#build()}, as in {@link ClientOptions}.
 */
public final class ServerOptions {
    private final long[] values;
    private final Limits limits;

    /** The options' numbers in the order the native takes them, -1 for unset. */
    private static final int MAX_CONNECTIONS = 0;
    private static final int ACCEPT_QUEUE = 1;
    private static final int MAX_CONCURRENT_STREAMS = 2;
    private static final int HEADER_TIMEOUT = 3;
    private static final int IDLE_TIMEOUT = 4;
    private static final int CLOSE_TIMEOUT = 5;
    private static final int STREAM_WINDOW = 6;
    private static final int CONNECTION_WINDOW = 7;

    private ServerOptions(Builder b) {
        this.values = b.values.clone();
        this.limits = b.limits;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Empty where unset, here and in every getter below: the library's default. */
    public OptionalLong maxConnections() {
        return Values.optional(values[MAX_CONNECTIONS]);
    }

    public OptionalLong acceptQueue() {
        return Values.optional(values[ACCEPT_QUEUE]);
    }

    public OptionalLong maxConcurrentStreams() {
        return Values.optional(values[MAX_CONCURRENT_STREAMS]);
    }

    public OptionalLong headerTimeoutMillis() {
        return Values.optional(values[HEADER_TIMEOUT]);
    }

    public OptionalLong idleTimeoutMillis() {
        return Values.optional(values[IDLE_TIMEOUT]);
    }

    public OptionalLong closeTimeoutMillis() {
        return Values.optional(values[CLOSE_TIMEOUT]);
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

    /** The C options; the caller releases them with {@link Kind#SERVER_OPTIONS}. */
    long build() {
        long l = Limits.build(limits);
        try {
            return Native.serverOptionsNew(values, l);
        } finally {
            Native.release(Kind.LIMITS, l);
        }
    }

    /** The C options of {@code options}, 0 for {@code null}. */
    static long build(ServerOptions options) {
        return options == null ? 0 : options.build();
    }

    @Override
    public String toString() {
        return "ServerOptions(maxConnections=" + maxConnections() + ")";
    }

    /** The options of a {@link ServerOptions}, each unset (the library's default) until given. */
    public static final class Builder {
        private final long[] values = {-1, -1, -1, -1, -1, -1, -1, -1};
        private Limits limits;

        Builder() {}

        /** Connections served at once; one beyond waits in the listen backlog. 0 is refused by the library. */
        public Builder maxConnections(long connections) {
            values[MAX_CONNECTIONS] = Values.bounded("maxConnections", connections, Long.MAX_VALUE);
            return this;
        }

        /** Exchanges that wait for an accept; a full queue makes connections wait. 0 is refused by the library. */
        public Builder acceptQueue(long exchanges) {
            values[ACCEPT_QUEUE] = Values.bounded("acceptQueue", exchanges, Long.MAX_VALUE);
            return this;
        }

        /** HTTP/2 streams a client may open at once. 0 is refused by the library. */
        public Builder maxConcurrentStreams(long streams) {
            values[MAX_CONCURRENT_STREAMS] = Values.bounded("maxConcurrentStreams", streams, Values.U32);
            return this;
        }

        /** How long an HTTP/1.1 head, an HTTP/2 preface, or a TLS or QUIC handshake may take. */
        public Builder headerTimeout(long duration, TimeUnit unit) {
            values[HEADER_TIMEOUT] = Values.millis("headerTimeout", duration, unit);
            return this;
        }

        /** How long a connection may sit idle between requests. */
        public Builder idleTimeout(long duration, TimeUnit unit) {
            values[IDLE_TIMEOUT] = Values.millis("idleTimeout", duration, unit);
            return this;
        }

        /** How long a shutdown waits for exchanges in flight. */
        public Builder closeTimeout(long duration, TimeUnit unit) {
            values[CLOSE_TIMEOUT] = Values.millis("closeTimeout", duration, unit);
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

        /** Bounds on what a client sends; {@code null} for the defaults. */
        public Builder limits(Limits limits) {
            this.limits = limits;
            return this;
        }

        /** The options, validated by the library: kind {@code "Configuration"} naming an option that cannot work. */
        public ServerOptions build() {
            ServerOptions options = new ServerOptions(this);
            long built = options.build();
            try {
                Native.serverOptionsValidate(built);
            } finally {
                Native.release(Kind.SERVER_OPTIONS, built);
            }
            return options;
        }
    }
}
