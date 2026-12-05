package net.doodleshnookie.weida.nats;

import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * Every {@code CONNECT} field and every bound of a connection, the
 * credentials, the TLS terms and the reactor's threads, immutable; every
 * option is read back, empty where unset. The Python package's 32 keywords
 * of {@code connect} are the 32 options here (camelCase), and its
 * {@code tls} and {@code worker_threads} the two more. The defaults are not
 * written here at all: an unset option is the library's
 * {@code ConnectionOptions::new}, which is where the library states for each
 * bound whether it is the protocol's or its own (the
 * {@code WEIDA_NATS_DEFAULT_*} constants of {@link Nats#CONSTANTS}).
 *
 * <p>A number the library would not accept (a negative duration, a count
 * beyond its C type, a queue above what a channel can hold) is refused where
 * it is set, kind {@code "Configuration"}, as Python's keywords are. The rest
 * is refused at construction ({@link Builder#build()}): the credential forms
 * are alternatives, so two of them, a user without a password or a signer
 * without a JWT is kind {@code "Configuration"}; then the C options are built
 * (the TLS terms too, reading an anchor file) and the library's own
 * validation runs, and its refusal is the {@link NatsException} thrown there.
 *
 * <p>The credential forms: {@link Builder#token}; {@link Builder#user} and
 * {@link Builder#password}; {@link Builder#jwt}, signing the nonce when a
 * {@link Builder#signer} is given; {@link Builder#nkeySigner}, which always
 * signs.
 */
public final class ConnectOptions {
    // The order of the values connectionOptionsNew takes (weida_nats_jni.c).
    private static final int VERBOSE = 0;
    private static final int PEDANTIC = 1;
    private static final int HEADERS = 2;
    private static final int NO_RESPONDERS = 3;
    private static final int ECHO = 4;
    private static final int REQUIRE_TLS = 5;
    private static final int PING_INTERVAL_MS = 6;
    private static final int MAX_PINGS_OUT = 7;
    private static final int MAX_SUBSCRIPTIONS = 8;
    private static final int MAX_PENDING_REQUESTS = 9;
    private static final int SUBSCRIPTION_QUEUE = 10;
    private static final int MAX_QUEUED_BYTES = 11;
    private static final int OUTGOING_QUEUE = 12;
    private static final int REFUSAL_QUEUE = 13;
    private static final int MAX_CONNECT_URLS = 14;
    private static final int MAX_HEADER_ENTRIES = 15;
    private static final int MAX_CONTROL_LINE = 16;
    private static final int MAX_INBOUND_CONTROL_LINE = 17;
    private static final int MAX_INFO_LINE = 18;
    private static final int MAX_INBOUND_PAYLOAD = 19;
    private static final int HANDSHAKE_TIMEOUT_MS = 20;
    private static final int WRITE_TIMEOUT_MS = 21;
    private static final int MAX_RESOLVED_ADDRESSES = 22;
    private static final int COUNT = 23;

    // The credential forms, the WEIDA_NATS_CREDENTIALS_* values (asserted
    // against the header by OptionsTest).
    static final int CREDENTIALS_NONE = 0;
    static final int CREDENTIALS_TOKEN = 1;
    static final int CREDENTIALS_USER_PASSWORD = 2;
    static final int CREDENTIALS_JWT = 3;
    static final int CREDENTIALS_NKEY = 4;

    private final long[] values;
    private final String name;
    private final String tlsServerName;
    private final String inboxPrefix;
    private final String token;
    private final String user;
    private final String password;
    private final String jwt;
    private final Signer signer;
    private final Signer nkeySigner;
    private final TlsConfig tls;
    private final int workerThreads;

    private ConnectOptions(Builder b) {
        this.values = b.values.clone();
        this.name = b.name;
        this.tlsServerName = b.tlsServerName;
        this.inboxPrefix = b.inboxPrefix;
        this.token = b.token;
        this.user = b.user;
        this.password = b.password;
        this.jwt = b.jwt;
        this.signer = b.signer;
        this.nkeySigner = b.nkeySigner;
        this.tls = b.tls;
        this.workerThreads = b.workerThreads;
        int named = (token != null ? 1 : 0) + (user != null || password != null ? 1 : 0) + (jwt != null ? 1 : 0)
                + (nkeySigner != null ? 1 : 0);
        if (named > 1) {
            throw Values.refused("a CONNECT carries one credential form: give token, or user and password, "
                    + "or jwt, or nkeySigner - not several");
        }
        if ((user == null) != (password == null)) {
            throw Values.refused("user and password go together: CONNECT.user without CONNECT.pass is a "
                    + "credential the server cannot check");
        }
        if (signer != null && jwt == null) {
            throw Values.refused("signer signs the nonce for a jwt credential; give jwt as well, or use "
                    + "nkeySigner for the NKey form");
        }
        long options = build();
        try {
            Native.connectionOptionsValidate(options);
        } finally {
            Native.release(Kind.CONNECTION_OPTIONS, options);
        }
        if (tls != null) {
            Native.release(Kind.TLS_CLIENT, tls.build());
        }
    }

    /** A builder of options; every option unset is the library's default. */
    public static Builder builder() {
        return new Builder();
    }

    private Optional<Boolean> flag(int index) {
        return values[index] < 0 ? Optional.<Boolean>empty() : Optional.of(values[index] == 1);
    }

    /** {@code CONNECT.name}, or {@code null} for none. */
    public String name() {
        return name;
    }

    /** {@code CONNECT.verbose}: the server acknowledges every operation with {@code +OK}. */
    public Optional<Boolean> verbose() {
        return flag(VERBOSE);
    }

    /** {@code CONNECT.pedantic}: the server checks every operation strictly. */
    public Optional<Boolean> pedantic() {
        return flag(PEDANTIC);
    }

    /** {@code CONNECT.headers}: the client can take header blocks. */
    public Optional<Boolean> headers() {
        return flag(HEADERS);
    }

    /** {@code CONNECT.no_responders}: a request nobody listens to is answered with the 503; it needs headers. */
    public Optional<Boolean> noResponders() {
        return flag(NO_RESPONDERS);
    }

    /** {@code CONNECT.echo}: whether this connection gets its own publications; empty sends nothing. */
    public Optional<Boolean> echo() {
        return flag(ECHO);
    }

    /** Whether a server that does not offer TLS is refused. */
    public Optional<Boolean> requireTls() {
        return flag(REQUIRE_TLS);
    }

    /** The name the server's certificate must carry when the TLS terms name none, or {@code null}. */
    public String tlsServerName() {
        return tlsServerName;
    }

    /** How often a {@code PING} is sent, in milliseconds. */
    public OptionalLong pingIntervalMillis() {
        return Values.optional(values[PING_INTERVAL_MS]);
    }

    /** How many {@code PING}s may be unanswered before the connection is stale. */
    public OptionalLong maxPingsOut() {
        return Values.optional(values[MAX_PINGS_OUT]);
    }

    /** What an inbox subject starts with, or {@code null} for {@link Nats#INBOX_PREFIX}. */
    public String inboxPrefix() {
        return inboxPrefix;
    }

    public OptionalLong maxSubscriptions() {
        return Values.optional(values[MAX_SUBSCRIPTIONS]);
    }

    public OptionalLong maxPendingRequests() {
        return Values.optional(values[MAX_PENDING_REQUESTS]);
    }

    /** The messages a subscription's queue holds before a copy is dropped. */
    public OptionalLong subscriptionQueue() {
        return Values.optional(values[SUBSCRIPTION_QUEUE]);
    }

    /** The octets of messages waiting for readers over the whole connection. */
    public OptionalLong maxQueuedBytes() {
        return Values.optional(values[MAX_QUEUED_BYTES]);
    }

    public OptionalLong outgoingQueue() {
        return Values.optional(values[OUTGOING_QUEUE]);
    }

    /** The refusals kept for a reader that falls behind. */
    public OptionalLong refusalQueue() {
        return Values.optional(values[REFUSAL_QUEUE]);
    }

    public OptionalLong maxConnectUrls() {
        return Values.optional(values[MAX_CONNECT_URLS]);
    }

    public OptionalLong maxHeaderEntries() {
        return Values.optional(values[MAX_HEADER_ENTRIES]);
    }

    public OptionalLong maxControlLine() {
        return Values.optional(values[MAX_CONTROL_LINE]);
    }

    public OptionalLong maxInboundControlLine() {
        return Values.optional(values[MAX_INBOUND_CONTROL_LINE]);
    }

    public OptionalLong maxInfoLine() {
        return Values.optional(values[MAX_INFO_LINE]);
    }

    public OptionalLong maxInboundPayload() {
        return Values.optional(values[MAX_INBOUND_PAYLOAD]);
    }

    /** How long the connect (resolving to the {@code PONG} that confirms it) may take, in milliseconds. */
    public OptionalLong handshakeTimeoutMillis() {
        return Values.optional(values[HANDSHAKE_TIMEOUT_MS]);
    }

    /** How long the socket may take no bytes, in milliseconds. */
    public OptionalLong writeTimeoutMillis() {
        return Values.optional(values[WRITE_TIMEOUT_MS]);
    }

    public OptionalLong maxResolvedAddresses() {
        return Values.optional(values[MAX_RESOLVED_ADDRESSES]);
    }

    /** {@code CONNECT.auth_token}, or {@code null}. */
    public String token() {
        return token;
    }

    /** {@code CONNECT.user}, or {@code null}. */
    public String user() {
        return user;
    }

    /** {@code CONNECT.pass}, or {@code null}. */
    public String password() {
        return password;
    }

    /** {@code CONNECT.jwt}, or {@code null}. */
    public String jwt() {
        return jwt;
    }

    /** The signer of a JWT's nonce, or {@code null}. */
    public Signer signer() {
        return signer;
    }

    /** The signer of an NKey, or {@code null}. */
    public Signer nkeySigner() {
        return nkeySigner;
    }

    /** The TLS terms, or {@code null} for a plain connection. */
    public TlsConfig tls() {
        return tls;
    }

    /** The worker threads of the reactor {@link Nats#connectAsync} makes; empty for one. */
    public OptionalInt workerThreads() {
        return workerThreads < 0 ? OptionalInt.empty() : OptionalInt.of(workerThreads);
    }

    /** The signer the credential form needs: the JWT's or the NKey's, or {@code null}. */
    Signer nonceSigner() {
        return nkeySigner != null ? nkeySigner : signer;
    }

    /** The C options, for one connect or one check; the caller drops them. */
    long build() {
        int form = CREDENTIALS_NONE;
        String first = null;
        String second = null;
        if (token != null) {
            form = CREDENTIALS_TOKEN;
            first = token;
        } else if (user != null) {
            form = CREDENTIALS_USER_PASSWORD;
            first = user;
            second = password;
        } else if (jwt != null) {
            form = CREDENTIALS_JWT;
            first = jwt;
        } else if (nkeySigner != null) {
            form = CREDENTIALS_NKEY;
        }
        return Native.connectionOptionsNew(values, name, tlsServerName, inboxPrefix, form, first, second,
                signer != null);
    }

    @Override
    public String toString() {
        return "ConnectOptions(name=" + name + ", tls=" + tls + ")";
    }

    /** The options of a connection; unset is the library's default. */
    public static final class Builder {
        private final long[] values = new long[COUNT];
        private String name;
        private String tlsServerName;
        private String inboxPrefix;
        private String token;
        private String user;
        private String password;
        private String jwt;
        private Signer signer;
        private Signer nkeySigner;
        private TlsConfig tls;
        private int workerThreads = -1;

        Builder() {
            java.util.Arrays.fill(values, -1);
        }

        private Builder flag(int index, boolean value) {
            values[index] = value ? 1 : 0;
            return this;
        }

        private Builder count(int index, String name, long value, long max) {
            values[index] = Values.count(name, value, max);
            return this;
        }

        private Builder duration(int index, String name, long duration, TimeUnit unit) {
            values[index] = Values.millis(name, duration, unit);
            return this;
        }

        /** {@code CONNECT.name}, shown in the server's monitoring; {@code null} for none. */
        public Builder name(String name) {
            this.name = Values.optionalText("name", name);
            return this;
        }

        /** {@code CONNECT.verbose}: the server acknowledges every operation with {@code +OK}. */
        public Builder verbose(boolean verbose) {
            return flag(VERBOSE, verbose);
        }

        /** {@code CONNECT.pedantic}. */
        public Builder pedantic(boolean pedantic) {
            return flag(PEDANTIC, pedantic);
        }

        /** {@code CONNECT.headers}: whether to negotiate header blocks. */
        public Builder headers(boolean headers) {
            return flag(HEADERS, headers);
        }

        /** {@code CONNECT.no_responders}: the 503 for a request nobody listens to; it needs headers. */
        public Builder noResponders(boolean noResponders) {
            return flag(NO_RESPONDERS, noResponders);
        }

        /** {@code CONNECT.echo}: {@code false} asks the server not to send this connection its own publications. */
        public Builder echo(boolean echo) {
            return flag(ECHO, echo);
        }

        /** Refuses a server that does not offer TLS. */
        public Builder requireTls(boolean requireTls) {
            return flag(REQUIRE_TLS, requireTls);
        }

        /** The name the server's certificate must carry when the TLS terms name none; {@code null} for the host. */
        public Builder tlsServerName(String tlsServerName) {
            this.tlsServerName = Values.optionalText("tlsServerName", tlsServerName);
            return this;
        }

        /** How often a {@code PING} is sent, in whole milliseconds of {@code unit}. */
        public Builder pingInterval(long duration, TimeUnit unit) {
            return duration(PING_INTERVAL_MS, "pingInterval", duration, unit);
        }

        /** How many {@code PING}s may be unanswered before the connection is stale (a C {@code uint32_t}). */
        public Builder maxPingsOut(long maxPingsOut) {
            return count(MAX_PINGS_OUT, "maxPingsOut", maxPingsOut, Values.U32);
        }

        /** What an inbox subject starts with, so that a server permission can be written against it. */
        public Builder inboxPrefix(String inboxPrefix) {
            this.inboxPrefix = Values.text("inboxPrefix", inboxPrefix);
            return this;
        }

        public Builder maxSubscriptions(long maxSubscriptions) {
            return count(MAX_SUBSCRIPTIONS, "maxSubscriptions", maxSubscriptions, Long.MAX_VALUE);
        }

        public Builder maxPendingRequests(long maxPendingRequests) {
            return count(MAX_PENDING_REQUESTS, "maxPendingRequests", maxPendingRequests, Long.MAX_VALUE);
        }

        /** The messages a subscription's queue holds before a copy is dropped, at most 2^61 - 1. */
        public Builder subscriptionQueue(long subscriptionQueue) {
            return count(SUBSCRIPTION_QUEUE, "subscriptionQueue", subscriptionQueue, Values.MAX_QUEUE);
        }

        /** The octets of messages waiting for readers over the whole connection. */
        public Builder maxQueuedBytes(long maxQueuedBytes) {
            return count(MAX_QUEUED_BYTES, "maxQueuedBytes", maxQueuedBytes, Long.MAX_VALUE);
        }

        /** The operations queued for the driver, at most 2^61 - 1. */
        public Builder outgoingQueue(long outgoingQueue) {
            return count(OUTGOING_QUEUE, "outgoingQueue", outgoingQueue, Values.MAX_QUEUE);
        }

        /** The refusals kept for a reader that falls behind. */
        public Builder refusalQueue(long refusalQueue) {
            return count(REFUSAL_QUEUE, "refusalQueue", refusalQueue, Long.MAX_VALUE);
        }

        /** (a C {@code uint32_t}) */
        public Builder maxConnectUrls(long maxConnectUrls) {
            return count(MAX_CONNECT_URLS, "maxConnectUrls", maxConnectUrls, Values.U32);
        }

        /** (a C {@code uint32_t}) */
        public Builder maxHeaderEntries(long maxHeaderEntries) {
            return count(MAX_HEADER_ENTRIES, "maxHeaderEntries", maxHeaderEntries, Values.U32);
        }

        public Builder maxControlLine(long maxControlLine) {
            return count(MAX_CONTROL_LINE, "maxControlLine", maxControlLine, Long.MAX_VALUE);
        }

        public Builder maxInboundControlLine(long maxInboundControlLine) {
            return count(MAX_INBOUND_CONTROL_LINE, "maxInboundControlLine", maxInboundControlLine, Long.MAX_VALUE);
        }

        public Builder maxInfoLine(long maxInfoLine) {
            return count(MAX_INFO_LINE, "maxInfoLine", maxInfoLine, Long.MAX_VALUE);
        }

        public Builder maxInboundPayload(long maxInboundPayload) {
            return count(MAX_INBOUND_PAYLOAD, "maxInboundPayload", maxInboundPayload, Long.MAX_VALUE);
        }

        /** How long the connect may take as a whole, in whole milliseconds of {@code unit}. */
        public Builder handshakeTimeout(long duration, TimeUnit unit) {
            return duration(HANDSHAKE_TIMEOUT_MS, "handshakeTimeout", duration, unit);
        }

        /** How long the socket may take no bytes, in whole milliseconds of {@code unit}. */
        public Builder writeTimeout(long duration, TimeUnit unit) {
            return duration(WRITE_TIMEOUT_MS, "writeTimeout", duration, unit);
        }

        public Builder maxResolvedAddresses(long maxResolvedAddresses) {
            return count(MAX_RESOLVED_ADDRESSES, "maxResolvedAddresses", maxResolvedAddresses, Long.MAX_VALUE);
        }

        /** {@code CONNECT.auth_token}; {@code null} for none. */
        public Builder token(String token) {
            this.token = Values.optionalText("token", token);
            return this;
        }

        /** {@code CONNECT.user}, with a {@link #password}; {@code null} for none. */
        public Builder user(String user) {
            this.user = Values.optionalText("user", user);
            return this;
        }

        /** {@code CONNECT.pass}, with a {@link #user}; {@code null} for none. */
        public Builder password(String password) {
            this.password = Values.optionalText("password", password);
            return this;
        }

        /** {@code CONNECT.jwt}, signing the server's nonce where a {@link #signer} is given; {@code null} for none. */
        public Builder jwt(String jwt) {
            this.jwt = Values.optionalText("jwt", jwt);
            return this;
        }

        /** Signs the server's nonce for the {@link #jwt}; {@code null} for none. */
        public Builder signer(Signer signer) {
            this.signer = signer;
            return this;
        }

        /** The NKey form: signs the server's nonce and names the public key; {@code null} for none. */
        public Builder nkeySigner(Signer nkeySigner) {
            this.nkeySigner = nkeySigner;
            return this;
        }

        /** TLS with these terms, whatever the server's {@code INFO} says; {@code null} for a plain connection. */
        public Builder tls(TlsConfig tls) {
            this.tls = tls;
            return this;
        }

        /**
         * The worker threads of the reactor {@link Nats#connectAsync} makes,
         * one by default (enough for a driver whose work is a socket and a
         * timer); 0 is the library's {@code "Runtime"}. Refused by
         * {@link Connection#connectSharingAsync}, which shares a reactor.
         */
        public Builder workerThreads(int workerThreads) {
            this.workerThreads = (int) Values.count("workerThreads", workerThreads, Integer.MAX_VALUE);
            return this;
        }

        /** The options; throws the refusal of an unusable combination or of the library. */
        public ConnectOptions build() {
            return new ConnectOptions(this);
        }
    }
}
