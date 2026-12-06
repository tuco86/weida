package net.doodleshnookie.weida.amqp;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * Everything a connect declares, immutable; every option is read back, the
 * password excepted. {@code containerId} is {@code "weida-amqp-jvm"} by
 * default. An idle time-out left unset is the library's default (60 s) and
 * one of 0 advertises none. SASL is one mechanism or none: a user with a
 * password ({@code PLAIN}), {@code ANONYMOUS}, or {@code EXTERNAL} (with an
 * optional authorization identity), which takes its identity from the TLS
 * client certificate. {@link #tls()} turns TLS on; {@link #tlsMode()} is
 * {@link TlsMode#DIRECT} ({@code amqps}, the default with TLS) or
 * {@link TlsMode#LAYERED} (negotiated in band, Part 5 section 5.2).
 * {@code workerThreads} (1) sizes the reactor the connection owns: one is
 * enough for a client, whose driver is a single task doing I/O.
 *
 * <p>The options are refused before a socket is opened, each value where it
 * can be: a value the package refuses itself is an
 * {@link IllegalArgumentException} where it is set; two SASL mechanisms,
 * {@code PLAIN} without both halves, and whatever the library's validation
 * refuses (a {@code maxFrameSize} below 512 names {@code MIN-MAX-FRAME-SIZE})
 * are kind {@code "Configuration"} at {@link Builder#build()}; the TLS terms
 * (PEM that does not parse, an anchor file that is missing, verifying with
 * no anchor, a TLS mode without terms) are read when a connect configures
 * the connection, and refused there: the connect's future fails before it
 * dials.
 */
public final class ConnectOptions {
    /** The container-id a connect declares unless told otherwise. */
    public static final String DEFAULT_CONTAINER_ID = "weida-amqp-jvm";

    private static final long UNSET = -2;

    private final String containerId;
    private final String hostname;
    private final long maxFrameSize;
    private final int channelMax;
    private final long idleTimeOutMs;
    private final String saslUser;
    private final String saslPassword;
    private final boolean saslAnonymous;
    private final boolean saslExternal;
    private final String saslAuthzid;
    private final long handshakeTimeoutMs;
    private final int workerThreads;
    private final TlsClient tls;
    private final TlsMode tlsMode;
    private final String tlsServerName;
    private final List<String> offeredCapabilities;
    private final List<String> desiredCapabilities;
    private final long closeBudgetMs;
    private final long writeTimeoutMs;
    private final long maxResolvedAddresses;

    private ConnectOptions(Builder b) {
        this.containerId = b.containerId;
        this.hostname = b.hostname;
        this.maxFrameSize = b.maxFrameSize;
        this.channelMax = b.channelMax;
        this.idleTimeOutMs = b.idleTimeOutMs;
        this.saslUser = b.saslUser;
        this.saslPassword = b.saslPassword;
        this.saslAnonymous = b.saslAnonymous;
        this.saslExternal = b.saslExternal;
        this.saslAuthzid = b.saslAuthzid;
        this.handshakeTimeoutMs = b.handshakeTimeoutMs;
        this.workerThreads = b.workerThreads;
        this.tls = b.tls;
        this.tlsMode = b.tlsMode;
        this.tlsServerName = b.tlsServerName;
        this.offeredCapabilities = b.offeredCapabilities;
        this.desiredCapabilities = b.desiredCapabilities;
        this.closeBudgetMs = b.closeBudgetMs;
        this.writeTimeoutMs = b.writeTimeoutMs;
        this.maxResolvedAddresses = b.maxResolvedAddresses;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The options of a connect that sets nothing. */
    public static ConnectOptions defaults() {
        return builder().build();
    }

    public String containerId() {
        return containerId;
    }

    /** The hostname the {@code open} names, or {@code null}. */
    public String hostname() {
        return hostname;
    }

    /** Empty where the library's default applies. */
    public OptionalLong maxFrameSize() {
        return Values.optional(maxFrameSize);
    }

    /** Empty where the library's default applies. */
    public OptionalInt channelMax() {
        return channelMax < 0 ? OptionalInt.empty() : OptionalInt.of(channelMax);
    }

    /** Milliseconds; 0 for none advertised, empty where the library's default applies. */
    public OptionalLong idleTimeOutMillis() {
        return idleTimeOutMs == UNSET ? OptionalLong.empty() : OptionalLong.of(Math.max(idleTimeOutMs, 0));
    }

    /** The {@code PLAIN} user, or {@code null}; the password is not handed back. */
    public String saslUser() {
        return saslUser;
    }

    public boolean saslAnonymous() {
        return saslAnonymous;
    }

    public boolean saslExternal() {
        return saslExternal;
    }

    /** The {@code EXTERNAL} authorization identity, or {@code null}. */
    public String saslAuthzid() {
        return saslAuthzid;
    }

    /** Empty where the library's default applies. */
    public OptionalLong handshakeTimeoutMillis() {
        return Values.optional(handshakeTimeoutMs);
    }

    public int workerThreads() {
        return workerThreads;
    }

    /** The TLS terms, or {@code null} for none. */
    public TlsClient tls() {
        return tls;
    }

    /** The TLS mode, or {@code null}: direct where there are TLS terms, none otherwise. */
    public TlsMode tlsMode() {
        return tlsMode;
    }

    /** The name the server's certificate must carry, or {@code null}. */
    public String tlsServerName() {
        return tlsServerName;
    }

    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    public List<String> desiredCapabilities() {
        return desiredCapabilities;
    }

    /** Empty where the library's default applies. */
    public OptionalLong closeBudgetMillis() {
        return Values.optional(closeBudgetMs);
    }

    /** Empty where the library's default applies. */
    public OptionalLong writeTimeoutMillis() {
        return Values.optional(writeTimeoutMs);
    }

    /** Empty where the library's default applies. */
    public OptionalLong maxResolvedAddresses() {
        return Values.optional(maxResolvedAddresses);
    }

    /** The C options, validated by the library; the caller drops them. */
    long build() {
        long o = Native.connectionOptionsNew(containerId);
        try {
            Native.connectionOptionsSetHostname(o, hostname);
            if (maxFrameSize >= 0) {
                Native.connectionOptionsSetMaxFrameSize(o, maxFrameSize);
            }
            if (channelMax >= 0) {
                Native.connectionOptionsSetChannelMax(o, channelMax);
            }
            if (idleTimeOutMs != UNSET) {
                Native.connectionOptionsSetIdleTimeOutMs(o, idleTimeOutMs);
            }
            if (handshakeTimeoutMs >= 0) {
                Native.connectionOptionsSetHandshakeTimeoutMs(o, handshakeTimeoutMs);
            }
            if (closeBudgetMs >= 0) {
                Native.connectionOptionsSetCloseBudgetMs(o, closeBudgetMs);
            }
            if (writeTimeoutMs >= 0) {
                Native.connectionOptionsSetWriteTimeoutMs(o, writeTimeoutMs);
            }
            if (maxResolvedAddresses >= 0) {
                Native.connectionOptionsSetMaxResolvedAddresses(o, maxResolvedAddresses);
            }
            for (String capability : offeredCapabilities) {
                Native.connectionOptionsAddOfferedCapability(o, capability);
            }
            for (String capability : desiredCapabilities) {
                Native.connectionOptionsAddDesiredCapability(o, capability);
            }
            if (saslAnonymous) {
                Native.connectionOptionsSetSaslAnonymous(o);
            } else if (saslUser != null) {
                Native.connectionOptionsSetSaslPlain(o, saslUser, saslPassword);
            } else if (saslExternal) {
                Native.connectionOptionsSetSaslExternal(o, saslAuthzid);
            }
            if (tls != null) {
                long t = tls.build();
                try {
                    Native.connectionOptionsSetTls(o, t);
                } finally {
                    Native.release(Kind.TLS_CLIENT, t);
                }
                if (tlsMode == null) {
                    // amqps: TLS from the first octet, as on port 5671.
                    Native.connectionOptionsSetTlsMode(o, TlsMode.DIRECT.value());
                }
            }
            if (tlsMode != null) {
                Native.connectionOptionsSetTlsMode(o, tlsMode.value());
            }
            if (tlsServerName != null) {
                Native.connectionOptionsSetTlsServerName(o, tlsServerName);
            }
            // Refused where it is configured, before a socket is opened.
            Native.connectionOptionsValidate(o);
            return o;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.CONNECTION_OPTIONS, o);
            throw e;
        }
    }

    @Override
    public String toString() {
        return "ConnectOptions(containerId=" + containerId + ", hostname=" + hostname + ", tls=" + (tls != null) + ")";
    }

    /** The options of a connect, each checked where it is set and all together at {@link #build()}. */
    public static final class Builder {
        private String containerId = DEFAULT_CONTAINER_ID;
        private String hostname;
        private long maxFrameSize = -1;
        private int channelMax = -1;
        private long idleTimeOutMs = UNSET;
        private String saslUser;
        private String saslPassword;
        private boolean saslAnonymous;
        private boolean saslExternal;
        private String saslAuthzid;
        private long handshakeTimeoutMs = -1;
        private int workerThreads = 1;
        private TlsClient tls;
        private TlsMode tlsMode;
        private String tlsServerName;
        private List<String> offeredCapabilities = Collections.emptyList();
        private List<String> desiredCapabilities = Collections.emptyList();
        private long closeBudgetMs = -1;
        private long writeTimeoutMs = -1;
        private long maxResolvedAddresses = -1;

        Builder() {}

        public Builder containerId(String containerId) {
            this.containerId = Values.text("containerId", containerId);
            return this;
        }

        /** The hostname the {@code open} names (a virtual host); {@code null} for none. */
        public Builder hostname(String hostname) {
            this.hostname = Values.optionalText("hostname", hostname);
            return this;
        }

        /** The largest frame this end accepts, an unsigned 32-bit value; below 512 is refused at build. */
        public Builder maxFrameSize(long size) {
            this.maxFrameSize = Values.u32("maxFrameSize", size);
            return this;
        }

        /** The highest channel this end uses, 0 to 65535. */
        public Builder channelMax(int channelMax) {
            this.channelMax = (int) Values.bounded("channelMax", channelMax, Values.U16);
            return this;
        }

        /** The idle time-out this end advertises, in whole milliseconds of {@code unit}; 0 advertises none. */
        public Builder idleTimeOut(long duration, TimeUnit unit) {
            long ms = Values.millis("idleTimeOut", duration, unit);
            // Zero means unset on the wire, so it means unset here: a caller
            // writing 0 asks for no idle time-out, not for one of 0 ms.
            this.idleTimeOutMs = ms == 0 ? -1 : ms;
            return this;
        }

        /** The {@code PLAIN} user; {@link #saslPassword} is the other half. */
        public Builder saslUser(String user) {
            this.saslUser = Values.text("saslUser", user);
            return this;
        }

        /** The {@code PLAIN} password; {@link #saslUser} is the other half. */
        public Builder saslPassword(String password) {
            this.saslPassword = Values.text("saslPassword", password);
            return this;
        }

        /** SASL {@code ANONYMOUS}. */
        public Builder saslAnonymous(boolean anonymous) {
            this.saslAnonymous = anonymous;
            return this;
        }

        /** SASL {@code EXTERNAL}, with no authorization identity. */
        public Builder saslExternal(boolean external) {
            this.saslExternal = external;
            this.saslAuthzid = null;
            return this;
        }

        /** SASL {@code EXTERNAL}, asking for {@code authzid}. */
        public Builder saslExternal(String authzid) {
            this.saslAuthzid = Values.text("saslExternal", authzid);
            this.saslExternal = true;
            return this;
        }

        /** How long the header exchange, TLS and SASL may take, in whole milliseconds of {@code unit}. */
        public Builder handshakeTimeout(long duration, TimeUnit unit) {
            this.handshakeTimeoutMs = Values.millis("handshakeTimeout", duration, unit);
            return this;
        }

        /** The worker threads of the reactor the connection owns, 1 or more. */
        public Builder workerThreads(int threads) {
            if (threads < 1) {
                throw new IllegalArgumentException("workerThreads is 1 or more, not " + threads);
            }
            this.workerThreads = threads;
            return this;
        }

        /** Turns TLS on with these terms; {@code null} turns it off. */
        public Builder tls(TlsClient tls) {
            this.tls = tls;
            return this;
        }

        /** How TLS is reached; {@code null} for the default (direct with TLS terms). */
        public Builder tlsMode(TlsMode mode) {
            this.tlsMode = mode;
            return this;
        }

        /** The name the server's certificate must carry, in place of the TLS terms' and the host. */
        public Builder tlsServerName(String name) {
            this.tlsServerName = Values.optionalText("tlsServerName", name);
            return this;
        }

        public Builder offeredCapabilities(String... capabilities) {
            this.offeredCapabilities = Values.strings("offeredCapabilities", capabilities);
            return this;
        }

        public Builder desiredCapabilities(String... capabilities) {
            this.desiredCapabilities = Values.strings("desiredCapabilities", capabilities);
            return this;
        }

        /** How long a close waits for the peer's, in whole milliseconds of {@code unit}. */
        public Builder closeBudget(long duration, TimeUnit unit) {
            this.closeBudgetMs = Values.millis("closeBudget", duration, unit);
            return this;
        }

        /** How long one write may stall, in whole milliseconds of {@code unit}. */
        public Builder writeTimeout(long duration, TimeUnit unit) {
            this.writeTimeoutMs = Values.millis("writeTimeout", duration, unit);
            return this;
        }

        /** How many addresses of the host are tried, 0 or more. */
        public Builder maxResolvedAddresses(long n) {
            if (n < 0) {
                throw new IllegalArgumentException("maxResolvedAddresses is 0 or more, not " + n);
            }
            this.maxResolvedAddresses = n;
            return this;
        }

        /**
         * The options, refused here as a whole: two SASL mechanisms,
         * {@code PLAIN} without both halves, and what the library's
         * validation refuses are kind {@code "Configuration"}.
         */
        public ConnectOptions build() {
            List<String> mechanisms = new ArrayList<String>();
            if (saslAnonymous) {
                mechanisms.add("ANONYMOUS");
            }
            if (saslUser != null || saslPassword != null) {
                mechanisms.add("PLAIN");
            }
            if (saslExternal) {
                mechanisms.add("EXTERNAL");
            }
            if (mechanisms.size() > 1) {
                StringBuilder names = new StringBuilder();
                for (int i = 0; i < mechanisms.size(); i++) {
                    names.append(i == 0 ? "" : " and ").append(mechanisms.get(i));
                }
                throw AmqpException.of(AmqpException.Code.CONFIGURATION, names
                        + " are different SASL mechanisms; AMQP chooses one and does not negotiate: saslAnonymous, "
                        + "a user with a password, or saslExternal are two different mechanisms");
            }
            if (mechanisms.contains("PLAIN") && (saslUser == null || saslPassword == null)) {
                throw AmqpException.of(AmqpException.Code.CONFIGURATION, "PLAIN needs both a user and a password; got user="
                        + (saslUser != null) + " password=" + (saslPassword != null));
            }
            ConnectOptions options = new ConnectOptions(this);
            Native.release(Kind.CONNECTION_OPTIONS, options.build());
            return options;
        }
    }
}
