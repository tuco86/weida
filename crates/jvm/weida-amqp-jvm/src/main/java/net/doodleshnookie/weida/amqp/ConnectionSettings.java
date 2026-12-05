package net.doodleshnookie.weida.amqp;

import java.util.List;
import java.util.OptionalLong;

/**
 * The options a connection was made with, as the library holds them,
 * immutable ({@link Connection#options()}): every value a connect takes, the
 * library's defaults filled in. The password is never handed back, and the
 * TLS terms were spent building the connection ({@link #tlsMode()} says
 * whether it is encrypted).
 */
public final class ConnectionSettings {
    private final String containerId;
    private final String hostname;
    private final long maxFrameSize;
    private final int channelMax;
    private final long idleTimeOutMs;
    private final long advertisedIdleTimeOutMs;
    private final List<String> offeredCapabilities;
    private final List<String> desiredCapabilities;
    private final TlsMode tlsMode;
    private final String tlsServerName;
    private final String saslMechanism;
    private final String saslUser;
    private final String saslAuthzid;
    private final long handshakeTimeoutMs;
    private final long closeBudgetMs;
    private final long writeTimeoutMs;
    private final long maxResolvedAddresses;
    private final long maxSessions;

    private ConnectionSettings(long o) {
        this.containerId = Native.connectionOptionsContainerId(o);
        this.hostname = Native.connectionOptionsHostname(o);
        this.maxFrameSize = Native.connectionOptionsMaxFrameSize(o);
        this.channelMax = Native.connectionOptionsChannelMax(o);
        this.idleTimeOutMs = Native.connectionOptionsIdleTimeOutMs(o);
        this.advertisedIdleTimeOutMs = Native.connectionOptionsAdvertisedIdleTimeOutMs(o);
        this.offeredCapabilities = Values.listed(Native.connectionOptionsOfferedCapabilities(o));
        this.desiredCapabilities = Values.listed(Native.connectionOptionsDesiredCapabilities(o));
        int mode = Native.connectionOptionsTlsMode(o);
        this.tlsMode = mode == TLS_MODE_NONE ? null : TlsMode.of(mode);
        this.tlsServerName = Native.connectionOptionsTlsServerName(o);
        this.saslMechanism = Native.connectionOptionsSaslMechanism(o);
        this.saslUser = Native.connectionOptionsSaslUsername(o);
        this.saslAuthzid = Native.connectionOptionsSaslAuthzid(o);
        this.handshakeTimeoutMs = Native.connectionOptionsHandshakeTimeoutMs(o);
        this.closeBudgetMs = Native.connectionOptionsCloseBudgetMs(o);
        this.writeTimeoutMs = Native.connectionOptionsWriteTimeoutMs(o);
        this.maxResolvedAddresses = Native.connectionOptionsMaxResolvedAddresses(o);
        this.maxSessions = Native.connectionOptionsMaxSessions(o);
    }

    /** WEIDA_AMQP_TLS_MODE_NONE. */
    static final int TLS_MODE_NONE = 0;

    /** Copies an options handle out and drops it. */
    static ConnectionSettings take(long o) {
        try {
            return new ConnectionSettings(o);
        } finally {
            Native.release(Kind.CONNECTION_OPTIONS, o);
        }
    }

    public String containerId() {
        return containerId;
    }

    /** The hostname the {@code open} named, or {@code null}. */
    public String hostname() {
        return hostname;
    }

    public long maxFrameSize() {
        return maxFrameSize;
    }

    public int channelMax() {
        return channelMax;
    }

    /** The idle time-out this end enforces, in milliseconds; empty for none. */
    public OptionalLong idleTimeOutMillis() {
        return Values.optional(idleTimeOutMs);
    }

    /** The idle time-out the {@code open} advertised (half the enforced one, Part 2 section 2.4.5); empty for none. */
    public OptionalLong advertisedIdleTimeOutMillis() {
        return Values.optional(advertisedIdleTimeOutMs);
    }

    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    public List<String> desiredCapabilities() {
        return desiredCapabilities;
    }

    /** How TLS was reached, or {@code null} for a connection in the clear. */
    public TlsMode tlsMode() {
        return tlsMode;
    }

    /** The TLS server name set, or {@code null}. */
    public String tlsServerName() {
        return tlsServerName;
    }

    /** {@code "PLAIN"}, {@code "ANONYMOUS"}, {@code "EXTERNAL"}, or {@code null} for no SASL. */
    public String saslMechanism() {
        return saslMechanism;
    }

    /** The {@code PLAIN} user, or {@code null}. */
    public String saslUser() {
        return saslUser;
    }

    /** The {@code EXTERNAL} authorization identity, or {@code null}. */
    public String saslAuthzid() {
        return saslAuthzid;
    }

    public long handshakeTimeoutMillis() {
        return handshakeTimeoutMs;
    }

    public long closeBudgetMillis() {
        return closeBudgetMs;
    }

    public long writeTimeoutMillis() {
        return writeTimeoutMs;
    }

    public long maxResolvedAddresses() {
        return maxResolvedAddresses;
    }

    /** How many sessions this end may have begun at once: {@code channelMax} + 1. */
    public long maxSessions() {
        return maxSessions;
    }

    @Override
    public String toString() {
        return "ConnectionSettings(containerId=" + containerId + ", hostname=" + hostname + ", maxFrameSize="
                + maxFrameSize + ", channelMax=" + channelMax + ", tlsMode=" + tlsMode + ", saslMechanism="
                + saslMechanism + ")";
    }
}
