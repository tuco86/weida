package net.doodleshnookie.weida.amqp;

import java.util.List;
import java.util.OptionalLong;

/**
 * What the peer said in its {@code open}, immutable: read rather than
 * assumed, because {@link #maxFrameSize()} is the number this client's
 * frames are bounded by and {@link #channelMax()} the number that decides how
 * many sessions it may begin. {@link Connection#remote()} reads it.
 */
public final class RemoteOpen {
    private final String containerId;
    private final String hostname;
    private final long maxFrameSize;
    private final int channelMax;
    private final long idleTimeOutMs;
    private final List<String> offeredCapabilities;
    private final List<String> desiredCapabilities;
    private final long outgoingFrameSize;

    private RemoteOpen(long r) {
        this.containerId = Native.remoteOpenContainerId(r);
        this.hostname = Native.remoteOpenHostname(r);
        this.maxFrameSize = Native.remoteOpenMaxFrameSize(r);
        this.channelMax = Native.remoteOpenChannelMax(r);
        this.idleTimeOutMs = Native.remoteOpenIdleTimeOutMs(r);
        this.offeredCapabilities = Values.listed(Native.remoteOpenOfferedCapabilities(r));
        this.desiredCapabilities = Values.listed(Native.remoteOpenDesiredCapabilities(r));
        this.outgoingFrameSize = Native.remoteOpenOutgoingFrameSize(r);
    }

    /** Copies a remote-open handle out and drops it. */
    static RemoteOpen take(long r) {
        try {
            return new RemoteOpen(r);
        } finally {
            Native.release(Kind.REMOTE_OPEN, r);
        }
    }

    public String containerId() {
        return containerId;
    }

    /** The hostname the peer sent, or {@code null}. */
    public String hostname() {
        return hostname;
    }

    public long maxFrameSize() {
        return maxFrameSize;
    }

    public int channelMax() {
        return channelMax;
    }

    /** The peer's idle-time-out in milliseconds, empty for none. */
    public OptionalLong idleTimeOutMillis() {
        return Values.optional(idleTimeOutMs);
    }

    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    public List<String> desiredCapabilities() {
        return desiredCapabilities;
    }

    /** The size this client's outgoing frames are cut to: the smaller of the two maxima. */
    public long outgoingFrameSize() {
        return outgoingFrameSize;
    }

    @Override
    public String toString() {
        return "RemoteOpen(containerId=" + containerId + ", maxFrameSize=" + maxFrameSize + ", channelMax="
                + channelMax + ")";
    }
}
