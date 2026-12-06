package net.doodleshnookie.weida.amqp;

import java.util.List;
import java.util.OptionalLong;

/**
 * What the answering {@code attach} reported, immutable: the settle modes
 * actually in force and the termini the peer actually created, worth reading
 * rather than assuming (a broker may narrow rcv-settle-mode from
 * {@code second} to {@code first}, and a caller that did not look would
 * believe it had a guarantee it does not have). {@link #sourceAddress()} and
 * {@link #targetAddress()} are the addresses the peer says the termini have,
 * {@code null} where it refused to provide one (after which it MUST detach);
 * {@link #remoteSource()} and {@link #remoteTarget()} the whole termini;
 * {@link #maxMessageSize()} the peer's limit.
 */
public final class Negotiated {
    private final SenderSettleMode sndSettleMode;
    private final ReceiverSettleMode rcvSettleMode;
    private final Source remoteSource;
    private final Target remoteTarget;
    private final long maxMessageSize;
    private final List<String> offeredCapabilities;

    private Negotiated(long n) {
        this.sndSettleMode = SenderSettleMode.of(Native.negotiatedSndSettleMode(n));
        this.rcvSettleMode = ReceiverSettleMode.of(Native.negotiatedRcvSettleMode(n));
        this.remoteSource = Source.takeOptional(Native.negotiatedRemoteSource(n));
        this.remoteTarget = Target.takeOptional(Native.negotiatedRemoteTarget(n));
        this.maxMessageSize = Native.negotiatedRemoteMaxMessageSize(n);
        this.offeredCapabilities = Values.listed(Native.negotiatedRemoteOfferedCapabilities(n));
    }

    /** Copies a negotiated handle out and drops it. */
    static Negotiated take(long n) {
        try {
            return new Negotiated(n);
        } finally {
            Native.release(Kind.NEGOTIATED, n);
        }
    }

    public SenderSettleMode sndSettleMode() {
        return sndSettleMode;
    }

    public ReceiverSettleMode rcvSettleMode() {
        return rcvSettleMode;
    }

    /** The source's address the peer reported, or {@code null}. */
    public String sourceAddress() {
        return remoteSource == null ? null : remoteSource.address();
    }

    /** The target's address the peer reported, or {@code null}. */
    public String targetAddress() {
        return remoteTarget == null ? null : remoteTarget.address();
    }

    /** The source the peer reported, or {@code null}. */
    public Source remoteSource() {
        return remoteSource;
    }

    /** The target the peer reported, or {@code null}. */
    public Target remoteTarget() {
        return remoteTarget;
    }

    /** The peer's maximum message size, empty for none. */
    public OptionalLong maxMessageSize() {
        return Values.optional(maxMessageSize);
    }

    /** The capabilities the peer offered on the link. */
    public List<String> offeredCapabilities() {
        return offeredCapabilities;
    }

    @Override
    public String toString() {
        return "Negotiated(snd=" + sndSettleMode + ", rcv=" + rcvSettleMode + ", source=" + sourceAddress()
                + ", target=" + targetAddress() + ")";
    }
}
