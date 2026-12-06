package net.doodleshnookie.weida.amqp;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalLong;

/**
 * The flow-control variables of a session (Part 2 section 2.5.6), immutable.
 * {@link #remoteIncomingWindow()} at zero is what a stalled sender is
 * waiting for, however much link credit it holds; having it readable is the
 * difference between diagnosing that and guessing at it. Beside the six:
 * {@link #seenRemoteBegin()}, {@link #maySend()} (one more transfer frame
 * fits the peer's window) and {@link #wireNextIncomingId()} (the
 * next-incoming-id a flow may carry, empty before the peer's begin).
 */
public final class Windows {
    private final long nextIncomingId;
    private final long incomingWindow;
    private final long nextOutgoingId;
    private final long outgoingWindow;
    private final long remoteIncomingWindow;
    private final long remoteOutgoingWindow;
    private final boolean seenRemoteBegin;
    private final boolean maySend;
    private final long wireNextIncomingId;

    private Windows(long w) {
        this.nextIncomingId = Native.windowsNextIncomingId(w);
        this.incomingWindow = Native.windowsIncomingWindow(w);
        this.nextOutgoingId = Native.windowsNextOutgoingId(w);
        this.outgoingWindow = Native.windowsOutgoingWindow(w);
        this.remoteIncomingWindow = Native.windowsRemoteIncomingWindow(w);
        this.remoteOutgoingWindow = Native.windowsRemoteOutgoingWindow(w);
        this.seenRemoteBegin = Native.windowsSeenRemoteBegin(w);
        this.maySend = Native.windowsMaySend(w);
        this.wireNextIncomingId = Native.windowsWireNextIncomingId(w);
    }

    /** Copies a windows handle out and drops it. */
    static Windows take(long w) {
        try {
            return new Windows(w);
        } finally {
            Native.release(Kind.WINDOWS, w);
        }
    }

    public long nextIncomingId() {
        return nextIncomingId;
    }

    public long incomingWindow() {
        return incomingWindow;
    }

    public long nextOutgoingId() {
        return nextOutgoingId;
    }

    public long outgoingWindow() {
        return outgoingWindow;
    }

    public long remoteIncomingWindow() {
        return remoteIncomingWindow;
    }

    public long remoteOutgoingWindow() {
        return remoteOutgoingWindow;
    }

    public boolean seenRemoteBegin() {
        return seenRemoteBegin;
    }

    public boolean maySend() {
        return maySend;
    }

    public OptionalLong wireNextIncomingId() {
        return Values.optional(wireNextIncomingId);
    }

    /** The six variables by their names, in the specification's order, so a caller can hand them to a logger. */
    public Map<String, Long> asMap() {
        Map<String, Long> out = new LinkedHashMap<String, Long>();
        out.put("nextIncomingId", nextIncomingId);
        out.put("incomingWindow", incomingWindow);
        out.put("nextOutgoingId", nextOutgoingId);
        out.put("outgoingWindow", outgoingWindow);
        out.put("remoteIncomingWindow", remoteIncomingWindow);
        out.put("remoteOutgoingWindow", remoteOutgoingWindow);
        return Collections.unmodifiableMap(out);
    }

    @Override
    public String toString() {
        return "Windows(incoming=" + incomingWindow + ", outgoing=" + outgoingWindow + ", remoteIncoming="
                + remoteIncomingWindow + ", remoteOutgoing=" + remoteOutgoingWindow + ")";
    }
}
