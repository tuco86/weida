package net.doodleshnookie.weida.mqtt;

import java.util.OptionalLong;

/**
 * Everything the server declared in CONNACK ({@link Client#server()}), with
 * the protocol's defaults applied to what it left out, which is what makes
 * an absent property safe to read; copied out and immutable. The fourteen of
 * the Python package's {@code server} dict and the send packet ceiling.
 */
public final class ServerLimits {
    private final int maximumQos;
    private final boolean retainAvailable;
    private final int receiveMaximum;
    private final long maximumPacketSize;
    private final int topicAliasMaximum;
    private final boolean wildcardSubscriptionAvailable;
    private final boolean subscriptionIdentifiersAvailable;
    private final boolean sharedSubscriptionAvailable;
    private final long serverKeepAliveUs;
    private final long sessionExpiryIntervalUs;
    private final String assignedClientIdentifier;
    private final String responseInformation;
    private final String serverReference;
    private final String reasonString;
    private final long sendPacketCeiling;

    /** Called by the JNI glue; the signature is cached in its glue_init. */
    ServerLimits(int maximumQos, boolean retainAvailable, int receiveMaximum, long maximumPacketSize,
            int topicAliasMaximum, boolean wildcardSubscriptionAvailable, boolean subscriptionIdentifiersAvailable,
            boolean sharedSubscriptionAvailable, long serverKeepAliveUs, long sessionExpiryIntervalUs,
            String assignedClientIdentifier, String responseInformation, String serverReference, String reasonString,
            long sendPacketCeiling) {
        this.maximumQos = maximumQos;
        this.retainAvailable = retainAvailable;
        this.receiveMaximum = receiveMaximum;
        this.maximumPacketSize = maximumPacketSize;
        this.topicAliasMaximum = topicAliasMaximum;
        this.wildcardSubscriptionAvailable = wildcardSubscriptionAvailable;
        this.subscriptionIdentifiersAvailable = subscriptionIdentifiersAvailable;
        this.sharedSubscriptionAvailable = sharedSubscriptionAvailable;
        this.serverKeepAliveUs = serverKeepAliveUs;
        this.sessionExpiryIntervalUs = sessionExpiryIntervalUs;
        this.assignedClientIdentifier = assignedClientIdentifier;
        this.responseInformation = responseInformation;
        this.serverReference = serverReference;
        this.reasonString = reasonString;
        this.sendPacketCeiling = sendPacketCeiling;
    }

    /** The highest QoS the server accepts, 0 to 2. */
    public int maximumQos() {
        return maximumQos;
    }

    public boolean retainAvailable() {
        return retainAvailable;
    }

    /** The server's Receive Maximum: what this client may have in flight toward it. */
    public int receiveMaximum() {
        return receiveMaximum;
    }

    /** The largest packet the server accepts, empty where it set no limit. */
    public OptionalLong maximumPacketSize() {
        return Values.optional(maximumPacketSize);
    }

    public int topicAliasMaximum() {
        return topicAliasMaximum;
    }

    public boolean wildcardSubscriptionAvailable() {
        return wildcardSubscriptionAvailable;
    }

    public boolean subscriptionIdentifiersAvailable() {
        return subscriptionIdentifiersAvailable;
    }

    public boolean sharedSubscriptionAvailable() {
        return sharedSubscriptionAvailable;
    }

    /** The Server Keep Alive in milliseconds, empty where it sent none. */
    public OptionalLong serverKeepAliveMillis() {
        return serverKeepAliveUs < 0 ? OptionalLong.empty() : OptionalLong.of(serverKeepAliveUs / 1000);
    }

    /** The Session Expiry Interval the server set, in milliseconds; empty where it sent none. */
    public OptionalLong sessionExpiryIntervalMillis() {
        return sessionExpiryIntervalUs < 0 ? OptionalLong.empty() : OptionalLong.of(sessionExpiryIntervalUs / 1000);
    }

    /** The Client Identifier the server assigned to an empty one, or {@code null}. */
    public String assignedClientIdentifier() {
        return assignedClientIdentifier;
    }

    /** The Response Information, or {@code null}. */
    public String responseInformation() {
        return responseInformation;
    }

    /** The Server Reference, or {@code null}; following it is the application's. */
    public String serverReference() {
        return serverReference;
    }

    /** The Reason String, or {@code null}. */
    public String reasonString() {
        return reasonString;
    }

    /** The largest packet this client sends: the server's maximum packet size within the encoding's. */
    public long sendPacketCeiling() {
        return sendPacketCeiling;
    }

    @Override
    public String toString() {
        return "ServerLimits(maximumQos=" + maximumQos + ", retainAvailable=" + retainAvailable + ", receiveMaximum="
                + receiveMaximum + ", maximumPacketSize=" + maximumPacketSize() + ", topicAliasMaximum="
                + topicAliasMaximum + ", wildcardSubscriptionAvailable=" + wildcardSubscriptionAvailable
                + ", subscriptionIdentifiersAvailable=" + subscriptionIdentifiersAvailable
                + ", sharedSubscriptionAvailable=" + sharedSubscriptionAvailable + ", serverKeepAliveMillis="
                + serverKeepAliveMillis() + ", sessionExpiryIntervalMillis=" + sessionExpiryIntervalMillis()
                + ", assignedClientIdentifier=" + assignedClientIdentifier + ", responseInformation="
                + responseInformation + ", serverReference=" + serverReference + ", reasonString=" + reasonString
                + ", sendPacketCeiling=" + sendPacketCeiling + ")";
    }
}
