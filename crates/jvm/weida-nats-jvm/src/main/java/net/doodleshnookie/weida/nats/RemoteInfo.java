package net.doodleshnookie.weida.nats;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;

/**
 * The server's {@code INFO} as the connection understood it when read: a
 * snapshot with the fields the protocol names, immutable, with no public
 * constructor. A later {@code INFO} merges into what the connection holds
 * rather than replacing it, so a topology notice that mentions no
 * {@code max_payload} does not change one; a snapshot taken before does not
 * move.
 */
public final class RemoteInfo {
    private final String serverId;
    private final String serverName;
    private final String version;
    private final long proto;
    private final String host;
    private final long port;
    private final long maxPayload;
    private final boolean headers;
    private final boolean authRequired;
    private final boolean tlsRequired;
    private final boolean tlsAvailable;
    private final boolean tlsVerify;
    private final String nonce;
    private final List<String> connectUrls;
    private final boolean lameDuck;

    /** {@code port} negative for none. Called by the JNI glue; the signature is cached in its glue_init. */
    RemoteInfo(String serverId, String serverName, String version, long proto, String host, long port,
            long maxPayload, boolean headers, boolean authRequired, boolean tlsRequired, boolean tlsAvailable,
            boolean tlsVerify, String nonce, String[] connectUrls, boolean lameDuck) {
        this.serverId = serverId;
        this.serverName = serverName;
        this.version = version;
        this.proto = proto;
        this.host = host;
        this.port = port;
        this.maxPayload = maxPayload;
        this.headers = headers;
        this.authRequired = authRequired;
        this.tlsRequired = tlsRequired;
        this.tlsAvailable = tlsAvailable;
        this.tlsVerify = tlsVerify;
        this.nonce = nonce;
        this.connectUrls = Collections.unmodifiableList(Arrays.asList(connectUrls));
        this.lameDuck = lameDuck;
    }

    /** {@code server_id}, or {@code null} where the server sent none. */
    public String serverId() {
        return serverId;
    }

    /** {@code server_name}, or {@code null}. */
    public String serverName() {
        return serverName;
    }

    /** {@code version}, the server's, or {@code null}. */
    public String version() {
        return version;
    }

    /** {@code proto}, the protocol level. */
    public long proto() {
        return proto;
    }

    /** {@code host}, or {@code null}. */
    public String host() {
        return host;
    }

    /** {@code port}, empty where the server sent none. */
    public OptionalLong port() {
        return Values.optional(port);
    }

    /** {@code max_payload}: the largest publication this server accepts. */
    public long maxPayload() {
        return maxPayload;
    }

    /** {@code headers}: whether the server offers header blocks. */
    public boolean headers() {
        return headers;
    }

    public boolean authRequired() {
        return authRequired;
    }

    public boolean tlsRequired() {
        return tlsRequired;
    }

    public boolean tlsAvailable() {
        return tlsAvailable;
    }

    /** {@code tls_verify}: whether the server asks for a client certificate. */
    public boolean tlsVerify() {
        return tlsVerify;
    }

    /** The nonce the server sent for signing, or {@code null}. */
    public String nonce() {
        return nonce;
    }

    /**
     * "List of server urls that a client can connect to": the material a
     * reconnect policy needs, unmodifiable. This client has no such policy,
     * because redialling is the caller's decision.
     */
    public List<String> connectUrls() {
        return connectUrls;
    }

    /** {@code ldm}: whether the server has said it is draining (Lame Duck Mode). */
    public boolean lameDuck() {
        return lameDuck;
    }

    @Override
    public String toString() {
        return "RemoteInfo(server=" + serverName + ", maxPayload=" + maxPayload + ", headers=" + headers
                + (lameDuck ? ", lameDuck" : "") + ")";
    }
}
