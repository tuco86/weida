package net.doodleshnookie.weida.nng;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * What is known of one pipe, copied out of the library when it was read, so
 * holding one pins nothing of the connection. A pipe is not an object here
 * (the library's pipe is the queue pair a session drives); the application
 * names one by its {@link #id()}.
 *
 * <p>{@link #role()} is {@code "dial"} or {@code "listen"}; {@link #peer()}
 * the peer's protocol name where the handshake told it; {@link #url()} the
 * endpoint the pipe belongs to; {@link #localAddr()} and
 * {@link #remoteAddr()} the transport's own addresses where it has them.
 * {@link #uid()} and {@link #gid()} are what the kernel said about the peer
 * of an {@code ipc://} pipe at connect time (what an allow-list authorizes
 * on) and {@link #pid()} the peer process, <b>an observation, never a basis
 * for authorization</b>; all three are empty on any other transport. On a
 * {@code tls+tcp://} pipe {@link #tlsVerified()} says whether the peer
 * presented a certificate that validated (empty on any other transport),
 * and {@link #tlsCommonName()} and {@link #tlsAltNames()} are what it
 * carried, <b>for display, not for matching</b>. Nothing here is a sender
 * identity: SP has none.
 */
public final class PipeInfo {
    /**
     * The library's role constants, in a holder of their own: the JNI glue
     * resolves this class's constructor while the library loads, which
     * initializes the class, and the constants need the loaded library.
     */
    private static final class Roles {
        static final long DIAL = Nng.constant("WEIDA_NNG_ROLE_DIAL");
        static final long LISTEN = Nng.constant("WEIDA_NNG_ROLE_LISTEN");
    }

    private final long id;
    private final int role;
    private final int peer;
    private final String url;
    private final String localAddr;
    private final String remoteAddr;
    private final long uid;
    private final long gid;
    private final long pid;
    private final int tlsVerified;
    private final String tlsCommonName;
    private final List<String> tlsAltNames;

    /** Called by the JNI glue; the signature is cached in its glue_init. Absent numbers are -1. */
    PipeInfo(long id, int role, int peer, String url, String localAddr, String remoteAddr, long uid, long gid,
            long pid, int tlsVerified, String tlsCommonName, String[] tlsAltNames) {
        this.id = id;
        this.role = role;
        this.peer = peer;
        this.url = url;
        this.localAddr = localAddr;
        this.remoteAddr = remoteAddr;
        this.uid = uid;
        this.gid = gid;
        this.pid = pid;
        this.tlsVerified = tlsVerified;
        this.tlsCommonName = tlsCommonName;
        this.tlsAltNames = Collections.unmodifiableList(Arrays.asList(tlsAltNames));
    }

    /** The pipe's id, which a raw socket's receive names and its {@code sendTo} takes. */
    public long id() {
        return id;
    }

    /** {@code "dial"} or {@code "listen"}; {@code null} for a role this package does not know. */
    public String role() {
        if (role == Roles.DIAL) {
            return "dial";
        }
        return role == Roles.LISTEN ? "listen" : null;
    }

    /** The peer's protocol name ({@code "rep"}, ...) where the handshake told it; otherwise {@code null}. */
    public String peer() {
        return peer < 0 ? null : Nng.protocolName(peer);
    }

    /** The endpoint the pipe belongs to; {@code null} where the library has none. */
    public String url() {
        return url;
    }

    /** This end's transport address, where the transport has one; otherwise {@code null}. */
    public String localAddr() {
        return localAddr;
    }

    /** The peer's transport address, where the transport has one; otherwise {@code null}. */
    public String remoteAddr() {
        return remoteAddr;
    }

    /** The peer's user id the kernel reported for an {@code ipc://} pipe; empty on any other transport. */
    public OptionalLong uid() {
        return Values.optional(uid);
    }

    /** The peer's group id the kernel reported for an {@code ipc://} pipe; empty on any other transport. */
    public OptionalLong gid() {
        return Values.optional(gid);
    }

    /** The peer's process id, an observation never to authorize on; empty where the kernel gave none. */
    public OptionalLong pid() {
        return Values.optional(pid);
    }

    /** Whether the TLS peer presented a certificate that validated; empty on a pipe that is not TLS. */
    public Optional<Boolean> tlsVerified() {
        return tlsVerified < 0 ? Optional.<Boolean>empty() : Optional.of(tlsVerified == 1);
    }

    /** The common name of the TLS peer's certificate, for display; {@code null} for none. */
    public String tlsCommonName() {
        return tlsCommonName;
    }

    /** The subject alternative names of the TLS peer's certificate, for display; unmodifiable. */
    public List<String> tlsAltNames() {
        return tlsAltNames;
    }

    @Override
    public String toString() {
        return "PipeInfo(id=" + id + ", role=" + role() + ", url=" + url + ")";
    }
}
