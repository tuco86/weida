package net.doodleshnookie.weida.zmq;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * One ZAP request (27/ZAP) as the library sent it to a handler, read by the
 * library: a handler's REP socket bound to {@link Zmq#ZAP_ENDPOINT}
 * receives it, and {@link #decode} reads its frames. A handler may read the
 * frames itself instead (version, request id, domain, address, identity,
 * mechanism, then the mechanism's credentials), as the Python package's do.
 * Immutable.
 */
public final class ZapRequest {
    private final byte[] requestId;
    private final String domain;
    private final String address;
    private final byte[] identity;
    private final String mechanism;
    private final List<byte[]> credentials;
    private final Plain plain;
    private final Credentials localPrincipal;

    /**
     * Called by the JNI glue (the signature is cached in its glue_init):
     * {@code username} {@code null} for a request of another mechanism than
     * PLAIN, {@code uid} negative for no local principal.
     */
    ZapRequest(byte[] requestId, String domain, String address, byte[] identity, String mechanism,
            byte[][] credentials, byte[] username, byte[] password, long uid, long gid, long pid) {
        this.requestId = requestId;
        this.domain = domain;
        this.address = address;
        this.identity = identity;
        this.mechanism = mechanism;
        List<byte[]> list = new ArrayList<byte[]>(credentials.length);
        Collections.addAll(list, credentials);
        this.credentials = Collections.unmodifiableList(list);
        this.plain = username == null ? null : new Plain(username, password);
        this.localPrincipal = Credentials.of(uid, gid, pid);
    }

    /** The request in the frames a ZAP handler's REP socket received; a message that is not one is kind {@code "ENOCOMPATPROTO"}. */
    public static ZapRequest decode(Multipart message) {
        return Native.zapRequestDecode(Objects.requireNonNull(message, "message").raw());
    }

    /** The request id, to answer with. */
    public byte[] requestId() {
        return requestId.clone();
    }

    public String domain() {
        return domain;
    }

    /** The peer's address. */
    public String address() {
        return address;
    }

    /** The routing id the peer announced, empty for none. */
    public byte[] identity() {
        return identity.clone();
    }

    /** {@code "NULL"}, {@code "PLAIN"} or {@code "CURVE"}. */
    public String mechanism() {
        return mechanism;
    }

    /** The mechanism's credential frames: PLAIN's username and password, CURVE's long-term public key. */
    public List<byte[]> credentials() {
        return credentials;
    }

    /** PLAIN's username and password, {@code null} for another mechanism. */
    public Plain plain() {
        return plain;
    }

    /** What the kernel attributes to a local {@code ipc://} peer, {@code null} for none. */
    public Credentials localPrincipal() {
        return localPrincipal;
    }

    @Override
    public String toString() {
        return "ZapRequest(" + mechanism + " domain=" + domain + " address=" + address + ")";
    }

    /** A PLAIN request's username and password, as bytes. */
    public static final class Plain {
        private final byte[] username;
        private final byte[] password;

        Plain(byte[] username, byte[] password) {
            this.username = username;
            this.password = password;
        }

        public byte[] username() {
            return username.clone();
        }

        public byte[] password() {
            return password.clone();
        }

        @Override
        public String toString() {
            return "Plain(redacted)";
        }
    }
}
