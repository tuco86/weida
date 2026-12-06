package net.doodleshnookie.weida.amqp;

import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import net.doodleshnookie.weida.core.Args;
import net.doodleshnookie.weida.core.Pem;

/**
 * The client side of TLS for a connection ({@code amqps}), immutable. The
 * trust anchors are what the server's certificate must chain to: PEM
 * certificates, {@link X509Certificate}s or the paths of PEM files (read
 * when a connection is made). The identity is an optional client
 * certificate chain and its private key, as PEM or as
 * {@link X509Certificate}s and a {@link PrivateKey} (exported as PKCS#8 for
 * each build and wiped after it; an Android Keystore key, which cannot be
 * exported, is refused); it is what SASL {@code EXTERNAL} takes its identity
 * from. The server name is the name the certificate must carry, the host of
 * the connection by default. Not verifying skips the certificate check
 * entirely, for a test against a throwaway certificate and for nothing else.
 * Verifying with no anchor is refused where a connect configures the
 * connection, before it dials (kind {@code "Configuration"}): it could only
 * fail every handshake.
 * {@link ConnectOptions.Builder#tlsMode} says how TLS is reached.
 */
public final class TlsClient {
    private final List<Object> ca;
    private final byte[] chain;
    private final byte[] keyPem;
    private final PrivateKey key;
    private final String serverName;
    private final boolean verify;

    private TlsClient(Builder b) {
        this.ca = Collections.unmodifiableList(new ArrayList<Object>(b.ca));
        this.chain = b.chain;
        this.keyPem = b.keyPem;
        this.key = b.key;
        this.serverName = b.serverName;
        this.verify = b.verify;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** The trust anchors in order: each the PEM bytes ({@code byte[]}) or the file path ({@code String}) given. */
    public List<Object> ca() {
        return ca;
    }

    /** The client certificate chain as PEM, or {@code null} for no identity; its key is not handed back. */
    public byte[] identityChain() {
        return chain;
    }

    /** The name the server's certificate must carry, or {@code null} for the host of the connection. */
    public String serverName() {
        return serverName;
    }

    public boolean verify() {
        return verify;
    }

    /** The C TLS terms, for one options build; the caller drops them. */
    long build() {
        long t = Native.tlsClientNew();
        byte[] exported = null;
        try {
            for (Object anchor : ca) {
                if (anchor instanceof String) {
                    Native.tlsClientAddAnchorsPath(t, (String) anchor);
                } else {
                    Native.tlsClientAddAnchorsPem(t, (byte[]) anchor);
                }
            }
            if (chain != null) {
                exported = key != null ? Pem.privateKey(key) : null;
                Native.tlsClientSetIdentityPem(t, chain, exported != null ? exported : keyPem);
            }
            if (serverName != null) {
                Native.tlsClientSetServerName(t, serverName);
            }
            Native.tlsClientSetVerify(t, verify);
            return t;
        } catch (RuntimeException | Error e) {
            Native.release(Kind.TLS_CLIENT, t);
            throw e;
        } finally {
            if (exported != null) {
                Arrays.fill(exported, (byte) 0);
            }
        }
    }

    @Override
    public String toString() {
        return "TlsClient(serverName=" + serverName + ", verify=" + verify + ")";
    }

    /** The terms of a {@link TlsClient}. */
    public static final class Builder {
        private final List<Object> ca = new ArrayList<Object>();
        private byte[] chain;
        private byte[] keyPem;
        private PrivateKey key;
        private String serverName;
        private boolean verify = true;

        Builder() {}

        /** Adds the PEM certificates of {@code pem} as trust anchors (the array is kept, not copied). */
        public Builder ca(byte[] pem) {
            ca.add(Objects.requireNonNull(pem, "pem"));
            return this;
        }

        /** Adds {@code certificates} as trust anchors. */
        public Builder ca(X509Certificate... certificates) {
            ca.add(Pem.certificates(Args.elements("certificates", certificates)));
            return this;
        }

        /** Adds the PEM certificates of the file at {@code path} as trust anchors, read when a connection is made. */
        public Builder caFile(String path) {
            ca.add(Values.text("path", path));
            return this;
        }

        /** The client certificate chain and its private key, as PEM (both arrays kept, not copied). */
        public Builder identity(byte[] chainPem, byte[] keyPem) {
            this.chain = Objects.requireNonNull(chainPem, "chainPem");
            this.keyPem = Objects.requireNonNull(keyPem, "keyPem");
            this.key = null;
            return this;
        }

        /**
         * The client certificate chain, leaf first, and its private key,
         * exported as PKCS#8 for each build and wiped after it.
         *
         * @throws IllegalArgumentException for a key that cannot be exported,
         *     such as an Android Keystore key (when a connection is made)
         */
        public Builder identity(X509Certificate[] chain, PrivateKey key) {
            this.chain = Pem.certificates(Args.elements("chain", chain));
            this.key = Objects.requireNonNull(key, "key");
            this.keyPem = null;
            return this;
        }

        /** The name the server's certificate must carry; {@code null} for the host of the connection. */
        public Builder serverName(String serverName) {
            this.serverName = Values.optionalText("serverName", serverName);
            return this;
        }

        /** {@code false} accepts any certificate: for a test against a throwaway one, and for nothing else. */
        public Builder verify(boolean verify) {
            this.verify = verify;
            return this;
        }

        public TlsClient build() {
            return new TlsClient(this);
        }
    }
}
