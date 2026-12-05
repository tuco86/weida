package net.doodleshnookie.weida.nats;

import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import net.doodleshnookie.weida.core.Args;
import net.doodleshnookie.weida.core.Pem;

/**
 * The client side of TLS for a connection
 * ({@link ConnectOptions.Builder#tls}), immutable; the Python package's
 * {@code TlsConfig} ({@code Tls} is the kind of a failed handshake there).
 * The trust anchors are what the server's certificate must chain to: PEM
 * certificates, {@link X509Certificate}s or the paths of PEM files (read when
 * the options are built, which is at their construction and again at each
 * connect). The identity is an optional client certificate chain and its
 * private key, for a server whose {@code INFO} says {@code tls_verify}, as
 * PEM or as {@link X509Certificate}s and a {@link PrivateKey} (exported as
 * PKCS#8 for each build and wiped after it; an Android Keystore key, which
 * cannot be exported, is refused). The server name is the name the
 * certificate must carry: this one, else the options'
 * {@link ConnectOptions.Builder#tlsServerName}, else the host. Not verifying
 * skips the certificate check entirely, for a test against a throwaway
 * certificate.
 *
 * <p>Handing terms over is asking for TLS whatever the server's {@code INFO}
 * says (NATS upgrades the connection in place after it; there is no second
 * port), and the handshake completes before any ordinary traffic. There is
 * no default store: which authorities an application trusts is the
 * application's decision. Verifying with no anchor is refused by the
 * connect, kind {@code "Configuration"}, because it could only fail every
 * handshake.
 */
public final class TlsConfig {
    private final List<Object> ca;
    private final byte[] chain;
    private final byte[] keyPem;
    private final PrivateKey key;
    private final String serverName;
    private final boolean verify;

    private TlsConfig(Builder b) {
        this.ca = java.util.Collections.unmodifiableList(new ArrayList<Object>(b.ca));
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

    /** The name the server's certificate must carry, or {@code null} for the options' or the host. */
    public String serverName() {
        return serverName;
    }

    public boolean verify() {
        return verify;
    }

    /** The C TLS terms, for one connect; the caller drops them. */
    long build() {
        int n = ca.size();
        byte[][] pems = new byte[n][];
        String[] paths = new String[n];
        for (int i = 0; i < n; i++) {
            Object anchor = ca.get(i);
            if (anchor instanceof String) {
                paths[i] = (String) anchor;
            } else {
                pems[i] = (byte[]) anchor;
            }
        }
        byte[] exported = key != null ? Pem.privateKey(key) : null;
        try {
            return Native.tlsClientNew(pems, paths, chain, exported != null ? exported : keyPem, serverName, verify);
        } finally {
            if (exported != null) {
                Arrays.fill(exported, (byte) 0);
            }
        }
    }

    @Override
    public String toString() {
        return "TlsConfig(serverName=" + serverName + ", verify=" + verify + ")";
    }

    /** The terms of a {@link TlsConfig}. */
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

        /** Adds the PEM certificates of the file at {@code path} as trust anchors, read when the options are built. */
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
         *     such as an Android Keystore key (when the options are built)
         */
        public Builder identity(X509Certificate[] chain, PrivateKey key) {
            this.chain = Pem.certificates(Args.elements("chain", chain));
            this.key = Objects.requireNonNull(key, "key");
            this.keyPem = null;
            return this;
        }

        /** The name the server's certificate must carry; {@code null} for the options' or the host. */
        public Builder serverName(String serverName) {
            this.serverName = Values.optionalText("serverName", serverName);
            return this;
        }

        /** {@code false} accepts any certificate: for a test against a throwaway one, and for nothing else. */
        public Builder verify(boolean verify) {
            this.verify = verify;
            return this;
        }

        public TlsConfig build() {
            return new TlsConfig(this);
        }
    }
}
