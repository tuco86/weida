package net.doodleshnookie.weida.nng;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.Objects;
import net.doodleshnookie.weida.core.Args;
import net.doodleshnookie.weida.core.Pem;

/**
 * The terms of {@code tls+tcp://}, for both roles: a listener needs a
 * {@link Builder#cert certificate} and a {@link Builder#key key}, a dialler
 * the {@link Builder#ca authorities} the server's certificate must chain to,
 * and {@link Builder#serverName} is the name the server's certificate must
 * carry. The default {@link #authMode()} is the library's
 * {@link AuthMode#REQUIRED}, which needs an authority even on a listener: a
 * listener that asks no client for a certificate says {@link AuthMode#NONE}.
 * Which of the three a socket needs is judged when it dials or listens,
 * because the same value serves both roles.
 *
 * <p>Built with {@link #builder()}: certificates and keys as PEM bytes,
 * {@link X509Certificate}s and a {@link PrivateKey} (PEM-encoded by
 * weida-jvm-core's {@code Pem}), or files, read when the builder is told
 * their path. A CA that holds no PEM certificate is refused by
 * {@link Builder#build()} (kind {@code "EINVAL"}). The key is write only, as
 * in the library: nothing reads it back ({@link #hasKey()} says one was
 * given). Immutable.
 */
public final class Tls {
    private final AuthMode authMode;
    private final byte[] ca;
    private final byte[] cert;
    private final byte[] key;
    private final String serverName;

    private Tls(Builder b) {
        this.authMode = b.authMode;
        this.ca = b.ca != null ? b.ca.toByteArray() : null;
        this.cert = b.cert;
        this.key = b.key;
        this.serverName = b.serverName;
    }

    /** Terms with nothing but the default {@link AuthMode#REQUIRED}. */
    public static Builder builder() {
        return new Builder();
    }

    /** How a peer is authenticated. */
    public AuthMode authMode() {
        return authMode;
    }

    /** The authorities as PEM, every one given in order; {@code null} for none. A copy. */
    public byte[] ca() {
        return ca == null ? null : ca.clone();
    }

    /** The certificate chain as PEM; {@code null} for none. A copy. */
    public byte[] cert() {
        return cert == null ? null : cert.clone();
    }

    /** The name the server's certificate must carry; {@code null} for the host of the URL. */
    public String serverName() {
        return serverName;
    }

    /** Whether a key was given. The key itself is write only. */
    public boolean hasKey() {
        return key != null;
    }

    /** The C terms for the call that needs them; the caller drops them through {@link Kind#TLS_CONFIG}. */
    long build() {
        return Native.tlsConfigNew(authMode.value(), ca, cert, key, serverName);
    }

    @Override
    public String toString() {
        return "Tls(serverName=" + serverName + ", authMode=" + authMode + ", ca=" + (ca != null) + ", cert="
                + (cert != null) + ", key=" + hasKey() + ")";
    }

    /** The builder of {@link Tls}. */
    public static final class Builder {
        private AuthMode authMode = AuthMode.REQUIRED;
        private ByteArrayOutputStream ca;
        private byte[] cert;
        private byte[] key;
        private String serverName;

        private Builder() {}

        /** Trusts the authorities of {@code pem}, after any given before. */
        public Builder ca(byte[] pem) {
            byte[] block = Values.bytes("ca", pem);
            if (ca == null) {
                ca = new ByteArrayOutputStream();
            }
            ca.write(block, 0, block.length);
            if (block.length > 0 && block[block.length - 1] != '\n') {
                ca.write('\n');
            }
            return this;
        }

        /** Trusts {@code certificates}, after any given before. */
        public Builder ca(X509Certificate... certificates) {
            return ca(Pem.certificates(Args.elements("certificates", certificates)));
        }

        /** Trusts the authorities of the PEM file at {@code path}, read now, after any given before. */
        public Builder caFile(String path) throws IOException {
            return ca(Values.read(path));
        }

        /** The certificate chain this end presents, as PEM. */
        public Builder cert(byte[] pem) {
            this.cert = Values.bytes("cert", pem).clone();
            return this;
        }

        /** The certificate chain this end presents, leaf first. */
        public Builder cert(X509Certificate... chain) {
            this.cert = Pem.certificates(Args.elements("chain", chain));
            return this;
        }

        /** The certificate chain of the PEM file at {@code path}, read now. */
        public Builder certFile(String path) throws IOException {
            this.cert = Values.read(path);
            return this;
        }

        /** The private key of the certificate, as PEM. */
        public Builder key(byte[] pem) {
            this.key = Values.bytes("key", pem).clone();
            return this;
        }

        /** The private key of the certificate. */
        public Builder key(PrivateKey key) {
            this.key = Pem.privateKey(Objects.requireNonNull(key, "key"));
            return this;
        }

        /** The private key of the PEM file at {@code path}, read now. */
        public Builder keyFile(String path) throws IOException {
            this.key = Values.read(path);
            return this;
        }

        /** The name the server's certificate must carry; {@code null} for the host of the URL. */
        public Builder serverName(String name) {
            this.serverName = Values.optionalText("serverName", name);
            return this;
        }

        /** How a peer is authenticated. */
        public Builder authMode(AuthMode mode) {
            this.authMode = Objects.requireNonNull(mode, "authMode");
            return this;
        }

        /**
         * The terms, checked by the library where they are written: a CA that
         * holds no PEM certificate is kind {@code "EINVAL"}.
         */
        public Tls build() {
            Tls tls = new Tls(this);
            Native.release(Kind.TLS_CONFIG, tls.build());
            return tls;
        }
    }
}
