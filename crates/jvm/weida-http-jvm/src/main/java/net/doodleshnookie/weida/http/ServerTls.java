package net.doodleshnookie.weida.http;

import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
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
 * The server side of TLS, immutable: the certificate it presents, and what
 * it asks of a client's. The identity is the certificate chain, leaf first,
 * and its private key, as PEM or as {@link X509Certificate}s and a
 * {@link PrivateKey} (exported as PKCS#8 for each bind and wiped after it).
 * The client anchors are what a client's certificate must chain to, PEM
 * certificates, {@link X509Certificate}s or a PEM file read where it is
 * given (the C ABI takes PEM only); {@link ClientAuth} says whether a client
 * certificate is asked for. Identity material the library cannot use is
 * refused by the bind that uses it (kind {@code "Tls"}).
 */
public final class ServerTls {
    private final byte[] chain;
    private final byte[] keyPem;
    private final PrivateKey key;
    private final List<byte[]> clientCa;
    private final ClientAuth clientAuth;

    private ServerTls(Builder b) {
        this.chain = b.chain;
        this.keyPem = b.keyPem;
        this.key = b.key;
        this.clientCa = Collections.unmodifiableList(new ArrayList<byte[]>(b.clientCa));
        this.clientAuth = b.clientAuth;
    }

    /** Terms presenting the PEM certificate chain {@code chainPem} with its PEM private key (both arrays kept, not copied). */
    public static Builder builder(byte[] chainPem, byte[] keyPem) {
        return new Builder(Objects.requireNonNull(chainPem, "chainPem"), Objects.requireNonNull(keyPem, "keyPem"),
                null);
    }

    /** Terms presenting {@code chain}, leaf first, with {@code key}. */
    public static Builder builder(X509Certificate[] chain, PrivateKey key) {
        return new Builder(Pem.certificates(Args.elements("chain", chain)), null, Objects.requireNonNull(key, "key"));
    }

    /** The certificate chain as PEM; its key is not handed back. */
    public byte[] identityChain() {
        return chain;
    }

    /** The anchors a client's certificate must chain to, each a PEM text, in order. */
    public List<byte[]> clientCa() {
        return clientCa;
    }

    public ClientAuth clientAuth() {
        return clientAuth;
    }

    /** The C TLS terms, for one bind; the caller releases them with {@link Kind#TLS_SERVER}. */
    long build() {
        byte[] exported = key != null ? Pem.privateKey(key) : null;
        try {
            return Native.tlsServerNew(chain, exported != null ? exported : keyPem,
                    clientCa.toArray(new byte[0][]), clientAuth.code());
        } finally {
            if (exported != null) {
                Arrays.fill(exported, (byte) 0);
            }
        }
    }

    @Override
    public String toString() {
        return "ServerTls(clientAuth=" + clientAuth + ", clientAnchors=" + clientCa.size() + ")";
    }

    /** The terms of a {@link ServerTls}. */
    public static final class Builder {
        private final byte[] chain;
        private final byte[] keyPem;
        private final PrivateKey key;
        private final List<byte[]> clientCa = new ArrayList<byte[]>();
        private ClientAuth clientAuth = ClientAuth.NONE;

        Builder(byte[] chain, byte[] keyPem, PrivateKey key) {
            this.chain = chain;
            this.keyPem = keyPem;
            this.key = key;
        }

        /** Adds the PEM certificates of {@code pem} as client anchors (the array is kept, not copied). */
        public Builder clientCa(byte[] pem) {
            clientCa.add(Objects.requireNonNull(pem, "pem"));
            return this;
        }

        /** Adds {@code certificates} as client anchors. */
        public Builder clientCa(X509Certificate... certificates) {
            clientCa.add(Pem.certificates(Args.elements("certificates", certificates)));
            return this;
        }

        /** Adds the PEM certificates of the file at {@code path} as client anchors, read now. */
        public Builder clientCaFile(String path) throws IOException {
            InputStream in = new FileInputStream(Values.text("path", path));
            try {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[8192];
                for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
                    out.write(buffer, 0, n);
                }
                clientCa.add(out.toByteArray());
            } finally {
                in.close();
            }
            return this;
        }

        /** What a client's certificate must be: {@link ClientAuth#NONE} by default. */
        public Builder clientAuth(ClientAuth clientAuth) {
            this.clientAuth = Objects.requireNonNull(clientAuth, "clientAuth");
            return this;
        }

        public ServerTls build() {
            return new ServerTls(this);
        }
    }
}
