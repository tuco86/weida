package net.doodleshnookie.weida.core;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * TLS material between Java's types and the PEM the C libraries take
 * (docs/decisions/0047), with only what Android API 24 has: no
 * {@code java.util.Base64}, no {@code java.nio.file}.
 *
 * <p>Not API: public only for the weida packages built on this core.
 */
public final class Pem {
    private static final byte[] ALPHABET =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".getBytes(StandardCharsets.US_ASCII);
    private static final int LINE = 64;
    private static final String END_CERTIFICATE = "-----END CERTIFICATE-----";

    private Pem() {}

    /**
     * One block per DER: {@code -----BEGIN label-----}, the standard base64
     * alphabet with padding in lines of 64 characters, {@code -----END label-----},
     * each line ending in a line feed. US-ASCII bytes.
     */
    public static byte[] encode(String label, byte[]... ders) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] der : ders) {
            ascii(out, "-----BEGIN " + label + "-----\n");
            int column = 0;
            for (int i = 0; i < der.length; i += 3) {
                int b0 = der[i] & 0xFF;
                int b1 = i + 1 < der.length ? der[i + 1] & 0xFF : 0;
                int b2 = i + 2 < der.length ? der[i + 2] & 0xFF : 0;
                int group = (b0 << 16) | (b1 << 8) | b2;
                int[] quad = {
                    ALPHABET[(group >> 18) & 0x3F],
                    ALPHABET[(group >> 12) & 0x3F],
                    i + 1 < der.length ? ALPHABET[(group >> 6) & 0x3F] : '=',
                    i + 2 < der.length ? ALPHABET[group & 0x3F] : '=',
                };
                for (int c : quad) {
                    out.write(c);
                    if (++column == LINE) {
                        out.write('\n');
                        column = 0;
                    }
                }
            }
            if (column > 0) {
                out.write('\n');
            }
            ascii(out, "-----END " + label + "-----\n");
        }
        return out.toByteArray();
    }

    private static void ascii(ByteArrayOutputStream out, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        out.write(bytes, 0, bytes.length);
    }

    /** The certificates as {@code CERTIFICATE} blocks, in order. */
    public static byte[] certificates(X509Certificate... chain) {
        byte[][] ders = new byte[chain.length][];
        for (int i = 0; i < chain.length; i++) {
            try {
                ders[i] = chain[i].getEncoded();
            } catch (CertificateEncodingException e) {
                throw new IllegalArgumentException("certificate " + i + " does not encode: " + e.getMessage(), e);
            }
        }
        return encode("CERTIFICATE", ders);
    }

    /**
     * The key as a {@code PRIVATE KEY} block (PKCS#8), which holds the key:
     * the caller wipes it with {@code Arrays.fill(pem, (byte) 0)}. The copy of
     * the encoding made here is wiped before this returns.
     *
     * @throws IllegalArgumentException for a key that cannot be exported
     *     (no PKCS#8 encoding), such as an Android Keystore key
     */
    public static byte[] privateKey(PrivateKey key) {
        byte[] pkcs8 = key.getEncoded();
        try {
            if (pkcs8 == null || !"PKCS#8".equals(key.getFormat())) {
                throw new IllegalArgumentException("this private key cannot be exported (no PKCS#8 encoding): "
                        + "a key that never leaves its store, such as an Android Keystore key, needs a signer handle, "
                        + "which weida does not have yet (docs/decisions/0047, case 2)");
            }
            return encode("PRIVATE KEY", pkcs8);
        } finally {
            if (pkcs8 != null) {
                Arrays.fill(pkcs8, (byte) 0);
            }
        }
    }

    /**
     * Every {@code CERTIFICATE} block of a PEM document, in order, each parsed
     * alone so that a failure names the block's position.
     */
    public static X509Certificate[] parseCertificates(byte[] pem) throws CertificateException {
        String text = new String(pem, StandardCharsets.US_ASCII);
        List<X509Certificate> out = new ArrayList<X509Certificate>();
        int from = 0;
        for (int end; (end = text.indexOf(END_CERTIFICATE, from)) >= 0; ) {
            end += END_CERTIFICATE.length();
            byte[] block = text.substring(from, end).getBytes(StandardCharsets.US_ASCII);
            out.add(parseCertificate(block, out.size()));
            from = end;
        }
        return out.toArray(new X509Certificate[0]);
    }

    /** One certificate of a PEM block or a DER, {@code index} being its place in a chain, named in a failure. */
    public static X509Certificate parseCertificate(byte[] der, int index) throws CertificateException {
        try {
            return (X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(new ByteArrayInputStream(der));
        } catch (CertificateException e) {
            throw new CertificateException("certificate " + index + " does not parse: " + e.getMessage(), e);
        }
    }
}
