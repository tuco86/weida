package net.doodleshnookie.weida.core;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Base64;
import org.junit.jupiter.api.Test;

/** TLS material between Java's types and PEM: no I/O. */
class PemTest {
    /** A self-signed P-256 certificate, made once with openssl, valid until 2126. */
    static final String CERTIFICATE = "-----BEGIN CERTIFICATE-----\n"
            + "MIIBcTCCARigAwIBAgIUHfQpbclWvcQW0fQAtMCsBFM0hlUwCgYIKoZIzj0EAwIw\n"
            + "HjEcMBoGA1UEAwwTd2VpZGEtanZtLWNvcmUgdGVzdDAgFw0yNjEyMDUyMjAwMTha\n"
            + "GA8yMTI2MTExMTIyMDAxOFowHjEcMBoGA1UEAwwTd2VpZGEtanZtLWNvcmUgdGVz\n"
            + "dDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABBvOEUjJZ86+wP6vNfPcZXY8m9+f\n"
            + "YqJ0FYzFctuy1aSm+a57761sx5txzHhqVwPkBMlhLw38Ju2SlVwabAoP6+ajMjAw\n"
            + "MB0GA1UdDgQWBBSb2xXgyLNK+4BLhM7K9Zc+njTYJzAPBgNVHRMBAf8EBTADAQH/\n"
            + "MAoGCCqGSM49BAMCA0cAMEQCIHDsIkdcXJEHZc0D5CbkbM8kOkGKIbRLWtHyrNtj\n"
            + "1PmeAiAametYxuCQYwcw4YWH19LqzFft5eu2wLv2iKm/D9UUJw==\n"
            + "-----END CERTIFICATE-----\n";

    /** A key that never leaves its store: no encoding. */
    static final class NonExportableKey implements PrivateKey {
        private static final long serialVersionUID = 1L;

        @Override
        public String getAlgorithm() {
            return "EC";
        }

        @Override
        public String getFormat() {
            return null;
        }

        @Override
        public byte[] getEncoded() {
            return null;
        }
    }

    @Test
    void encodeWritesOneBlockPerDerInBase64LinesOf64() {
        byte[] der = new byte[50];
        for (int i = 0; i < der.length; i++) {
            der[i] = (byte) (i * 7);
        }
        String expected = "-----BEGIN TEST-----\n"
                + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der) + "\n-----END TEST-----\n"
                + "-----BEGIN TEST-----\nAQ==\n-----END TEST-----\n";
        assertEquals(expected, new String(Pem.encode("TEST", der, new byte[] {1}), US_ASCII));
    }

    @Test
    void certificatesRoundTripThroughPem() throws Exception {
        X509Certificate[] parsed = Pem.parseCertificates(CERTIFICATE.getBytes(US_ASCII));
        assertEquals(1, parsed.length);
        assertEquals("CN=weida-jvm-core test", parsed[0].getSubjectX500Principal().getName());
        assertArrayEquals(new X509Certificate[] {parsed[0], parsed[0]},
                Pem.parseCertificates(Pem.certificates(parsed[0], parsed[0])));
    }

    @Test
    void aBlockThatDoesNotParseIsNamedByItsPlaceInTheChain() {
        byte[] pem = (CERTIFICATE + "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n").getBytes(US_ASCII);
        CertificateException e = assertThrows(CertificateException.class, () -> Pem.parseCertificates(pem));
        assertTrue(e.getMessage().startsWith("certificate 1 does not parse"), e.getMessage());
    }

    @Test
    void aPrivateKeyBecomesItsPkcs8Block() throws Exception {
        PrivateKey key = KeyPairGenerator.getInstance("EC").generateKeyPair().getPrivate();
        String pem = new String(Pem.privateKey(key), US_ASCII);
        String begin = "-----BEGIN PRIVATE KEY-----\n";
        assertTrue(pem.startsWith(begin), pem);
        String body = pem.substring(begin.length(), pem.indexOf("-----END PRIVATE KEY-----"));
        assertArrayEquals(key.getEncoded(), Base64.getMimeDecoder().decode(body));
    }

    @Test
    void aKeyThatCannotBeExportedIsRefusedNamingCase2() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> Pem.privateKey(new NonExportableKey()));
        assertTrue(e.getMessage().contains("case 2"), e.getMessage());
    }
}
