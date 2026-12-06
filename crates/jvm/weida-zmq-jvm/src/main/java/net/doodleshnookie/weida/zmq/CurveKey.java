package net.doodleshnookie.weida.zmq;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Objects;

/**
 * A CURVE key: 32 octets of X25519, given as bytes or as 40 characters of
 * Z85 (a string or its bytes). One type for both halves of a pair, as libzmq
 * has one option type for {@code ZMQ_CURVE_PUBLICKEY}, {@code _SECRETKEY} and
 * {@code _SERVERKEY}: the octets do not say which role they are for. It is a
 * proof of nothing until a handshake uses it.
 *
 * <p>Because the type cannot know whether it holds a secret, it treats every
 * key as one: {@link #toString()} names the type and shows no octet, so a
 * log line, a stack trace or an assertion message cannot carry a secret key
 * ({@link #bytes()} and {@link #z85()} are the deliberate ways to write a key
 * down); {@link #hashCode()} is keyed per process; and {@link #equals}
 * compares every octet however early two keys differ. A secret key is the
 * caller's to protect: the octets live in this object until it is collected.
 */
public final class CurveKey {
    private final byte[] octets;

    /** A key of 32 octets, or of the 40 characters of its Z85 form as bytes. */
    public CurveKey(byte[] key) {
        this.octets = Native.curvePublicKeyParse(Objects.requireNonNull(key, "key"));
    }

    /** A key of the 40 characters of its Z85 form, which is what a configuration file holds. */
    public CurveKey(String z85) {
        this(Objects.requireNonNull(z85, "z85").getBytes(StandardCharsets.UTF_8));
    }

    /** The same key. */
    public CurveKey(CurveKey key) {
        this.octets = Objects.requireNonNull(key, "key").octets;
    }

    private CurveKey(byte[] octets, boolean parsed) {
        this.octets = octets;
    }

    /** A fresh key pair, as {@code zmq_curve_keypair} makes one ({@link Zmq#curveKeypair()}). */
    static Pair generate() {
        byte[][] pair = Native.curveKeypair();
        return new Pair(new CurveKey(pair[0], true), new CurveKey(pair[1], true));
    }

    /** The 32 octets, a copy. */
    public byte[] bytes() {
        return octets.clone();
    }

    /** The octets as the options take them, not copied. */
    byte[] octets() {
        return octets;
    }

    /** The 40-character Z85 form. */
    public String z85() {
        return Native.curvePublicKeyToZ85(octets);
    }

    /**
     * The public key these octets derive, treating them as a secret key:
     * X25519 derives the public key from the secret one, which is why a CURVE
     * server need not be told its own.
     */
    public CurveKey publicKey() {
        return new CurveKey(Native.curveSecretKeyPublicKey(octets), true);
    }

    /** Whether {@code other} is a key of the same octets, compared in constant time. */
    @Override
    public boolean equals(Object other) {
        return other instanceof CurveKey && MessageDigest.isEqual(octets, ((CurveKey) other).octets);
    }

    /** A hash keyed per process: equal keys share it, and it says nothing about the octets. */
    @Override
    public int hashCode() {
        MessageDigest digest = Hashing.sha256();
        digest.update(Hashing.KEY);
        byte[] hash = digest.digest(octets);
        return (hash[0] & 0xFF) | (hash[1] & 0xFF) << 8 | (hash[2] & 0xFF) << 16 | (hash[3] & 0xFF) << 24;
    }

    @Override
    public String toString() {
        return "CurveKey(redacted)";
    }

    /** The key {@link #hashCode()} is computed under, drawn once per process. */
    private static final class Hashing {
        static final byte[] KEY = new byte[16];

        static {
            new SecureRandom().nextBytes(KEY);
        }

        static MessageDigest sha256() {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("every Java platform has SHA-256", e);
            }
        }
    }

    /** A CURVE key pair, the public and the secret half. Immutable. */
    public static final class Pair {
        private final CurveKey publicKey;
        private final CurveKey secretKey;

        Pair(CurveKey publicKey, CurveKey secretKey) {
            this.publicKey = publicKey;
            this.secretKey = secretKey;
        }

        public CurveKey publicKey() {
            return publicKey;
        }

        public CurveKey secretKey() {
            return secretKey;
        }

        @Override
        public String toString() {
            return "CurveKey.Pair(redacted)";
        }
    }
}
