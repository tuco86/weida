package net.doodleshnookie.weida.nats;

/**
 * A {@link Signer}'s answer, immutable: the base64url signature over the
 * nonce ({@code CONNECT.sig}) and, for an NKey, the public key the server
 * verifies it against ({@code CONNECT.nkey}). The Python package's {@code str}
 * or {@code (signature, public_key)} pair.
 */
public final class SignedNonce {
    private final String signature;
    private final String publicKey;

    private SignedNonce(String signature, String publicKey) {
        this.signature = Values.text("signature", signature);
        this.publicKey = Values.optionalText("publicKey", publicKey);
    }

    /** A bare signature, for a JWT whose identity travels in the JWT. */
    public static SignedNonce of(String signature) {
        return new SignedNonce(signature, null);
    }

    /**
     * A signature and the public key, which an NKey {@code CONNECT} carries:
     * an NKey answer without one fails the connect with kind
     * {@code "Signature"}.
     */
    public static SignedNonce of(String signature, String publicKey) {
        return new SignedNonce(signature, java.util.Objects.requireNonNull(publicKey, "publicKey"));
    }

    public String signature() {
        return signature;
    }

    /** The public key, or {@code null} for a bare signature. */
    public String publicKey() {
        return publicKey;
    }

    @Override
    public String toString() {
        return "SignedNonce(publicKey=" + publicKey + ")";
    }
}
