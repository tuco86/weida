package net.doodleshnookie.weida.nats;

/**
 * Signs the server's nonce for a connect whose credentials sign it: a JWT
 * ({@link ConnectOptions.Builder#signer}) or an NKey
 * ({@link ConnectOptions.Builder#nkeySigner}). The signing is the caller's:
 * an NKey signature is Ed25519 over the nonce with the user's seed, and a
 * messaging library that held a private key and chose an algorithm would be
 * making the application's security decision for it.
 *
 * <p>It gets the nonce exactly as the server's {@code INFO} carried it, the
 * octets the signature is made over, and returns the signature
 * ({@link SignedNonce#of(String)}, for a JWT) or the signature and the public
 * key the server verifies against ({@link SignedNonce#of(String, String)},
 * which an NKey needs). It runs on a thread of
 * {@link java.util.concurrent.ForkJoinPool#commonPool()}, never on the waiter
 * thread, while the connect that needs it is awaited, and may block. Throwing
 * or returning {@code null} refuses the request: the connect fails with kind
 * {@code "Signature"}, its cause what was thrown. An answer that takes longer
 * than 30 s is refused by the library; the connect is bounded by its
 * handshake timeout (15 s by default) first.
 */
public interface Signer {
    SignedNonce sign(byte[] nonce) throws Exception;
}
