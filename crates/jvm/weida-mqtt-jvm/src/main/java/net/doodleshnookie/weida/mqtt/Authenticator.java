package net.doodleshnookie.weida.mqtt;

/**
 * Answers the server's AUTH rounds of enhanced authentication (4.12) for a
 * connection whose options name an
 * {@link ConnectOptions.Builder#authenticationMethod authentication method}:
 * given to {@link Context#connectAsync(String, ConnectOptions, Authenticator)}
 * or {@link Context#connectSessionAsync(String, Session, ConnectOptions, Authenticator)},
 * and asked again by {@link Client#reauthenticateAsync()}.
 *
 * <p>It runs on a thread of {@link java.util.concurrent.ForkJoinPool#commonPool()},
 * never on the waiter thread, one request at a time; requests come during
 * the connect and each re-authentication. It answers by returning the bytes
 * to send (an empty array accepts a {@link AuthRequest.Kind#FINISH}), by
 * answering the request itself ({@link AuthRequest#respond}), or refuses by
 * returning {@code null}, calling {@link AuthRequest#refuse()} or throwing: the
 * operation then fails with kind {@code "AuthenticationFailed"}, its cause
 * what was thrown. An answer that takes longer than 30 s is refused by the
 * library; the connect is bounded by its connect timeout first.
 */
public interface Authenticator {
    byte[] authenticate(AuthRequest request) throws Exception;
}
