package net.doodleshnookie.weida.mqtt;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Enhanced authentication (4.12): the server's AUTH rounds, answered by the
 * caller's {@link Authenticator}. The peer is scripted: it asks for the
 * method the client named, sends one challenge, and accepts the client's
 * answer with a CONNACK that carries its own final data. What the client
 * sent back, and what the authenticator saw, are the assertions. The Python
 * package's tests/integration/test_auth.py, where an asynchronous handler
 * is here one that waits for an answer another thread computes.
 */
@Tag("io")
class AuthTest {
    static final String METHOD = "X-TEST";

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte[] bytes) {
        return bytes == null ? null : new String(bytes, UTF_8);
    }

    /** A peer for one connection: CONNECT, challenge, answer, CONNACK with final data, then a re-authentication on request. */
    static Peer authenticating(Map<String, Object> log) throws IOException {
        return Peer.start(link -> {
            Peer.Packet connect = link.read();
            assertEquals(Peer.CONNECT, connect.kind);
            log.put("connect", Peer.parseConnect(connect.body).properties);
            link.send(Peer.auth(0x18, METHOD, bytes("challenge-1")));

            Peer.Packet answer = link.read();
            assertEquals(Peer.AUTH, answer.kind);
            log.put("answer", Peer.parseAuth(answer.body));
            link.send(Peer.connack(false, 0, Peer.properties(Peer.property(0x15, Peer.string(METHOD)),
                    Peer.property(0x16, Peer.binary(bytes("proof"))))));

            // A re-authentication, if the client asks for one.
            Peer.Packet next;
            try {
                next = link.read();
            } catch (IOException gone) {
                return;
            }
            if (next.kind != Peer.AUTH) {
                return;
            }
            log.put("reauthenticate", Peer.parseAuth(next.body));
            link.send(Peer.auth(0x18, METHOD, bytes("challenge-2")));
            log.put("answer-2", Peer.parseAuth(link.read().body));
            link.send(Peer.auth(0x00, METHOD, bytes("proof-2")));
            link.drain();
        });
    }

    static ConnectOptions options() {
        return ConnectOptions.builder("auth-1").authenticationMethod(METHOD).authenticationData(bytes("hello"))
                .connectTimeout(5, SECONDS).build();
    }

    /** An authenticator that proves itself to the server's challenge and checks the server's final data. */
    static Authenticator answers(List<String> seen) {
        return request -> {
            seen.add(request.kind() + " " + text(request.data()));
            if (request.kind() == AuthRequest.Kind.CHALLENGE) {
                return bytes("answer:" + text(request.data()));
            }
            assertEquals("proof", text(request.data()), "the server's final data is what the client verifies");
            return new byte[0];
        };
    }

    static String answerOf(Map<String, Object> log, String key) {
        return ((Peer.Auth) log.get(key)).properties.text(0x16);
    }

    @Test
    void theRoundsAreAnsweredByTheAuthenticator() throws Exception {
        Map<String, Object> log = new ConcurrentHashMap<>();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = Waits.within("the connect",
                        context.connectAsync(server.address, options(), answers(seen)))) {
            assertEquals(List.of("CHALLENGE challenge-1", "FINISH proof"), seen);
            Peer.Properties connect = (Peer.Properties) log.get("connect");
            assertEquals(List.of(METHOD), connect.get(0x15));
            assertEquals("hello", connect.text(0x16));
            assertEquals(0x18, ((Peer.Auth) log.get("answer")).reason, "Continue authentication");
            assertEquals("answer:challenge-1", answerOf(log, "answer"));
            assertEquals(List.of(), server.failures);
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void theBlockingConnectIsServedTheSameWay() throws Exception {
        Map<String, Object> log = new ConcurrentHashMap<>();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = context.connect(server.address, options(), answers(seen), WAIT, UNIT)) {
            assertEquals(List.of("CHALLENGE challenge-1", "FINISH proof"), seen);
            assertEquals("answer:challenge-1", answerOf(log, "answer"));
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void anAuthenticatorMayWaitForAnAnswerAnotherThreadComputes() throws Exception {
        // The Python package's coroutine handler: here the answer comes from
        // elsewhere, and the authenticator waits for it.
        Map<String, Object> log = new ConcurrentHashMap<>();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        Authenticator handler = answers(seen);
        Authenticator elsewhere = request -> CompletableFuture.supplyAsync(() -> {
            try {
                return handler.authenticate(request);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, runnable -> new Thread(runnable, "elsewhere").start()).get();
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = Waits.within("the connect",
                        context.connectAsync(server.address, options(), elsewhere))) {
            assertEquals(List.of("CHALLENGE challenge-1", "FINISH proof"), seen);
            assertEquals("answer:challenge-1", answerOf(log, "answer"));
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void anAuthenticatorMayAnswerTheRequestItself() throws Exception {
        Map<String, Object> log = new ConcurrentHashMap<>();
        Authenticator direct = request -> {
            request.respond(request.kind() == AuthRequest.Kind.CHALLENGE ? bytes("direct:" + text(request.data()))
                    : new byte[0]);
            return null;
        };
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = Waits.within("the connect",
                        context.connectAsync(server.address, options(), direct))) {
            assertEquals("direct:challenge-1", answerOf(log, "answer"));
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    static MqttException refused(Peer server, Context context, Authenticator authenticator) {
        return assertThrows(MqttException.class, () -> Waits.within("the refused connect",
                context.connectAsync(server.address, options(), authenticator)));
    }

    @Test
    void aRefusedChallengeFailsTheConnect() throws Exception {
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            MqttException e = refused(server, context, request -> {
                request.refuse();
                return null;
            });
            assertEquals("AuthenticationFailed", e.kind());
        }
    }

    @Test
    void returningNothingIsARefusal() throws Exception {
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            assertEquals("AuthenticationFailed", refused(server, context, request -> null).kind());
        }
    }

    @Test
    void aServerThatDoesNotProveItselfIsRefused() throws Exception {
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            MqttException e = refused(server, context, request -> {
                if (request.kind() == AuthRequest.Kind.CHALLENGE) {
                    return bytes("answer");
                }
                request.refuse();
                return null;
            });
            assertEquals("AuthenticationFailed", e.kind());
        }
    }

    static final class Broken extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Broken(String message) {
            super(message);
        }
    }

    @Test
    void anAuthenticatorThatThrowsFailsTheConnectWithWhatItThrewAsTheCause() throws Exception {
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            MqttException e = refused(server, context, request -> {
                throw new Broken("the keyring is locked");
            });
            assertEquals("AuthenticationFailed", e.kind());
            assertInstanceOf(Broken.class, e.getCause());
        }
    }

    @Test
    void aCheckedExceptionIsTheCauseTheSameWay() throws Exception {
        // The blocking connect, and an exception the authenticator declares.
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            MqttException e = assertThrows(MqttException.class, () -> context.connect(server.address, options(),
                    request -> {
                        throw new java.security.GeneralSecurityException("no such key");
                    }, WAIT, UNIT));
            assertEquals("AuthenticationFailed", e.kind());
            assertInstanceOf(java.security.GeneralSecurityException.class, e.getCause());
        }
    }

    @Test
    void withoutAnAuthenticatorTheServersChallengeIsUnexpected() throws Exception {
        try (Peer server = authenticating(new ConcurrentHashMap<>()); Context context = new Context(1)) {
            assertThrows(MqttException.class,
                    () -> Waits.within("the refused connect", context.connectAsync(server.address, options())));
        }
    }

    /**
     * An authenticator for a re-authentication: the first request has no
     * data of the server's, because the client speaks first, and asks for
     * the client's initial Authentication Data.
     */
    static Authenticator reauthenticating(List<String> seen) {
        return request -> {
            seen.add(request.kind() + " " + text(request.data()));
            if (request.kind() == AuthRequest.Kind.CHALLENGE) {
                return bytes("answer:" + (request.data() == null ? "first" : text(request.data())));
            }
            return new byte[0];
        };
    }

    @Test
    void aReauthenticationAsksTheSameAuthenticatorAgain() throws Exception {
        Map<String, Object> log = new ConcurrentHashMap<>();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = Waits.within("the connect",
                        context.connectAsync(server.address, options(), reauthenticating(seen)))) {
            seen.clear();
            Waits.within("the re-authentication", connection.client().reauthenticateAsync());
            assertEquals(List.of("CHALLENGE null", "CHALLENGE challenge-2", "FINISH proof-2"), seen);
            assertEquals(0x19, ((Peer.Auth) log.get("reauthenticate")).reason, "Re-authenticate");
            assertEquals("answer:first", answerOf(log, "reauthenticate"));
            assertEquals("answer:challenge-2", answerOf(log, "answer-2"));
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void aBlockingReauthenticationWithAnAuthenticatorThatWaits() throws Exception {
        Map<String, Object> log = new ConcurrentHashMap<>();
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        Authenticator handler = reauthenticating(seen);
        Authenticator elsewhere = request -> CompletableFuture.supplyAsync(() -> {
            try {
                return handler.authenticate(request);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, runnable -> new Thread(runnable, "elsewhere").start()).get();
        try (Peer server = authenticating(log); Context context = new Context(1);
                Connection connection = context.connect(server.address, options(), elsewhere, WAIT, UNIT)) {
            seen.clear();
            connection.client().reauthenticate(WAIT, UNIT);
            assertEquals(List.of("CHALLENGE null", "CHALLENGE challenge-2", "FINISH proof-2"), seen);
            assertEquals("answer:challenge-2", answerOf(log, "answer-2"));
            connection.client().disconnect(WAIT, UNIT);
        }
    }

    @Test
    void reauthenticatingWithoutAMethodIsAConfigurationError() throws Exception {
        try (Peer server = Peer.start(link -> {
            link.read();
            link.send(Peer.connack());
            link.drain();
        }); Context context = new Context(1);
                Connection connection = context.connect(server.address,
                        ConnectOptions.builder("plain").connectTimeout(5, SECONDS).build(), WAIT, UNIT)) {
            MqttException e = assertThrows(MqttException.class,
                    () -> Waits.within("the re-authentication", connection.client().reauthenticateAsync()));
            assertEquals("Configuration", e.kind());
            assertNotEquals("", e.getMessage());
            connection.client().disconnect(WAIT, UNIT);
        }
    }
}
