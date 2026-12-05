package net.doodleshnookie.weida.nats;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import net.doodleshnookie.weida.core.Wait;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Credentials on the CONNECT line, and the signers that answer the server's
 * nonce. The Python package's tests/integration/test_credentials.py, the
 * JavaScript package's credentials.test.js.
 *
 * <p>The scripted server's INFO carries a nonce, and the CONNECT it records
 * is what the client wrote. A signer is the caller's: it receives the nonce
 * as bytes, unchanged, and answers with the signature, which the library
 * puts on the line. The connect is bounded by the nonce queue being served
 * while it runs: a connect that only waited on its own descriptor would hang
 * until the queue's bound refused the request, and every test here that
 * connects is the proof that it does not.
 */
@Tag("io")
class CredentialsTest {
    static final String NONCE = "bm9uY2UtMTIz";

    /** A scripted server whose INFO asks for authentication and carries a nonce. */
    static Scripted challenging() throws IOException {
        return Scripted.start("auth_required", "true", "nonce", "\"" + NONCE + "\"");
    }

    static void connectAndClose(Scripted server, ConnectOptions options) throws InterruptedException {
        try (Connection conn = Nats.connect("127.0.0.1", server.port, options, WAIT, UNIT)) {
            conn.close(WAIT, UNIT);
        }
    }

    static NatsException refused(Scripted server, ConnectOptions options) {
        return assertThrows(NatsException.class, () -> Nats.connect("127.0.0.1", server.port, options, WAIT, UNIT));
    }

    // ---- plain credentials ----

    @Test
    void aToken() throws Exception {
        try (Scripted server = Scripted.start()) {
            connectAndClose(server, ConnectOptions.builder().token("s3cret").build());
            assertEquals("s3cret", server.connect().get("auth_token"));
        }
    }

    @Test
    void aUserAndAPassword() throws Exception {
        try (Scripted server = Scripted.start()) {
            connectAndClose(server, ConnectOptions.builder().user("alice").password("hunter2").build());
            assertEquals("alice", server.connect().get("user"));
            assertEquals("hunter2", server.connect().get("pass"));
        }
    }

    @Test
    void aJwtWithoutASignerSignsNothing() throws Exception {
        try (Scripted server = Scripted.start()) {
            connectAndClose(server, ConnectOptions.builder().jwt("eyJ.payload.sig").build());
            assertEquals("eyJ.payload.sig", server.connect().get("jwt"));
            assertFalse(server.connect().containsKey("sig"));
        }
    }

    // ---- signers ----

    @Test
    void anNkeySignerGetsTheNonceUnchangedAndAnswersAPair() throws Exception {
        List<byte[]> seen = Collections.synchronizedList(new ArrayList<>());
        List<Thread> on = Collections.synchronizedList(new ArrayList<>());
        try (Scripted server = challenging()) {
            connectAndClose(server, ConnectOptions.builder().nkeySigner(nonce -> {
                seen.add(nonce);
                on.add(Thread.currentThread());
                return SignedNonce.of("SIGNATURE", "UPUBLICKEY");
            }).build());
            assertEquals(1, seen.size());
            assertEquals(NONCE, new String(seen.get(0), UTF_8));
            assertEquals("SIGNATURE", server.connect().get("sig"));
            assertEquals("UPUBLICKEY", server.connect().get("nkey"));
            // On the common pool: never the waiter thread, never the caller's.
            assertNotEquals("weida-nats-waiter", on.get(0).getName());
            assertNotEquals(Thread.currentThread(), on.get(0));
        }
    }

    @Test
    void aJwtSignerAnswersABareSignature() throws Exception {
        try (Scripted server = challenging()) {
            connectAndClose(server, ConnectOptions.builder().jwt("eyJ.payload.sig")
                    .signer(nonce -> SignedNonce.of("SIGNATURE")).build());
            assertEquals("eyJ.payload.sig", server.connect().get("jwt"));
            assertEquals("SIGNATURE", server.connect().get("sig"));
        }
    }

    @Test
    void aSignerMayWaitForAnAnswerAnotherThreadComputes() throws Exception {
        // The Python package's coroutine signer, the JavaScript package's
        // asynchronous one: here the signer may block, as it runs on the
        // common pool and not on the waiter thread.
        try (Scripted server = challenging()) {
            connectAndClose(server, ConnectOptions.builder().nkeySigner(nonce -> {
                CompletableFuture<SignedNonce> computed = new CompletableFuture<>();
                Thread signing = new Thread(() -> computed.complete(SignedNonce.of("SIGNATURE", "UPUBLICKEY")));
                signing.start();
                return Waits.within("the signature", computed);
            }).build());
            assertEquals("UPUBLICKEY", server.connect().get("nkey"));
        }
    }

    @Test
    void theAsynchronousConnectServesTheSignerToo() throws Exception {
        try (Scripted server = challenging()) {
            CompletableFuture<Connection> connecting = Nats.connectAsync("127.0.0.1", server.port,
                    ConnectOptions.builder().jwt("eyJ").signer(nonce -> SignedNonce.of("SIGNATURE")).build());
            try (Connection conn = Waits.within("the connect", connecting)) {
                conn.close(WAIT, UNIT);
            }
            assertEquals("SIGNATURE", server.connect().get("sig"));
        }
    }

    @Test
    void aSignerThatThrowsFailsTheConnectWithWhatItThrewAsTheCause() throws Exception {
        final class Refused extends RuntimeException {
            private static final long serialVersionUID = 1L;

            Refused(String message) {
                super(message);
            }
        }
        try (Scripted server = challenging()) {
            NatsException e = refused(server, ConnectOptions.builder().nkeySigner(nonce -> {
                throw new Refused("the key is locked");
            }).build());
            assertEquals("Signature", e.kind());
            assertInstanceOf(Refused.class, e.getCause());
        }
    }

    @Test
    void aCheckedExceptionIsTheCauseTheSameWay() throws Exception {
        try (Scripted server = challenging()) {
            NatsException e = refused(server, ConnectOptions.builder().nkeySigner(nonce -> {
                throw new java.security.GeneralSecurityException("no such key");
            }).build());
            assertEquals("Signature", e.kind());
            assertInstanceOf(java.security.GeneralSecurityException.class, e.getCause());
        }
    }

    @Test
    void anAnswerOfNoneFailsTheConnect() throws Exception {
        try (Scripted server = challenging()) {
            NatsException e = refused(server, ConnectOptions.builder().nkeySigner(nonce -> null).build());
            assertEquals("Signature", e.kind());
            assertInstanceOf(NullPointerException.class, e.getCause());
        }
    }

    @Test
    void anNkeyAnswerWithoutAPublicKeyFailsTheConnect() throws Exception {
        try (Scripted server = challenging()) {
            assertEquals("Signature",
                    refused(server, ConnectOptions.builder().nkeySigner(nonce -> SignedNonce.of("SIGNATURE")).build())
                            .kind());
        }
    }

    @Test
    void aNonceQueueHasADescriptorAndNothingWaiting() {
        // Its descriptor is a socket pair, which is why this is not a unit test.
        Serving.Queue queue = new Serving.Queue(Native.nonceQueueNew(Serving.BOUND_MS));
        long q = queue.lease();
        try {
            assertTrue(Native.LIBRARY.fd(Kind.NONCE_QUEUE, q) >= 0);
            assertEquals(0, Native.nonceQueueRecv(q));
        } finally {
            queue.unlease();
        }
        queue.close();
        NatsException e = assertThrows(NatsException.class, () -> Waits.within("a take on a closed queue",
                Wait.onTry(queue, new Wait.Attempt() {
                    @Override
                    protected Object attempt(long ptr) {
                        return Wait.AGAIN;
                    }
                })));
        assertEquals("Closed", e.kind());
        assertSame(NatsException.Code.CLOSED, e.code());
    }
}
