package net.doodleshnookie.weida.nng;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.function.Executable;

/**
 * What this package's tests share beyond crates/jvm/shared/testing: bodies
 * as text, the waits that report instead of killing, and the
 * {@link NngException} a call throws, directly or through its future.
 */
final class Io {
    private Io() {}

    /** The timeout the blocking forms take ({@link Waits#WAIT}): no healthy run reaches it. */
    static final long WAIT = Waits.WAIT;

    static final TimeUnit UNIT = Waits.UNIT;

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte[] bytes) {
        return new String(bytes, UTF_8);
    }

    /** {@code future}'s value, reporting while it is awaited. */
    static <T> T await(String what, CompletableFuture<T> future) throws Exception {
        return Waits.within(what, future);
    }

    /** Returns once {@code condition} holds. */
    static void until(String what, BooleanSupplier condition) throws InterruptedException {
        Waits.until(what, condition);
    }

    /** The NngException {@code body} throws, of {@code kind}. */
    static NngException fails(String kind, Executable body) {
        NngException e = assertThrows(NngException.class, body);
        if (!kind.equals(e.kind())) {
            throw new AssertionError("expected kind " + kind + ", got " + e.kind() + ": " + e.getMessage(), e);
        }
        return e;
    }

    /** The NngException {@code future} fails with, of {@code kind}. */
    static NngException failsWith(String kind, CompletableFuture<?> future) {
        return fails(kind, () -> Waits.within("the failure of kind " + kind, future));
    }

    /** A context with one worker thread, the size every test needs. */
    static Context context() {
        return Context.builder().workerThreads(1).build();
    }
}
