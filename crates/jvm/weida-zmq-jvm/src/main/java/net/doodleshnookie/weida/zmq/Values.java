package net.doodleshnookie.weida.zmq;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;
import net.doodleshnookie.weida.core.Wait;

/**
 * The argument checks of this package and the blocking twin of a waiting
 * method. A check refuses what C cannot take where the value is written and
 * names the argument: a {@link NullPointerException} for a missing one, an
 * {@link IllegalArgumentException} for one the C type cannot hold (the
 * Python package's TypeError and its EINVAL of a timeout); what is the
 * library's rule (an option's value, an empty message, a routing id, a CURVE
 * key) is libzmq's EINVAL, a {@link ZmqException}.
 */
final class Values {
    private Values() {}

    /** {@code value}, refusing {@code null} and a NUL character, which a C string cannot carry. */
    static String text(String name, String value) {
        Objects.requireNonNull(value, name);
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(name + " holds a NUL character, which a C string cannot carry");
        }
        return value;
    }

    /** {@code value}, refusing {@code null}. */
    static byte[] bytes(String name, byte[] value) {
        return Objects.requireNonNull(value, name);
    }

    /** The frames of {@code message}, refusing {@code null}. */
    static byte[][] frames(Multipart message) {
        return Objects.requireNonNull(message, "message").raw();
    }

    /**
     * A blocking call's timeout in nanoseconds, a negative one refused. A
     * blocking twin is {@code await(nanos(timeout, unit), xAsync(..))}: Java
     * evaluates the arguments in order, so the check comes before anything
     * starts.
     */
    static long nanos(long timeout, TimeUnit unit) {
        Args.millis("timeout", timeout, unit);
        return unit.toNanos(timeout);
    }

    /**
     * The blocking twin of a waiting method: where the timeout passes, the
     * operation is cancelled and kind {@code "EAGAIN"} with
     * {@link ZmqException#expired()} true is thrown; an interrupt cancels it
     * and is rethrown.
     */
    static <T> T await(long nanos, CompletableFuture<T> future) throws InterruptedException {
        return Wait.get(Native.LIBRARY, future, nanos, TimeUnit.NANOSECONDS);
    }

    /** {@code future}'s result with no bound, for a call that cannot be undone (a split): its failure rethrown as it is. */
    static <T> T join(CompletableFuture<T> future) throws InterruptedException {
        try {
            return future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(cause);
        }
    }
}
