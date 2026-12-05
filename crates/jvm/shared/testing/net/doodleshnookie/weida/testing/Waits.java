package net.doodleshnookie.weida.testing;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * Waits that report instead of killing, for the tests of every package of
 * crates/jvm (crates/js/shared/testing/waits.js, the Python packages'
 * tests/integration/waits.py). A test has no hard time limit on a real clock
 * (AGENTS.md): a slow run is still a run, and a limit that fires on a loaded
 * machine turns a healthy test red. Every wait here takes an expected time;
 * past it, and at every further multiple of it, it prints what it is still
 * waiting for and goes on waiting. The hang guard is the CI job's budget;
 * {@link StillWaiting} reports a whole test the same way.
 *
 * <p>Test code: test.sh compiles it into a package's test classes; it is
 * never in a jar.
 */
public final class Waits {
    private Waits() {}

    /** The expected time of a wait, in seconds, unless it names its own. */
    public static final long EXPECTED_SECONDS = 10;

    /**
     * The timeout the tests pass to the blocking forms of an API
     * ({@code accept(WAIT, UNIT)}): one no healthy run reaches, so the
     * operation's own timeout never decides a test; {@link StillWaiting}
     * reports a test that runs long, and the CI job's budget ends a hang.
     */
    public static final long WAIT = 1;

    /** The unit of {@link #WAIT}. */
    public static final TimeUnit UNIT = TimeUnit.HOURS;

    /** Prints that {@code what} is still awaited past {@code n} times its expected time. */
    static void report(String what, long n, long expected, TimeUnit unit) {
        System.err.println("still waiting for " + what + ": past " + n + " x its expected " + expected + " "
                + unit.toString().toLowerCase(java.util.Locale.ROOT));
    }

    /** {@code future}'s value, reporting at every multiple of {@link #EXPECTED_SECONDS}; its failure is thrown. */
    public static <T> T within(String what, Future<T> future) throws InterruptedException, ExecutionException {
        return within(what, future, EXPECTED_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * {@code future}'s value, reporting at every multiple of {@code expected};
     * a failure is thrown as its cause when that is unchecked, else as the
     * {@link ExecutionException}.
     */
    public static <T> T within(String what, Future<T> future, long expected, TimeUnit unit)
            throws InterruptedException, ExecutionException {
        for (long n = 1; ; n++) {
            try {
                return future.get(expected, unit);
            } catch (TimeoutException e) {
                report(what, n, expected, unit);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException) cause;
                }
                if (cause instanceof Error) {
                    throw (Error) cause;
                }
                throw e;
            }
        }
    }

    /** Joins {@code thread}, reporting at every multiple of {@link #EXPECTED_SECONDS}. */
    public static void join(String what, Thread thread) throws InterruptedException {
        for (long n = 1; ; n++) {
            thread.join(TimeUnit.SECONDS.toMillis(EXPECTED_SECONDS));
            if (!thread.isAlive()) {
                return;
            }
            report(what, n, EXPECTED_SECONDS, TimeUnit.SECONDS);
        }
    }

    /**
     * Returns once {@code condition} holds, asking it every 10 ms, reporting
     * at every multiple of {@link #EXPECTED_SECONDS}: for a state nothing
     * signals, such as the garbage collector's.
     */
    public static void until(String what, BooleanSupplier condition) throws InterruptedException {
        long start = System.nanoTime();
        long reported = 0;
        while (!condition.getAsBoolean()) {
            long n = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) / EXPECTED_SECONDS;
            if (n > reported) {
                reported = n;
                report(what, n, EXPECTED_SECONDS, TimeUnit.SECONDS);
            }
            Thread.sleep(10);
        }
    }
}
