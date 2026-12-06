package net.doodleshnookie.weida.zmq;

import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/**
 * What a context is configured with, by libzmq's option names. Two rows
 * live here: {@code ZMQ_MAX_SOCKETS}, a context option in libzmq too, and
 * {@code ZMQ_LINGER}, which libzmq puts on the socket and this library
 * implements as the context's <b>finite</b> close budget (libzmq's -1, "wait
 * forever", is the default this library deliberately changed, so
 * {@link #setNone} refuses it). Each value is refused where it is set, with
 * libzmq's EINVAL. Passed to {@link Context.Builder#options}; the values the
 * builder names itself win over these.
 */
public final class ContextOptions {
    private long maxSockets = -1;
    private long closeBudgetMs = -1;

    /** A count: {@code ZMQ_MAX_SOCKETS}. */
    public synchronized void set(String name, long value) {
        Rows.verdict(name, ZmqOption.Scope.CONTEXT);
        if (name.equals("ZMQ_MAX_SOCKETS")) {
            if (value < 0) {
                throw ZmqException.invalid(name + " takes a non-negative whole number");
            }
            maxSockets = value;
        } else if (name.equals("ZMQ_LINGER")) {
            throw ZmqException.invalid(name + " takes a finite, non-negative duration: set(name, duration, unit)");
        } else {
            throw elsewhere(name);
        }
    }

    /** A duration: {@code ZMQ_LINGER}, the close budget, in whole milliseconds of {@code unit}. */
    public synchronized void set(String name, long duration, TimeUnit unit) {
        Rows.verdict(name, ZmqOption.Scope.CONTEXT);
        if (name.equals("ZMQ_LINGER")) {
            closeBudgetMs = Rows.millis(name, duration, unit);
        } else if (name.equals("ZMQ_MAX_SOCKETS")) {
            throw ZmqException.invalid(name + " takes a non-negative whole number: set(name, long)");
        } else {
            throw elsewhere(name);
        }
    }

    /** libzmq's sentinel of a row; neither context row has one this library takes. */
    public void setNone(String name) {
        Rows.verdict(name, ZmqOption.Scope.CONTEXT);
        if (name.equals("ZMQ_LINGER")) {
            throw ZmqException.invalid("ZMQ_LINGER is finite here: libzmq's -1 (wait forever) is the default this "
                    + "library deliberately changed, so it is not a value it takes");
        }
        throw ZmqException.invalid(name + " has no sentinel; it takes a non-negative whole number");
    }

    private static ZmqException elsewhere(String name) {
        return ZmqException.invalid(name + " is honoured by this library but not through ContextOptions.set; "
                + "Zmq.option(\"" + name + "\").binding() names where it lives");
    }

    /** {@code ZMQ_MAX_SOCKETS}, empty where unset. */
    public synchronized OptionalLong maxSockets() {
        return maxSockets < 0 ? OptionalLong.empty() : OptionalLong.of(maxSockets);
    }

    /** {@code ZMQ_LINGER}, the close budget in milliseconds, empty where unset. */
    public synchronized OptionalLong closeBudgetMillis() {
        return closeBudgetMs < 0 ? OptionalLong.empty() : OptionalLong.of(closeBudgetMs);
    }

    @Override
    public String toString() {
        return "ContextOptions(maxSockets=" + (maxSockets < 0 ? "default" : String.valueOf(maxSockets))
                + ", closeBudgetMs=" + (closeBudgetMs < 0 ? "default" : String.valueOf(closeBudgetMs)) + ")";
    }
}
