package net.doodleshnookie.weida.nng;

import java.util.ArrayDeque;
import net.doodleshnookie.weida.core.Wait;

/**
 * One take from a queue of the library (a socket's or a context's receive,
 * the pipe-event queue), a try (R3a): a take that gives up stays in flight
 * in the library's handle and the next one resumes it. What a take finished
 * in the instant its caller gave up (a cancel, a timeout, a close, an
 * interrupt) is kept in the {@link Kept} of its handle and handed out first
 * by the next take, so a receive that gives up loses nothing, on every
 * protocol: by then the message is the library's, handed over, and keeping
 * it leaves the transaction where the library left it (nng-py.md section
 * 9.3).
 */
abstract class Take extends Wait.Attempt {
    /** What takes of one handle finished for callers that had given up. */
    static final class Kept {
        private final ArrayDeque<Object> items = new ArrayDeque<Object>();

        synchronized Object poll() {
            return items.poll();
        }

        synchronized void putBack(Object item) {
            items.addFirst(item);
        }
    }

    private final Kept kept;

    Take(Kept kept) {
        this.kept = kept;
    }

    /** The library's next item, or {@code null} for again. */
    abstract Object take(long ptr);

    @Override
    protected Object attempt(long ptr) {
        Object item = kept.poll();
        if (item == null) {
            item = take(ptr);
        }
        return item == null ? Wait.AGAIN : item;
    }

    @Override
    protected void unclaimed(Object result, Throwable error) {
        if (error == null && result != null && result != Wait.AGAIN) {
            kept.putBack(result);
        }
    }
}
