package net.doodleshnookie.weida.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.doodleshnookie.weida.testing.Waits;
import org.junit.jupiter.api.Test;

/**
 * The waits, handles and waiter of the core over a stand-in library
 * ({@link FakeLibrary}): no JNI, no descriptors, no sockets; each library's
 * waiter is a thread polling the stand-in.
 */
class WaitTest {
    /** A try that answers what {@code next} holds, recording the thread each attempt runs on. */
    static final class Answering extends Wait.Attempt {
        final AtomicReference<Object> next = new AtomicReference<>(Wait.AGAIN);
        final List<String> threads = Collections.synchronizedList(new ArrayList<>());

        @Override
        protected Object attempt(long ptr) {
            threads.add(Thread.currentThread().getName());
            return next.get();
        }
    }

    /** An op of {@code kind} started as handle {@code op} that never finishes. */
    static Wait.OpAttempt never(long op) {
        return new Wait.OpAttempt() {
            @Override
            protected long start() {
                return op;
            }

            @Override
            protected Object attempt(long ptr) {
                return Wait.AGAIN;
            }
        };
    }

    @Test
    void aTryThatWouldBlockCompletesOnTheWaiterOnceItsDescriptorTurnsReadable() throws Exception {
        FakeLibrary library = new FakeLibrary("fake-try");
        try (FakeLibrary.FakeHandle handle = library.new FakeHandle(7)) {
            Answering attempt = new Answering();
            CompletableFuture<Object> taken = Wait.onTry(handle, attempt);
            CompletableFuture<String> stage = taken.thenApply(value -> Thread.currentThread().getName());
            assertFalse(taken.isDone());
            attempt.next.set("taken");
            library.markReady(7);
            assertEquals("taken", Waits.within("the try", taken));
            assertEquals("fake-try-waiter", attempt.threads.get(attempt.threads.size() - 1));
            assertNotEquals("fake-try-waiter", Waits.within("the stage", stage), "a user stage ran on the waiter");
        }
    }

    @Test
    void closingAHandleEndsItsPendingWaitWithTheLibrarysClosedAndDropsItOnce() throws Exception {
        FakeLibrary library = new FakeLibrary("fake-close");
        FakeLibrary.FakeHandle handle = library.new FakeHandle(8);
        CompletableFuture<Object> pending = Wait.onTry(handle, new Answering());
        handle.close();
        FakeLibrary.Failure e = assertThrows(FakeLibrary.Failure.class, () -> Waits.within("the wait", pending));
        assertEquals(NativeException.ECLOSED, e.errno());
        // The waiter's registration held a lease: the drop runs once it is released.
        assertEquals(1, library.awaitDropped(1, 8));
        handle.close();
        assertEquals(1, library.awaitDropped(1, 8));
        FakeLibrary.Failure closed = assertThrows(FakeLibrary.Failure.class,
                () -> Waits.within("a wait on the closed handle", Wait.onTry(handle, new Answering())));
        assertEquals(NativeException.ECLOSED, closed.errno());
    }

    @Test
    void cancellingTheFutureOfAnOpClosesTheOp() throws Exception {
        FakeLibrary library = new FakeLibrary("fake-cancel");
        try (FakeLibrary.FakeHandle owner = library.new FakeHandle(9)) {
            CompletableFuture<Object> op = Wait.onOp(library, owner, 2, never(99));
            assertTrue(op.cancel(false));
            assertEquals(1, library.awaitDropped(2, 99));
        }
    }

    @Test
    void aBlockingWaitPastItsTimeoutThrowsTheLibrarysAgainAndClosesTheOp() throws Exception {
        FakeLibrary library = new FakeLibrary("fake-timeout");
        FakeLibrary.Failure e = assertThrows(FakeLibrary.Failure.class,
                () -> Wait.get(library, Wait.onOp(library, null, 3, never(100)), 10, TimeUnit.MILLISECONDS));
        assertEquals(NativeException.EAGAIN, e.errno());
        assertEquals(1, library.awaitDropped(3, 100));
    }

    @Test
    void aResultNoCallerReceivesGoesBackToItsAttempt() throws Exception {
        FakeLibrary library = new FakeLibrary("fake-unclaimed");
        try (FakeLibrary.FakeHandle handle = library.new FakeHandle(10)) {
            AtomicReference<CompletableFuture<Object>> taking = new AtomicReference<>();
            CompletableFuture<Object> given = new CompletableFuture<>();
            AtomicBoolean ready = new AtomicBoolean();
            Wait.Attempt attempt = new Wait.Attempt() {
                @Override
                protected Object attempt(long ptr) {
                    if (!ready.get()) {
                        return Wait.AGAIN;
                    }
                    // The caller gives up in the instant the take succeeds.
                    taking.get().cancel(false);
                    return "taken";
                }

                @Override
                protected void unclaimed(Object result, Throwable error) {
                    given.complete(result);
                }
            };
            taking.set(Wait.onTry(handle, attempt));
            ready.set(true);
            library.markReady(10);
            assertEquals("taken", Waits.within("the result no caller received", given));
            assertTrue(taking.get().isCancelled());
        }
    }
}
