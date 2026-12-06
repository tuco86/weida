package net.doodleshnookie.weida.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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

    /**
     * A queue a take reads, as a package's receive does (weida-mqtt-jvm's
     * {@code Events}): what a caller gave up on is kept and handed out
     * first, then the library's try, whose descriptor stays readable after
     * a take and is cleared by a try that finds nothing (weida-c-core's
     * {@code Tried}).
     */
    static final class Queue {
        private final FakeLibrary library;
        private final long fd;
        private final ArrayDeque<Object> kept = new ArrayDeque<>();
        private final ArrayDeque<Object> arrived = new ArrayDeque<>();

        Queue(FakeLibrary library, long fd) {
            this.library = library;
            this.fd = fd;
        }

        /** An item arrives in the library: the descriptor turns readable. */
        void arrive(Object item) {
            synchronized (this) {
                arrived.add(item);
            }
            library.markReady(fd);
        }

        /** A take; {@code took} runs once the library's try took an item, {@code foundNothing} once it found none. */
        Wait.Attempt take(Runnable took, Runnable foundNothing) {
            return new Wait.Attempt() {
                @Override
                protected Object attempt(long ptr) {
                    Object item;
                    synchronized (Queue.this) {
                        item = kept.poll();
                        if (item != null) {
                            return item;
                        }
                        item = arrived.poll();
                        if (item == null) {
                            library.clearReady(fd);
                        }
                    }
                    if (item == null) {
                        foundNothing.run();
                        return Wait.AGAIN;
                    }
                    took.run();
                    return item;
                }

                @Override
                protected void unclaimed(Object result, Throwable error) {
                    synchronized (Queue.this) {
                        kept.addFirst(result);
                    }
                }
            };
        }
    }

    static final Runnable NOTHING = () -> {};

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
    void aFailureInTheInstantOfTheTimeoutIsThrownAsTheLibrarysOwn() {
        // The timed wait times out, and before its cancel the wait fails (a
        // close of its handle in that instant): the cancel loses, and the
        // caller gets the failure as every other failure, not wrapped.
        FakeLibrary library = new FakeLibrary("fake-failed-at-timeout");
        RuntimeException closed = library.error(NativeException.ECLOSED);
        CompletableFuture<Object> failing = new CompletableFuture<Object>() {
            @Override
            public Object get(long timeout, TimeUnit unit) throws TimeoutException {
                completeExceptionally(closed);
                throw new TimeoutException();
            }
        };
        assertSame(closed, assertThrows(FakeLibrary.Failure.class,
                () -> Wait.get(library, failing, 10, TimeUnit.MILLISECONDS)));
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

    @Test
    void aResultGivenBackReachesTheTakeAlreadyWatchingTheDescriptor() throws Exception {
        // What weida-mqtt-jvm's InteropTest.aCancelledReceiveGivesTheDeliveryBack
        // hung on: the waiter's attempt takes the item while the caller
        // cancels that wait and starts the next take, which finds nothing,
        // clears the readiness and watches the descriptor; then the item goes
        // back to the queue, and no descriptor turns readable for it.
        FakeLibrary library = new FakeLibrary("fake-given-back");
        try (FakeLibrary.FakeHandle handle = library.new FakeHandle(11)) {
            Queue queue = new Queue(library, 11);
            CompletableFuture<Void> took = new CompletableFuture<>();
            CompletableFuture<Void> proceed = new CompletableFuture<>();
            CompletableFuture<Object> first = Wait.onTry(handle, queue.take(() -> {
                took.complete(null);
                proceed.join();
            }, NOTHING));
            queue.arrive("item");
            Waits.within("the first take's attempt on the waiter", took);
            assertTrue(first.cancel(false));
            CompletableFuture<Object> next = Wait.onTry(handle, queue.take(NOTHING, NOTHING));
            assertFalse(next.isDone(), "the next take found nothing and watches the descriptor");
            proceed.complete(null);
            assertEquals("item", Waits.within("the take watching when the item went back", next));
        }
    }

    @Test
    void aResultGivenBackWhileAnotherTakeLooksIsTakenBeforeThatTakeWatches() throws Exception {
        // The same, with the item going back while the next take's attempt
        // runs: it looked before the item was there, so it looks again
        // before it watches the descriptor.
        FakeLibrary library = new FakeLibrary("fake-given-back-looking");
        try (FakeLibrary.FakeHandle handle = library.new FakeHandle(12);
                FakeLibrary.FakeHandle other = library.new FakeHandle(13)) {
            Queue queue = new Queue(library, 12);
            CompletableFuture<Void> took = new CompletableFuture<>();
            CompletableFuture<Void> proceed = new CompletableFuture<>();
            CompletableFuture<Object> first = Wait.onTry(handle, queue.take(() -> {
                took.complete(null);
                proceed.join();
            }, NOTHING));
            // A wait the waiter serves only after the first take's whole action.
            Answering marker = new Answering();
            CompletableFuture<Object> served = Wait.onTry(other, marker);
            queue.arrive("item");
            Waits.within("the first take's attempt on the waiter", took);
            assertTrue(first.cancel(false));

            CompletableFuture<Void> looked = new CompletableFuture<>();
            CompletableFuture<Void> watch = new CompletableFuture<>();
            AtomicReference<CompletableFuture<Object>> next = new AtomicReference<>();
            Thread taker = new Thread(() -> next.set(Wait.onTry(handle, queue.take(NOTHING, () -> {
                looked.complete(null);
                watch.join();
            }))), "taker");
            taker.start();
            Waits.within("the next take's look", looked);
            marker.next.set("served");
            library.markReady(13);
            proceed.complete(null);
            assertEquals("served", Waits.within("the waiter past the first take's action", served));
            watch.complete(null);
            Waits.join("the next take's start", taker);
            assertEquals("item", Waits.within("the take that looked when the item went back", next.get()));
        }
    }
}
