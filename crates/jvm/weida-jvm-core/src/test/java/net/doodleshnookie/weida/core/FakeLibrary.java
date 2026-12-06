package net.doodleshnookie.weida.core;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A stand-in for a package's library, with no JNI and no C: a handle's
 * descriptor is its pointer, readiness is what the test marks, and the poll
 * waits on this object's monitor until a descriptor it polls is marked or
 * the wake "pipe" was written. Records what the core asked of it.
 */
final class FakeLibrary extends Library {
    static final long WAKE_READ = -2;
    static final long WAKE_WRITE = -3;

    /** {@code kind:handle} of every drop, in order. */
    final List<String> dropped = new ArrayList<>();
    String jni;
    String loaded;
    private final Set<Long> ready = new HashSet<>();
    private boolean woken;

    FakeLibrary(String name) {
        super(name, name.replace('-', '_'));
    }

    /** A failure of this library: its code and nothing else. */
    static final class Failure extends NativeException {
        private static final long serialVersionUID = 1L;

        Failure(int code) {
            super(code, "code " + code);
        }
    }

    /** A handle of kind 1 of this library. */
    final class FakeHandle extends Handle {
        FakeHandle(long ptr) {
            super(FakeLibrary.this, 1, ptr);
        }
    }

    synchronized void markReady(long fd) {
        ready.add(fd);
        notifyAll();
    }

    /** {@code fd} is no longer readable, as a library's try that found nothing leaves it. */
    synchronized void clearReady(long fd) {
        ready.remove(fd);
    }

    /** Waits until {@code kind:handle} was dropped; returns how often it was. */
    synchronized long awaitDropped(int kind, long handle) throws InterruptedException {
        String entry = kind + ":" + handle;
        while (!dropped.contains(entry)) {
            wait();
        }
        return dropped.stream().filter(entry::equals).count();
    }

    @Override
    protected String expectedVersion() {
        return "0.0.0-test";
    }

    @Override
    protected void load(String path) {
        loaded = path;
    }

    @Override
    protected synchronized void drop(int kind, long handle) {
        dropped.add(kind + ":" + handle);
        notifyAll();
    }

    @Override
    protected long fd(int kind, long handle) {
        return handle;
    }

    @Override
    protected long[] wakeCreate() {
        return new long[] {WAKE_READ, WAKE_WRITE};
    }

    @Override
    protected synchronized void wake(long fd) {
        woken = true;
        notifyAll();
    }

    @Override
    protected synchronized void drain(long fd) {
        woken = false;
    }

    @Override
    protected synchronized int poll(long[] fds, int n, long timeoutMs, boolean[] out) {
        while (true) {
            int count = 0;
            for (int i = 0; i < n; i++) {
                out[i] = fds[i] == WAKE_READ ? woken : ready.contains(fds[i]);
                if (out[i]) {
                    count++;
                }
            }
            if (count > 0) {
                return count;
            }
            try {
                wait();
            } catch (InterruptedException e) {
                return -1;
            }
        }
    }

    @Override
    protected RuntimeException error(int code) {
        return new Failure(code);
    }

    @Override
    protected void systemLoad(String path) {
        jni = path;
    }

    @Override
    protected void systemLoadLibrary(String name) {
        jni = name;
    }
}
