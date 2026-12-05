package net.doodleshnookie.weida;

import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Args;

/** {@code RuntimeConfig}: the fields set here, weida's defaults for the rest. */
public final class RuntimeConfig {
    private Integer workerThreads;
    private Long shutdownTimeoutMs;

    public RuntimeConfig() {}

    /** The reactor's worker threads; 0 is refused by {@link Runtime#owned(RuntimeConfig)}. */
    public RuntimeConfig workerThreads(int threads) {
        workerThreads = Args.nonNegative("worker threads", threads);
        return this;
    }

    /** The bound on {@link Runtime#shutdownAsync()}, in whole milliseconds. */
    public RuntimeConfig shutdownTimeout(long timeout, TimeUnit unit) {
        shutdownTimeoutMs = Args.millis("the shutdown timeout", timeout, unit);
        return this;
    }

    /** A C configuration holding these fields; the caller drops it. */
    long handle() {
        long cfg = Native.runtimeConfigNew();
        try {
            if (workerThreads != null) {
                Native.runtimeConfigSetWorkerThreads(cfg, workerThreads);
            }
            if (shutdownTimeoutMs != null) {
                Native.runtimeConfigSetShutdownTimeoutMs(cfg, shutdownTimeoutMs);
            }
        } catch (RuntimeException e) {
            Native.LIBRARY.drop(Kind.RUNTIME_CONFIG, cfg);
            throw e;
        }
        return cfg;
    }
}
