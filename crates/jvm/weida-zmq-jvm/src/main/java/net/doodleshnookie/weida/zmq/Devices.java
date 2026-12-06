package net.doodleshnookie.weida.zmq;

import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import net.doodleshnookie.weida.core.Wait;

/**
 * {@code zmq_proxy} and {@code zmq_proxy_steerable} over the device ends of
 * sockets: the ends are made all at once (repeated while an op in flight
 * holds one of the sockets), the proxy op runs on them, and they are dropped
 * when it ends. Each socket counts the device as an op in flight, so a
 * close ends it with kind {@code "ENOTSOCK"} and a split waits for it.
 */
final class Devices {
    private Devices() {}

    private static final String NOT_A_DEVICE = "a device end is a DealerSocket, RouterSocket, PubSocket, "
            + "SubSocket, XPubSocket, XSubSocket, PushSocket, PullSocket or PairSocket of this package";

    private static Socket socket(DeviceEnd end, String name) {
        if (end == null) {
            if (name != null) {
                throw new NullPointerException(name);
            }
            return null;
        }
        if (!(end instanceof Socket)) {
            throw new IllegalArgumentException(NOT_A_DEVICE);
        }
        return (Socket) end;
    }

    /** A proxy over {@code frontend}, {@code backend}, {@code capture} ({@code null} for none), steered by {@code control} ({@code null} for none). */
    static CompletableFuture<ProxyStatistics> start(DeviceEnd frontend, DeviceEnd backend, DeviceEnd capture,
            DeviceEnd control) {
        final Socket[] sockets = {
            socket(frontend, "frontend"), socket(backend, "backend"), socket(capture, null), socket(control, null)
        };
        final boolean steerable = control != null;
        int begun = 0;
        try {
            for (Socket s : sockets) {
                if (s != null) {
                    s.begin();
                }
                begun++;
            }
        } catch (RuntimeException e) {
            for (int i = 0; i < begun; i++) {
                if (sockets[i] != null) {
                    sockets[i].end(null);
                }
            }
            throw e;
        }
        CompletableFuture<long[]> ends = Busy.ready(new Busy.Call<long[]>() {
            @Override
            long[] call() {
                int[] ports = new int[sockets.length];
                long[] ptrs = new long[sockets.length];
                int leased = 0;
                try {
                    for (Socket s : sockets) {
                        if (s != null) {
                            ports[leased] = s.port;
                            ptrs[leased] = s.lease();
                        }
                        leased++;
                    }
                    return Native.socketAsDevices(ports, ptrs);
                } finally {
                    for (int i = 0; i < leased; i++) {
                        if (sockets[i] != null) {
                            sockets[i].unlease();
                        }
                    }
                }
            }

            @Override
            void unclaimed(long[] made) {
                drop(made);
            }
        }, sockets);
        final Busy.Chained<ProxyStatistics> result = new Busy.Chained<ProxyStatistics>();
        result.follow(ends);
        ends.whenComplete(new BiConsumer<long[], Throwable>() {
            @Override
            public void accept(final long[] made, Throwable failed) {
                if (failed != null) {
                    result.completeExceptionally(Busy.cause(failed));
                    return;
                }
                CompletableFuture<ProxyStatistics> run =
                        Wait.onOp(Native.LIBRARY, null, Kind.PROXY_OP, new Wait.OpAttempt() {
                            @Override
                            protected long start() {
                                return steerable ? Native.proxySteerable(made[0], made[1], made[2], made[3])
                                        : Native.proxy(made[0], made[1], made[2]);
                            }

                            @Override
                            protected Object attempt(long op) {
                                long[] counts = Native.proxyOpWait(op);
                                return counts == null ? Wait.AGAIN : new ProxyStatistics(counts);
                            }
                        });
                run.whenComplete(new BiConsumer<ProxyStatistics, Throwable>() {
                    @Override
                    public void accept(ProxyStatistics statistics, Throwable error) {
                        drop(made);
                    }
                });
                result.follow(run);
                result.completeWith(run);
            }
        });
        for (Socket s : sockets) {
            if (s != null) {
                s.track(result, true);
            }
        }
        return result;
    }

    private static void drop(long[] ends) {
        for (long end : ends) {
            if (end != 0) {
                Native.release(Kind.DEVICE, end);
            }
        }
    }
}
