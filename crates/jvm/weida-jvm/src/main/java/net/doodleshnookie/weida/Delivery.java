package net.doodleshnookie.weida;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.doodleshnookie.weida.core.Handle;
import net.doodleshnookie.weida.core.Wait;

/** The receipt of a finished outbound transfer. */
public final class Delivery extends Handle {
    Delivery(long ptr) {
        super(Native.LIBRARY, Kind.DELIVERY, ptr);
    }

    /**
     * Waits for the peer's transport to acknowledge the whole payload; fails
     * with the refusal ({@code REJECTED}, ...) or loss that stopped it.
     * Consumes the receipt.
     */
    public CompletableFuture<Void> deliveredAsync() {
        return Wait.onOp(Native.LIBRARY, null, Kind.DELIVERY_DELIVERED_OP, new Wait.OpAttempt() {
            @Override
            protected long start() {
                return Native.deliveryDelivered(consume());
            }

            @Override
            protected Object attempt(long op) {
                return Native.deliveryDeliveredOpWait(op) == 0 ? Wait.AGAIN : null;
            }
        });
    }

    /** {@link #deliveredAsync}, waiting up to {@code timeout}. */
    public void delivered(long timeout, TimeUnit unit) throws InterruptedException {
        Wait.get(Native.LIBRARY, deliveredAsync(), timeout, unit);
    }
}
