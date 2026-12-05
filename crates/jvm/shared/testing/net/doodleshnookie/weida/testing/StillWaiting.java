package net.doodleshnookie.weida.testing;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.BeforeTestExecutionCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * The JUnit extension every test of crates/jvm runs under (test.sh turns
 * extension autodetection on; META-INF/services names this class): while a
 * test runs past {@link Waits#EXPECTED_SECONDS}, and at every further
 * multiple of it, it prints that the test is still running, and the test goes
 * on. What crates/js/shared/testing/waits.js's {@code scenario} is to a
 * JavaScript test; no test has a time limit (AGENTS.md).
 */
public final class StillWaiting implements BeforeTestExecutionCallback, AfterTestExecutionCallback {
    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(StillWaiting.class);
    private static final ScheduledExecutorService TIMER = Executors.newSingleThreadScheduledExecutor(body -> {
        Thread thread = new Thread(body, "still-waiting");
        thread.setDaemon(true);
        return thread;
    });

    @Override
    public void beforeTestExecution(ExtensionContext context) {
        String what = context.getRequiredTestClass().getSimpleName() + "." + context.getDisplayName();
        AtomicLong n = new AtomicLong();
        ScheduledFuture<?> report = TIMER.scheduleAtFixedRate(
                () -> Waits.report(what, n.incrementAndGet(), Waits.EXPECTED_SECONDS, TimeUnit.SECONDS),
                Waits.EXPECTED_SECONDS, Waits.EXPECTED_SECONDS, TimeUnit.SECONDS);
        context.getStore(NAMESPACE).put(context.getUniqueId(), report);
    }

    @Override
    public void afterTestExecution(ExtensionContext context) {
        ScheduledFuture<?> report = context.getStore(NAMESPACE).remove(context.getUniqueId(), ScheduledFuture.class);
        if (report != null) {
            report.cancel(false);
        }
    }
}
