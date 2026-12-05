package net.doodleshnookie.weida.mqtt;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Assumptions;

/**
 * The broker the interop tests run against: rumqttd 0.20.0 on
 * 127.0.0.1:21884, the listener of
 * crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml, probed once per run.
 * Where nothing answers, the tests that need it skip with the command that
 * starts one (the Java half of what {@code #[ignore]} does for the Rust
 * interop suites). Not 1883: that is where a developer's own broker lives.
 */
final class Broker {
    private Broker() {}

    static final String ADDRESS = "127.0.0.1:21884";

    private static final String START_IT = "no MQTT broker on " + ADDRESS + ". Start one with:\n"
            + "  cargo +1.99.1 install rumqttd --version 0.20.0\n"
            + "  rumqttd -c crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml -q";

    private static final boolean REACHABLE = answers();

    private static final AtomicLong COUNTER = new AtomicLong();

    private static boolean answers() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", 21884), 300);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** Skips the calling test where no broker answers, naming the command that starts one. */
    static void assume() {
        Assumptions.assumeTrue(REACHABLE, START_IT);
    }

    /**
     * A Client Identifier no other run has used: sessions outlive a test run
     * by design, so a fixed one makes the second run of a session test start
     * against state the first one left.
     */
    static String clientId() {
        return "w3jvm-" + Long.toHexString(System.nanoTime()) + "-" + COUNTER.incrementAndGet();
    }
}
