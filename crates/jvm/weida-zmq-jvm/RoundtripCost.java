import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.zmq.Context;
import net.doodleshnookie.weida.zmq.Multipart;
import net.doodleshnookie.weida.zmq.RepSocket;
import net.doodleshnookie.weida.zmq.ReqSocket;

/**
 * What a REQ/REP round trip costs from Java, against the Rust one. The same
 * shape as crates/zmq/weida-zmq/examples/roundtrip_cost.rs, the Python
 * package's roundtrip_cost.py and the JavaScript package's
 * roundtrip_cost.mjs: one request out, one reply back, over
 * {@code inproc://} and over loopback {@code tcp://}, at an empty payload
 * and at 1 KiB, the median of 2000 round trips after 200 to warm the JIT,
 * so the medians are comparable and the difference is the language
 * boundary rather than the measurement. The numbers are in
 * docs/libraries/zmq-jvm.md section 8.1.
 *
 * <p>Usage, after build.sh: java -cp crates/jvm/weida-zmq-jvm/build/weida-zmq-jvm.jar:crates/jvm/weida-jvm-core/build/weida-jvm-core.jar
 * crates/jvm/weida-zmq-jvm/RoundtripCost.java
 */
public class RoundtripCost {
    static final int ROUNDS = 2000;
    static final int WARMUP = 200;
    static final long WAIT = 1;
    static final TimeUnit UNIT = TimeUnit.MINUTES;

    static long roundTrips(String transport, int size) throws Exception {
        try (Context context = Context.builder().workerThreads(2).build(); RepSocket server = new RepSocket(context);
                ReqSocket client = new ReqSocket(context)) {
            String endpoint = transport.equals("inproc") ? "inproc://cost" : "tcp://127.0.0.1:0";
            client.connect(server.bind(endpoint, WAIT, UNIT), WAIT, UNIT);
            Multipart payload = new Multipart(new byte[size]);
            long[] samples = new long[ROUNDS];
            for (int n = 0; n < WARMUP + ROUNDS; n++) {
                long started = System.nanoTime();
                client.send(payload, WAIT, UNIT);
                Multipart request = server.recv(WAIT, UNIT);
                server.send(request, WAIT, UNIT);
                client.recv(WAIT, UNIT);
                if (n >= WARMUP) {
                    samples[n - WARMUP] = System.nanoTime() - started;
                }
            }
            Arrays.sort(samples);
            return samples[ROUNDS / 2];
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.printf("%-28s %14s%n", "case", "median (ns)");
        for (String transport : new String[] {"inproc", "tcp"}) {
            for (int size : new int[] {0, 1024}) {
                long ns = roundTrips(transport, size);
                System.out.printf("%-28s %14d%n", "weida-zmq-jvm " + transport + "/" + size, ns);
            }
        }
    }
}
