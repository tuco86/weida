import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.DataInputStream;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import net.doodleshnookie.weida.ClientTls;
import net.doodleshnookie.weida.Listener;
import net.doodleshnookie.weida.LocalBinding;
import net.doodleshnookie.weida.Message;
import net.doodleshnookie.weida.OutgoingTransfer;
import net.doodleshnookie.weida.Replier;
import net.doodleshnookie.weida.Requester;
import net.doodleshnookie.weida.TransferMeta;
import net.doodleshnookie.weida.Trust;
import net.doodleshnookie.weida.Weida;
import net.doodleshnookie.weida.mqtt.ConnectOptions;
import net.doodleshnookie.weida.mqtt.Connection;
import net.doodleshnookie.weida.mqtt.Context;
import net.doodleshnookie.weida.mqtt.Mqtt;
import net.doodleshnookie.weida.mqtt.MqttException;
import net.doodleshnookie.weida.nativefull.NativeFull;

/**
 * weida-mqtt-jvm, weida-jvm and weida-native-full on the class path that
 * holds every package of crates/jvm (crates/jvm/shared/combine.sh): both
 * JNI libraries open the one libweida_full of weida-native-full (the loader
 * rule, plans/protocol-libraries/README.md section 1) and work over it at
 * once: weida's in-process round trip runs while an MQTT connect waits on
 * its descriptor, against a scripted broker that answers only once weida's
 * round trip is done. The two share one instance, not two copies of the
 * file: a failing call of weida-mqtt leaves its thread-local error record
 * (docs/c/README.md R9), and the JDK's foreign function API, opening the
 * same path, reads that record on the same thread. Last, the process maps
 * exactly one weida library besides the JNI libraries: /proc/self/maps on
 * Linux, dyld's image list on macOS.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp <every package's jar> Combination.java
 */
public class Combination {
    static final long WAIT = 1;
    static final TimeUnit UNIT = TimeUnit.MINUTES;

    public static void main(String[] args) throws Throwable {
        String expected = System.getenv("WEIDA_WORKSPACE_VERSION");
        if (expected == null || !expected.equals(NativeFull.version())) {
            throw new IllegalStateException("weida-native-full is " + NativeFull.version() + ", the workspace " + expected);
        }
        String path = NativeFull.libraryPath();
        if (!Mqtt.libraryPath().equals(path) || !Mqtt.version().equals(expected)) {
            throw new IllegalStateException("weida-mqtt opened " + Mqtt.libraryPath() + " at " + Mqtt.version()
                    + ", not " + path + " at " + expected);
        }
        if (!Weida.libraryPath().equals(path)) {
            throw new IllegalStateException("weida opened " + Weida.libraryPath() + ", not " + path);
        }

        // Both at once: an MQTT connect waits on its descriptor while weida's
        // round trip runs.
        CountDownLatch weidaDone = new CountDownLatch(1);
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                Context context = new Context(1)) {
            Thread broker = new Thread(() -> serve(listener, weidaDone), "combination-broker");
            broker.setDaemon(true);
            broker.start();
            CompletableFuture<Connection> connecting = context.connectAsync("127.0.0.1:" + listener.getLocalPort(),
                    ConnectOptions.builder("combination").build());
            weidaRoundTrip();
            if (connecting.isDone()) {
                throw new IllegalStateException("the MQTT connect finished before the broker answered");
            }
            weidaDone.countDown();
            try (Connection connection = connecting.get(WAIT, UNIT)) {
                connection.client().disconnect(WAIT, UNIT);
            }
        }

        String recorded;
        try {
            Mqtt.checkTopicFilter("a/#/" + UUID.randomUUID());
            throw new IllegalStateException("an illegal filter was accepted");
        } catch (MqttException e) {
            recorded = e.getMessage();
        }
        String seen;
        try (Arena arena = Arena.ofConfined()) {
            SymbolLookup library = SymbolLookup.libraryLookup(Path.of(path), arena);
            MethodHandle lastErrorMessage = Linker.nativeLinker().downcallHandle(
                    library.find("weida_mqtt_last_error_message").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.ADDRESS));
            MemorySegment message = (MemorySegment) lastErrorMessage.invokeExact();
            seen = message.equals(MemorySegment.NULL) ? null : message.reinterpret(Long.MAX_VALUE).getString(0);
        }
        if (!recorded.equals(seen)) {
            throw new IllegalStateException(path + " opened a second time is another instance: its record on this "
                    + "thread is " + seen + ", the one weida-mqtt's failing call left is " + recorded);
        }

        String real = Path.of(path).toRealPath().toString();
        Set<String> mapped = weidaLibraries();
        if (mapped != null && !(mapped.size() == 1 && mapped.contains(real))) {
            throw new IllegalStateException("the process maps the weida libraries " + mapped + ", not only " + real);
        }
        System.out.println("combination: ok weida-mqtt and weida opened " + path + " and share its one instance"
                + (mapped == null ? "" : ", the one weida library mapped"));
    }

    /** weida's request and reply over an in-process bus. */
    static void weidaRoundTrip() throws Exception {
        String bus = "combination-mqtt-" + UUID.randomUUID();
        try (net.doodleshnookie.weida.Runtime runtime = net.doodleshnookie.weida.Runtime.owned();
                Listener listener = runtime.listener();
                LocalBinding binding = listener.bindInproc(bus);
                Replier replier = listener.replier("/echo");
                Trust trust = new Trust();
                ClientTls tls = new ClientTls(trust);
                Requester requester = runtime.requester(tls)) {
            if (!binding.bus().equals(bus)) {
                throw new IllegalStateException("bound " + binding.bus());
            }
            requester.connect("weida+inproc://" + bus + "/echo", WAIT, UNIT);
            CompletableFuture<Void> served = replier.acceptAsync().thenCompose(request -> request.takeBody()
                    .collectAsync(1024)
                    .thenCompose(body -> request.replyAsync(new TransferMeta().contentType("text/plain"))
                            .thenCompose(reply -> echo(reply, body))));
            Message message = requester.request("ping".getBytes(UTF_8), WAIT, UNIT).collect(1024, WAIT, UNIT);
            served.get(WAIT, UNIT);
            if (!new String(message.payload(), UTF_8).equals("ping")) {
                throw new IllegalStateException("unexpected reply " + new String(message.payload(), UTF_8));
            }
            runtime.shutdown(WAIT, UNIT);
        }
    }

    static CompletableFuture<Void> echo(OutgoingTransfer reply, Message body) {
        return reply.writeAllAsync(body.payload()).thenCompose(done -> reply.finish().deliveredAsync());
    }

    /** One MQTT connection: its CONNACK once {@code release} is counted down, then reads until the client goes. */
    static void serve(ServerSocket listener, CountDownLatch release) {
        try (Socket socket = listener.accept()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            while (true) {
                int first = in.readUnsignedByte();
                int length = 0;
                for (int shift = 0; ; shift += 7) {
                    int b = in.readUnsignedByte();
                    length |= (b & 0x7F) << shift;
                    if ((b & 0x80) == 0) {
                        break;
                    }
                }
                in.readFully(new byte[length]);
                if (first >> 4 == 1) {
                    release.await();
                    socket.getOutputStream().write(new byte[] {0x20, 0x03, 0x00, 0x00, 0x00});
                    socket.getOutputStream().flush();
                }
            }
        } catch (IOException | InterruptedException gone) {
            // The client went.
        }
    }

    /**
     * The real paths of the weida libraries the process maps, its JNI
     * libraries left out; {@code null} on a platform this does not read.
     */
    static Set<String> weidaLibraries() throws Throwable {
        List<String> files = new ArrayList<>();
        String os = System.getProperty("os.name");
        if (os.equals("Linux")) {
            for (String line : Files.readAllLines(Path.of("/proc/self/maps"))) {
                String[] fields = line.trim().split("\\s+", 6);
                if (fields.length == 6 && fields[5].startsWith("/")) {
                    files.add(fields[5]);
                }
            }
        } else if (os.startsWith("Mac")) {
            Linker linker = Linker.nativeLinker();
            SymbolLookup system = linker.defaultLookup();
            MethodHandle count = linker.downcallHandle(system.find("_dyld_image_count").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT));
            MethodHandle name = linker.downcallHandle(system.find("_dyld_get_image_name").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
            int n = (int) count.invokeExact();
            for (int i = 0; i < n; i++) {
                MemorySegment image = (MemorySegment) name.invokeExact(i);
                if (!image.equals(MemorySegment.NULL)) {
                    files.add(image.reinterpret(Long.MAX_VALUE).getString(0));
                }
            }
        } else {
            return null;
        }
        Set<String> weida = new TreeSet<>();
        for (String file : files) {
            String base = Path.of(file).getFileName().toString();
            if (base.matches("libweida(_\\w+)?\\.(so|dylib)") && !base.matches(".*_jni\\.(so|dylib)")) {
                try {
                    weida.add(Path.of(file).toRealPath().toString());
                } catch (IOException e) {
                    weida.add(file);
                }
            }
        }
        return weida;
    }
}
