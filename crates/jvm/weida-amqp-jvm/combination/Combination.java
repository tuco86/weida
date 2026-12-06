import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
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
import net.doodleshnookie.weida.amqp.Amqp;
import net.doodleshnookie.weida.amqp.AmqpException;
import net.doodleshnookie.weida.amqp.ConnectOptions;
import net.doodleshnookie.weida.amqp.Connection;
import net.doodleshnookie.weida.nativefull.NativeFull;

/**
 * weida-amqp-jvm, weida-jvm and weida-native-full on the class path that
 * holds every package of crates/jvm (crates/jvm/shared/combine.sh): both
 * JNI libraries open the one libweida_full of weida-native-full (the loader
 * rule, plans/protocol-libraries/README.md section 1) and work over it at
 * once: weida's in-process round trip runs while an AMQP connect waits on
 * its descriptor, against a scripted peer that answers only once weida's
 * round trip is done. The two share one instance, not two copies of the
 * file: a failing call of weida-amqp leaves its thread-local error record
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
        if (!Amqp.libraryPath().equals(path) || !Amqp.version().equals(expected)) {
            throw new IllegalStateException("weida-amqp opened " + Amqp.libraryPath() + " at " + Amqp.version()
                    + ", not " + path + " at " + expected);
        }
        if (!Weida.libraryPath().equals(path)) {
            throw new IllegalStateException("weida opened " + Weida.libraryPath() + ", not " + path);
        }

        // Both at once: an AMQP connect waits on its descriptor while weida's
        // round trip runs.
        CountDownLatch weidaDone = new CountDownLatch(1);
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread peer = new Thread(() -> serve(listener, weidaDone), "combination-peer");
            peer.setDaemon(true);
            peer.start();
            CompletableFuture<Connection> connecting = Amqp.connectAsync("127.0.0.1", listener.getLocalPort(),
                    ConnectOptions.builder().containerId("combination").build());
            weidaRoundTrip();
            if (connecting.isDone()) {
                throw new IllegalStateException("the AMQP connect finished before the peer answered");
            }
            weidaDone.countDown();
            try (Connection connection = connecting.get(WAIT, UNIT)) {
                connection.close(WAIT, UNIT);
            }
        }

        String recorded;
        try {
            ConnectOptions.builder().maxFrameSize(511).build();
            throw new IllegalStateException("a frame size below the minimum was accepted");
        } catch (AmqpException e) {
            recorded = e.getMessage();
        }
        String seen;
        try (Arena arena = Arena.ofConfined()) {
            SymbolLookup library = SymbolLookup.libraryLookup(Path.of(path), arena);
            MethodHandle lastErrorMessage = Linker.nativeLinker().downcallHandle(
                    library.find("weida_amqp_last_error_message").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.ADDRESS));
            MemorySegment message = (MemorySegment) lastErrorMessage.invokeExact();
            seen = message.equals(MemorySegment.NULL) ? null : message.reinterpret(Long.MAX_VALUE).getString(0);
        }
        if (!recorded.equals(seen)) {
            throw new IllegalStateException(path + " opened a second time is another instance: its record on this "
                    + "thread is " + seen + ", the one weida-amqp's failing call left is " + recorded);
        }

        String real = Path.of(path).toRealPath().toString();
        Set<String> mapped = weidaLibraries();
        if (mapped != null && !(mapped.size() == 1 && mapped.contains(real))) {
            throw new IllegalStateException("the process maps the weida libraries " + mapped + ", not only " + real);
        }
        System.out.println("combination: ok weida-amqp and weida opened " + path + " and share its one instance"
                + (mapped == null ? "" : ", the one weida library mapped"));
    }

    /** weida's request and reply over an in-process bus. */
    static void weidaRoundTrip() throws Exception {
        String bus = "combination-amqp-" + UUID.randomUUID();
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

    /**
     * One AMQP connection: the protocol header and an open once
     * {@code release} is counted down, then a close answered, reading until
     * the client goes.
     */
    static void serve(ServerSocket listener, CountDownLatch release) {
        byte[] header = "AMQP\0\1\0\0".getBytes(US_ASCII);
        try (Socket socket = listener.accept()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            in.readFully(new byte[8]);
            release.await();
            out.write(header);
            // An open: container-id "combination-peer".
            byte[] id = "combination-peer".getBytes(US_ASCII);
            out.write(frame(new byte[] {0x00, 0x53, 0x10, (byte) 0xc0, (byte) (id.length + 3), 1, (byte) 0xa1,
                (byte) id.length}, id));
            out.flush();
            while (true) {
                byte[] head = new byte[8];
                in.readFully(head);
                int size = ((head[0] & 0xff) << 24) | ((head[1] & 0xff) << 16) | ((head[2] & 0xff) << 8)
                        | (head[3] & 0xff);
                byte[] body = new byte[size - 8];
                in.readFully(body);
                if (body.length > 2 && body[2] == 0x18) {
                    out.write(frame(new byte[] {0x00, 0x53, 0x18, 0x45}));
                    out.flush();
                }
            }
        } catch (IOException | InterruptedException gone) {
            // The client went.
        }
    }

    static byte[] frame(byte[]... parts) {
        int length = 8;
        for (byte[] part : parts) {
            length += part.length;
        }
        byte[] out = new byte[length];
        out[0] = (byte) (length >>> 24);
        out[1] = (byte) (length >>> 16);
        out[2] = (byte) (length >>> 8);
        out[3] = (byte) length;
        out[4] = 2;
        int at = 8;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, out, at, part.length);
            at += part.length;
        }
        return out;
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
