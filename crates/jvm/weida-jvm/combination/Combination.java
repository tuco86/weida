import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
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
import net.doodleshnookie.weida.WeidaException;
import net.doodleshnookie.weida.nativefull.NativeFull;

/**
 * weida-jvm and weida-native-full on the class path that holds every package
 * of crates/jvm (crates/jvm/shared/combine.sh): weida opens the libweida_full
 * of weida-native-full (the loader rule, plans/protocol-libraries/README.md
 * section 1) and works over it, a round trip over an in-process bus.
 *
 * <p>A second consumer of that file shares its one instance: the JDK's foreign
 * function API opens the same path, as a protocol package's JNI library does
 * through its loader stub, and reads on this thread the thread-local error
 * record a failing call of weida just left there (docs/c/README.md R9: a
 * failing call stores it, success does not clear it), which a second
 * instance of the library would not hold. Until the protocol packages exist
 * (WP-50 phase B), the foreign function API stands in for that second JNI
 * library; each protocol package's combination/Combination.java proves the
 * same with its own. Last, the process maps exactly one weida library besides
 * the JNI libraries, libweida_full: /proc/self/maps on Linux, dyld's image
 * list on macOS.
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
        if (!Weida.libraryPath().equals(path) || !Weida.version().equals(expected)) {
            throw new IllegalStateException("weida opened " + Weida.libraryPath() + " at " + Weida.version() + ", not "
                    + path + " at " + expected);
        }

        String bus = "combination-" + UUID.randomUUID();
        try (net.doodleshnookie.weida.Runtime runtime = net.doodleshnookie.weida.Runtime.owned();
                Listener listener = runtime.listener();
                LocalBinding binding = listener.bindInproc(bus);
                Replier replier = listener.replier("/echo");
                Trust trust = new Trust();
                ClientTls tls = new ClientTls(trust);
                Requester requester = runtime.requester(tls)) {
            requester.connect("weida+inproc://" + bus + "/echo", WAIT, UNIT);
            CompletableFuture<Void> served = replier.acceptAsync().thenCompose(request -> request.takeBody()
                    .collectAsync(1024)
                    .thenCompose(body -> request.replyAsync(new TransferMeta().contentType("text/plain"))
                            .thenCompose(reply -> reverse(reply, body))));
            Message message = requester.request("ping".getBytes(UTF_8), WAIT, UNIT).collect(1024, WAIT, UNIT);
            served.get(WAIT, UNIT);
            String text = new String(message.payload(), UTF_8);
            if (!text.equals("gnip")) {
                throw new IllegalStateException("unexpected reply " + text);
            }
            runtime.shutdown(WAIT, UNIT);
        }

        String recorded;
        try (Trust trust = new Trust()) {
            trust.addPin("not a fingerprint " + UUID.randomUUID());
            throw new IllegalStateException("a malformed pin was accepted");
        } catch (WeidaException e) {
            recorded = e.getMessage();
        }
        String seen;
        try (Arena arena = Arena.ofConfined()) {
            SymbolLookup library = SymbolLookup.libraryLookup(Path.of(path), arena);
            MethodHandle lastErrorMessage = Linker.nativeLinker().downcallHandle(
                    library.find("weida_last_error_message").orElseThrow(), FunctionDescriptor.of(ValueLayout.ADDRESS));
            MemorySegment message = (MemorySegment) lastErrorMessage.invokeExact();
            seen = message.equals(MemorySegment.NULL) ? null : message.reinterpret(Long.MAX_VALUE).getString(0);
        }
        if (!recorded.equals(seen)) {
            throw new IllegalStateException(path + " opened a second time is another instance: its record on this thread is "
                    + seen + ", the one weida's failing call left is " + recorded);
        }

        String real = Path.of(path).toRealPath().toString();
        Set<String> mapped = weidaLibraries();
        if (mapped != null && !(mapped.size() == 1 && mapped.contains(real))) {
            throw new IllegalStateException("the process maps the weida libraries " + mapped + ", not only " + real);
        }
        System.out.println("combination: ok weida opened " + path + " and shares its one instance"
                + (mapped == null ? "" : ", the one weida library mapped"));
    }

    private static CompletableFuture<Void> reverse(OutgoingTransfer reply, Message body) {
        byte[] payload = body.payload();
        byte[] reversed = new byte[payload.length];
        for (int i = 0; i < payload.length; i++) {
            reversed[i] = payload[payload.length - 1 - i];
        }
        return reply.writeAllAsync(reversed).thenCompose(done -> reply.finish().deliveredAsync());
    }

    /**
     * The real paths of the weida libraries the process maps, its JNI
     * libraries left out; {@code null} on a platform this does not read.
     */
    private static Set<String> weidaLibraries() throws Throwable {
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
