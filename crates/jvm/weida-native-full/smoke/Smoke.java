import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;

import net.doodleshnookie.weida.nativefull.NativeFull;

/**
 * What the jar of weida-native-full must do on its own: report the workspace
 * version, and name this platform's libweida_full by an absolute path of a
 * file, the same on every call; opened by that path (through the JDK's
 * foreign function API, as weida-native-full has no JNI library), the library
 * reports the version for weida and for every protocol.
 *
 * <p>Usage: WEIDA_WORKSPACE_VERSION=<version> java --enable-native-access=ALL-UNNAMED
 * -cp weida-native-full.jar:weida-jvm-core.jar smoke/Smoke.java
 */
public class Smoke {
    public static void main(String[] args) throws Throwable {
        String expected = System.getenv("WEIDA_WORKSPACE_VERSION");
        if (expected == null || !expected.equals(NativeFull.version())) {
            throw new IllegalStateException("weida-native-full is " + NativeFull.version() + ", the workspace " + expected);
        }
        String path = NativeFull.libraryPath();
        if (!Path.of(path).isAbsolute() || !Files.isRegularFile(Path.of(path))) {
            throw new IllegalStateException("libraryPath() is " + path + ", which is no absolute path of a file");
        }
        if (!path.equals(NativeFull.libraryPath())) {
            throw new IllegalStateException("a second libraryPath() is " + NativeFull.libraryPath() + ", not " + path);
        }
        String[] prefixes = {"weida", "weida_mqtt", "weida_amqp", "weida_nats", "weida_nng", "weida_zmq", "weida_http"};
        Linker linker = Linker.nativeLinker();
        try (Arena arena = Arena.ofConfined()) {
            SymbolLookup library = SymbolLookup.libraryLookup(Path.of(path), arena);
            for (String prefix : prefixes) {
                MethodHandle version = linker.downcallHandle(library.find(prefix + "_version").orElseThrow(),
                        FunctionDescriptor.of(ValueLayout.ADDRESS));
                MemorySegment text = (MemorySegment) version.invokeExact();
                String reported = text.reinterpret(Long.MAX_VALUE).getString(0);
                if (!expected.equals(reported)) {
                    throw new IllegalStateException(path + ": " + prefix + "_version() is " + reported + ", not " + expected);
                }
            }
        }
        System.out.println("weida-native-full smoke: ok " + expected + " " + path + ", "
                + String.join(" ", prefixes) + " report it");
    }
}
