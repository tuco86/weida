package net.doodleshnookie.weida.zmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * Which native library this package opened. The loader itself is
 * weida-jvm-core's (its LoaderTest); this is what this package adds: its
 * own library, of its own version. The Python package's
 * tests/unit/test_load.py.
 */
class LoadTest {
    @Test
    void thisProcessFollowsTheLoaderRule() {
        // test.sh puts no weida-native-full on the class path, so the library
        // is the package's own, extracted from its jar.
        String file = Path.of(Zmq.libraryPath()).getFileName().toString();
        assertTrue(file.matches("libweida_zmq\\.(so|dylib)"), Zmq.libraryPath());
    }

    @Test
    void theLibraryIsOfThisPackagesVersion() {
        // The version the JNI library was built for, the workspace's: the
        // loader stub refuses a library of another.
        assertEquals(Native.LIBRARY.expectedVersion(), Zmq.version());
        assertTrue(Zmq.version().matches("\\d+\\.\\d+\\.\\d+.*"), Zmq.version());
    }

    @Test
    void everyPortOfTheGlueIsAClassOfThisPackage() {
        // The glue's list of the socket types and halves is the only
        // numbering; each stem names one class here.
        for (String stem : Native.ports()) {
            StringBuilder name = new StringBuilder();
            for (String word : stem.split("_")) {
                name.append(word.equals("xpub") ? "XPub" : word.equals("xsub") ? "XSub"
                        : Character.toUpperCase(word.charAt(0)) + word.substring(1));
            }
            try {
                Class.forName("net.doodleshnookie.weida.zmq." + name);
            } catch (ClassNotFoundException e) {
                throw new AssertionError(stem + " has no class " + name, e);
            }
        }
        assertEquals(21, Native.ports().length);
    }
}
