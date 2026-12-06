package net.doodleshnookie.weida.amqp;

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
        String file = Path.of(Amqp.libraryPath()).getFileName().toString();
        assertTrue(file.matches("libweida_amqp\\.(so|dylib)"), Amqp.libraryPath());
    }

    @Test
    void theLibraryIsOfThisPackagesVersion() {
        // The version the JNI library was built for, the workspace's: the
        // loader stub refuses a library of another.
        assertEquals(Native.LIBRARY.expectedVersion(), Amqp.version());
        assertTrue(Amqp.version().matches("\\d+\\.\\d+\\.\\d+.*"), Amqp.version());
    }
}
