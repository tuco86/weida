package net.doodleshnookie.weida.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import org.junit.jupiter.api.Test;

/**
 * The loader rule (plans/protocol-libraries/README.md section 1) over
 * stand-ins for weida-native-full's class, and how the natives are named: no
 * I/O.
 */
class LoaderTest {
    static final String VERSION = "0.1.0-alpha.18-dev";

    public static final class FullAtThePackagesVersion {
        public static String version() {
            return VERSION;
        }

        public static String libraryPath() {
            return "/full/libweida_full.so";
        }
    }

    public static final class FullAtAnotherVersion {
        public static String version() {
            return "0.1.0-alpha.17-dev";
        }

        public static String libraryPath() {
            throw new AssertionError("asked a mismatched weida-native-full for its library");
        }
    }

    public static final class FullWithoutThisPlatform {
        public static String version() {
            return VERSION;
        }

        public static String libraryPath() {
            throw new UnsatisfiedLinkError("weida-native-full carries no libweida_full.so for linux-riscv64");
        }
    }

    @Test
    void withoutWeidaNativeFullAPackageOpensItsOwnLibrary() {
        assertNull(Loader.fullClass(LoaderTest.class.getClassLoader()));
        assertNull(Loader.fullLibrary(null, VERSION));
    }

    @Test
    void weidaNativeFullAtThePackagesVersionSuppliesLibweidaFull() {
        assertEquals("/full/libweida_full.so", Loader.fullLibrary(FullAtThePackagesVersion.class, VERSION));
    }

    @Test
    void weidaNativeFullAtAnotherVersionIsIgnoredNotAnError() {
        assertNull(Loader.fullLibrary(FullAtAnotherVersion.class, VERSION));
    }

    @Test
    void aWeidaNativeFullThatCannotSupplyItsLibraryIsNotHidden() {
        assertThrows(UnsatisfiedLinkError.class, () -> Loader.fullLibrary(FullWithoutThisPlatform.class, VERSION));
    }

    @Test
    void aJarWithoutNativesLoadsThemByName() {
        FakeLibrary library = Library.open(new FakeLibrary("fake-open"));
        assertEquals("fake_open_jni", library.jni);
        assertEquals(Natives.libraryFile("fake_open"), library.loaded);
        assertEquals(library.loaded, library.libraryPath());
    }

    @Test
    void aPackagesSystemPropertiesAreNamedAfterItsLibrary() {
        assertEquals("weida", Loader.propertyPrefix("weida"));
        assertEquals("weida.mqtt", Loader.propertyPrefix("weida_mqtt"));
    }

    @Test
    void platformsAreNamedAsTheJarsNameThem() {
        assertEquals("linux-amd64", Natives.platform("Linux", "amd64"));
        assertEquals("linux-amd64", Natives.platform("Linux", "x86_64"));
        assertEquals("linux-arm64", Natives.platform("Linux", "aarch64"));
        assertEquals("darwin-arm64", Natives.platform("Mac OS X", "aarch64"));
        assertEquals("windows-amd64", Natives.platform("Windows 11", "amd64"));
    }

    @Test
    void theLibraryFileFollowsEachPlatformsNaming() {
        assertEquals("libweida_mqtt.so", Natives.libraryFile("weida_mqtt", "linux"));
        assertEquals("libweida_mqtt.dylib", Natives.libraryFile("weida_mqtt", "darwin"));
        assertEquals("weida_mqtt.dll", Natives.libraryFile("weida_mqtt", "windows"));
    }

    @Test
    void theDefaultCacheIsTheUsersCacheDirectory() {
        assertEquals(new File("/home/u/.cache/weida"), Natives.defaultCache("linux", "/home/u", null));
        assertEquals(new File("/x/cache/weida"), Natives.defaultCache("linux", "/home/u", "/x/cache"));
        assertEquals(new File("/home/u/.cache/weida"), Natives.defaultCache("linux", "/home/u", "relative"));
        assertEquals(new File("/Users/u/Library/Caches/weida"), Natives.defaultCache("darwin", "/Users/u", "/x"));
        assertNull(Natives.defaultCache("linux", null, null));
        assertNull(Natives.defaultCache("darwin", "", null));
    }
}
