package net.doodleshnookie.weida.nativefull;

import net.doodleshnookie.weida.core.Natives;

/**
 * libweida_full, weida and every protocol library (mqtt, amqp, nats, nng,
 * zmq, http) in one native library, and no Java but its version and where it
 * is. The loader of each weida package (weida-jvm-core) opens it in place of
 * the package's own library when this class is on the package's class path
 * at exactly the package's version, so every package of a process opens the
 * one library and shares its instance (crates/jvm/shared/README.md, "The
 * loader rule").
 */
public final class NativeFull {
    private NativeFull() {}

    /** The version this package was built at, the workspace version: the version of its libweida_full. */
    public static String version() {
        return Version.VERSION;
    }

    /**
     * Where libweida_full is: on the desktop JVM the absolute path of the
     * jar's copy for this platform, extracted into the cache directory once
     * (weida-jvm-core's Natives), the same path for every caller; on Android
     * its file name {@code libweida_full.so}, which the app's linker
     * namespace finds in the APK.
     *
     * @throws UnsatisfiedLinkError when the jar carries none for this platform
     */
    public static String libraryPath() {
        String file = Natives.libraryFile("weida_full");
        if (Natives.isAndroid()) {
            return file;
        }
        String path = Natives.extract(NativeFull.class, file);
        if (path == null) {
            throw new UnsatisfiedLinkError("weida-native-full carries no " + file + " for " + Natives.platform()
                    + "; it carries the platforms it was built on (linux-amd64 and linux-arm64 when published)");
        }
        return path;
    }
}
