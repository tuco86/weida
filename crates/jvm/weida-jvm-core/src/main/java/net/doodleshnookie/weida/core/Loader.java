package net.doodleshnookie.weida.core;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * The loader rule (plans/protocol-libraries/README.md section 1,
 * crates/jvm/shared/README.md): a package opens {@code libweida_full} when
 * weida-native-full is on its class path at exactly the version its JNI
 * library was built for, and its own C library otherwise. A weida-native-full
 * of another version is ignored, not an error. The system properties
 * {@code <prefix>.jni.path} and {@code <prefix>.native.path} ({@code prefix}
 * the C library's cargo name with dots for underscores: {@code weida},
 * {@code weida.mqtt}) override where the JNI library and the C library come
 * from.
 */
final class Loader {
    /** weida-native-full's class: its static {@code version()} and {@code libraryPath()}. */
    static final String FULL = "net.doodleshnookie.weida.nativefull.NativeFull";

    private Loader() {}

    /** Loads {@code library}'s JNI library, opens its C library and returns what it opened. */
    static String open(Library library) {
        String prefix = propertyPrefix(library.stem());
        loadJni(library, prefix);
        String expected = library.expectedVersion();
        String path = System.getProperty(prefix + ".native.path");
        if (path == null) {
            path = fullLibrary(fullClass(library.getClass().getClassLoader()), expected);
        }
        if (path == null) {
            path = ownLibrary(library);
        }
        library.load(path);
        return path;
    }

    /** The prefix of a package's system properties: {@code weida_mqtt} is {@code weida.mqtt}. */
    static String propertyPrefix(String stem) {
        return stem.replace('_', '.');
    }

    /**
     * {@code <prefix>.jni.path} when set; on Android {@code lib<stem>_jni.so}
     * from the APK; else the jar's own copy for this platform, extracted; else
     * {@code lib<stem>_jni} from {@code java.library.path}.
     */
    private static void loadJni(Library library, String prefix) {
        String override = System.getProperty(prefix + ".jni.path");
        if (override != null) {
            library.systemLoad(override);
            return;
        }
        String stem = library.stem() + "_jni";
        if (!Natives.isAndroid()) {
            String extracted = Natives.extract(library.getClass(), Natives.libraryFile(stem));
            if (extracted != null) {
                library.systemLoad(extracted);
                return;
            }
        }
        try {
            library.systemLoadLibrary(stem);
        } catch (UnsatisfiedLinkError e) {
            if (Natives.isAndroid()) {
                throw e;
            }
            UnsatisfiedLinkError error = new UnsatisfiedLinkError(library.name() + " carries no native libraries for "
                    + Natives.platform() + " and java.library.path has none (" + e.getMessage()
                    + "): set the system properties " + prefix + ".jni.path and " + prefix + ".native.path");
            error.initCause(e);
            throw error;
        }
    }

    /**
     * The package's own C library: on Android its file name (the APK's
     * linker namespace finds it); else the jar's copy for this platform,
     * extracted; else its file name, which the platform loader looks up.
     */
    private static String ownLibrary(Library library) {
        String file = Natives.libraryFile(library.stem());
        if (Natives.isAndroid()) {
            return file;
        }
        String extracted = Natives.extract(library.getClass(), file);
        return extracted != null ? extracted : file;
    }

    /** weida-native-full's class as {@code loader} finds it, or {@code null}. */
    static Class<?> fullClass(ClassLoader loader) {
        try {
            return Class.forName(FULL, false, loader);
        } catch (ClassNotFoundException e) {
            return null;
        }
    }

    /**
     * {@code full.libraryPath()} when {@code full} (weida-native-full's class)
     * reports exactly {@code expected} as its {@code version()}; {@code null}
     * when it is absent or of another version. A failure of
     * {@code libraryPath()} is not hidden.
     */
    static String fullLibrary(Class<?> full, String expected) {
        if (full == null || !expected.equals(call(full, "version"))) {
            return null;
        }
        return (String) call(full, "libraryPath");
    }

    private static Object call(Class<?> full, String name) {
        Method method;
        try {
            method = full.getMethod(name);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(full.getName() + " has no public static " + name + "()", e);
        }
        try {
            return method.invoke(null);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(full.getName() + "." + name + "() is not public", e);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(cause);
        }
    }
}
