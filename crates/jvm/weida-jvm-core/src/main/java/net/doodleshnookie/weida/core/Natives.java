package net.doodleshnookie.weida.core;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.jar.Attributes;
import java.util.jar.Manifest;

/**
 * Where the native libraries of a weida package come from
 * (docs/libraries/weida-jvm.md section 6, crates/jvm/shared/README.md).
 *
 * <p>A package's jar carries them as resources {@code /native/<platform>/<file>},
 * each with {@code <file>.sha256} beside it (the shared build writes both), for
 * every platform it was built on. On the desktop JVM a library is used from a
 * file: {@link #extract} copies it once into the cache directory
 * {@code <cache>/<version>/<platform>/<first 16 hex digits of its sha256>/<file>}.
 * The cache is the directory the system property {@value #CACHE_PROPERTY}
 * names, else {@code $XDG_CACHE_HOME/weida} or {@code ~/.cache/weida} on
 * Linux and {@code ~/Library/Caches/weida} on macOS; when that cannot be made
 * or written, a fresh directory under {@code java.io.tmpdir} that only this
 * process uses and that is removed at exit. Every directory made here is
 * writable by its owner only and every file written here by nobody; read
 * access is what the umask gives. A file is written under a temporary name
 * in its directory, checked against its sha256 and then renamed, so a file
 * at its final name is complete; one already there is used as it is. On
 * Android the APK carries the libraries ({@code jniLibs}), which are opened
 * by name.
 */
public final class Natives {
    /** The system property naming the cache directory, in place of the default rule. */
    public static final String CACHE_PROPERTY = "weida.native.cache";

    private static final Map<String, String> EXTRACTED = new HashMap<String, String>();
    private static File cache;
    private static boolean temporary;

    private Natives() {}

    /** Whether this is Android's runtime, which loads native libraries from the APK by name. */
    public static boolean isAndroid() {
        return contains(System.getProperty("java.vm.name"), "Dalvik")
                || contains(System.getProperty("java.vendor"), "Android");
    }

    private static boolean contains(String value, String part) {
        return value != null && value.contains(part);
    }

    /** This platform as the jars name it: {@code linux-amd64}, {@code linux-arm64}, {@code darwin-arm64}. */
    public static String platform() {
        return platform(System.getProperty("os.name"), System.getProperty("os.arch"));
    }

    /** {@link #platform()} of the system properties {@code os.name} and {@code os.arch}. */
    static String platform(String osName, String osArch) {
        String arch = osArch.toLowerCase(Locale.ROOT);
        if (arch.equals("x86_64")) {
            arch = "amd64";
        } else if (arch.equals("aarch64")) {
            arch = "arm64";
        }
        return os(osName) + "-" + arch;
    }

    /** {@code linux}, {@code darwin}, {@code windows}, or the name in lower case without spaces. */
    static String os(String osName) {
        if (osName.startsWith("Mac")) {
            return "darwin";
        }
        if (osName.startsWith("Windows")) {
            return "windows";
        }
        return osName.toLowerCase(Locale.ROOT).replace(" ", "");
    }

    /**
     * The file of the native library {@code stem} (cargo's lib name: {@code weida},
     * {@code weida_mqtt}, {@code weida_full}, {@code weida_jni}) on this platform.
     */
    public static String libraryFile(String stem) {
        return libraryFile(stem, os(System.getProperty("os.name")));
    }

    static String libraryFile(String stem, String os) {
        if (os.equals("darwin")) {
            return "lib" + stem + ".dylib";
        }
        if (os.equals("windows")) {
            return stem + ".dll";
        }
        return "lib" + stem + ".so";
    }

    /**
     * The default cache directory of {@code os} (as {@link #os} names it) for
     * the home directory {@code home} and the value of {@code XDG_CACHE_HOME}
     * (either may be {@code null}); {@code null} when there is none.
     */
    static File defaultCache(String os, String home, String xdgCacheHome) {
        if (os.equals("darwin")) {
            return home == null || home.isEmpty() ? null : new File(home, "Library/Caches/weida");
        }
        if (xdgCacheHome != null && new File(xdgCacheHome).isAbsolute()) {
            return new File(xdgCacheHome, "weida");
        }
        return home == null || home.isEmpty() ? null : new File(home, ".cache/weida");
    }

    /**
     * The absolute path of a file holding the resource {@code /native/<platform>/<file>}
     * that {@code owner}'s class loader finds, copied into the cache the first
     * time; {@code null} when there is no such resource. The version in the
     * path is the {@code Implementation-Version} of the jar that holds it.
     *
     * @throws UnsatisfiedLinkError when the resource has no sha256 beside it,
     *     does not match it, or cannot be written
     */
    public static synchronized String extract(Class<?> owner, String file) {
        String platform = platform();
        String resource = "/native/" + platform + "/" + file;
        String done = EXTRACTED.get(resource);
        if (done != null) {
            return done;
        }
        URL url = owner.getResource(resource);
        if (url == null) {
            return null;
        }
        String digest = digestOf(owner, resource);
        File dir = new File(cache(), versionOf(url) + File.separator + platform + File.separator
                + digest.substring(0, 16));
        File target = new File(dir, file);
        if (!target.isFile()) {
            try {
                write(url, dir, target, digest);
            } catch (IOException e) {
                UnsatisfiedLinkError error = new UnsatisfiedLinkError("cannot write " + target + ": " + e);
                error.initCause(e);
                throw error;
            }
        }
        String path = target.getAbsolutePath();
        EXTRACTED.put(resource, path);
        return path;
    }

    /** The Implementation-Version of the jar {@code url} lies in; {@code unversioned} outside a jar. */
    private static String versionOf(URL url) {
        try {
            URLConnection connection = url.openConnection();
            if (connection instanceof JarURLConnection) {
                Manifest manifest = ((JarURLConnection) connection).getManifest();
                String version = manifest == null ? null
                        : manifest.getMainAttributes().getValue(Attributes.Name.IMPLEMENTATION_VERSION);
                if (version != null && !version.isEmpty() && version.indexOf(File.separatorChar) < 0) {
                    return version;
                }
            }
        } catch (IOException e) {
            // The version only names a directory; the digest keys the file.
        }
        return "unversioned";
    }

    /** The hex sha256 the jar states for {@code resource}. */
    private static String digestOf(Class<?> owner, String resource) {
        InputStream in = owner.getResourceAsStream(resource + ".sha256");
        if (in == null) {
            throw new UnsatisfiedLinkError(resource + " has no " + resource + ".sha256 beside it: "
                    + "build the jar with crates/jvm/shared/build.sh");
        }
        String text;
        try {
            try {
                byte[] buf = new byte[128];
                int n = 0;
                for (int r; n < buf.length && (r = in.read(buf, n, buf.length - n)) > 0; ) {
                    n += r;
                }
                text = new String(buf, 0, n, StandardCharsets.US_ASCII).trim();
            } finally {
                in.close();
            }
        } catch (IOException e) {
            UnsatisfiedLinkError error = new UnsatisfiedLinkError("cannot read " + resource + ".sha256: " + e);
            error.initCause(e);
            throw error;
        }
        if (!text.matches("[0-9a-f]{64}")) {
            throw new UnsatisfiedLinkError(resource + ".sha256 holds no sha256: " + text);
        }
        return text;
    }

    private static void write(URL url, File dir, File target, String digest) throws IOException {
        mkdirs(dir);
        File part = File.createTempFile(target.getName() + ".", ".part", dir);
        try {
            MessageDigest sha;
            try {
                sha = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IOException(e);
            }
            InputStream in = url.openStream();
            try {
                OutputStream out = new FileOutputStream(part);
                try {
                    byte[] buf = new byte[1 << 16];
                    for (int n; (n = in.read(buf)) > 0; ) {
                        sha.update(buf, 0, n);
                        out.write(buf, 0, n);
                    }
                } finally {
                    out.close();
                }
            } finally {
                in.close();
            }
            String found = hex(sha.digest());
            if (!found.equals(digest)) {
                throw new UnsatisfiedLinkError(url + " has the sha256 " + found + ", its .sha256 says " + digest);
            }
            restrictWrites(part, false);
            if (temporary) {
                target.deleteOnExit();
            }
            // rename(2) replaces atomically; a process that got there first
            // wrote the same bytes.
            if (!part.renameTo(target) && !target.isFile()) {
                throw new IOException("cannot rename " + part + " to " + target);
            }
        } finally {
            if (part.exists() && !part.delete()) {
                part.deleteOnExit();
            }
        }
    }

    private static String hex(byte[] bytes) {
        char[] digits = "0123456789abcdef".toCharArray();
        char[] out = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            out[2 * i] = digits[(bytes[i] >> 4) & 0xF];
            out[2 * i + 1] = digits[bytes[i] & 0xF];
        }
        return new String(out);
    }

    /** The cache directory, resolved once. */
    private static File cache() {
        if (cache != null) {
            return cache;
        }
        String configured = System.getProperty(CACHE_PROPERTY);
        if (configured != null) {
            File dir = new File(configured).getAbsoluteFile();
            if (!usable(dir)) {
                throw new UnsatisfiedLinkError(CACHE_PROPERTY + " names " + dir + ", which is no writable directory");
            }
            cache = dir;
            return cache;
        }
        File dir = defaultCache(os(System.getProperty("os.name")), System.getProperty("user.home"),
                System.getenv("XDG_CACHE_HOME"));
        if (dir != null && usable(dir)) {
            cache = dir;
            return cache;
        }
        cache = privateTemporary();
        temporary = true;
        return cache;
    }

    private static boolean usable(File dir) {
        try {
            mkdirs(dir);
        } catch (IOException e) {
            return false;
        }
        return dir.isDirectory() && dir.canWrite();
    }

    /** A fresh directory under java.io.tmpdir that this process made and alone writes to, removed at exit. */
    private static File privateTemporary() {
        File base = new File(System.getProperty("java.io.tmpdir"));
        SecureRandom random = new SecureRandom();
        for (int i = 0; i < 16; i++) {
            File dir = new File(base, "weida-native-" + Long.toHexString(random.nextLong()));
            // mkdir fails on a name that exists, so a directory it made is ours.
            if (dir.mkdir()) {
                restrictWrites(dir, true);
                dir.deleteOnExit();
                return dir;
            }
        }
        throw new UnsatisfiedLinkError("no directory for the native libraries under " + base
                + ": set the system property " + CACHE_PROPERTY);
    }

    /** Makes {@code dir} and its missing parents, each writable by its owner only. */
    private static void mkdirs(File dir) throws IOException {
        if (dir.isDirectory()) {
            return;
        }
        File parent = dir.getParentFile();
        if (parent != null) {
            mkdirs(parent);
        }
        if (dir.mkdir()) {
            restrictWrites(dir, true);
            if (temporary) {
                dir.deleteOnExit();
            }
        } else if (!dir.isDirectory()) {
            throw new IOException("cannot make the directory " + dir);
        }
    }

    /**
     * No write permission but the owner's on a directory, none on a file,
     * whatever the umask: nobody else can put a library where the loader
     * looks. Read and search stay as the umask made them. java.io.File takes
     * a permission from others only by taking it from the owner too for a
     * moment, and a directory without its read permission cannot even be
     * stat'ed on a virtiofs share (the linux-arm64 containers on macOS), so
     * no further permission could be set.
     */
    private static void restrictWrites(File f, boolean directory) {
        f.setWritable(false, false);
        if (directory) {
            f.setWritable(true, true);
        }
    }
}
