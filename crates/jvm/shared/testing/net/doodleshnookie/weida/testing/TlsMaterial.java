package net.doodleshnookie.weida.testing;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Throwaway certificates for the TLS tests of every package of crates/jvm,
 * as crates/js/shared/testing/tls-material.js and the Python packages'
 * tests/integration/tls_material.py make them: two authorities
 * ({@code ca}, {@code other}), a server certificate for {@code localhost}
 * and {@code 127.0.0.1}, one for {@code elsewhere.test} only, and a client
 * certificate, all signed by {@code ca}, made with the {@code openssl}
 * command line on PATH (OpenSSL or macOS's LibreSSL) into a fresh temporary
 * directory. The JDK has no API of its own to issue a certificate. The JVM
 * packages run on Linux and macOS only, so there is no Windows lookup.
 *
 * <p>Test code: test.sh compiles it into a package's test classes; it is
 * never in a jar.
 */
public final class TlsMaterial {
    private TlsMaterial() {}

    /** The subject CN of {@code client.pem}. */
    public static final String CLIENT_SUBJECT = "weida-jvm-test-client";

    private static final String SERVER_EXTENSIONS =
            "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n";
    private static final String ELSEWHERE_EXTENSIONS =
            "basicConstraints=CA:FALSE\nsubjectAltName=DNS:elsewhere.test\nextendedKeyUsage=serverAuth\n";
    private static final String CLIENT_EXTENSIONS = "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n";

    /**
     * The paths of {@code ca.pem}, {@code ca.key}, {@code other.pem},
     * {@code other.key}, {@code server.pem}, {@code server.key},
     * {@code elsewhere.pem}, {@code elsewhere.key}, {@code client.pem} and
     * {@code client.key} by file name, in a fresh directory; {@code null}
     * where no {@code openssl} command line runs (a test then skips).
     */
    public static Map<String, Path> certificates() throws IOException, InterruptedException {
        if (!runs("openssl", "version")) {
            return null;
        }
        Path dir = Files.createTempDirectory("weida-jvm-tls-");
        authority(dir, "ca");
        authority(dir, "other");
        leaf(dir, "server", "localhost", SERVER_EXTENSIONS);
        leaf(dir, "elsewhere", "elsewhere.test", ELSEWHERE_EXTENSIONS);
        leaf(dir, "client", CLIENT_SUBJECT, CLIENT_EXTENSIONS);
        Map<String, Path> files = new TreeMap<>();
        try (Stream<Path> listing = Files.list(dir)) {
            listing.filter(p -> p.toString().endsWith(".pem") || p.toString().endsWith(".key"))
                    .forEach(p -> files.put(p.getFileName().toString(), p));
        }
        return files;
    }

    private static boolean runs(String... command) throws InterruptedException {
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            process.getInputStream().readAllBytes();
            return process.waitFor() == 0;
        } catch (IOException e) {
            return false;
        }
    }

    private static void openssl(Path dir, String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>();
        command.add("openssl");
        command.addAll(Arrays.asList(args));
        Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (process.waitFor() != 0) {
            throw new IOException(String.join(" ", command) + " failed: " + output);
        }
    }

    private static void authority(Path dir, String name) throws IOException, InterruptedException {
        openssl(dir, "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                "-keyout", name + ".key", "-out", name + ".pem", "-days", "30", "-subj", "/CN=weida test " + name,
                "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign");
    }

    private static void leaf(Path dir, String name, String subject, String extensions)
            throws IOException, InterruptedException {
        Files.writeString(dir.resolve(name + ".ext"), extensions);
        openssl(dir, "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                "-keyout", name + ".key", "-out", name + ".csr", "-subj", "/CN=" + subject);
        openssl(dir, "x509", "-req", "-in", name + ".csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-CAcreateserial", "-out", name + ".pem", "-days", "30", "-extfile", name + ".ext");
    }
}
