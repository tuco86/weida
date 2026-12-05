package net.doodleshnookie.weida.http;

/**
 * The HTTP version an exchange used, named as
 * {@code java.net.http.HttpClient.Version} names them and spelled, by
 * {@link #text()} and {@link #toString()}, as the Python package (and httpx)
 * spells them: {@code "HTTP/1.1"}, {@code "HTTP/2"}, {@code "HTTP/3"}.
 */
public enum Version {
    HTTP_1_1("HTTP/1.1"),
    HTTP_2("HTTP/2"),
    HTTP_3("HTTP/3");

    private final String text;

    Version(String text) {
        this.text = text;
    }

    /** {@code "HTTP/1.1"}, {@code "HTTP/2"} or {@code "HTTP/3"}. */
    public String text() {
        return text;
    }

    @Override
    public String toString() {
        return text;
    }

    /** The version of a {@code WEIDA_HTTP_VERSION_*} code. */
    static Version of(int code) {
        if (code == Codes.HTTP3) {
            return HTTP_3;
        }
        return code == Codes.HTTP2 ? HTTP_2 : HTTP_1_1;
    }

    /** The library's codes, apart from the enum, which initializes before the library loads. */
    private static final class Codes {
        static final long HTTP2 = Http.constant("WEIDA_HTTP_VERSION_HTTP2");
        static final long HTTP3 = Http.constant("WEIDA_HTTP_VERSION_HTTP3");
    }
}
