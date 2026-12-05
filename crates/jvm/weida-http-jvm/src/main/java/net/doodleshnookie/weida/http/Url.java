package net.doodleshnookie.weida.http;

/**
 * An absolute {@code http} or {@code https} URL, parsed by the library,
 * immutable: userinfo is refused, a fragment dropped, every octet must be
 * visible ASCII. A bad one is kind {@code "InvalidUrl"} naming the rule it
 * broke. {@link #scheme()} is {@code "http"} or {@code "https"},
 * {@link #host()} a name or an IP address (IPv6 without brackets),
 * {@link #port()} the URL's or the scheme's default,
 * {@link #pathAndQuery()} starts with {@code /}, and {@link #authority()} is
 * what a request sends as {@code host} or {@code :authority}: the host and,
 * when it is not the scheme's default, the port.
 *
 * <p>Unlike {@link java.net.URI}, which accepts userinfo, any scheme and a
 * relative reference, this is the library's reading of a URL: the one a
 * request uses.
 */
public final class Url {
    private final String scheme;
    private final String host;
    private final int port;
    private final String pathAndQuery;
    private final String authority;

    /** The URL {@code text}, parsed by the library. */
    public Url(String text) {
        int[] numbers = new int[2];
        String[] parts = Native.urlParse(Values.text("text", text), numbers);
        this.scheme = Values.scheme(numbers[0]);
        this.port = numbers[1];
        this.host = parts[0];
        this.pathAndQuery = parts[1];
        this.authority = parts[2];
    }

    /** The same as the constructor, named as the Rust {@code Url::parse} (and {@link java.net.URI#create}). */
    public static Url parse(String text) {
        return new Url(text);
    }

    /** {@code "http"} or {@code "https"}. */
    public String scheme() {
        return scheme;
    }

    /** A name, or an IP address (IPv6 without brackets). */
    public String host() {
        return host;
    }

    /** The URL's port, or the scheme's default. */
    public int port() {
        return port;
    }

    /** The path and query, starting with {@code /}. */
    public String pathAndQuery() {
        return pathAndQuery;
    }

    /** The host and, when it is not the scheme's default, the port. */
    public String authority() {
        return authority;
    }

    /** {@code scheme://authority/path?query}: the URL as the library reads it, a fragment dropped. */
    @Override
    public String toString() {
        return scheme + "://" + authority + pathAndQuery;
    }

    /** Whether {@code other} is a {@link Url} of the same text. */
    @Override
    public boolean equals(Object other) {
        return other instanceof Url && other.toString().equals(toString());
    }

    @Override
    public int hashCode() {
        return toString().hashCode();
    }
}
