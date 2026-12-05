package net.doodleshnookie.weida.http;

import java.util.Objects;

/**
 * Request methods. A method is a token (RFC 9110 section 9.1),
 * case-sensitive, and a plain {@link String} wherever one is taken, as
 * {@code java.net.http.HttpRequest.Builder.method} takes it. The nine of RFC
 * 9110 are named here; any other token is a method too. {@code CONNECT} is a
 * method and a client refuses to send it (kind {@code "Unsupported"}).
 */
public final class Method {
    private Method() {}

    public static final String GET = "GET";
    public static final String HEAD = "HEAD";
    public static final String POST = "POST";
    public static final String PUT = "PUT";
    public static final String DELETE = "DELETE";
    public static final String OPTIONS = "OPTIONS";
    public static final String PATCH = "PATCH";
    public static final String TRACE = "TRACE";
    public static final String CONNECT = "CONNECT";

    private static final String TCHARS = "!#$%&'*+-.^_`|~";

    /**
     * {@code token}, or kind {@code "EncodeError"} where it is not a token,
     * as the library refuses one when a request is sent.
     */
    public static String check(String token) {
        Objects.requireNonNull(token, "token");
        boolean ok = !token.isEmpty();
        for (int i = 0; ok && i < token.length(); i++) {
            char c = token.charAt(i);
            ok = c < 0x80 && (Character.isLetterOrDigit(c) || TCHARS.indexOf(c) >= 0);
        }
        if (!ok) {
            throw HttpException.of(HttpException.Code.ENCODE, "method is not a token");
        }
        return token;
    }
}
