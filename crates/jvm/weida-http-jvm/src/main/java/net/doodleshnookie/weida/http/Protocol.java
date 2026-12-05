package net.doodleshnookie.weida.http;

/**
 * Which HTTP version a client speaks: {@link #AUTO} negotiates by ALPN
 * (HTTP/2 over TLS where the server offers it, HTTP/1.1 otherwise),
 * {@link #HTTP1} and {@link #HTTP2} speak only that version, {@link #HTTP3}
 * speaks HTTP/3 over QUIC. HTTP/2 without TLS and HTTP/3 without TLS are
 * refused by the library (kind {@code "Unsupported"}).
 */
public enum Protocol {
    AUTO("WEIDA_HTTP_PROTOCOL_AUTO"),
    HTTP1("WEIDA_HTTP_PROTOCOL_HTTP1"),
    HTTP2("WEIDA_HTTP_PROTOCOL_HTTP2"),
    HTTP3("WEIDA_HTTP_PROTOCOL_HTTP3");

    private final String constant;

    Protocol(String constant) {
        this.constant = constant;
    }

    /** The {@code WEIDA_HTTP_PROTOCOL_*} code. */
    int code() {
        return (int) Http.constant(constant);
    }
}
