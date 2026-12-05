package net.doodleshnookie.weida.http;

/**
 * What a server asks of a client's certificate: {@link #NONE} asks for none,
 * {@link #OPTIONAL} verifies one when presented, {@link #REQUIRED} requires
 * one. The last two need client anchors ({@link ServerTls.Builder#clientCa}).
 */
public enum ClientAuth {
    NONE("WEIDA_HTTP_CLIENT_AUTH_NONE"),
    OPTIONAL("WEIDA_HTTP_CLIENT_AUTH_OPTIONAL"),
    REQUIRED("WEIDA_HTTP_CLIENT_AUTH_REQUIRED");

    private final String constant;

    ClientAuth(String constant) {
        this.constant = constant;
    }

    /** The {@code WEIDA_HTTP_CLIENT_AUTH_*} code. */
    int code() {
        return (int) Http.constant(constant);
    }
}
