package net.doodleshnookie.weida.nng;

/**
 * How a TLS peer is authenticated ({@code NNG_OPT_TLS_AUTH_MODE}):
 * {@link #NONE} asks for no certificate, {@link #OPTIONAL} verifies one when
 * presented and {@link #REQUIRED} refuses a peer with none (the default of
 * {@link Tls}).
 */
public enum AuthMode {
    NONE,
    OPTIONAL,
    REQUIRED;

    /** The library's {@code WEIDA_NNG_TLS_AUTH_MODE_*} constant. */
    public int value() {
        return (int) Nng.constant("WEIDA_NNG_TLS_AUTH_MODE_" + name());
    }

    /**
     * The mode of the library's constant {@code value}.
     *
     * @throws IllegalArgumentException for a value that is no mode
     */
    public static AuthMode of(int value) {
        for (AuthMode mode : values()) {
            if (mode.value() == value) {
                return mode;
            }
        }
        throw new IllegalArgumentException("authMode is NONE, OPTIONAL or REQUIRED, not " + value);
    }
}
