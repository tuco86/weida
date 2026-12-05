package net.doodleshnookie.weida.amqp;

/** How TLS is reached (Part 5 section 5.2): the two routes. */
public enum TlsMode implements Named {
    /** Negotiated in band: the TLS protocol header in the clear, then TLS on the same socket. */
    LAYERED(1, "layered"),
    /** TLS from the first octet, what {@code amqps} (port 5671) means. */
    DIRECT(2, "direct");

    private final int value;
    private final String specName;

    TlsMode(int value, String specName) {
        this.value = value;
        this.specName = specName;
    }

    @Override
    public int value() {
        return value;
    }

    @Override
    public String specName() {
        return specName;
    }

    /** The mode {@code name} names; another name is refused with kind {@code "Configuration"}. */
    public static TlsMode named(String name) {
        return Values.named(values(), name, "is not a TLS mode; " + Values.names(values()));
    }

    static TlsMode of(int value) {
        return Values.of(values(), value, "TLS mode");
    }

    @Override
    public String toString() {
        return specName;
    }
}
