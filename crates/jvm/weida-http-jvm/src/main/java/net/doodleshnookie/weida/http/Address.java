package net.doodleshnookie.weida.http;

import java.util.Objects;

/**
 * Where a listener bound, immutable: {@link #host()} (an IP address, IPv6
 * without brackets) and {@link #port()} (the one the OS picked for port 0).
 * A bind takes one as its address too, as it takes {@code "ip:port"} text;
 * the library takes IP text and resolves no name.
 */
public final class Address {
    private final String host;
    private final int port;

    /** {@code host} and {@code port}, 0 to 65535. */
    public Address(String host, int port) {
        this.host = Values.text("host", host);
        this.port = (int) Values.bounded("port", port, 0xFFFF);
    }

    /** The {@link Address} of {@code ip:port} or {@code [v6]:port} text. */
    public static Address parse(String text) {
        Values.text("text", text);
        int at = text.lastIndexOf(':');
        if (at < 0) {
            throw new IllegalArgumentException("\"" + text + "\" is not ip:port");
        }
        String host = text.substring(0, at);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        int port;
        try {
            port = Integer.parseInt(text.substring(at + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("\"" + text + "\" is not ip:port", e);
        }
        return new Address(host, port);
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    /** {@code ip:port}, an IPv6 host in brackets: the text a bind takes. */
    @Override
    public String toString() {
        return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Address)) {
            return false;
        }
        Address that = (Address) other;
        return host.equals(that.host) && port == that.port;
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port);
    }
}
