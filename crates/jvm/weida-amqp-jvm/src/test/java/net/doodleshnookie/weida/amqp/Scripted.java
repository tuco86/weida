package net.doodleshnookie.weida.amqp;

import static java.nio.charset.StandardCharsets.UTF_8;
import static net.doodleshnookie.weida.testing.Waits.UNIT;
import static net.doodleshnookie.weida.testing.Waits.WAIT;

import net.doodleshnookie.weida.testing.Waits;

/** What the tests against the scripted {@link Peer} share: a connection, a link on it, and the goodbye. */
final class Scripted {
    private Scripted() {}

    static byte[] utf8(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(Object body) {
        return new String((byte[]) body, UTF_8);
    }

    static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    /** A connection to {@code server} with {@code options}. */
    static Connection connected(Peer server, ConnectOptions options) throws Exception {
        return Waits.within("the connection", Amqp.connectAsync("127.0.0.1", server.port, options));
    }

    static Connection connected(Peer server) throws Exception {
        return connected(server, ConnectOptions.builder().containerId("test").build());
    }

    /** A connection, a session on it and a link on that, closed together: the AMQP close, then the handles. */
    static final class Attached implements AutoCloseable {
        final Connection connection;
        final Session session;
        final Link link;

        Attached(Connection connection, Session session, Link link) {
            this.connection = connection;
            this.session = session;
            this.link = link;
        }

        @Override
        public void close() {
            try {
                connection.close(WAIT, UNIT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while closing", e);
            } finally {
                link.close();
                session.close();
                connection.close();
            }
        }
    }

    static Attached attached(Peer server, Role role, String name, String address, AttachOptions options)
            throws Exception {
        Connection connection = connected(server);
        Session session = connection.begin(WAIT, UNIT);
        return new Attached(connection, session, session.attach(name, role, address, options, WAIT, UNIT));
    }

    static Attached attached(Peer server, Role role, String name, String address) throws Exception {
        return attached(server, role, name, address, AttachOptions.defaults());
    }
}
