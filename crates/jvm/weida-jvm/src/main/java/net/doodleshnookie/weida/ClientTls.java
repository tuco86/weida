package net.doodleshnookie.weida;

import java.util.Objects;
import net.doodleshnookie.weida.core.Handle;

/** The TLS terms a requester dials on: anonymous, under a {@link Trust}, which is copied. */
public final class ClientTls extends Handle {
    public ClientTls(Trust trust) {
        super(Native.LIBRARY, Kind.CLIENT_TLS, create(trust));
    }

    private static long create(Trust trust) {
        long t = acquire(trust);
        try {
            return Native.clientTlsNew(t);
        } finally {
            release(trust);
        }
    }

    /**
     * Presents an identity to the servers dialled from now on: it is copied,
     * and a requester made afterwards uses it. Returns these terms.
     */
    public ClientTls setIdentity(Identity identity) {
        Objects.requireNonNull(identity, "identity");
        long tls = acquire();
        try {
            long id = acquire(identity);
            try {
                Native.clientTlsSetIdentity(tls, id);
            } finally {
                release(identity);
            }
        } finally {
            release();
        }
        return this;
    }
}
