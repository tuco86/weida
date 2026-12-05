package net.doodleshnookie.weida.nng;

/**
 * One REP or RESPONDENT transaction: {@link #recvAsync} a request or
 * survey, then {@link #sendAsync} its answer, or not (a reply nobody asked
 * for is kind {@code "ESTATE"}). One class for both, because the library's
 * reply context is one type for both protocols.
 */
public final class ReplyContext extends SocketContext {
    ReplyContext(NngSocket socket, long ptr) {
        super(socket, ptr);
    }
}
