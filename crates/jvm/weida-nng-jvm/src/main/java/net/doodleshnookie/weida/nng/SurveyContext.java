package net.doodleshnookie.weida.nng;

/**
 * One survey: {@link #sendAsync} it, then {@link #recvAsync} the responses
 * until its deadline, which starts at the send and is this context's own
 * (kind {@code "ETIMEDOUT"} once it passed).
 */
public final class SurveyContext extends SocketContext {
    SurveyContext(SurveyorSocket socket, long ptr) {
        super(socket, ptr);
    }
}
