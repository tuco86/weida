package net.doodleshnookie.weida.nng;

/**
 * One REQ transaction: {@link #sendAsync} a request, then
 * {@link #recvAsync} its reply. Its own resend timer runs from the send.
 */
public final class ReqContext extends SocketContext {
    ReqContext(ReqSocket socket, long ptr) {
        super(socket, ptr);
    }
}
