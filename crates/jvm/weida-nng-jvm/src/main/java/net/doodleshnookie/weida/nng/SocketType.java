package net.doodleshnookie.weida.nng;

/**
 * One of the twelve socket types of the C ABI (the eleven protocols and the
 * raw socket): the value the natives of the shared surface switch on, and
 * the kinds of its handles. The C ABI writes the same surface once per type
 * (docs/c/nng.md, "Decisions this mapping took"); the JNI glue switches on
 * {@link #dispatch}, a cooked type's {@code WEIDA_NNG_PROTOCOL_*} constant
 * or {@link #RAW}.
 */
final class SocketType {
    /** The raw socket's dispatch value (TYPE_RAW in weida_nng_jni.c): no protocol constant is negative. */
    static final int RAW_DISPATCH = -1;

    final int dispatch;
    final int socketKind;
    final int dialOpKind;
    final int listenOpKind;
    /** 0 where the send is not an op. */
    final int sendOpKind;
    /** 0 where the type has no contexts. */
    final int ctxKind;
    final int ctxSendOpKind;

    private SocketType(int dispatch, int socketKind, int dialOpKind, int listenOpKind, int sendOpKind, int ctxKind,
            int ctxSendOpKind) {
        this.dispatch = dispatch;
        this.socketKind = socketKind;
        this.dialOpKind = dialOpKind;
        this.listenOpKind = listenOpKind;
        this.sendOpKind = sendOpKind;
        this.ctxKind = ctxKind;
        this.ctxSendOpKind = ctxSendOpKind;
    }

    private static int protocol(String name) {
        return Nng.PROTOCOLS.get(name);
    }

    static final SocketType REQ = new SocketType(protocol("req"), Kind.REQ_SOCKET, Kind.REQ_SOCKET_DIAL_OP,
            Kind.REQ_SOCKET_LISTEN_OP, Kind.REQ_SOCKET_SEND_OP, Kind.REQ_CTX, Kind.REQ_CTX_SEND_OP);
    static final SocketType REP = new SocketType(protocol("rep"), Kind.REP_SOCKET, Kind.REP_SOCKET_DIAL_OP,
            Kind.REP_SOCKET_LISTEN_OP, Kind.REP_SOCKET_SEND_OP, Kind.REP_CTX, Kind.REP_CTX_SEND_OP);
    static final SocketType PUSH = new SocketType(protocol("push"), Kind.PUSH_SOCKET, Kind.PUSH_SOCKET_DIAL_OP,
            Kind.PUSH_SOCKET_LISTEN_OP, Kind.PUSH_SOCKET_SEND_OP, 0, 0);
    static final SocketType PULL = new SocketType(protocol("pull"), Kind.PULL_SOCKET, Kind.PULL_SOCKET_DIAL_OP,
            Kind.PULL_SOCKET_LISTEN_OP, 0, 0, 0);
    static final SocketType PUB = new SocketType(protocol("pub"), Kind.PUB_SOCKET, Kind.PUB_SOCKET_DIAL_OP,
            Kind.PUB_SOCKET_LISTEN_OP, 0, 0, 0);
    static final SocketType SUB = new SocketType(protocol("sub"), Kind.SUB_SOCKET, Kind.SUB_SOCKET_DIAL_OP,
            Kind.SUB_SOCKET_LISTEN_OP, 0, 0, 0);
    static final SocketType PAIR0 = new SocketType(protocol("pair0"), Kind.PAIR0_SOCKET, Kind.PAIR0_SOCKET_DIAL_OP,
            Kind.PAIR0_SOCKET_LISTEN_OP, Kind.PAIR0_SOCKET_SEND_OP, 0, 0);
    static final SocketType PAIR1 = new SocketType(protocol("pair1"), Kind.PAIR1_SOCKET, Kind.PAIR1_SOCKET_DIAL_OP,
            Kind.PAIR1_SOCKET_LISTEN_OP, Kind.PAIR1_SOCKET_SEND_OP, 0, 0);
    static final SocketType SURVEYOR = new SocketType(protocol("surveyor"), Kind.SURVEYOR_SOCKET,
            Kind.SURVEYOR_SOCKET_DIAL_OP, Kind.SURVEYOR_SOCKET_LISTEN_OP, Kind.SURVEYOR_SOCKET_SEND_OP,
            Kind.SURVEYOR_CTX, Kind.SURVEYOR_CTX_SEND_OP);
    static final SocketType RESPONDENT = new SocketType(protocol("respondent"), Kind.RESPONDENT_SOCKET,
            Kind.RESPONDENT_SOCKET_DIAL_OP, Kind.RESPONDENT_SOCKET_LISTEN_OP, Kind.RESPONDENT_SOCKET_SEND_OP,
            Kind.RESPONDENT_CTX, Kind.RESPONDENT_CTX_SEND_OP);
    static final SocketType BUS = new SocketType(protocol("bus"), Kind.BUS_SOCKET, Kind.BUS_SOCKET_DIAL_OP,
            Kind.BUS_SOCKET_LISTEN_OP, 0, 0, 0);
    static final SocketType RAW = new SocketType(RAW_DISPATCH, Kind.RAW_SOCKET, Kind.RAW_SOCKET_DIAL_OP,
            Kind.RAW_SOCKET_LISTEN_OP, Kind.RAW_SOCKET_SEND_OP, 0, 0);
}
