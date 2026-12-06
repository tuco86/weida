package net.doodleshnookie.weida.zmq;

import java.util.Arrays;
import java.util.List;

/**
 * The port of each socket type and half: its index in the glue's list
 * ({@link Native#ports()}), looked up by the stem of its C name, so that no
 * second table numbers them. A holder class: it is initialized at the first
 * socket, once the library is loaded.
 */
final class Ports {
    private Ports() {}

    private static final List<String> NAMES = Arrays.asList(Native.ports());

    static final int REQ_SOCKET = of("req_socket");
    static final int REP_SOCKET = of("rep_socket");
    static final int DEALER_SOCKET = of("dealer_socket");
    static final int ROUTER_SOCKET = of("router_socket");
    static final int PUB_SOCKET = of("pub_socket");
    static final int SUB_SOCKET = of("sub_socket");
    static final int XPUB_SOCKET = of("xpub_socket");
    static final int XSUB_SOCKET = of("xsub_socket");
    static final int PUSH_SOCKET = of("push_socket");
    static final int PULL_SOCKET = of("pull_socket");
    static final int PAIR_SOCKET = of("pair_socket");
    static final int DEALER_SEND = of("dealer_send");
    static final int DEALER_RECV = of("dealer_recv");
    static final int ROUTER_SEND = of("router_send");
    static final int ROUTER_RECV = of("router_recv");
    static final int PAIR_SEND = of("pair_send");
    static final int PAIR_RECV = of("pair_recv");
    static final int XPUB_PUBLISH = of("xpub_publish");
    static final int XPUB_RECV = of("xpub_recv");
    static final int XSUB_SEND = of("xsub_send");
    static final int XSUB_RECV = of("xsub_recv");

    /** {@code WEIDA_ZMQ_SENT_QUEUED}, what a reporting send's wait writes for a queued message. */
    static final int SENT_QUEUED = (int) Zmq.constant("WEIDA_ZMQ_SENT_QUEUED");

    private static int of(String stem) {
        int index = NAMES.indexOf(stem);
        if (index < 0) {
            throw new IllegalStateException("the JNI library has no port " + stem);
        }
        return index;
    }
}
