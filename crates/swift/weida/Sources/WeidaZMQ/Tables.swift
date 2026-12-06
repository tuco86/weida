// The C functions of every socket type and half, as the kinds Port.swift
// calls through: the header repeats each function per type
// (weida_zmq_<type>_bind, weida_zmq_<type>_recv, ...), and each entry here is
// one of them. A function a type does not have is nil, and the families of
// methods a class has (Sockets.swift) are the ones whose functions it has.

import CWeida

extension Kind {
    static let req: Kind = {
        var k = Kind(name: "ReqSocket", drop: weida_zmq_req_socket_drop)
        k.new = weida_zmq_req_socket_new
        k.bind = weida_zmq_req_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_req_socket_bind_op_fd, wait: weida_zmq_req_socket_bind_op_wait,
            drop: weida_zmq_req_socket_bind_op_drop)
        k.connect = weida_zmq_req_socket_connect
        k.unbind = weida_zmq_req_socket_unbind
        k.disconnect = weida_zmq_req_socket_disconnect
        k.lastEndpoint = weida_zmq_req_socket_last_endpoint
        k.peerCount = weida_zmq_req_socket_peer_count
        k.connections = weida_zmq_req_socket_connections
        k.socketType = weida_zmq_req_socket_socket_type
        k.monitor = weida_zmq_req_socket_monitor
        k.close = weida_zmq_req_socket_close
        k.fd = weida_zmq_req_socket_fd
        k.recv = weida_zmq_req_socket_recv
        k.send = weida_zmq_req_socket_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_req_socket_send_op_fd, wait: weida_zmq_req_socket_send_op_wait,
            drop: weida_zmq_req_socket_send_op_drop)
        k.trySend = weida_zmq_req_socket_try_send
        k.asking = weida_zmq_req_socket_awaiting_reply
        return k
    }()

    static let rep: Kind = {
        var k = Kind(name: "RepSocket", drop: weida_zmq_rep_socket_drop)
        k.new = weida_zmq_rep_socket_new
        k.bind = weida_zmq_rep_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_rep_socket_bind_op_fd, wait: weida_zmq_rep_socket_bind_op_wait,
            drop: weida_zmq_rep_socket_bind_op_drop)
        k.connect = weida_zmq_rep_socket_connect
        k.unbind = weida_zmq_rep_socket_unbind
        k.disconnect = weida_zmq_rep_socket_disconnect
        k.lastEndpoint = weida_zmq_rep_socket_last_endpoint
        k.peerCount = weida_zmq_rep_socket_peer_count
        k.connections = weida_zmq_rep_socket_connections
        k.socketType = weida_zmq_rep_socket_socket_type
        k.monitor = weida_zmq_rep_socket_monitor
        k.close = weida_zmq_rep_socket_close
        k.fd = weida_zmq_rep_socket_fd
        k.recv = weida_zmq_rep_socket_recv
        k.send = weida_zmq_rep_socket_send
        k.reportOp = OpFunctions(
            fd: weida_zmq_rep_socket_send_op_fd, wait: weida_zmq_rep_socket_send_op_wait,
            drop: weida_zmq_rep_socket_send_op_drop)
        k.asking = weida_zmq_rep_socket_owes_reply
        return k
    }()

    static let dealer: Kind = {
        var k = Kind(name: "DealerSocket", drop: weida_zmq_dealer_socket_drop)
        k.new = weida_zmq_dealer_socket_new
        k.bind = weida_zmq_dealer_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_dealer_socket_bind_op_fd, wait: weida_zmq_dealer_socket_bind_op_wait,
            drop: weida_zmq_dealer_socket_bind_op_drop)
        k.connect = weida_zmq_dealer_socket_connect
        k.unbind = weida_zmq_dealer_socket_unbind
        k.disconnect = weida_zmq_dealer_socket_disconnect
        k.lastEndpoint = weida_zmq_dealer_socket_last_endpoint
        k.peerCount = weida_zmq_dealer_socket_peer_count
        k.connections = weida_zmq_dealer_socket_connections
        k.socketType = weida_zmq_dealer_socket_socket_type
        k.monitor = weida_zmq_dealer_socket_monitor
        k.close = weida_zmq_dealer_socket_close
        k.asDevice = weida_zmq_dealer_socket_as_device
        k.split = weida_zmq_dealer_socket_split
        k.fd = weida_zmq_dealer_socket_fd
        k.recv = weida_zmq_dealer_socket_recv
        k.send = weida_zmq_dealer_socket_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_dealer_socket_send_op_fd, wait: weida_zmq_dealer_socket_send_op_wait,
            drop: weida_zmq_dealer_socket_send_op_drop)
        k.trySend = weida_zmq_dealer_socket_try_send
        return k
    }()

    static let router: Kind = {
        var k = Kind(name: "RouterSocket", drop: weida_zmq_router_socket_drop)
        k.new = weida_zmq_router_socket_new
        k.bind = weida_zmq_router_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_router_socket_bind_op_fd, wait: weida_zmq_router_socket_bind_op_wait,
            drop: weida_zmq_router_socket_bind_op_drop)
        k.connect = weida_zmq_router_socket_connect
        k.unbind = weida_zmq_router_socket_unbind
        k.disconnect = weida_zmq_router_socket_disconnect
        k.lastEndpoint = weida_zmq_router_socket_last_endpoint
        k.peerCount = weida_zmq_router_socket_peer_count
        k.connections = weida_zmq_router_socket_connections
        k.socketType = weida_zmq_router_socket_socket_type
        k.monitor = weida_zmq_router_socket_monitor
        k.close = weida_zmq_router_socket_close
        k.asDevice = weida_zmq_router_socket_as_device
        k.split = weida_zmq_router_socket_split
        k.fd = weida_zmq_router_socket_fd
        k.recv = weida_zmq_router_socket_recv
        k.send = weida_zmq_router_socket_send
        k.reportOp = OpFunctions(
            fd: weida_zmq_router_socket_send_op_fd, wait: weida_zmq_router_socket_send_op_wait,
            drop: weida_zmq_router_socket_send_op_drop)
        k.trySendReport = weida_zmq_router_socket_try_send
        k.routingKeys = weida_zmq_router_socket_peers
        return k
    }()

    static let pub: Kind = {
        var k = Kind(name: "PubSocket", drop: weida_zmq_pub_socket_drop)
        k.new = weida_zmq_pub_socket_new
        k.bind = weida_zmq_pub_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_pub_socket_bind_op_fd, wait: weida_zmq_pub_socket_bind_op_wait,
            drop: weida_zmq_pub_socket_bind_op_drop)
        k.connect = weida_zmq_pub_socket_connect
        k.unbind = weida_zmq_pub_socket_unbind
        k.disconnect = weida_zmq_pub_socket_disconnect
        k.lastEndpoint = weida_zmq_pub_socket_last_endpoint
        k.peerCount = weida_zmq_pub_socket_peer_count
        k.connections = weida_zmq_pub_socket_connections
        k.socketType = weida_zmq_pub_socket_socket_type
        k.monitor = weida_zmq_pub_socket_monitor
        k.close = weida_zmq_pub_socket_close
        k.asDevice = weida_zmq_pub_socket_as_device
        k.publish = weida_zmq_pub_socket_publish
        k.subscriberCount = weida_zmq_pub_socket_subscriber_count
        k.anybodyWants = weida_zmq_pub_socket_anybody_wants
        return k
    }()

    static let sub: Kind = {
        var k = Kind(name: "SubSocket", drop: weida_zmq_sub_socket_drop)
        k.new = weida_zmq_sub_socket_new
        k.bind = weida_zmq_sub_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_sub_socket_bind_op_fd, wait: weida_zmq_sub_socket_bind_op_wait,
            drop: weida_zmq_sub_socket_bind_op_drop)
        k.connect = weida_zmq_sub_socket_connect
        k.unbind = weida_zmq_sub_socket_unbind
        k.disconnect = weida_zmq_sub_socket_disconnect
        k.lastEndpoint = weida_zmq_sub_socket_last_endpoint
        k.peerCount = weida_zmq_sub_socket_peer_count
        k.connections = weida_zmq_sub_socket_connections
        k.socketType = weida_zmq_sub_socket_socket_type
        k.monitor = weida_zmq_sub_socket_monitor
        k.close = weida_zmq_sub_socket_close
        k.asDevice = weida_zmq_sub_socket_as_device
        k.fd = weida_zmq_sub_socket_fd
        k.recv = weida_zmq_sub_socket_recv
        k.subscribe = weida_zmq_sub_socket_subscribe
        k.unsubscribe = weida_zmq_sub_socket_unsubscribe
        k.subscriptions = weida_zmq_sub_socket_subscriptions
        return k
    }()

    static let xpub: Kind = {
        var k = Kind(name: "XPubSocket", drop: weida_zmq_xpub_socket_drop)
        k.new = weida_zmq_xpub_socket_new
        k.bind = weida_zmq_xpub_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_xpub_socket_bind_op_fd, wait: weida_zmq_xpub_socket_bind_op_wait,
            drop: weida_zmq_xpub_socket_bind_op_drop)
        k.connect = weida_zmq_xpub_socket_connect
        k.unbind = weida_zmq_xpub_socket_unbind
        k.disconnect = weida_zmq_xpub_socket_disconnect
        k.lastEndpoint = weida_zmq_xpub_socket_last_endpoint
        k.peerCount = weida_zmq_xpub_socket_peer_count
        k.connections = weida_zmq_xpub_socket_connections
        k.socketType = weida_zmq_xpub_socket_socket_type
        k.monitor = weida_zmq_xpub_socket_monitor
        k.close = weida_zmq_xpub_socket_close
        k.asDevice = weida_zmq_xpub_socket_as_device
        k.split = weida_zmq_xpub_socket_split
        k.fd = weida_zmq_xpub_socket_fd
        k.recv = weida_zmq_xpub_socket_recv
        k.recvForwarded = weida_zmq_xpub_socket_recv_forwarded
        k.refuse = weida_zmq_xpub_socket_refuse
        k.publish = weida_zmq_xpub_socket_publish
        k.subscriberCount = weida_zmq_xpub_socket_subscriber_count
        k.anybodyWants = weida_zmq_xpub_socket_anybody_wants
        k.subscribe = weida_zmq_xpub_socket_subscribe
        k.unsubscribe = weida_zmq_xpub_socket_unsubscribe
        return k
    }()

    static let xsub: Kind = {
        var k = Kind(name: "XSubSocket", drop: weida_zmq_xsub_socket_drop)
        k.new = weida_zmq_xsub_socket_new
        k.bind = weida_zmq_xsub_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_xsub_socket_bind_op_fd, wait: weida_zmq_xsub_socket_bind_op_wait,
            drop: weida_zmq_xsub_socket_bind_op_drop)
        k.connect = weida_zmq_xsub_socket_connect
        k.unbind = weida_zmq_xsub_socket_unbind
        k.disconnect = weida_zmq_xsub_socket_disconnect
        k.lastEndpoint = weida_zmq_xsub_socket_last_endpoint
        k.peerCount = weida_zmq_xsub_socket_peer_count
        k.connections = weida_zmq_xsub_socket_connections
        k.socketType = weida_zmq_xsub_socket_socket_type
        k.monitor = weida_zmq_xsub_socket_monitor
        k.close = weida_zmq_xsub_socket_close
        k.asDevice = weida_zmq_xsub_socket_as_device
        k.split = weida_zmq_xsub_socket_split
        k.fd = weida_zmq_xsub_socket_fd
        k.recv = weida_zmq_xsub_socket_recv
        // XSUB's upstream send is publish-shaped: it never blocks.
        k.publish = weida_zmq_xsub_socket_send
        k.subscribe = weida_zmq_xsub_socket_subscribe
        k.unsubscribe = weida_zmq_xsub_socket_unsubscribe
        k.subscriptions = weida_zmq_xsub_socket_subscriptions
        return k
    }()

    static let push: Kind = {
        var k = Kind(name: "PushSocket", drop: weida_zmq_push_socket_drop)
        k.new = weida_zmq_push_socket_new
        k.bind = weida_zmq_push_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_push_socket_bind_op_fd, wait: weida_zmq_push_socket_bind_op_wait,
            drop: weida_zmq_push_socket_bind_op_drop)
        k.connect = weida_zmq_push_socket_connect
        k.unbind = weida_zmq_push_socket_unbind
        k.disconnect = weida_zmq_push_socket_disconnect
        k.lastEndpoint = weida_zmq_push_socket_last_endpoint
        k.peerCount = weida_zmq_push_socket_peer_count
        k.connections = weida_zmq_push_socket_connections
        k.socketType = weida_zmq_push_socket_socket_type
        k.monitor = weida_zmq_push_socket_monitor
        k.close = weida_zmq_push_socket_close
        k.asDevice = weida_zmq_push_socket_as_device
        k.send = weida_zmq_push_socket_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_push_socket_send_op_fd, wait: weida_zmq_push_socket_send_op_wait,
            drop: weida_zmq_push_socket_send_op_drop)
        k.trySend = weida_zmq_push_socket_try_send
        return k
    }()

    static let pull: Kind = {
        var k = Kind(name: "PullSocket", drop: weida_zmq_pull_socket_drop)
        k.new = weida_zmq_pull_socket_new
        k.bind = weida_zmq_pull_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_pull_socket_bind_op_fd, wait: weida_zmq_pull_socket_bind_op_wait,
            drop: weida_zmq_pull_socket_bind_op_drop)
        k.connect = weida_zmq_pull_socket_connect
        k.unbind = weida_zmq_pull_socket_unbind
        k.disconnect = weida_zmq_pull_socket_disconnect
        k.lastEndpoint = weida_zmq_pull_socket_last_endpoint
        k.peerCount = weida_zmq_pull_socket_peer_count
        k.connections = weida_zmq_pull_socket_connections
        k.socketType = weida_zmq_pull_socket_socket_type
        k.monitor = weida_zmq_pull_socket_monitor
        k.close = weida_zmq_pull_socket_close
        k.asDevice = weida_zmq_pull_socket_as_device
        k.fd = weida_zmq_pull_socket_fd
        k.recv = weida_zmq_pull_socket_recv
        return k
    }()

    static let pair: Kind = {
        var k = Kind(name: "PairSocket", drop: weida_zmq_pair_socket_drop)
        k.new = weida_zmq_pair_socket_new
        k.bind = weida_zmq_pair_socket_bind
        k.bindOp = OpFunctions(
            fd: weida_zmq_pair_socket_bind_op_fd, wait: weida_zmq_pair_socket_bind_op_wait,
            drop: weida_zmq_pair_socket_bind_op_drop)
        k.connect = weida_zmq_pair_socket_connect
        k.unbind = weida_zmq_pair_socket_unbind
        k.disconnect = weida_zmq_pair_socket_disconnect
        k.lastEndpoint = weida_zmq_pair_socket_last_endpoint
        k.peerCount = weida_zmq_pair_socket_peer_count
        k.connections = weida_zmq_pair_socket_connections
        k.socketType = weida_zmq_pair_socket_socket_type
        k.monitor = weida_zmq_pair_socket_monitor
        k.close = weida_zmq_pair_socket_close
        k.asDevice = weida_zmq_pair_socket_as_device
        k.split = weida_zmq_pair_socket_split
        k.fd = weida_zmq_pair_socket_fd
        k.recv = weida_zmq_pair_socket_recv
        k.send = weida_zmq_pair_socket_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_pair_socket_send_op_fd, wait: weida_zmq_pair_socket_send_op_wait,
            drop: weida_zmq_pair_socket_send_op_drop)
        k.trySend = weida_zmq_pair_socket_try_send
        k.asking = weida_zmq_pair_socket_has_peer
        return k
    }()

    // The halves.

    static let dealerSend: Kind = {
        var k = Kind(name: "DealerSend", drop: weida_zmq_dealer_send_drop)
        k.send = weida_zmq_dealer_send_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_dealer_send_send_op_fd, wait: weida_zmq_dealer_send_send_op_wait,
            drop: weida_zmq_dealer_send_send_op_drop)
        k.trySend = weida_zmq_dealer_send_try_send
        return k
    }()

    static let dealerRecv: Kind = {
        var k = Kind(name: "DealerRecv", drop: weida_zmq_dealer_recv_drop)
        k.fd = weida_zmq_dealer_recv_fd
        k.recv = weida_zmq_dealer_recv_recv
        return k
    }()

    static let routerSend: Kind = {
        var k = Kind(name: "RouterSend", drop: weida_zmq_router_send_drop)
        k.send = weida_zmq_router_send_send
        k.reportOp = OpFunctions(
            fd: weida_zmq_router_send_send_op_fd, wait: weida_zmq_router_send_send_op_wait,
            drop: weida_zmq_router_send_send_op_drop)
        k.trySendReport = weida_zmq_router_send_try_send
        k.routingKeys = weida_zmq_router_send_peers
        return k
    }()

    static let routerRecv: Kind = {
        var k = Kind(name: "RouterRecv", drop: weida_zmq_router_recv_drop)
        k.fd = weida_zmq_router_recv_fd
        k.recv = weida_zmq_router_recv_recv
        k.routingKeys = weida_zmq_router_recv_peers
        return k
    }()

    static let pairSend: Kind = {
        var k = Kind(name: "PairSend", drop: weida_zmq_pair_send_drop)
        k.send = weida_zmq_pair_send_send
        k.sendOp = OpFunctions(
            fd: weida_zmq_pair_send_send_op_fd, wait: weida_zmq_pair_send_send_op_wait,
            drop: weida_zmq_pair_send_send_op_drop)
        k.trySend = weida_zmq_pair_send_try_send
        return k
    }()

    static let pairRecv: Kind = {
        var k = Kind(name: "PairRecv", drop: weida_zmq_pair_recv_drop)
        k.fd = weida_zmq_pair_recv_fd
        k.recv = weida_zmq_pair_recv_recv
        return k
    }()

    static let xpubPublish: Kind = {
        var k = Kind(name: "XPubPublish", drop: weida_zmq_xpub_publish_drop)
        k.publish = weida_zmq_xpub_publish_publish
        k.subscriberCount = weida_zmq_xpub_publish_subscriber_count
        k.anybodyWants = weida_zmq_xpub_publish_anybody_wants
        return k
    }()

    static let xpubRecv: Kind = {
        var k = Kind(name: "XPubRecv", drop: weida_zmq_xpub_recv_drop)
        k.fd = weida_zmq_xpub_recv_fd
        k.recv = weida_zmq_xpub_recv_recv
        k.recvForwarded = weida_zmq_xpub_recv_recv_forwarded
        k.subscribe = weida_zmq_xpub_recv_subscribe
        k.unsubscribe = weida_zmq_xpub_recv_unsubscribe
        k.refuse = weida_zmq_xpub_recv_refuse
        return k
    }()

    static let xsubSend: Kind = {
        var k = Kind(name: "XSubSend", drop: weida_zmq_xsub_send_drop)
        k.publish = weida_zmq_xsub_send_send
        k.subscribe = weida_zmq_xsub_send_subscribe
        k.unsubscribe = weida_zmq_xsub_send_unsubscribe
        k.subscriptions = weida_zmq_xsub_send_subscriptions
        return k
    }()

    static let xsubRecv: Kind = {
        var k = Kind(name: "XSubRecv", drop: weida_zmq_xsub_recv_drop)
        k.fd = weida_zmq_xsub_recv_fd
        k.recv = weida_zmq_xsub_recv_recv
        return k
    }()
}
