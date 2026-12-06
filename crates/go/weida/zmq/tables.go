package zmq

// #include "weida_zmq_go.h"
import "C"

import "unsafe"

// The C functions of every socket type and half, as the kind tables port.go
// calls through: the header repeats each function per type
// (weida_zmq_<type>_bind, weida_zmq_<type>_recv, ...), and each entry here is
// one of them with the handle's pointer converted to its C type. A function
// a type does not have is nil. Each out-value is read in a statement after
// the call that writes it (internal/README.md, "Calling C").

var reqSocketKind = &kind{
	name: "ReqSocket",
	zmq:  "REQ",
	drop: func(p unsafe.Pointer) { C.weida_zmq_req_socket_drop((*C.weida_zmq_req_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_req_socket
		rc := C.go_zmq_req_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_req_socket_bind_op
		rc := C.go_zmq_req_socket_bind((*C.weida_zmq_req_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), reqSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_connect((*C.weida_zmq_req_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_unbind((*C.weida_zmq_req_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_disconnect((*C.weida_zmq_req_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_last_endpoint((*C.weida_zmq_req_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_peer_count((*C.weida_zmq_req_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_connections((*C.weida_zmq_req_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int { return C.weida_zmq_req_socket_socket_type((*C.weida_zmq_req_socket)(p)) },
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_monitor((*C.weida_zmq_req_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_close((*C.weida_zmq_req_socket)(p), e)
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_fd((*C.weida_zmq_req_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_recv((*C.weida_zmq_req_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_req_socket_send_op
		rc := C.go_zmq_req_socket_send((*C.weida_zmq_req_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), reqSocketSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_try_send((*C.weida_zmq_req_socket)(p), m, e)
	},
}

var repSocketKind = &kind{
	name: "RepSocket",
	zmq:  "REP",
	drop: func(p unsafe.Pointer) { C.weida_zmq_rep_socket_drop((*C.weida_zmq_rep_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_rep_socket
		rc := C.go_zmq_rep_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_rep_socket_bind_op
		rc := C.go_zmq_rep_socket_bind((*C.weida_zmq_rep_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), repSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_connect((*C.weida_zmq_rep_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_unbind((*C.weida_zmq_rep_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_disconnect((*C.weida_zmq_rep_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_last_endpoint((*C.weida_zmq_rep_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_peer_count((*C.weida_zmq_rep_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_connections((*C.weida_zmq_rep_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int { return C.weida_zmq_rep_socket_socket_type((*C.weida_zmq_rep_socket)(p)) },
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_monitor((*C.weida_zmq_rep_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_close((*C.weida_zmq_rep_socket)(p), e)
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_fd((*C.weida_zmq_rep_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_recv((*C.weida_zmq_rep_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_rep_socket_send_op
		rc := C.go_zmq_rep_socket_send((*C.weida_zmq_rep_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), repSocketSendOp}, rc
	},
}

var dealerSocketKind = &kind{
	name: "DealerSocket",
	zmq:  "DEALER",
	drop: func(p unsafe.Pointer) { C.weida_zmq_dealer_socket_drop((*C.weida_zmq_dealer_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_dealer_socket
		rc := C.go_zmq_dealer_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_dealer_socket_bind_op
		rc := C.go_zmq_dealer_socket_bind((*C.weida_zmq_dealer_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), dealerSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_connect((*C.weida_zmq_dealer_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_unbind((*C.weida_zmq_dealer_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_disconnect((*C.weida_zmq_dealer_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_last_endpoint((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_peer_count((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_connections((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_dealer_socket_socket_type((*C.weida_zmq_dealer_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_monitor((*C.weida_zmq_dealer_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_close((*C.weida_zmq_dealer_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_as_device((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	split: func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int) {
		var first *C.weida_zmq_dealer_send
		var second *C.weida_zmq_dealer_recv
		rc := C.go_zmq_dealer_socket_split((*C.weida_zmq_dealer_socket)(p), &first, &second, e)
		return unsafe.Pointer(first), unsafe.Pointer(second), rc
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_fd((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_recv((*C.weida_zmq_dealer_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_dealer_socket_send_op
		rc := C.go_zmq_dealer_socket_send((*C.weida_zmq_dealer_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), dealerSocketSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_try_send((*C.weida_zmq_dealer_socket)(p), m, e)
	},
}

var routerSocketKind = &kind{
	name: "RouterSocket",
	zmq:  "ROUTER",
	drop: func(p unsafe.Pointer) { C.weida_zmq_router_socket_drop((*C.weida_zmq_router_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_router_socket
		rc := C.go_zmq_router_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_router_socket_bind_op
		rc := C.go_zmq_router_socket_bind((*C.weida_zmq_router_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), routerSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_connect((*C.weida_zmq_router_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_unbind((*C.weida_zmq_router_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_disconnect((*C.weida_zmq_router_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_last_endpoint((*C.weida_zmq_router_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_peer_count((*C.weida_zmq_router_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_connections((*C.weida_zmq_router_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_router_socket_socket_type((*C.weida_zmq_router_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_monitor((*C.weida_zmq_router_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_close((*C.weida_zmq_router_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_as_device((*C.weida_zmq_router_socket)(p), out, e)
	},
	split: func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int) {
		var first *C.weida_zmq_router_send
		var second *C.weida_zmq_router_recv
		rc := C.go_zmq_router_socket_split((*C.weida_zmq_router_socket)(p), &first, &second, e)
		return unsafe.Pointer(first), unsafe.Pointer(second), rc
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_fd((*C.weida_zmq_router_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_recv((*C.weida_zmq_router_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_router_socket_send_op
		rc := C.go_zmq_router_socket_send((*C.weida_zmq_router_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), routerSocketSendOp}, rc
	},
	trySendReport: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_try_send((*C.weida_zmq_router_socket)(p), m, out, e)
	},
	routingKeys: func(p unsafe.Pointer, out **C.weida_zmq_routing_keys, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_peers((*C.weida_zmq_router_socket)(p), out, e)
	},
}

var pubSocketKind = &kind{
	name: "PubSocket",
	zmq:  "PUB",
	drop: func(p unsafe.Pointer) { C.weida_zmq_pub_socket_drop((*C.weida_zmq_pub_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_pub_socket
		rc := C.go_zmq_pub_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_pub_socket_bind_op
		rc := C.go_zmq_pub_socket_bind((*C.weida_zmq_pub_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), pubSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_connect((*C.weida_zmq_pub_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_unbind((*C.weida_zmq_pub_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_disconnect((*C.weida_zmq_pub_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_last_endpoint((*C.weida_zmq_pub_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_peer_count((*C.weida_zmq_pub_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_connections((*C.weida_zmq_pub_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int { return C.weida_zmq_pub_socket_socket_type((*C.weida_zmq_pub_socket)(p)) },
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_monitor((*C.weida_zmq_pub_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_close((*C.weida_zmq_pub_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_as_device((*C.weida_zmq_pub_socket)(p), out, e)
	},
	publish: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_publish((*C.weida_zmq_pub_socket)(p), m, out, e)
	},
	subscriberCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_subscriber_count((*C.weida_zmq_pub_socket)(p), out, e)
	},
	anybodyWants: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_anybody_wants((*C.weida_zmq_pub_socket)(p), data, n, out, e)
	},
}

var subSocketKind = &kind{
	name: "SubSocket",
	zmq:  "SUB",
	drop: func(p unsafe.Pointer) { C.weida_zmq_sub_socket_drop((*C.weida_zmq_sub_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_sub_socket
		rc := C.go_zmq_sub_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_sub_socket_bind_op
		rc := C.go_zmq_sub_socket_bind((*C.weida_zmq_sub_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), subSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_connect((*C.weida_zmq_sub_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_unbind((*C.weida_zmq_sub_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_disconnect((*C.weida_zmq_sub_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_last_endpoint((*C.weida_zmq_sub_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_peer_count((*C.weida_zmq_sub_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_connections((*C.weida_zmq_sub_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int { return C.weida_zmq_sub_socket_socket_type((*C.weida_zmq_sub_socket)(p)) },
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_monitor((*C.weida_zmq_sub_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_close((*C.weida_zmq_sub_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_as_device((*C.weida_zmq_sub_socket)(p), out, e)
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_fd((*C.weida_zmq_sub_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_recv((*C.weida_zmq_sub_socket)(p), out, e)
	},
	subscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_subscribe((*C.weida_zmq_sub_socket)(p), data, n, e)
	},
	unsubscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_unsubscribe((*C.weida_zmq_sub_socket)(p), data, n, e)
	},
	subscriptions: func(p unsafe.Pointer, out **C.weida_zmq_byte_list, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_subscriptions((*C.weida_zmq_sub_socket)(p), out, e)
	},
}

var xpubSocketKind = &kind{
	name: "XPubSocket",
	zmq:  "XPUB",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xpub_socket_drop((*C.weida_zmq_xpub_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_xpub_socket
		rc := C.go_zmq_xpub_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_xpub_socket_bind_op
		rc := C.go_zmq_xpub_socket_bind((*C.weida_zmq_xpub_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), xpubSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_connect((*C.weida_zmq_xpub_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_unbind((*C.weida_zmq_xpub_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_disconnect((*C.weida_zmq_xpub_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_last_endpoint((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_peer_count((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_connections((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_xpub_socket_socket_type((*C.weida_zmq_xpub_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_monitor((*C.weida_zmq_xpub_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_close((*C.weida_zmq_xpub_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_as_device((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	split: func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int) {
		var first *C.weida_zmq_xpub_publish
		var second *C.weida_zmq_xpub_recv
		rc := C.go_zmq_xpub_socket_split((*C.weida_zmq_xpub_socket)(p), &first, &second, e)
		return unsafe.Pointer(first), unsafe.Pointer(second), rc
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_fd((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_recv((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	recvForwarded: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_recv_forwarded((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	refuse: func(p unsafe.Pointer, reason *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_refuse((*C.weida_zmq_xpub_socket)(p), reason, e)
	},
	publish: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_publish((*C.weida_zmq_xpub_socket)(p), m, out, e)
	},
	subscriberCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_subscriber_count((*C.weida_zmq_xpub_socket)(p), out, e)
	},
	anybodyWants: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_anybody_wants((*C.weida_zmq_xpub_socket)(p), data, n, out, e)
	},
	subscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_subscribe((*C.weida_zmq_xpub_socket)(p), data, n, e)
	},
	unsubscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_unsubscribe((*C.weida_zmq_xpub_socket)(p), data, n, e)
	},
}

var xsubSocketKind = &kind{
	name: "XSubSocket",
	zmq:  "XSUB",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xsub_socket_drop((*C.weida_zmq_xsub_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_xsub_socket
		rc := C.go_zmq_xsub_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_xsub_socket_bind_op
		rc := C.go_zmq_xsub_socket_bind((*C.weida_zmq_xsub_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), xsubSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_connect((*C.weida_zmq_xsub_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_unbind((*C.weida_zmq_xsub_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_disconnect((*C.weida_zmq_xsub_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_last_endpoint((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_peer_count((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_connections((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_xsub_socket_socket_type((*C.weida_zmq_xsub_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_monitor((*C.weida_zmq_xsub_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_close((*C.weida_zmq_xsub_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_as_device((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	split: func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int) {
		var first *C.weida_zmq_xsub_send
		var second *C.weida_zmq_xsub_recv
		rc := C.go_zmq_xsub_socket_split((*C.weida_zmq_xsub_socket)(p), &first, &second, e)
		return unsafe.Pointer(first), unsafe.Pointer(second), rc
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_fd((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_recv((*C.weida_zmq_xsub_socket)(p), out, e)
	},
	publish: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_send((*C.weida_zmq_xsub_socket)(p), m, out, e)
	},
	subscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_subscribe((*C.weida_zmq_xsub_socket)(p), data, n, e)
	},
	unsubscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_unsubscribe((*C.weida_zmq_xsub_socket)(p), data, n, e)
	},
	subscriptions: func(p unsafe.Pointer, out **C.weida_zmq_byte_list, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_subscriptions((*C.weida_zmq_xsub_socket)(p), out, e)
	},
}

var pushSocketKind = &kind{
	name: "PushSocket",
	zmq:  "PUSH",
	drop: func(p unsafe.Pointer) { C.weida_zmq_push_socket_drop((*C.weida_zmq_push_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_push_socket
		rc := C.go_zmq_push_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_push_socket_bind_op
		rc := C.go_zmq_push_socket_bind((*C.weida_zmq_push_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), pushSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_connect((*C.weida_zmq_push_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_unbind((*C.weida_zmq_push_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_disconnect((*C.weida_zmq_push_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_last_endpoint((*C.weida_zmq_push_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_peer_count((*C.weida_zmq_push_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_connections((*C.weida_zmq_push_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_push_socket_socket_type((*C.weida_zmq_push_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_monitor((*C.weida_zmq_push_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_close((*C.weida_zmq_push_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_as_device((*C.weida_zmq_push_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_push_socket_send_op
		rc := C.go_zmq_push_socket_send((*C.weida_zmq_push_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), pushSocketSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_try_send((*C.weida_zmq_push_socket)(p), m, e)
	},
}

var pullSocketKind = &kind{
	name: "PullSocket",
	zmq:  "PULL",
	drop: func(p unsafe.Pointer) { C.weida_zmq_pull_socket_drop((*C.weida_zmq_pull_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_pull_socket
		rc := C.go_zmq_pull_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_pull_socket_bind_op
		rc := C.go_zmq_pull_socket_bind((*C.weida_zmq_pull_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), pullSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_connect((*C.weida_zmq_pull_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_unbind((*C.weida_zmq_pull_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_disconnect((*C.weida_zmq_pull_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_last_endpoint((*C.weida_zmq_pull_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_peer_count((*C.weida_zmq_pull_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_connections((*C.weida_zmq_pull_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_pull_socket_socket_type((*C.weida_zmq_pull_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_monitor((*C.weida_zmq_pull_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_close((*C.weida_zmq_pull_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_as_device((*C.weida_zmq_pull_socket)(p), out, e)
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_fd((*C.weida_zmq_pull_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_recv((*C.weida_zmq_pull_socket)(p), out, e)
	},
}

var pairSocketKind = &kind{
	name: "PairSocket",
	zmq:  "PAIR",
	drop: func(p unsafe.Pointer) { C.weida_zmq_pair_socket_drop((*C.weida_zmq_pair_socket)(p)) },
	newSocket: func(c *C.weida_zmq_context, o *C.weida_zmq_socket_options, e *C.weida_go_error) (unsafe.Pointer, C.int) {
		var out *C.weida_zmq_pair_socket
		rc := C.go_zmq_pair_socket_new(c, o, &out, e)
		return unsafe.Pointer(out), rc
	},
	bind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_pair_socket_bind_op
		rc := C.go_zmq_pair_socket_bind((*C.weida_zmq_pair_socket)(p), endpoint, &out, e)
		return op{unsafe.Pointer(out), pairSocketBindOp}, rc
	},
	connect: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_connect((*C.weida_zmq_pair_socket)(p), endpoint, e)
	},
	unbind: func(p unsafe.Pointer, endpoint *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_unbind((*C.weida_zmq_pair_socket)(p), endpoint, e)
	},
	disconnect: func(p unsafe.Pointer, endpoint *C.char, out *C.weida_zmq_discarded, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_disconnect((*C.weida_zmq_pair_socket)(p), endpoint, out, e)
	},
	lastEndpoint: func(p unsafe.Pointer, out **C.weida_zmq_endpoint, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_last_endpoint((*C.weida_zmq_pair_socket)(p), out, e)
	},
	peerCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_peer_count((*C.weida_zmq_pair_socket)(p), out, e)
	},
	connections: func(p unsafe.Pointer, out **C.weida_zmq_peers, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_connections((*C.weida_zmq_pair_socket)(p), out, e)
	},
	socketType: func(p unsafe.Pointer) C.int {
		return C.weida_zmq_pair_socket_socket_type((*C.weida_zmq_pair_socket)(p))
	},
	monitor: func(p unsafe.Pointer, events C.uint16_t, out **C.weida_zmq_monitor, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_monitor((*C.weida_zmq_pair_socket)(p), events, out, e)
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_close((*C.weida_zmq_pair_socket)(p), e)
	},
	asDevice: func(p unsafe.Pointer, out **C.weida_zmq_device, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_as_device((*C.weida_zmq_pair_socket)(p), out, e)
	},
	split: func(p unsafe.Pointer, e *C.weida_go_error) (unsafe.Pointer, unsafe.Pointer, C.int) {
		var first *C.weida_zmq_pair_send
		var second *C.weida_zmq_pair_recv
		rc := C.go_zmq_pair_socket_split((*C.weida_zmq_pair_socket)(p), &first, &second, e)
		return unsafe.Pointer(first), unsafe.Pointer(second), rc
	},
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_fd((*C.weida_zmq_pair_socket)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_recv((*C.weida_zmq_pair_socket)(p), out, e)
	},
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_pair_socket_send_op
		rc := C.go_zmq_pair_socket_send((*C.weida_zmq_pair_socket)(p), m, &out, e)
		return op{unsafe.Pointer(out), pairSocketSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_try_send((*C.weida_zmq_pair_socket)(p), m, e)
	},
}

var dealerSendKind = &kind{
	name: "DealerSend",
	drop: func(p unsafe.Pointer) { C.weida_zmq_dealer_send_drop((*C.weida_zmq_dealer_send)(p)) },
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_dealer_send_send_op
		rc := C.go_zmq_dealer_send_send((*C.weida_zmq_dealer_send)(p), m, &out, e)
		return op{unsafe.Pointer(out), dealerSendSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_send_try_send((*C.weida_zmq_dealer_send)(p), m, e)
	},
}

var dealerRecvKind = &kind{
	name: "DealerRecv",
	drop: func(p unsafe.Pointer) { C.weida_zmq_dealer_recv_drop((*C.weida_zmq_dealer_recv)(p)) },
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_recv_fd((*C.weida_zmq_dealer_recv)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_recv_recv((*C.weida_zmq_dealer_recv)(p), out, e)
	},
}

var routerSendKind = &kind{
	name: "RouterSend",
	drop: func(p unsafe.Pointer) { C.weida_zmq_router_send_drop((*C.weida_zmq_router_send)(p)) },
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_router_send_send_op
		rc := C.go_zmq_router_send_send((*C.weida_zmq_router_send)(p), m, &out, e)
		return op{unsafe.Pointer(out), routerSendSendOp}, rc
	},
	trySendReport: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_router_send_try_send((*C.weida_zmq_router_send)(p), m, out, e)
	},
	routingKeys: func(p unsafe.Pointer, out **C.weida_zmq_routing_keys, e *C.weida_go_error) C.int {
		return C.go_zmq_router_send_peers((*C.weida_zmq_router_send)(p), out, e)
	},
}

var routerRecvKind = &kind{
	name: "RouterRecv",
	drop: func(p unsafe.Pointer) { C.weida_zmq_router_recv_drop((*C.weida_zmq_router_recv)(p)) },
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_recv_fd((*C.weida_zmq_router_recv)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_router_recv_recv((*C.weida_zmq_router_recv)(p), out, e)
	},
	routingKeys: func(p unsafe.Pointer, out **C.weida_zmq_routing_keys, e *C.weida_go_error) C.int {
		return C.go_zmq_router_recv_peers((*C.weida_zmq_router_recv)(p), out, e)
	},
}

var pairSendKind = &kind{
	name: "PairSend",
	drop: func(p unsafe.Pointer) { C.weida_zmq_pair_send_drop((*C.weida_zmq_pair_send)(p)) },
	send: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) (op, C.int) {
		var out *C.weida_zmq_pair_send_send_op
		rc := C.go_zmq_pair_send_send((*C.weida_zmq_pair_send)(p), m, &out, e)
		return op{unsafe.Pointer(out), pairSendSendOp}, rc
	},
	trySend: func(p unsafe.Pointer, m *C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_send_try_send((*C.weida_zmq_pair_send)(p), m, e)
	},
}

var pairRecvKind = &kind{
	name: "PairRecv",
	drop: func(p unsafe.Pointer) { C.weida_zmq_pair_recv_drop((*C.weida_zmq_pair_recv)(p)) },
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_recv_fd((*C.weida_zmq_pair_recv)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_recv_recv((*C.weida_zmq_pair_recv)(p), out, e)
	},
}

var xpubPublishKind = &kind{
	name: "XPubPublish",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xpub_publish_drop((*C.weida_zmq_xpub_publish)(p)) },
	publish: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_publish_publish((*C.weida_zmq_xpub_publish)(p), m, out, e)
	},
	subscriberCount: func(p unsafe.Pointer, out *C.uint64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_publish_subscriber_count((*C.weida_zmq_xpub_publish)(p), out, e)
	},
	anybodyWants: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_publish_anybody_wants((*C.weida_zmq_xpub_publish)(p), data, n, out, e)
	},
}

var xpubRecvKind = &kind{
	name: "XPubRecv",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xpub_recv_drop((*C.weida_zmq_xpub_recv)(p)) },
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_fd((*C.weida_zmq_xpub_recv)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_recv((*C.weida_zmq_xpub_recv)(p), out, e)
	},
	recvForwarded: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_recv_forwarded((*C.weida_zmq_xpub_recv)(p), out, e)
	},
	refuse: func(p unsafe.Pointer, reason *C.char, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_refuse((*C.weida_zmq_xpub_recv)(p), reason, e)
	},
	subscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_subscribe((*C.weida_zmq_xpub_recv)(p), data, n, e)
	},
	unsubscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_recv_unsubscribe((*C.weida_zmq_xpub_recv)(p), data, n, e)
	},
}

var xsubSendKind = &kind{
	name: "XSubSend",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xsub_send_drop((*C.weida_zmq_xsub_send)(p)) },
	publish: func(p unsafe.Pointer, m *C.weida_zmq_message, out *C.weida_zmq_published, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_send_send((*C.weida_zmq_xsub_send)(p), m, out, e)
	},
	subscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_send_subscribe((*C.weida_zmq_xsub_send)(p), data, n, e)
	},
	unsubscribe: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_send_unsubscribe((*C.weida_zmq_xsub_send)(p), data, n, e)
	},
	subscriptions: func(p unsafe.Pointer, out **C.weida_zmq_byte_list, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_send_subscriptions((*C.weida_zmq_xsub_send)(p), out, e)
	},
}

var xsubRecvKind = &kind{
	name: "XSubRecv",
	drop: func(p unsafe.Pointer) { C.weida_zmq_xsub_recv_drop((*C.weida_zmq_xsub_recv)(p)) },
	fd: func(p unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_recv_fd((*C.weida_zmq_xsub_recv)(p), out, e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_zmq_message, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_recv_recv((*C.weida_zmq_xsub_recv)(p), out, e)
	},
}

var reqSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_bind_op_fd((*C.weida_zmq_req_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_bind_op_wait((*C.weida_zmq_req_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_req_socket_bind_op_drop((*C.weida_zmq_req_socket_bind_op)(o)) },
}

var reqSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_send_op_fd((*C.weida_zmq_req_socket_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_send_op_wait((*C.weida_zmq_req_socket_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_req_socket_send_op_drop((*C.weida_zmq_req_socket_send_op)(o)) },
}

var repSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_bind_op_fd((*C.weida_zmq_rep_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_bind_op_wait((*C.weida_zmq_rep_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_rep_socket_bind_op_drop((*C.weida_zmq_rep_socket_bind_op)(o)) },
}

var repSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_send_op_fd((*C.weida_zmq_rep_socket_send_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_send_op_wait((*C.weida_zmq_rep_socket_send_op)(o), (*C.int)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_rep_socket_send_op_drop((*C.weida_zmq_rep_socket_send_op)(o)) },
}

var dealerSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_bind_op_fd((*C.weida_zmq_dealer_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_bind_op_wait((*C.weida_zmq_dealer_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) {
		C.weida_zmq_dealer_socket_bind_op_drop((*C.weida_zmq_dealer_socket_bind_op)(o))
	},
}

var dealerSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_send_op_fd((*C.weida_zmq_dealer_socket_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_socket_send_op_wait((*C.weida_zmq_dealer_socket_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) {
		C.weida_zmq_dealer_socket_send_op_drop((*C.weida_zmq_dealer_socket_send_op)(o))
	},
}

var routerSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_bind_op_fd((*C.weida_zmq_router_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_bind_op_wait((*C.weida_zmq_router_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) {
		C.weida_zmq_router_socket_bind_op_drop((*C.weida_zmq_router_socket_bind_op)(o))
	},
}

var routerSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_send_op_fd((*C.weida_zmq_router_socket_send_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_router_socket_send_op_wait((*C.weida_zmq_router_socket_send_op)(o), (*C.int)(out), e)
	},
	drop: func(o unsafe.Pointer) {
		C.weida_zmq_router_socket_send_op_drop((*C.weida_zmq_router_socket_send_op)(o))
	},
}

var pubSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_bind_op_fd((*C.weida_zmq_pub_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pub_socket_bind_op_wait((*C.weida_zmq_pub_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_pub_socket_bind_op_drop((*C.weida_zmq_pub_socket_bind_op)(o)) },
}

var subSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_bind_op_fd((*C.weida_zmq_sub_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_sub_socket_bind_op_wait((*C.weida_zmq_sub_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_sub_socket_bind_op_drop((*C.weida_zmq_sub_socket_bind_op)(o)) },
}

var xpubSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_bind_op_fd((*C.weida_zmq_xpub_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_xpub_socket_bind_op_wait((*C.weida_zmq_xpub_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_xpub_socket_bind_op_drop((*C.weida_zmq_xpub_socket_bind_op)(o)) },
}

var xsubSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_bind_op_fd((*C.weida_zmq_xsub_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_xsub_socket_bind_op_wait((*C.weida_zmq_xsub_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_xsub_socket_bind_op_drop((*C.weida_zmq_xsub_socket_bind_op)(o)) },
}

var pushSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_bind_op_fd((*C.weida_zmq_push_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_bind_op_wait((*C.weida_zmq_push_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_push_socket_bind_op_drop((*C.weida_zmq_push_socket_bind_op)(o)) },
}

var pushSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_send_op_fd((*C.weida_zmq_push_socket_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_push_socket_send_op_wait((*C.weida_zmq_push_socket_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_push_socket_send_op_drop((*C.weida_zmq_push_socket_send_op)(o)) },
}

var pullSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_bind_op_fd((*C.weida_zmq_pull_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pull_socket_bind_op_wait((*C.weida_zmq_pull_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_pull_socket_bind_op_drop((*C.weida_zmq_pull_socket_bind_op)(o)) },
}

var pairSocketBindOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_bind_op_fd((*C.weida_zmq_pair_socket_bind_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_bind_op_wait((*C.weida_zmq_pair_socket_bind_op)(o), (**C.weida_zmq_endpoint)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_pair_socket_bind_op_drop((*C.weida_zmq_pair_socket_bind_op)(o)) },
}

var pairSocketSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_send_op_fd((*C.weida_zmq_pair_socket_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_send_op_wait((*C.weida_zmq_pair_socket_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_pair_socket_send_op_drop((*C.weida_zmq_pair_socket_send_op)(o)) },
}

var dealerSendSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_send_send_op_fd((*C.weida_zmq_dealer_send_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_dealer_send_send_op_wait((*C.weida_zmq_dealer_send_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_dealer_send_send_op_drop((*C.weida_zmq_dealer_send_send_op)(o)) },
}

var routerSendSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_router_send_send_op_fd((*C.weida_zmq_router_send_send_op)(o), out, e)
	},
	wait: func(o, out unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_router_send_send_op_wait((*C.weida_zmq_router_send_send_op)(o), (*C.int)(out), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_router_send_send_op_drop((*C.weida_zmq_router_send_send_op)(o)) },
}

var pairSendSendOp = &opKind{
	fd: func(o unsafe.Pointer, out *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_send_send_op_fd((*C.weida_zmq_pair_send_send_op)(o), out, e)
	},
	wait: func(o, _ unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_send_send_op_wait((*C.weida_zmq_pair_send_send_op)(o), e)
	},
	drop: func(o unsafe.Pointer) { C.weida_zmq_pair_send_send_op_drop((*C.weida_zmq_pair_send_send_op)(o)) },
}
