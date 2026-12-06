package nng

// The tables of socketKind and ctxKind: one per socket type and context
// type, each function a one-line call of the type's go_ wrapper (or, for a
// getter and a drop, of the function itself). A type's table has the
// functions its protocol has, nil for the others; the Go types' method
// sets are the direction table, so nothing calls a nil one.

// #include "weida_nng_go.h"
import "C"

import "unsafe"

var reqKind = &socketKind{
	name: "ReqSocket", protocol: ProtocolReq,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_new(c, o, (**C.weida_nng_req_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_req_socket_drop((*C.weida_nng_req_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_dial_with((*C.weida_nng_req_socket)(p), url, o, (**C.weida_nng_req_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_dial_op_fd((*C.weida_nng_req_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_dial_op_wait((*C.weida_nng_req_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_req_socket_dial_op_drop((*C.weida_nng_req_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_listen_with((*C.weida_nng_req_socket)(p), url, o, (**C.weida_nng_req_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_listen_op_fd((*C.weida_nng_req_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_listen_op_wait((*C.weida_nng_req_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_req_socket_listen_op_drop((*C.weida_nng_req_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_dial_nonblocking((*C.weida_nng_req_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_notify((*C.weida_nng_req_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_req_socket_pipe_count((*C.weida_nng_req_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_pipe_infos((*C.weida_nng_req_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_req_socket_protocol((*C.weida_nng_req_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_close((*C.weida_nng_req_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_recv((*C.weida_nng_req_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_recv_fd((*C.weida_nng_req_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_send((*C.weida_nng_req_socket)(p), data, n, (**C.weida_nng_req_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_send_op_fd((*C.weida_nng_req_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_send_op_wait((*C.weida_nng_req_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) { C.weida_nng_req_socket_send_op_drop((*C.weida_nng_req_socket_send_op)(op)) },
	context: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_context((*C.weida_nng_req_socket)(p), (**C.weida_nng_req_ctx)(unsafe.Pointer(out)), e)
	},
	implicitContext: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_socket_implicit_context((*C.weida_nng_req_socket)(p), (**C.weida_nng_req_ctx)(unsafe.Pointer(out)), e)
	},
	ctx: reqCtxKind,
}

var repKind = &socketKind{
	name: "RepSocket", protocol: ProtocolRep,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_new(c, o, (**C.weida_nng_rep_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_rep_socket_drop((*C.weida_nng_rep_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_dial_with((*C.weida_nng_rep_socket)(p), url, o, (**C.weida_nng_rep_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_dial_op_fd((*C.weida_nng_rep_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_dial_op_wait((*C.weida_nng_rep_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_rep_socket_dial_op_drop((*C.weida_nng_rep_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_listen_with((*C.weida_nng_rep_socket)(p), url, o, (**C.weida_nng_rep_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_listen_op_fd((*C.weida_nng_rep_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_listen_op_wait((*C.weida_nng_rep_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_rep_socket_listen_op_drop((*C.weida_nng_rep_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_dial_nonblocking((*C.weida_nng_rep_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_notify((*C.weida_nng_rep_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_rep_socket_pipe_count((*C.weida_nng_rep_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_pipe_infos((*C.weida_nng_rep_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_rep_socket_protocol((*C.weida_nng_rep_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_close((*C.weida_nng_rep_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_recv((*C.weida_nng_rep_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_recv_fd((*C.weida_nng_rep_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_send((*C.weida_nng_rep_socket)(p), data, n, (**C.weida_nng_rep_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_send_op_fd((*C.weida_nng_rep_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_send_op_wait((*C.weida_nng_rep_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) { C.weida_nng_rep_socket_send_op_drop((*C.weida_nng_rep_socket_send_op)(op)) },
	context: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_context((*C.weida_nng_rep_socket)(p), (**C.weida_nng_rep_ctx)(unsafe.Pointer(out)), e)
	},
	implicitContext: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_socket_implicit_context((*C.weida_nng_rep_socket)(p), (**C.weida_nng_rep_ctx)(unsafe.Pointer(out)), e)
	},
	ctx: repCtxKind,
}

var pushKind = &socketKind{
	name: "PushSocket", protocol: ProtocolPush,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_new(c, o, (**C.weida_nng_push_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_push_socket_drop((*C.weida_nng_push_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_dial_with((*C.weida_nng_push_socket)(p), url, o, (**C.weida_nng_push_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_dial_op_fd((*C.weida_nng_push_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_dial_op_wait((*C.weida_nng_push_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_push_socket_dial_op_drop((*C.weida_nng_push_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_listen_with((*C.weida_nng_push_socket)(p), url, o, (**C.weida_nng_push_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_listen_op_fd((*C.weida_nng_push_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_listen_op_wait((*C.weida_nng_push_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_push_socket_listen_op_drop((*C.weida_nng_push_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_dial_nonblocking((*C.weida_nng_push_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_notify((*C.weida_nng_push_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_push_socket_pipe_count((*C.weida_nng_push_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_pipe_infos((*C.weida_nng_push_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_push_socket_protocol((*C.weida_nng_push_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_close((*C.weida_nng_push_socket)(p), e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_send((*C.weida_nng_push_socket)(p), data, n, (**C.weida_nng_push_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_send_op_fd((*C.weida_nng_push_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_send_op_wait((*C.weida_nng_push_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) { C.weida_nng_push_socket_send_op_drop((*C.weida_nng_push_socket_send_op)(op)) },
	trySend: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_push_socket_try_send((*C.weida_nng_push_socket)(p), data, n, e)
	},
}

var pullKind = &socketKind{
	name: "PullSocket", protocol: ProtocolPull,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_new(c, o, (**C.weida_nng_pull_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_pull_socket_drop((*C.weida_nng_pull_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_dial_with((*C.weida_nng_pull_socket)(p), url, o, (**C.weida_nng_pull_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_dial_op_fd((*C.weida_nng_pull_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_dial_op_wait((*C.weida_nng_pull_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_pull_socket_dial_op_drop((*C.weida_nng_pull_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_listen_with((*C.weida_nng_pull_socket)(p), url, o, (**C.weida_nng_pull_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_listen_op_fd((*C.weida_nng_pull_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_listen_op_wait((*C.weida_nng_pull_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_pull_socket_listen_op_drop((*C.weida_nng_pull_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_dial_nonblocking((*C.weida_nng_pull_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_notify((*C.weida_nng_pull_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_pull_socket_pipe_count((*C.weida_nng_pull_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_pipe_infos((*C.weida_nng_pull_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_pull_socket_protocol((*C.weida_nng_pull_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_close((*C.weida_nng_pull_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_recv((*C.weida_nng_pull_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pull_socket_recv_fd((*C.weida_nng_pull_socket)(p), fd, e)
	},
}

var pubKind = &socketKind{
	name: "PubSocket", protocol: ProtocolPub,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_new(c, o, (**C.weida_nng_pub_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_pub_socket_drop((*C.weida_nng_pub_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_dial_with((*C.weida_nng_pub_socket)(p), url, o, (**C.weida_nng_pub_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_dial_op_fd((*C.weida_nng_pub_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_dial_op_wait((*C.weida_nng_pub_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_pub_socket_dial_op_drop((*C.weida_nng_pub_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_listen_with((*C.weida_nng_pub_socket)(p), url, o, (**C.weida_nng_pub_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_listen_op_fd((*C.weida_nng_pub_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_listen_op_wait((*C.weida_nng_pub_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_pub_socket_listen_op_drop((*C.weida_nng_pub_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_dial_nonblocking((*C.weida_nng_pub_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_notify((*C.weida_nng_pub_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_pub_socket_pipe_count((*C.weida_nng_pub_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_pipe_infos((*C.weida_nng_pub_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_pub_socket_protocol((*C.weida_nng_pub_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_close((*C.weida_nng_pub_socket)(p), e)
	},
	broadcast: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, queued, dropped *C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_pub_socket_send((*C.weida_nng_pub_socket)(p), data, n, queued, dropped, e)
	},
}

var subKind = &socketKind{
	name: "SubSocket", protocol: ProtocolSub,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_new(c, o, (**C.weida_nng_sub_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_sub_socket_drop((*C.weida_nng_sub_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_dial_with((*C.weida_nng_sub_socket)(p), url, o, (**C.weida_nng_sub_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_dial_op_fd((*C.weida_nng_sub_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_dial_op_wait((*C.weida_nng_sub_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_sub_socket_dial_op_drop((*C.weida_nng_sub_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_listen_with((*C.weida_nng_sub_socket)(p), url, o, (**C.weida_nng_sub_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_listen_op_fd((*C.weida_nng_sub_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_listen_op_wait((*C.weida_nng_sub_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_sub_socket_listen_op_drop((*C.weida_nng_sub_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_dial_nonblocking((*C.weida_nng_sub_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_notify((*C.weida_nng_sub_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_sub_socket_pipe_count((*C.weida_nng_sub_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_pipe_infos((*C.weida_nng_sub_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_sub_socket_protocol((*C.weida_nng_sub_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_close((*C.weida_nng_sub_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_recv((*C.weida_nng_sub_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_recv_fd((*C.weida_nng_sub_socket)(p), fd, e)
	},
}

var pair0Kind = &socketKind{
	name: "Pair0Socket", protocol: ProtocolPair0,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_new(c, o, (**C.weida_nng_pair0_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_pair0_socket_drop((*C.weida_nng_pair0_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_dial_with((*C.weida_nng_pair0_socket)(p), url, o, (**C.weida_nng_pair0_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_dial_op_fd((*C.weida_nng_pair0_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_dial_op_wait((*C.weida_nng_pair0_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair0_socket_dial_op_drop((*C.weida_nng_pair0_socket_dial_op)(op))
	},
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_listen_with((*C.weida_nng_pair0_socket)(p), url, o, (**C.weida_nng_pair0_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_listen_op_fd((*C.weida_nng_pair0_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_listen_op_wait((*C.weida_nng_pair0_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair0_socket_listen_op_drop((*C.weida_nng_pair0_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_dial_nonblocking((*C.weida_nng_pair0_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_notify((*C.weida_nng_pair0_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_pair0_socket_pipe_count((*C.weida_nng_pair0_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_pipe_infos((*C.weida_nng_pair0_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_pair0_socket_protocol((*C.weida_nng_pair0_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_close((*C.weida_nng_pair0_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_recv((*C.weida_nng_pair0_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_recv_fd((*C.weida_nng_pair0_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_send((*C.weida_nng_pair0_socket)(p), data, n, (**C.weida_nng_pair0_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_send_op_fd((*C.weida_nng_pair0_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_send_op_wait((*C.weida_nng_pair0_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair0_socket_send_op_drop((*C.weida_nng_pair0_socket_send_op)(op))
	},
	trySend: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair0_socket_try_send((*C.weida_nng_pair0_socket)(p), data, n, e)
	},
}

var pair1Kind = &socketKind{
	name: "Pair1Socket", protocol: ProtocolPair1,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_new(c, o, (**C.weida_nng_pair1_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_pair1_socket_drop((*C.weida_nng_pair1_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_dial_with((*C.weida_nng_pair1_socket)(p), url, o, (**C.weida_nng_pair1_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_dial_op_fd((*C.weida_nng_pair1_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_dial_op_wait((*C.weida_nng_pair1_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair1_socket_dial_op_drop((*C.weida_nng_pair1_socket_dial_op)(op))
	},
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_listen_with((*C.weida_nng_pair1_socket)(p), url, o, (**C.weida_nng_pair1_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_listen_op_fd((*C.weida_nng_pair1_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_listen_op_wait((*C.weida_nng_pair1_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair1_socket_listen_op_drop((*C.weida_nng_pair1_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_dial_nonblocking((*C.weida_nng_pair1_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_notify((*C.weida_nng_pair1_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_pair1_socket_pipe_count((*C.weida_nng_pair1_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_pipe_infos((*C.weida_nng_pair1_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_pair1_socket_protocol((*C.weida_nng_pair1_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_close((*C.weida_nng_pair1_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_recv((*C.weida_nng_pair1_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_recv_fd((*C.weida_nng_pair1_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_send((*C.weida_nng_pair1_socket)(p), data, n, (**C.weida_nng_pair1_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_send_op_fd((*C.weida_nng_pair1_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_send_op_wait((*C.weida_nng_pair1_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_pair1_socket_send_op_drop((*C.weida_nng_pair1_socket_send_op)(op))
	},
	trySend: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_pair1_socket_try_send((*C.weida_nng_pair1_socket)(p), data, n, e)
	},
}

var surveyorKind = &socketKind{
	name: "SurveyorSocket", protocol: ProtocolSurveyor,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_new(c, o, (**C.weida_nng_surveyor_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_surveyor_socket_drop((*C.weida_nng_surveyor_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_dial_with((*C.weida_nng_surveyor_socket)(p), url, o, (**C.weida_nng_surveyor_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_dial_op_fd((*C.weida_nng_surveyor_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_dial_op_wait((*C.weida_nng_surveyor_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) {
		C.weida_nng_surveyor_socket_dial_op_drop((*C.weida_nng_surveyor_socket_dial_op)(op))
	},
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_listen_with((*C.weida_nng_surveyor_socket)(p), url, o, (**C.weida_nng_surveyor_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_listen_op_fd((*C.weida_nng_surveyor_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_listen_op_wait((*C.weida_nng_surveyor_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_surveyor_socket_listen_op_drop((*C.weida_nng_surveyor_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_dial_nonblocking((*C.weida_nng_surveyor_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_notify((*C.weida_nng_surveyor_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_surveyor_socket_pipe_count((*C.weida_nng_surveyor_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_pipe_infos((*C.weida_nng_surveyor_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int {
		return C.weida_nng_surveyor_socket_protocol((*C.weida_nng_surveyor_socket)(p))
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_close((*C.weida_nng_surveyor_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_recv((*C.weida_nng_surveyor_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_recv_fd((*C.weida_nng_surveyor_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_send((*C.weida_nng_surveyor_socket)(p), data, n, (**C.weida_nng_surveyor_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_send_op_fd((*C.weida_nng_surveyor_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_send_op_wait((*C.weida_nng_surveyor_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_surveyor_socket_send_op_drop((*C.weida_nng_surveyor_socket_send_op)(op))
	},
	context: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_context((*C.weida_nng_surveyor_socket)(p), (**C.weida_nng_surveyor_ctx)(unsafe.Pointer(out)), e)
	},
	implicitContext: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_socket_implicit_context((*C.weida_nng_surveyor_socket)(p), (**C.weida_nng_surveyor_ctx)(unsafe.Pointer(out)), e)
	},
	ctx: surveyorCtxKind,
}

var respondentKind = &socketKind{
	name: "RespondentSocket", protocol: ProtocolRespondent,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_new(c, o, (**C.weida_nng_respondent_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_respondent_socket_drop((*C.weida_nng_respondent_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_dial_with((*C.weida_nng_respondent_socket)(p), url, o, (**C.weida_nng_respondent_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_dial_op_fd((*C.weida_nng_respondent_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_dial_op_wait((*C.weida_nng_respondent_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) {
		C.weida_nng_respondent_socket_dial_op_drop((*C.weida_nng_respondent_socket_dial_op)(op))
	},
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_listen_with((*C.weida_nng_respondent_socket)(p), url, o, (**C.weida_nng_respondent_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_listen_op_fd((*C.weida_nng_respondent_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_listen_op_wait((*C.weida_nng_respondent_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_respondent_socket_listen_op_drop((*C.weida_nng_respondent_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_dial_nonblocking((*C.weida_nng_respondent_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_notify((*C.weida_nng_respondent_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_respondent_socket_pipe_count((*C.weida_nng_respondent_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_pipe_infos((*C.weida_nng_respondent_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int {
		return C.weida_nng_respondent_socket_protocol((*C.weida_nng_respondent_socket)(p))
	},
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_close((*C.weida_nng_respondent_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_recv((*C.weida_nng_respondent_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_recv_fd((*C.weida_nng_respondent_socket)(p), fd, e)
	},
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_send((*C.weida_nng_respondent_socket)(p), data, n, (**C.weida_nng_respondent_socket_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_send_op_fd((*C.weida_nng_respondent_socket_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_send_op_wait((*C.weida_nng_respondent_socket_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_respondent_socket_send_op_drop((*C.weida_nng_respondent_socket_send_op)(op))
	},
	context: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_context((*C.weida_nng_respondent_socket)(p), (**C.weida_nng_respondent_ctx)(unsafe.Pointer(out)), e)
	},
	implicitContext: func(p unsafe.Pointer, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_socket_implicit_context((*C.weida_nng_respondent_socket)(p), (**C.weida_nng_respondent_ctx)(unsafe.Pointer(out)), e)
	},
	ctx: respondentCtxKind,
}

var busKind = &socketKind{
	name: "BusSocket", protocol: ProtocolBus,
	open: func(c *C.weida_nng_context, o *C.weida_nng_socket_options, out *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_new(c, o, (**C.weida_nng_bus_socket)(unsafe.Pointer(out)), e)
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_bus_socket_drop((*C.weida_nng_bus_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_dial_with((*C.weida_nng_bus_socket)(p), url, o, (**C.weida_nng_bus_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_dial_op_fd((*C.weida_nng_bus_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_dial_op_wait((*C.weida_nng_bus_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_bus_socket_dial_op_drop((*C.weida_nng_bus_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_listen_with((*C.weida_nng_bus_socket)(p), url, o, (**C.weida_nng_bus_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_listen_op_fd((*C.weida_nng_bus_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_listen_op_wait((*C.weida_nng_bus_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_bus_socket_listen_op_drop((*C.weida_nng_bus_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_dial_nonblocking((*C.weida_nng_bus_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_notify((*C.weida_nng_bus_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_bus_socket_pipe_count((*C.weida_nng_bus_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_pipe_infos((*C.weida_nng_bus_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_bus_socket_protocol((*C.weida_nng_bus_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_close((*C.weida_nng_bus_socket)(p), e)
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_recv((*C.weida_nng_bus_socket)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_recv_fd((*C.weida_nng_bus_socket)(p), fd, e)
	},
	broadcast: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, queued, dropped *C.size_t, e *C.weida_go_error) C.int {
		return C.go_nng_bus_socket_send((*C.weida_nng_bus_socket)(p), data, n, queued, dropped, e)
	},
}

var rawKind = &socketKind{
	name: "RawSocket", protocol: 0,
	drop: func(p unsafe.Pointer) { C.weida_nng_raw_socket_drop((*C.weida_nng_raw_socket)(p)) },
	dial: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_dial_with((*C.weida_nng_raw_socket)(p), url, o, (**C.weida_nng_raw_socket_dial_op)(unsafe.Pointer(op)), e)
	},
	dialFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_dial_op_fd((*C.weida_nng_raw_socket_dial_op)(op), fd, e)
	},
	dialWait: func(op unsafe.Pointer, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_dial_op_wait((*C.weida_nng_raw_socket_dial_op)(op), out, e)
	},
	dialDrop: func(op unsafe.Pointer) { C.weida_nng_raw_socket_dial_op_drop((*C.weida_nng_raw_socket_dial_op)(op)) },
	listen: func(p unsafe.Pointer, url *C.char, o *C.weida_nng_endpoint_options, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_listen_with((*C.weida_nng_raw_socket)(p), url, o, (**C.weida_nng_raw_socket_listen_op)(unsafe.Pointer(op)), e)
	},
	listenFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_listen_op_fd((*C.weida_nng_raw_socket_listen_op)(op), fd, e)
	},
	listenWait: func(op unsafe.Pointer, out **C.weida_nng_listener, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_listen_op_wait((*C.weida_nng_raw_socket_listen_op)(op), out, e)
	},
	listenDrop: func(op unsafe.Pointer) {
		C.weida_nng_raw_socket_listen_op_drop((*C.weida_nng_raw_socket_listen_op)(op))
	},
	dialNonblocking: func(p unsafe.Pointer, url *C.char, out **C.weida_nng_dialer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_dial_nonblocking((*C.weida_nng_raw_socket)(p), url, out, e)
	},
	notify: func(p unsafe.Pointer, q *C.weida_nng_pipe_queue, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_notify((*C.weida_nng_raw_socket)(p), q, e)
	},
	pipeCount: func(p unsafe.Pointer) C.size_t {
		return C.weida_nng_raw_socket_pipe_count((*C.weida_nng_raw_socket)(p))
	},
	pipeInfos: func(p unsafe.Pointer, out **C.weida_nng_pipe_infos, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_pipe_infos((*C.weida_nng_raw_socket)(p), out, e)
	},
	protocolOf: func(p unsafe.Pointer) C.int { return C.weida_nng_raw_socket_protocol((*C.weida_nng_raw_socket)(p)) },
	close: func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_close((*C.weida_nng_raw_socket)(p), e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_raw_socket_recv_fd((*C.weida_nng_raw_socket)(p), fd, e)
	},
}

var reqCtxKind = &ctxKind{
	name: "ReqContext",
	id:   func(p unsafe.Pointer) C.uint64_t { return C.weida_nng_req_ctx_id((*C.weida_nng_req_ctx)(p)) },
	drop: func(p unsafe.Pointer) { C.weida_nng_req_ctx_drop((*C.weida_nng_req_ctx)(p)) },
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_ctx_send((*C.weida_nng_req_ctx)(p), data, n, (**C.weida_nng_req_ctx_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_ctx_send_op_fd((*C.weida_nng_req_ctx_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_req_ctx_send_op_wait((*C.weida_nng_req_ctx_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) { C.weida_nng_req_ctx_send_op_drop((*C.weida_nng_req_ctx_send_op)(op)) },
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_req_ctx_recv((*C.weida_nng_req_ctx)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_req_ctx_recv_fd((*C.weida_nng_req_ctx)(p), fd, e)
	},
}

var repCtxKind = &ctxKind{
	name: "ReplyContext",
	id:   func(p unsafe.Pointer) C.uint64_t { return C.weida_nng_rep_ctx_id((*C.weida_nng_rep_ctx)(p)) },
	drop: func(p unsafe.Pointer) { C.weida_nng_rep_ctx_drop((*C.weida_nng_rep_ctx)(p)) },
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_ctx_send((*C.weida_nng_rep_ctx)(p), data, n, (**C.weida_nng_rep_ctx_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_ctx_send_op_fd((*C.weida_nng_rep_ctx_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_rep_ctx_send_op_wait((*C.weida_nng_rep_ctx_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) { C.weida_nng_rep_ctx_send_op_drop((*C.weida_nng_rep_ctx_send_op)(op)) },
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_rep_ctx_recv((*C.weida_nng_rep_ctx)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_rep_ctx_recv_fd((*C.weida_nng_rep_ctx)(p), fd, e)
	},
}

var surveyorCtxKind = &ctxKind{
	name: "SurveyContext",
	id:   func(p unsafe.Pointer) C.uint64_t { return C.weida_nng_surveyor_ctx_id((*C.weida_nng_surveyor_ctx)(p)) },
	drop: func(p unsafe.Pointer) { C.weida_nng_surveyor_ctx_drop((*C.weida_nng_surveyor_ctx)(p)) },
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_ctx_send((*C.weida_nng_surveyor_ctx)(p), data, n, (**C.weida_nng_surveyor_ctx_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_ctx_send_op_fd((*C.weida_nng_surveyor_ctx_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_ctx_send_op_wait((*C.weida_nng_surveyor_ctx_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_surveyor_ctx_send_op_drop((*C.weida_nng_surveyor_ctx_send_op)(op))
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_ctx_recv((*C.weida_nng_surveyor_ctx)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_surveyor_ctx_recv_fd((*C.weida_nng_surveyor_ctx)(p), fd, e)
	},
}

var respondentCtxKind = &ctxKind{
	name: "ReplyContext",
	id: func(p unsafe.Pointer) C.uint64_t {
		return C.weida_nng_respondent_ctx_id((*C.weida_nng_respondent_ctx)(p))
	},
	drop: func(p unsafe.Pointer) { C.weida_nng_respondent_ctx_drop((*C.weida_nng_respondent_ctx)(p)) },
	send: func(p unsafe.Pointer, data *C.uint8_t, n C.size_t, op *unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_ctx_send((*C.weida_nng_respondent_ctx)(p), data, n, (**C.weida_nng_respondent_ctx_send_op)(unsafe.Pointer(op)), e)
	},
	sendFd: func(op unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_ctx_send_op_fd((*C.weida_nng_respondent_ctx_send_op)(op), fd, e)
	},
	sendWait: func(op unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_ctx_send_op_wait((*C.weida_nng_respondent_ctx_send_op)(op), e)
	},
	sendDrop: func(op unsafe.Pointer) {
		C.weida_nng_respondent_ctx_send_op_drop((*C.weida_nng_respondent_ctx_send_op)(op))
	},
	recv: func(p unsafe.Pointer, out **C.weida_nng_message, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_ctx_recv((*C.weida_nng_respondent_ctx)(p), out, e)
	},
	recvFd: func(p unsafe.Pointer, fd *C.int64_t, e *C.weida_go_error) C.int {
		return C.go_nng_respondent_ctx_recv_fd((*C.weida_nng_respondent_ctx)(p), fd, e)
	},
}
