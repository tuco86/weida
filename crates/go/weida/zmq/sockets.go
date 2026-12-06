package zmq

// #include "weida_zmq_go.h"
import "C"

import (
	"context"
	"fmt"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The eleven socket types and the ten halves Split makes are types of their
// own, each with the methods of its pattern, zmq_socket(3)'s table as the
// compiler's: a PUB has no Recv and a PULL no Send. What they share is in
// families of methods each type embeds, every family a view of the one
// port (port.go):
//
//	endpoints   the sockets: Bind, Connect, Unbind, Disconnect, LastEndpoint,
//	            PeerCount, Peers, Monitor, SocketType, Close
//	receiver    Recv, RecvNowait (all but PUB and PUSH, and the receiving halves)
//	transmitter Send, SendNowait: blocks for room (REQ, DEALER, PUSH, PAIR)
//	reporter    Send reporting a drop (REP, ROUTER)
//	reporterNow SendNowait reporting a drop (ROUTER)
//	publisher   Send, SendNowait reporting what a publish reached (PUB, XPUB, XSUB)
//	subscriber  Subscribe, Unsubscribe (SUB, XPUB, XSUB)
//	prefixes    Subscriptions (SUB, XSUB)
//	audience    SubscriberCount, AnybodyWants (PUB, XPUB)
//	forwarder   RecvForwarded, Refuse (XPUB)
//	router      RoutingKeys (ROUTER)
//	half        Close of a half
//
// Every method takes the handle's read lock for its C call only; any
// goroutine may call any method, and a parked receive holds nothing.

// endpoints is the endpoint surface every socket has.
type endpoints struct{ p *port }

// Bind binds an endpoint (tcp://host:port, ipc://path, inproc://name) and
// returns the one bound: tcp://127.0.0.1:0 comes back with the port the
// kernel chose, libzmq's ZMQ_LAST_ENDPOINT.
func (s endpoints) Bind(ctx context.Context, endpoint string) (string, error) {
	ep, err := cString("endpoint", endpoint)
	if err != nil {
		return "", err
	}
	defer internal.Free(ep)
	o, ended, err := s.p.start(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) (op, C.int) {
		return s.p.k.bind(ptr, ep, e)
	})
	if err != nil {
		return "", err
	}
	var bound *C.weida_zmq_endpoint
	if err := s.p.wait(ctx, o, ended, unsafe.Pointer(&bound)); err != nil {
		return "", err
	}
	return endpointText(bound), nil
}

// Connect connects an endpoint. It returns as soon as the peer exists, as
// zmq_connect does: the queue is there and the dialling happens behind it.
// A transport the library does not implement is ErrProtoNoSupport, a
// malformed endpoint ErrInvalidValue.
func (s endpoints) Connect(ctx context.Context, endpoint string) error {
	return s.endpointCall(ctx, endpoint, s.p.k.connect)
}

// Unbind stops accepting on an endpoint; peers accepted there keep their
// connections. ErrNoEnt for one never bound.
func (s endpoints) Unbind(ctx context.Context, endpoint string) error {
	return s.endpointCall(ctx, endpoint, s.p.k.unbind)
}

func (s endpoints) endpointCall(ctx context.Context, endpoint string, call func(unsafe.Pointer, *C.char, *C.weida_go_error) C.int) error {
	ep, err := cString("endpoint", endpoint)
	if err != nil {
		return err
	}
	defer internal.Free(ep)
	return s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return call(ptr, ep, e) })
}

// Disconnect disconnects an endpoint, destroying its queue, and reports
// what the queue held. ErrNoEnt for one never connected.
func (s endpoints) Disconnect(ctx context.Context, endpoint string) (Discarded, error) {
	ep, err := cString("endpoint", endpoint)
	if err != nil {
		return Discarded{}, err
	}
	defer internal.Free(ep)
	var out C.weida_zmq_discarded
	if err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.p.k.disconnect(ptr, ep, &out, e)
	}); err != nil {
		return Discarded{}, err
	}
	return Discarded{Outgoing: uint64(out.outgoing), Incoming: uint64(out.incoming)}, nil
}

// LastEndpoint is ZMQ_LAST_ENDPOINT: the last endpoint bound or connected,
// false when there has been neither.
func (s endpoints) LastEndpoint(ctx context.Context) (string, bool, error) {
	var out *C.weida_zmq_endpoint
	var found C.int
	if err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
		rc := s.p.k.lastEndpoint(ptr, &out, e)
		found = rc
		return rc
	}); err != nil {
		return "", false, err
	}
	if found != 1 {
		return "", false, nil
	}
	return endpointText(out), true, nil
}

// PeerCount is how many peers the socket may send to right now, honouring
// ZMQ_IMMEDIATE.
func (s endpoints) PeerCount(ctx context.Context) (int, error) {
	var out C.uint64_t
	err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return s.p.k.peerCount(ptr, &out, e) })
	return int(out), err
}

// Peers is every connection the socket has, connected or not, as a
// snapshot made on request (never on the message path).
func (s endpoints) Peers(ctx context.Context) ([]Peer, error) {
	var out *C.weida_zmq_peers
	if err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.p.k.connections(ptr, &out, e)
	}); err != nil {
		return nil, err
	}
	return peers(out)
}

// Monitor is zmq_socket_monitor: the socket's connection lifecycle as a
// stream of typed events, replacing any monitor installed before. events
// are the ZMQ_EVENT_* bits to report, every event when none are given.
func (s endpoints) Monitor(ctx context.Context, events ...Event) (*Monitor, error) {
	mask := EventsAll
	if len(events) > 0 {
		mask = 0
		for _, ev := range events {
			mask |= ev
		}
	}
	var out *C.weida_zmq_monitor
	if err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.p.k.monitor(ptr, C.uint16_t(mask), &out, e)
	}); err != nil {
		return nil, err
	}
	return trackMonitor(out), nil
}

// SocketType is the type the socket announces in its ZMTP READY.
func (s endpoints) SocketType() SocketType {
	t := SocketType(-1)
	s.p.h.Call(func(ptr unsafe.Pointer) int {
		t = SocketType(s.p.k.socketType(ptr))
		return 0
	})
	if t < 0 {
		for typ, name := range socketTypeNames {
			if name == s.p.k.zmq {
				return typ
			}
		}
	}
	return t
}

// Close is zmq_close: it stops accepting and dialling, destroys every
// queue and releases the handle, returning the socket's slot under
// ZMQ_MAX_SOCKETS once nothing in the library holds it. It never waits: a
// Recv or a Send parked on the socket, and a device running over it, end
// with ErrNotSock, as every later call on the socket does. A second Close
// does nothing.
func (s endpoints) Close() error { return s.p.closeSocket() }

func (s endpoints) String() string { return fmt.Sprintf("zmq.%s(%s)", s.p.k.name, s.p.k.zmq) }

// newSocket makes a socket of kind k on c with options, and applies the
// options' subscriptions.
func newSocket(c *Context, k *kind, options SocketOptions) (*port, error) {
	if c == nil {
		return nil, lib.Fail(int(CodeInval), "a socket is made on a Context, not nil")
	}
	var built *C.weida_zmq_socket_options
	var subs []subscription
	if options != nil {
		var err error
		built, subs, err = options.build()
		if err != nil {
			return nil, err
		}
		defer dropOptions(built)
	}
	if len(subs) > 0 && k.subscribe == nil {
		return nil, refused("ZMQ_SUBSCRIBE and ZMQ_UNSUBSCRIBE belong to a subscribing socket; %s has no "+
			"subscriptions, and libzmq refuses them here too", k.name)
	}
	var ptr unsafe.Pointer
	var e internal.Record
	rc := c.h.Call(func(cp unsafe.Pointer) int {
		var rc C.int
		ptr, rc = k.newSocket((*C.weida_zmq_context)(cp), built, rec(&e))
		return int(rc)
	})
	if err := check(rc, &e); err != nil {
		return nil, err
	}
	p := newPort(k, ptr)
	for _, sub := range subs {
		call := k.subscribe
		if !sub.add {
			call = k.unsubscribe
		}
		if err := p.prefix(context.Background(), sub.prefix, call); err != nil {
			p.closeSocket()
			return nil, err
		}
	}
	return p, nil
}

// receiver is the receive of every socket type but PUB and PUSH, and of the
// receiving halves.
type receiver struct{ p *port }

// Recv receives the next message, whole, parking until one arrives. A
// ZMQ_RCVTIMEO that runs out is the library's ErrAgain (Errno "EAGAIN"); ctx
// ending is the caller giving up, ctx's error, and loses nothing: the
// receive stays in flight in the library and the next Recv resumes it, and
// a message taken in the instant ctx ended is returned. A send, a connect or
// a subscribe from another goroutine goes first while a receive is parked.
func (r receiver) Recv(ctx context.Context) (Multipart, error) {
	return r.p.receive(ctx, r.p.k.recv)
}

// RecvNowait is ZMQ_DONTWAIT: the message if one is queued, ErrAgain if
// not.
func (r receiver) RecvNowait() (Multipart, error) {
	return r.p.receiveNow(r.p.k.recv)
}

// transmitter is the send of the socket types that block rather than
// discard (REQ, DEALER, PUSH, PAIR, and the sending halves of DEALER and
// PAIR).
type transmitter struct{ p *port }

// Send sends m (all frames or none), waiting for room: round-robin over the
// peers with room, blocking while none has, bounded by ZMQ_SNDTIMEO (the
// library's ErrAgain). ctx ending withdraws a message not yet queued (it is
// not sent) and returns ctx's error. The send holds the socket while it
// waits, so plain calls on the socket wait for it; a receive parked on the
// socket does not hold the send up.
func (t transmitter) Send(ctx context.Context, m Multipart) error {
	return t.p.sendOp(ctx, m, nil)
}

// SendNowait is ZMQ_DONTWAIT: it queues m or answers ErrAgain where no peer
// has room or a send in flight holds the socket.
func (t transmitter) SendNowait(m Multipart) error {
	return withMessage(m, func(msg *C.weida_zmq_message) error {
		return t.p.call(func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return t.p.k.trySend(ptr, msg, e) })
	})
}

// reporter is the send of the socket types whose mute action is drop (REP,
// ROUTER, ROUTER's sending half).
type reporter struct{ p *port }

// Send sends m and reports what became of it: a full queue, a peer gone or
// an unknown routing id is Dropped rather than an error or a wait (libzmq
// returns success for both); with ZMQ_ROUTER_MANDATORY an unroutable message
// is ErrHostUnreach instead.
func (r reporter) Send(ctx context.Context, m Multipart) (Sent, error) {
	var sent C.int
	if err := r.p.sendOp(ctx, m, unsafe.Pointer(&sent)); err != nil {
		return 0, err
	}
	return Sent(sent), nil
}

// reporterNow is the ZMQ_DONTWAIT send of ROUTER and its sending half; a
// REP's reply never waits for room, so it has none.
type reporterNow struct{ p *port }

// SendNowait is ZMQ_DONTWAIT with the same report: ErrAgain where a send in
// flight holds the socket.
func (r reporterNow) SendNowait(m Multipart) (Sent, error) {
	var sent C.int
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		return r.p.call(func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
			return r.p.k.trySendReport(ptr, msg, &sent, e)
		})
	})
	if err != nil {
		return 0, err
	}
	return Sent(sent), nil
}

// publisher is the send of the publishing types (PUB, XPUB, XSUB and their
// sending halves): it never blocks and never fails on a full queue.
type publisher struct{ p *port }

// Send publishes m to every subscriber whose subscription matches its first
// frame and reports what it reached: a publisher never blocks, so the count
// of subscribers that took a copy and of the ones whose queue was full is
// the only place that number exists. It waits only for an op that holds the
// socket. What an XSUB sends upstream is a subscription as often as a
// message.
func (s publisher) Send(ctx context.Context, m Multipart) (Published, error) {
	var out C.weida_zmq_published
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		return s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return s.p.k.publish(ptr, msg, &out, e) })
	})
	return published(&out), err
}

// SendNowait is Send without waiting for an op that holds the socket:
// ErrAgain then.
func (s publisher) SendNowait(m Multipart) (Published, error) {
	var out C.weida_zmq_published
	err := withMessage(m, func(msg *C.weida_zmq_message) error {
		return s.p.call(func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return s.p.k.publish(ptr, msg, &out, e) })
	})
	return published(&out), err
}

func published(p *C.weida_zmq_published) Published {
	return Published{Delivered: uint64(p.delivered), Dropped: uint64(p.dropped), Unmatched: uint64(p.unmatched)}
}

// subscriber is the subscriptions of SUB, XPUB, XSUB, XPUB's receiving half
// and XSUB's sending half.
type subscriber struct{ p *port }

// Subscribe subscribes to a prefix; an empty one matches everything.
// Subscriptions are additive and not idempotent (29/PUBSUB): two
// subscriptions to one prefix need two cancellations. On an XPUB (and its
// receiving half) it applies a subscription on the socket's own authority,
// for ZMQ_XPUB_MANUAL, to the subscriber that spoke last.
func (s subscriber) Subscribe(ctx context.Context, prefix []byte) error {
	return s.p.prefix(ctx, prefix, s.p.k.subscribe)
}

// Unsubscribe cancels one subscription to a prefix.
func (s subscriber) Unsubscribe(ctx context.Context, prefix []byte) error {
	return s.p.prefix(ctx, prefix, s.p.k.unsubscribe)
}

// prefixes is the subscriptions a SUB, an XSUB or XSUB's sending half
// holds.
type prefixes struct{ p *port }

// Subscriptions is the prefixes the socket holds, each once, as a
// snapshot.
func (s prefixes) Subscriptions(ctx context.Context) ([][]byte, error) {
	var out *C.weida_zmq_byte_list
	if err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return s.p.k.subscriptions(ptr, &out, e) }); err != nil {
		return nil, err
	}
	return byteList(out), nil
}

// audience is what a PUB, an XPUB and XPUB's publishing half know of their
// subscribers.
type audience struct{ p *port }

// SubscriberCount is how many subscribers the socket has.
func (s audience) SubscriberCount(ctx context.Context) (int, error) {
	var out C.uint64_t
	err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return s.p.k.subscriberCount(ptr, &out, e) })
	return int(out), err
}

// AnybodyWants reports whether any subscriber's table would take a message
// whose first frame is topic.
func (s audience) AnybodyWants(ctx context.Context, topic []byte) (bool, error) {
	data, n := bytesArg(topic)
	var out C.int
	err := s.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int {
		return s.p.k.anybodyWants(ptr, data, n, &out, e)
	})
	return out == 1, err
}

// forwarder is what an XPUB and its receiving half do as a forwarding
// device's end.
type forwarder struct{ p *port }

// RecvForwarded is the receive a forwarding device uses: it reports a
// prefix once however many subscribers hold it, and holds each of them to
// its share of the table behind the proxy.
func (f forwarder) RecvForwarded(ctx context.Context) (Multipart, error) {
	return f.p.receive(ctx, f.p.k.recvForwarded)
}

// Refuse sends one ZMTP ERROR naming reason to the subscriber whose
// subscription arrived last, which says why something was not matched
// (libzmq has no equivalent); the connection stays. ErrInvalidValue when no
// subscription has arrived yet.
func (f forwarder) Refuse(ctx context.Context, reason string) error {
	r, err := cString("reason", reason)
	if err != nil {
		return err
	}
	defer internal.Free(r)
	return f.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return f.p.k.refuse(ptr, r, e) })
}

// router is what a ROUTER and its halves know of their peers.
type router struct{ p *port }

// RoutingKeys is the keys the socket addresses its peers by.
func (r router) RoutingKeys(ctx context.Context) ([]RoutingKey, error) {
	var out *C.weida_zmq_routing_keys
	if err := r.p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return r.p.k.routingKeys(ptr, &out, e) }); err != nil {
		return nil, err
	}
	return routingKeys(out)
}

// half is what a half of a split socket has besides its direction.
type half struct{ p *port }

// Close releases the half: a half has no zmq_close of its own, so a call on
// it afterwards is ErrClosed, and a Recv or a Send parked on it ends with
// ErrClosed. The connections go when both halves are released.
func (h half) Close() error { return h.p.h.Close() }

func (h half) String() string { return "zmq." + h.p.k.name }

// flag reads a socket's yes-or-no state through get.
func flag(ctx context.Context, p *port, get func(ptr unsafe.Pointer, out *C.int, e *C.weida_go_error) C.int) (bool, error) {
	var out C.int
	err := p.access(ctx, func(ptr unsafe.Pointer, e *C.weida_go_error) C.int { return get(ptr, &out, e) })
	return out == 1, err
}

// DeviceEnd is a socket a device may run over (Proxy, ProxySteerable): a
// DEALER, ROUTER, PUB, SUB, XPUB, XSUB, PUSH, PULL or PAIR socket. REQ and
// REP are not device ends (28/REQREP's alternation is the application's to
// drive, and libzmq's devices refuse them too), nor are halves.
type DeviceEnd interface {
	devicePort() *port
}

// ReqSocket is a REQ socket: one request out, one reply in, in that order
// (ErrFSM otherwise, unless ZMQ_REQ_RELAXED lifts it). It has the endpoint
// methods, Recv and RecvNowait, Send and SendNowait.
type ReqSocket struct {
	endpoints
	receiver
	transmitter
}

// NewReqSocket opens a REQ socket on c, against its ZMQ_MAX_SOCKETS
// ceiling (ErrMFile when full, ErrTerm once shut down), with options (nil
// for the defaults), every one honoured or refused here.
func NewReqSocket(c *Context, options SocketOptions) (*ReqSocket, error) {
	p, err := newSocket(c, reqSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &ReqSocket{endpoints{p}, receiver{p}, transmitter{p}}, nil
}

// AwaitingReply reports whether a request was sent and its reply not yet
// received.
func (s *ReqSocket) AwaitingReply(ctx context.Context) (bool, error) {
	return flag(ctx, s.endpoints.p, func(ptr unsafe.Pointer, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_req_socket_awaiting_reply((*C.weida_zmq_req_socket)(ptr), out, e)
	})
}

// RepSocket is a REP socket: one request in, one reply out, the envelope
// kept between them. It has the endpoint methods, Recv and RecvNowait, and
// a Send reporting a drop.
type RepSocket struct {
	endpoints
	receiver
	reporter
}

// NewRepSocket opens a REP socket on c (NewReqSocket says how).
func NewRepSocket(c *Context, options SocketOptions) (*RepSocket, error) {
	p, err := newSocket(c, repSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &RepSocket{endpoints{p}, receiver{p}, reporter{p}}, nil
}

// OwesReply reports whether a request was received and not yet answered.
func (s *RepSocket) OwesReply(ctx context.Context) (bool, error) {
	return flag(ctx, s.endpoints.p, func(ptr unsafe.Pointer, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_rep_socket_owes_reply((*C.weida_zmq_rep_socket)(ptr), out, e)
	})
}

// DealerSocket is a DEALER socket: request-reply without the lockstep,
// round-robin out and fair-queued in. It has the endpoint methods, Recv and
// RecvNowait, Send and SendNowait, and Split.
type DealerSocket struct {
	endpoints
	receiver
	transmitter
}

// NewDealerSocket opens a DEALER socket on c (NewReqSocket says how).
func NewDealerSocket(c *Context, options SocketOptions) (*DealerSocket, error) {
	p, err := newSocket(c, dealerSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &DealerSocket{endpoints{p}, receiver{p}, transmitter{p}}, nil
}

// Split splits the socket into a sending and a receiving half onto the same
// connections, for a send and a receive in flight at once (a receive parked
// on a whole socket never holds a send up; a send waiting for room holds
// the socket). It retires the socket at once: an op it started runs to its
// end first, and every later call on it is ErrNotSock naming the split. ctx
// ending while an op of the socket runs leaves the socket as it was.
func (s *DealerSocket) Split(ctx context.Context) (*DealerSend, *DealerRecv, error) {
	a, b, err := s.endpoints.p.splitInto(ctx, dealerSendKind, dealerRecvKind)
	if err != nil {
		return nil, nil, err
	}
	return &DealerSend{transmitter{a}, half{a}}, &DealerRecv{receiver{b}, half{b}}, nil
}

func (s *DealerSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// RouterSocket is a ROUTER socket: every message received carries the
// routing key of its peer as its first frame, and every message sent starts
// with the key of the peer it goes to. It has the endpoint methods, Recv and
// RecvNowait, Send and SendNowait reporting a drop, RoutingKeys and Split.
type RouterSocket struct {
	endpoints
	receiver
	reporter
	reporterNow
	router
}

// NewRouterSocket opens a ROUTER socket on c (NewReqSocket says how).
func NewRouterSocket(c *Context, options SocketOptions) (*RouterSocket, error) {
	p, err := newSocket(c, routerSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &RouterSocket{endpoints{p}, receiver{p}, reporter{p}, reporterNow{p}, router{p}}, nil
}

// Split splits the socket into its sending and receiving halves (as
// DealerSocket.Split).
func (s *RouterSocket) Split(ctx context.Context) (*RouterSend, *RouterRecv, error) {
	a, b, err := s.endpoints.p.splitInto(ctx, routerSendKind, routerRecvKind)
	if err != nil {
		return nil, nil, err
	}
	return &RouterSend{reporter{a}, reporterNow{a}, router{a}, half{a}}, &RouterRecv{receiver{b}, router{b}, half{b}}, nil
}

func (s *RouterSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// PubSocket is a PUB socket: publisher-side prefix matching, and a drop
// rather than a block at the high-water mark. It has the endpoint methods,
// Send and SendNowait reporting what a publish reached, SubscriberCount and
// AnybodyWants.
type PubSocket struct {
	endpoints
	publisher
	audience
}

// NewPubSocket opens a PUB socket on c (NewReqSocket says how).
func NewPubSocket(c *Context, options SocketOptions) (*PubSocket, error) {
	p, err := newSocket(c, pubSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &PubSocket{endpoints{p}, publisher{p}, audience{p}}, nil
}

func (s *PubSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// SubSocket is a SUB socket: nothing arrives until something is subscribed
// to. It has the endpoint methods, Recv and RecvNowait, Subscribe,
// Unsubscribe and Subscriptions.
type SubSocket struct {
	endpoints
	receiver
	subscriber
	prefixes
}

// NewSubSocket opens a SUB socket on c (NewReqSocket says how).
func NewSubSocket(c *Context, options SocketOptions) (*SubSocket, error) {
	p, err := newSocket(c, subSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &SubSocket{endpoints{p}, receiver{p}, subscriber{p}, prefixes{p}}, nil
}

func (s *SubSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// XPubSocket is an XPUB socket: a PUB whose subscribers' subscriptions are
// delivered to the application as messages (libzmq's 1 or 0 and the
// prefix). It has the endpoint methods, Recv and RecvNowait, RecvForwarded
// and Refuse, Send and SendNowait reporting what a publish reached,
// SubscriberCount, AnybodyWants, Subscribe, Unsubscribe and Split.
type XPubSocket struct {
	endpoints
	receiver
	forwarder
	publisher
	audience
	subscriber
}

// NewXPubSocket opens an XPUB socket on c (NewReqSocket says how).
func NewXPubSocket(c *Context, options SocketOptions) (*XPubSocket, error) {
	p, err := newSocket(c, xpubSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &XPubSocket{endpoints{p}, receiver{p}, forwarder{p}, publisher{p}, audience{p}, subscriber{p}}, nil
}

// Split splits the socket into its publishing and receiving halves (as
// DealerSocket.Split).
func (s *XPubSocket) Split(ctx context.Context) (*XPubPublish, *XPubRecv, error) {
	a, b, err := s.endpoints.p.splitInto(ctx, xpubPublishKind, xpubRecvKind)
	if err != nil {
		return nil, nil, err
	}
	return &XPubPublish{publisher{a}, audience{a}, half{a}}, &XPubRecv{receiver{b}, forwarder{b}, subscriber{b}, half{b}}, nil
}

func (s *XPubSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// XSubSocket is an XSUB socket: a SUB whose subscriptions go upstream as
// messages it sends. It has the endpoint methods, Recv and RecvNowait, Send
// and SendNowait reporting what a publish reached, Subscribe, Unsubscribe,
// Subscriptions and Split.
type XSubSocket struct {
	endpoints
	receiver
	publisher
	subscriber
	prefixes
}

// NewXSubSocket opens an XSUB socket on c (NewReqSocket says how).
func NewXSubSocket(c *Context, options SocketOptions) (*XSubSocket, error) {
	p, err := newSocket(c, xsubSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &XSubSocket{endpoints{p}, receiver{p}, publisher{p}, subscriber{p}, prefixes{p}}, nil
}

// Split splits the socket into its sending and receiving halves (as
// DealerSocket.Split).
func (s *XSubSocket) Split(ctx context.Context) (*XSubSend, *XSubRecv, error) {
	a, b, err := s.endpoints.p.splitInto(ctx, xsubSendKind, xsubRecvKind)
	if err != nil {
		return nil, nil, err
	}
	return &XSubSend{publisher{a}, subscriber{a}, prefixes{a}, half{a}}, &XSubRecv{receiver{b}, half{b}}, nil
}

func (s *XSubSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// PushSocket is a PUSH socket: round-robin over the workers with room,
// blocking rather than discarding. It has the endpoint methods, Send and
// SendNowait.
type PushSocket struct {
	endpoints
	transmitter
}

// NewPushSocket opens a PUSH socket on c (NewReqSocket says how).
func NewPushSocket(c *Context, options SocketOptions) (*PushSocket, error) {
	p, err := newSocket(c, pushSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &PushSocket{endpoints{p}, transmitter{p}}, nil
}

func (s *PushSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// PullSocket is a PULL socket: the fair-queued sink of a pipeline. It has
// the endpoint methods, Recv and RecvNowait.
type PullSocket struct {
	endpoints
	receiver
}

// NewPullSocket opens a PULL socket on c (NewReqSocket says how).
func NewPullSocket(c *Context, options SocketOptions) (*PullSocket, error) {
	p, err := newSocket(c, pullSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &PullSocket{endpoints{p}, receiver{p}}, nil
}

func (s *PullSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// PairSocket is a PAIR socket: exactly one peer, no reconnection, no
// routing. It has the endpoint methods, Recv and RecvNowait, Send and
// SendNowait, HasPeer and Split.
type PairSocket struct {
	endpoints
	receiver
	transmitter
}

// NewPairSocket opens a PAIR socket on c (NewReqSocket says how).
func NewPairSocket(c *Context, options SocketOptions) (*PairSocket, error) {
	p, err := newSocket(c, pairSocketKind, options)
	if err != nil {
		return nil, err
	}
	return &PairSocket{endpoints{p}, receiver{p}, transmitter{p}}, nil
}

// HasPeer reports whether the socket's one peer is connected.
func (s *PairSocket) HasPeer(ctx context.Context) (bool, error) {
	return flag(ctx, s.endpoints.p, func(ptr unsafe.Pointer, out *C.int, e *C.weida_go_error) C.int {
		return C.go_zmq_pair_socket_has_peer((*C.weida_zmq_pair_socket)(ptr), out, e)
	})
}

// Split splits the socket into its sending and receiving halves (as
// DealerSocket.Split).
func (s *PairSocket) Split(ctx context.Context) (*PairSend, *PairRecv, error) {
	a, b, err := s.endpoints.p.splitInto(ctx, pairSendKind, pairRecvKind)
	if err != nil {
		return nil, nil, err
	}
	return &PairSend{transmitter{a}, half{a}}, &PairRecv{receiver{b}, half{b}}, nil
}

func (s *PairSocket) devicePort() *port {
	if s == nil {
		return nil
	}
	return s.endpoints.p
}

// DealerSend is the sending half of a split DEALER: Send, SendNowait, Close.
type DealerSend struct {
	transmitter
	half
}

// DealerRecv is the receiving half of a split DEALER: Recv, RecvNowait,
// Close.
type DealerRecv struct {
	receiver
	half
}

// RouterSend is the sending half of a split ROUTER: Send and SendNowait
// reporting a drop (the first frame is the routing key), RoutingKeys,
// Close.
type RouterSend struct {
	reporter
	reporterNow
	router
	half
}

// RouterRecv is the receiving half of a split ROUTER: Recv and RecvNowait
// (every message carries its peer's routing key), RoutingKeys, Close.
type RouterRecv struct {
	receiver
	router
	half
}

// PairSend is the sending half of a split PAIR: Send, SendNowait, Close.
type PairSend struct {
	transmitter
	half
}

// PairRecv is the receiving half of a split PAIR: Recv, RecvNowait, Close.
type PairRecv struct {
	receiver
	half
}

// XPubPublish is the publishing half of a split XPUB: Send and SendNowait
// reporting what a publish reached, SubscriberCount, AnybodyWants, Close.
type XPubPublish struct {
	publisher
	audience
	half
}

// XPubRecv is the receiving half of a split XPUB: subscriptions arrive here
// (Recv, RecvNowait, RecvForwarded), and Subscribe, Unsubscribe and Refuse
// act on the subscriber that spoke last; Close.
type XPubRecv struct {
	receiver
	forwarder
	subscriber
	half
}

// XSubSend is the sending half of a split XSUB: subscriptions and upstream
// messages (Send, SendNowait, Subscribe, Unsubscribe, Subscriptions), Close.
type XSubSend struct {
	publisher
	subscriber
	prefixes
	half
}

// XSubRecv is the receiving half of a split XSUB: Recv, RecvNowait, Close.
type XSubRecv struct {
	receiver
	half
}
