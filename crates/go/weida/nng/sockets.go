package nng

// #include "weida_nng_go.h"
import "C"

import (
	"context"
	"time"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// The eleven socket types. Each has the surface every socket has (Dial,
// Listen, DialNowait, PipeCount, Pipes, Protocol, PipeEvents, CloseSocket,
// Close) and the methods of what its protocol does: NNG's direction table
// is the method sets (a PubSocket has no Recv, a PullSocket no Send), so a
// call the protocol does not have does not compile. Two goroutines may use
// one socket at once: a receive parked on it does not hold it against a
// send. Where a protocol needs one transaction at a time it says so per
// context, with ErrState, which is what Context is for on REQ, REP,
// SURVEYOR and RESPONDENT.

// ReqSocket is a REQ socket: send a request, then receive its reply. Its
// own Send and Recv are one implicit context, as NNG's are; Context opens
// more, and several contexts on one socket run their transactions in
// parallel.
type ReqSocket struct{ socket }

// NewReqSocket opens a REQ socket on c; nil options are the defaults.
func NewReqSocket(c *Context, options *SocketOptions) (*ReqSocket, error) {
	s := &ReqSocket{}
	if err := openSocket(s, &s.socket, c, reqKind, options, reqKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends a request on the socket's own context, waiting for room
// under SendTimeout (ErrTimedOut) and ctx; a request not yet queued when
// ctx ends is withdrawn. A second send cancels interest in the first
// reply.
func (s *ReqSocket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// Recv receives the reply: ErrState with no request outstanding, ErrTimedOut
// past RecvTimeout. When ctx ends the take stays in flight and the next
// Recv continues it: nothing is lost.
func (s *ReqSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// Context opens a REQ context of its own on this socket (nng_ctx_open):
// its own request id, resend deadline and outstanding request.
func (s *ReqSocket) Context() (*ReqContext, error) { return reqContext(s, false) }

// ImplicitContext is the context the socket's own Send and Recv use, as a
// handle of its own sharing that transaction.
func (s *ReqSocket) ImplicitContext() (*ReqContext, error) { return reqContext(s, true) }

func reqContext(s *ReqSocket, implicit bool) (*ReqContext, error) {
	c := &ReqContext{}
	if err := openContext(c, &c.socketContext, &s.socket, s, implicit); err != nil {
		return nil, err
	}
	return c, nil
}

// ResendTime is NNG_OPT_REQ_RESENDTIME in force: how long a context waits
// for its reply before it sends the request again; 0 once closed.
func (s *ReqSocket) ResendTime() time.Duration {
	return get(&s.h, func(p unsafe.Pointer) time.Duration {
		return micros(C.weida_nng_req_socket_resend_time_us((*C.weida_nng_req_socket)(p)))
	})
}

// RepSocket is a REP socket: receive a request, then answer it. The tag
// stack of the request is remembered and written back in front of the
// reply, which is how an answer finds its way home through any number of
// devices.
type RepSocket struct{ socket }

// NewRepSocket opens a REP socket on c; nil options are the defaults.
func NewRepSocket(c *Context, options *SocketOptions) (*RepSocket, error) {
	s := &RepSocket{}
	if err := openSocket(s, &s.socket, c, repKind, options, repKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Recv receives the next request.
func (s *RepSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// Send sends the reply to the request received last: ErrState when
// nothing was received; a reply whose requester has gone is discarded, not
// reported.
func (s *RepSocket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// Context opens a REP context of its own on this socket: it receives a
// request and answers that one.
func (s *RepSocket) Context() (*ReplyContext, error) { return replyContext(&s.socket, s, false) }

// ImplicitContext is the context the socket's own Recv and Send use.
func (s *RepSocket) ImplicitContext() (*ReplyContext, error) {
	return replyContext(&s.socket, s, true)
}

// Dropped is how many requests the socket received and had to discard.
func (s *RepSocket) Dropped() uint64 {
	return get(&s.h, func(p unsafe.Pointer) uint64 {
		return uint64(C.weida_nng_rep_socket_dropped((*C.weida_nng_rep_socket)(p)))
	})
}

func replyContext(s *socket, owner any, implicit bool) (*ReplyContext, error) {
	c := &ReplyContext{}
	if err := openContext(c, &c.socketContext, s, owner, implicit); err != nil {
		return nil, err
	}
	return c, nil
}

// PushSocket is a PUSH socket: send only, round-robin over the peers that
// can take a message now. A PUSH never discards: with no eligible peer the
// send waits and then reports ErrTimedOut.
type PushSocket struct{ socket }

// NewPushSocket opens a PUSH socket on c; nil options are the defaults.
func NewPushSocket(c *Context, options *SocketOptions) (*PushSocket, error) {
	s := &PushSocket{}
	if err := openSocket(s, &s.socket, c, pushKind, options, pushKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends one message, waiting for a puller with room under
// SendTimeout (ErrTimedOut) and ctx.
func (s *PushSocket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// SendNowait queues the message if a peer can take it now, and reports
// ErrTimedOut if none can: NNG's own answer to a non-blocking send with no
// eligible peer.
func (s *PushSocket) SendNowait(body []byte) error { return s.trySend(body) }

// PullSocket is a PULL socket: receive only, fair-queued over its pipes.
type PullSocket struct{ socket }

// NewPullSocket opens a PULL socket on c; nil options are the defaults.
func NewPullSocket(c *Context, options *SocketOptions) (*PullSocket, error) {
	s := &PullSocket{}
	if err := openSocket(s, &s.socket, c, pullKind, options, pullKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Recv receives the next message.
func (s *PullSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// RecvNowait is the next message if one is queued, ErrWouldBlock (NNG's
// EAGAIN) if none is.
func (s *PullSocket) RecvNowait() ([]byte, error) { return s.recvNowait() }

// PubSocket is a PUB socket: send only, one copy to every subscriber.
// There is no filtering here, because SP filters at the receiver.
type PubSocket struct{ socket }

// NewPubSocket opens a PUB socket on c; nil options are the defaults.
func NewPubSocket(c *Context, options *SocketOptions) (*PubSocket, error) {
	s := &PubSocket{}
	if err := openSocket(s, &s.socket, c, pubKind, options, pubKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends one copy to every connected subscriber and reports what
// became of them. It never waits: a subscriber whose queue is full has its
// copy discarded and the send still succeeds, so the answer counts both.
func (s *PubSocket) Send(body []byte) (Broadcast, error) { return s.broadcast(body) }

// SubSocket is a SUB socket: receive only, and only what matches a
// subscription.
type SubSocket struct{ socket }

// NewSubSocket opens a SUB socket on c, subscribed to options.Subscribe;
// nil options are the defaults.
func NewSubSocket(c *Context, options *SocketOptions) (*SubSocket, error) {
	s := &SubSocket{}
	if err := openSocket(s, &s.socket, c, subKind, options, subKind.open); err != nil {
		return nil, err
	}
	if options != nil {
		for _, prefix := range options.Subscribe {
			if err := s.Subscribe(prefix); err != nil {
				s.Close()
				return nil, err
			}
		}
	}
	return s, nil
}

// Recv receives the next message that matches a subscription.
func (s *SubSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// RecvNowait is the next message if one is queued, ErrWouldBlock if none
// is.
func (s *SubSocket) RecvNowait() ([]byte, error) { return s.recvNowait() }

// Subscribe subscribes to a byte prefix; the empty prefix admits
// everything. The match happens here, at the receiver, which is where SP
// puts it: a publisher sends every publication to every subscriber and
// this socket drops what it did not ask for.
func (s *SubSocket) Subscribe(prefix []byte) error {
	if prefix == nil {
		prefix = []byte{}
	}
	return s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_subscribe((*C.weida_nng_sub_socket)(p), bytesIn(prefix), C.size_t(len(prefix)), e)
	})
}

// Unsubscribe cancels one subscription: ErrNoEnt for a prefix not held.
func (s *SubSocket) Unsubscribe(prefix []byte) error {
	if prefix == nil {
		prefix = []byte{}
	}
	return s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_unsubscribe((*C.weida_nng_sub_socket)(p), bytesIn(prefix), C.size_t(len(prefix)), e)
	})
}

// Subscriptions is every prefix the socket holds, a snapshot.
func (s *SubSocket) Subscriptions() ([][]byte, error) {
	var l *C.weida_nng_subscriptions
	err := s.call(func(p unsafe.Pointer, e *C.weida_go_error) C.int {
		return C.go_nng_sub_socket_subscriptions((*C.weida_nng_sub_socket)(p), &l, e)
	})
	if err != nil {
		return nil, err
	}
	defer C.weida_nng_subscriptions_drop(l)
	n := int(C.weida_nng_subscriptions_len(l))
	return internal.List(n, func(i int) []byte {
		var length C.size_t
		prefix := C.weida_nng_subscriptions_at(l, C.size_t(i), &length)
		if b := internal.Bytes(prefix, length); b != nil {
			return b
		}
		return []byte{}
	}), nil
}

// Discarded is how many publications the socket threw away: filtered out,
// or dropped because its queue was full.
func (s *SubSocket) Discarded() uint64 {
	return get(&s.h, func(p unsafe.Pointer) uint64 {
		return uint64(C.weida_nng_sub_socket_discarded((*C.weida_nng_sub_socket)(p)))
	})
}

// Pair0Socket is a PAIR v0 socket: one peer at a time, in both directions,
// with no protocol header at all, which is what makes v0 the
// legacy-compatible choice.
type Pair0Socket struct{ socket }

// NewPair0Socket opens a PAIR v0 socket on c; nil options are the
// defaults.
func NewPair0Socket(c *Context, options *SocketOptions) (*Pair0Socket, error) {
	s := &Pair0Socket{}
	if err := openSocket(s, &s.socket, c, pair0Kind, options, pair0Kind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends one message to the peer, waiting for room under SendTimeout
// and ctx.
func (s *Pair0Socket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// SendNowait queues the message if the peer can take it now, ErrTimedOut
// if it cannot.
func (s *Pair0Socket) SendNowait(body []byte) error { return s.trySend(body) }

// Recv receives the next message.
func (s *Pair0Socket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// RecvNowait is the next message if one is queued, ErrWouldBlock if none
// is.
func (s *Pair0Socket) RecvNowait() ([]byte, error) { return s.recvNowait() }

// Pair1Socket is a PAIR v1 socket: one peer at a time, with a hop count.
// The 32-bit hop-count word in front of the body is what makes a
// forwarding topology safe: a message past MaxTTL hops is dropped and the
// pipe is kept. Polyamorous mode is refused by the library itself.
type Pair1Socket struct{ socket }

// NewPair1Socket opens a PAIR v1 socket on c; nil options are the
// defaults.
func NewPair1Socket(c *Context, options *SocketOptions) (*Pair1Socket, error) {
	s := &Pair1Socket{}
	if err := openSocket(s, &s.socket, c, pair1Kind, options, pair1Kind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends one message to the peer, waiting for room under SendTimeout
// and ctx.
func (s *Pair1Socket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// SendNowait queues the message if the peer can take it now, ErrTimedOut
// if it cannot.
func (s *Pair1Socket) SendNowait(body []byte) error { return s.trySend(body) }

// Recv receives the next message.
func (s *Pair1Socket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// DroppedOverTTL is how many messages were dropped because they had
// travelled more than MaxTTL hops.
func (s *Pair1Socket) DroppedOverTTL() uint64 {
	return get(&s.h, func(p unsafe.Pointer) uint64 {
		return uint64(C.weida_nng_pair1_socket_dropped_over_ttl((*C.weida_nng_pair1_socket)(p)))
	})
}

// MaxTTL is the hop limit in force; 0 once closed.
func (s *Pair1Socket) MaxTTL() int {
	return get(&s.h, func(p unsafe.Pointer) int {
		return int(C.weida_nng_pair1_socket_max_ttl((*C.weida_nng_pair1_socket)(p)))
	})
}

// SurveyorSocket is a SURVEYOR socket: broadcast a survey, then collect
// answers until the deadline. The deadline starts at the send and runs for
// SurveyTime; when it expires the collect reports ErrTimedOut, which is
// indistinguishable from silence because that is all SP gives a surveyor.
type SurveyorSocket struct{ socket }

// NewSurveyorSocket opens a SURVEYOR socket on c; nil options are the
// defaults.
func NewSurveyorSocket(c *Context, options *SocketOptions) (*SurveyorSocket, error) {
	s := &SurveyorSocket{}
	if err := openSocket(s, &s.socket, c, surveyorKind, options, surveyorKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends the survey on the socket's own context and starts its
// deadline.
func (s *SurveyorSocket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// Recv receives the next response: ErrState with no survey, ErrTimedOut
// once the deadline passed, ErrState after that.
func (s *SurveyorSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// Context opens a survey context of its own, with its own deadline.
func (s *SurveyorSocket) Context() (*SurveyContext, error) { return surveyContext(s, false) }

// ImplicitContext is the context the socket's own Send and Recv use.
func (s *SurveyorSocket) ImplicitContext() (*SurveyContext, error) { return surveyContext(s, true) }

func surveyContext(s *SurveyorSocket, implicit bool) (*SurveyContext, error) {
	c := &SurveyContext{}
	if err := openContext(c, &c.socketContext, &s.socket, s, implicit); err != nil {
		return nil, err
	}
	return c, nil
}

// SurveyTime is the deadline of a survey in force; 0 once closed.
func (s *SurveyorSocket) SurveyTime() time.Duration {
	return get(&s.h, func(p unsafe.Pointer) time.Duration {
		return micros(C.weida_nng_surveyor_socket_survey_time_us((*C.weida_nng_surveyor_socket)(p)))
	})
}

// DiscardedLate is how many responses were discarded because their
// survey's deadline had passed.
func (s *SurveyorSocket) DiscardedLate() uint64 {
	return get(&s.h, func(p unsafe.Pointer) uint64 {
		return uint64(C.weida_nng_surveyor_socket_discarded_late((*C.weida_nng_surveyor_socket)(p)))
	})
}

// RespondentSocket is a RESPONDENT socket: receive a survey, then answer
// it, or do not, which SP treats as absence rather than failure.
type RespondentSocket struct{ socket }

// NewRespondentSocket opens a RESPONDENT socket on c; nil options are the
// defaults.
func NewRespondentSocket(c *Context, options *SocketOptions) (*RespondentSocket, error) {
	s := &RespondentSocket{}
	if err := openSocket(s, &s.socket, c, respondentKind, options, respondentKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Recv receives the next survey.
func (s *RespondentSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// Send answers the survey received last.
func (s *RespondentSocket) Send(ctx context.Context, body []byte) error { return s.send(ctx, body) }

// Context opens a RESPONDENT context of its own: it receives a survey and
// answers that one.
func (s *RespondentSocket) Context() (*ReplyContext, error) {
	return replyContext(&s.socket, s, false)
}

// ImplicitContext is the context the socket's own Recv and Send use.
func (s *RespondentSocket) ImplicitContext() (*ReplyContext, error) {
	return replyContext(&s.socket, s, true)
}

// Dropped is how many surveys the socket received and had to discard.
func (s *RespondentSocket) Dropped() uint64 {
	return get(&s.h, func(p unsafe.Pointer) uint64 {
		return uint64(C.weida_nng_respondent_socket_dropped((*C.weida_nng_respondent_socket)(p)))
	})
}

// BusSocket is a BUS socket: one hop, best effort, to every directly
// connected peer. A mesh must be fully connected for every node to see a
// message.
type BusSocket struct{ socket }

// NewBusSocket opens a BUS socket on c; nil options are the defaults.
func NewBusSocket(c *Context, options *SocketOptions) (*BusSocket, error) {
	s := &BusSocket{}
	if err := openSocket(s, &s.socket, c, busKind, options, busKind.open); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends one copy to every connected peer and reports what became of
// them. It never waits.
func (s *BusSocket) Send(body []byte) (Broadcast, error) { return s.broadcast(body) }

// Recv receives the next message.
func (s *BusSocket) Recv(ctx context.Context) ([]byte, error) { return s.recv(ctx) }

// RecvNowait is the next message if one is queued, ErrWouldBlock if none
// is.
func (s *BusSocket) RecvNowait() ([]byte, error) { return s.recvNowait() }

// ReqContext is one REQ transaction: send a request, then receive its
// reply. The request id is this context's, so two contexts on one socket
// may have two requests outstanding and each reply finds its own.
type ReqContext struct{ socketContext }

// ReplyContext is one REP or RESPONDENT transaction: receive, then answer
// what was received. An answer nobody asked for is ErrState, which is the
// protocol's own refusal and is per context rather than per socket.
type ReplyContext struct{ socketContext }

// SurveyContext is one survey: send, then collect until this context's
// own deadline expires with ErrTimedOut. The deadline starts at the send,
// so two contexts surveying at different moments expire at different
// moments.
type SurveyContext struct{ socketContext }
