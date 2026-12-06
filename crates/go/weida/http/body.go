package http

// #include "weida_http_go.h"
import "C"

import (
	"context"
	"fmt"
	"io"
	"iter"
	"math"
	"sync"
	"unsafe"

	"git.doodleshnookie.net/tuco86/weida/crates/go/weida/internal"
)

// NoCap is the cap of ReadAll that says none, by name: the whole body,
// however long the peer makes it.
const NoCap uint64 = math.MaxUint64

// Body is a body that arrives (BodyReader): a response's or an exchange's,
// a stream of the chunks as they were read off the connection. Read it by
// call (Next), as an iterator (Chunks), as an io.Reader (Read), or whole
// under a cap (ReadAll); the four may be mixed, and none loses a byte
// another took. Close it when done: a body closed unread tells the
// connection the caller is not reading it.
//
// A Next whose context ends loses nothing: the take stays in flight in the
// library and the next call gets the chunk. A ReadAll whose context ends,
// or a failure of the transport or the peer, leaves the body unusable.
type Body struct {
	h internal.Handle

	length    uint64
	hasLength bool

	// mu guards pending: the rest of a chunk a Read could not hand out
	// whole, which the next Next, Read or ReadAll hands out first.
	mu      sync.Mutex
	pending []byte
}

func dropBody(p unsafe.Pointer) { C.weida_http_body_reader_drop((*C.weida_http_body_reader)(p)) }

// newBody tracks a body reader and copies its declared length out.
func newBody(p *C.weida_http_body_reader) *Body {
	b := &Body{}
	var n C.uint64_t
	if C.weida_http_body_reader_content_length(p, &n) == 1 {
		b.length, b.hasLength = uint64(n), true
	}
	return internal.Track(b, &b.h, unsafe.Pointer(p), dropBody)
}

// ContentLength is the length the sender declared, false when it declared
// none (a chunked or close-delimited body). A body with nothing in it
// declares 0.
func (b *Body) ContentLength() (uint64, bool) { return b.length, b.hasLength }

// Next takes the next chunk (BodyReader::chunk): a copy of the bytes as they
// arrived, never empty; io.EOF at the end of the body, and again after it.
// A failure of the transport or the peer is its *Error, after which the
// body is unusable.
func (b *Body) Next(ctx context.Context) ([]byte, error) {
	if rest := b.takePending(); rest != nil {
		return rest, nil
	}
	chunk, err := internal.Take(ctx, lib, &b.h,
		func(p unsafe.Pointer, fd *int64, e *internal.Record) int {
			return int(C.go_http_body_reader_fd((*C.weida_http_body_reader)(p), (*C.int64_t)(fd), rec(e)))
		},
		func(p unsafe.Pointer, e *internal.Record) (*C.weida_http_chunk, int) {
			var out *C.weida_http_chunk
			rc := C.go_http_body_reader_chunk((*C.weida_http_body_reader)(p), &out, rec(e))
			return out, int(rc)
		})
	if err != nil {
		return nil, err
	}
	if chunk == nil {
		return nil, io.EOF
	}
	return chunkBytes(chunk), nil
}

// Chunks is the iterator of the chunks, over Next: it ends at the end of the
// body and yields the failure that ended it otherwise, or ctx's error.
// Breaking out of the loop loses nothing and leaves the body usable.
func (b *Body) Chunks(ctx context.Context) iter.Seq2[[]byte, error] {
	return internal.Seq(func() ([]byte, bool, error) {
		chunk, err := b.Next(ctx)
		if err == io.EOF {
			return nil, false, nil
		}
		return chunk, err == nil, err
	})
}

// Read is io.Reader: it reads into p from the next chunk, keeping what does
// not fit for the next call, and returns io.EOF at the end. It waits without
// a deadline, as a net/http body's Read does; Close ends the wait with
// ErrClosed (context.AfterFunc(ctx, func() { body.Close() }) bounds it by a
// context), and Next is the read a context ends without losing anything.
func (b *Body) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	chunk, err := b.Next(context.Background())
	if err != nil {
		return 0, err
	}
	n := copy(p, chunk)
	if n < len(chunk) {
		b.mu.Lock()
		b.pending = chunk[n:]
		b.mu.Unlock()
	}
	return n, nil
}

// ReadAll is the rest of the body, collected under the cap max bytes
// (BodyReader::collect); NoCap is none, by name. The cap bounds what
// ReadAll returns: a rest that is, or turns out to be, longer is
// ErrTooLarge with the cap as Max, refused from a declared length before
// anything is read. What a Read kept back is the start of the result, so
// switching from Next or Read to ReadAll loses no byte.
func (b *Body) ReadAll(ctx context.Context, max uint64) ([]byte, error) {
	b.mu.Lock()
	prefix := b.pending
	b.mu.Unlock()
	if uint64(len(prefix)) > max {
		return nil, tooLarge(max)
	}
	var op *C.weida_http_body_reader_collect_op
	var e internal.Record
	rc := b.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_body_reader_collect((*C.weida_http_body_reader)(p), C.uint64_t(max-uint64(len(prefix))), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return nil, capped(err, max)
	}
	defer C.weida_http_body_reader_collect_op_drop(op)
	var out *C.weida_http_chunk
	err := lib.Wait(ctx, &b.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_body_reader_collect_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_body_reader_collect_op_wait(op, &out, rec(e))) })
	if err != nil {
		return nil, capped(err, max)
	}
	b.mu.Lock()
	b.pending = nil
	b.mu.Unlock()
	data := chunkBytes(out)
	if len(prefix) == 0 {
		return data, nil
	}
	return append(prefix[:len(prefix):len(prefix)], data...), nil
}

// Trailers is the trailer fields once the body ended with some
// (BodyReader::trailers); nil before the end, while a Next is in flight,
// and for a body that ended with none.
func (b *Body) Trailers() (*Fields, error) {
	var out *C.weida_http_field_list
	var e internal.Record
	rc := b.h.Call(func(p unsafe.Pointer) int {
		return int(C.go_http_body_reader_trailers((*C.weida_http_body_reader)(p), &out, rec(&e)))
	})
	if err := check(rc, &e); err != nil || rc == 0 {
		return nil, err
	}
	return readFields(out), nil
}

// Close releases the body: a wait on it returns ErrClosed, and a body not
// read to its end tells the connection the caller is not reading it.
func (b *Body) Close() error { return b.h.Close() }

func (b *Body) String() string { return "Body()" }

// takePending is the rest a Read kept, nil when there is none.
func (b *Body) takePending() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	rest := b.pending
	b.pending = nil
	return rest
}

// chunkBytes copies a chunk out and drops it.
func chunkBytes(c *C.weida_http_chunk) []byte {
	defer C.weida_http_chunk_drop(c)
	var n C.size_t
	data := C.weida_http_chunk_data(c, &n)
	return internal.Bytes(data, n)
}

// tooLarge is the ErrTooLarge of a body longer than the cap max.
func tooLarge(max uint64) *Error {
	return newError(internal.Failure{Code: int(CodeTooLarge), Message: fmt.Sprintf("the body is longer than %d bytes", max), Max: capOf(max)})
}

// capped is err with the caller's cap max as Max when it is ErrTooLarge:
// the collect was refused under what was left of the cap.
func capped(err error, max uint64) error {
	if e, ok := err.(*Error); ok && e.Code == CodeTooLarge {
		e.Max = capOf(max)
	}
	return err
}

// capOf is a cap as Error.Max, which is the record's int64.
func capOf(max uint64) int64 {
	return int64(min(max, math.MaxInt64))
}

// BodyWriter is a body that is sent (BodyWriter): a response's, made by
// Exchange.RespondStream. Its writes run in order, each returning once its
// part reached the connection (waiting while there is no room or, on HTTP/2
// and HTTP/3, no flow-control credit), which is the backpressure. Writing
// more than a declared content-length, finishing short of it, or closing
// the writer unfinished aborts the message: on HTTP/1.1 the connection is
// closed, on HTTP/2 and HTTP/3 the stream is reset, so the peer sees an
// incomplete message rather than a complete wrong one.
type BodyWriter struct{ h internal.Handle }

func dropBodyWriter(p unsafe.Pointer) {
	C.weida_http_body_writer_drop((*C.weida_http_body_writer)(p))
}

// Write sends p as the next part of the body (BodyWriter::write; copied
// now). ErrProtocol for a body on a message that has none (a response to
// HEAD, a 204, a 304) or past the declared content-length, which aborts the
// message; ErrConnectionClosed once the connection is gone or the body was
// finished. An empty p sends nothing.
func (w *BodyWriter) Write(ctx context.Context, p []byte) error {
	var op *C.weida_http_body_writer_write_op
	var e internal.Record
	rc := w.h.Call(func(b unsafe.Pointer) int {
		return int(C.go_http_body_writer_write((*C.weida_http_body_writer)(b), bytesIn(p), C.size_t(len(p)), &op, rec(&e)))
	})
	if err := check(rc, &e); err != nil {
		return err
	}
	defer C.weida_http_body_writer_write_op_drop(op)
	return lib.Wait(ctx, &w.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_body_writer_write_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_body_writer_write_op_wait(op, rec(e))) })
}

// Writer is w as an io.Writer whose writes wait with ctx, for io.Copy and
// the like: each Write is one part.
func (w *BodyWriter) Writer(ctx context.Context) io.Writer {
	return writer(func(p []byte) error { return w.Write(ctx, p) })
}

// Finish ends the body, with trailers when not nil (BodyWriter::finish,
// finish_with_trailers; on HTTP/1.1 only a chunked body carries them,
// ErrUnsupported otherwise). The writer is spent: a later Write or Finish
// is ErrConnectionClosed. ErrProtocol short of a declared content-length.
func (w *BodyWriter) Finish(ctx context.Context, trailers *Fields) error {
	var op *C.weida_http_body_writer_finish_op
	err := withFields(trailers, func(fields *C.weida_http_fields) error {
		var e internal.Record
		rc := w.h.Call(func(b unsafe.Pointer) int {
			if fields == nil {
				return int(C.go_http_body_writer_finish((*C.weida_http_body_writer)(b), &op, rec(&e)))
			}
			return int(C.go_http_body_writer_finish_with_trailers((*C.weida_http_body_writer)(b), fields, &op, rec(&e)))
		})
		return check(rc, &e)
	})
	if err != nil {
		return err
	}
	defer C.weida_http_body_writer_finish_op_drop(op)
	return lib.Wait(ctx, &w.h,
		func(fd *int64, e *internal.Record) int {
			return int(C.go_http_body_writer_finish_op_fd(op, (*C.int64_t)(fd), rec(e)))
		},
		func(e *internal.Record) int { return int(C.go_http_body_writer_finish_op_wait(op, rec(e))) })
}

// Close releases the writer; a body not finished is aborted.
func (w *BodyWriter) Close() error { return w.h.Close() }

func (w *BodyWriter) String() string { return "BodyWriter()" }
