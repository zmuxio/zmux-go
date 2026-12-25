package zmux

import (
	"errors"
	"io"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
)

// byteReceiver owns the append-only buffers of one reader. A carry is
// an incomplete prefix, never more than one incomplete record. Its
// successor is large enough to complete that record without moving bytes.
type byteReceiver struct {
	carry, current core.Span
	bulk           bool
	wire           *carrierio.Input // counts the socket reads; nil: the source does
}

func (r *byteReceiver) read(src io.Reader) (int, core.Input, error) {
	if r.current.Buf == nil {
		size := core.RecvIdleSize
		if r.carry.Buf != nil || r.bulk {
			size = core.RecvBlockSize
		}
		r.current = core.GetRecvBuf(size).Span(0, 0)
	}
	v := &r.current
	n, err := r.append(src, v)
	input := core.Input{First: *v}
	if r.carry.Buf != nil {
		input = core.Input{First: r.carry, Second: *v}
	}
	return n, input, err
}

func (r *byteReceiver) append(src io.Reader, v *core.Span) (n int, err error) {
	dst := v.Buf.B[v.End:]
	if r.wire != nil {
		n, err = r.wire.Read(src, dst)
	} else {
		n, err = src.Read(dst)
	}
	if n < 0 || n > len(dst) {
		return 0, errors.New("zmux: invalid carrier read count")
	}
	v.End += n
	return n, err
}

// byteReadState hands off owned prefix and nested ranges and uses the
// two-block byte receiver once no replay ranges remain.
type byteReadState struct {
	nested   func(int) (core.Span, bool, error)
	tail     core.Span
	regular  byteReceiver
	spans    core.ReceiveSpans
	replayed bool
	staged   bool
}

//goland:noinspection GoDfaErrorMayBeNotNil // a view arrives with its terminal status
func (r *byteReadState) read(src io.Reader) (int, core.Input, error) {
	if !r.replayed {
		if first := takeBytePrefix(src); first != nil {
			r.staged = true
			if first.view.Len() == 0 {
				first.release()
				return 0, r.spans.Input(), first.end
			}
			return first.view.Len(), r.spans.Append(first.view, false), first.end
		}
		r.replayed = true
		r.nested = byteSpanReader(src)
	}
	if r.nested != nil {
		r.staged = true
		v, borrowed, end := r.nested(core.RecvBlockSize)
		n := v.Len()
		added := r.spans.Append(v, borrowed)
		return n, added, end
	}
	if r.spans.Len() == 0 {
		r.staged = false
		return r.regular.read(src)
	}
	if r.tail.Buf == nil {
		r.tail = core.GetRecvBuf(core.RecvBlockSize).Span(0, 0)
	}
	first := r.tail.End == 0
	n, err := r.regular.append(src, &r.tail)
	if first {
		if n == 0 {
			r.tail.Buf.Unref()
			r.tail = core.Span{}
			return n, r.spans.Input(), err
		}
		return n, r.spans.Append(r.tail, false), err
	}
	return n, r.spans.Extend(n), err
}

func (r *byteReadState) advance(n int) {
	if !r.staged {
		r.regular.advance(n)
		return
	}
	r.spans.Advance(n)
	if r.spans.Len() == 0 || r.tail.Buf != nil && r.tail.End == len(r.tail.Buf.B) {
		r.tail = core.Span{}
	}
}

func (r *byteReadState) release() {
	if r.tail.Buf != nil && r.tail.End == 0 {
		r.tail.Buf.Unref()
	}
	r.spans.Release()
	r.regular.release()
}

func (r *byteReceiver) advance(n int) {
	if r.carry.Buf != nil {
		if n == 0 {
			return
		}
		n -= r.carry.Len()
		r.carry.Buf.Unref()
		r.carry = core.Span{}
	}
	r.current.Start += n
	if n > 0 {
		r.bulk = n >= core.RecvIdleSize
	}
	space := len(r.current.Buf.B) - r.current.End
	switch {
	case r.current.Len() == 0:
		// A blocking Read has no active-turn boundary, so the reader
		// keeps a block only while reads stay bulk: a bulk transfer
		// reads on into the tail, or rewinds a block no view still
		// shares. A short read means the carrier went quiet; it waits
		// with the prepaid idle header and no published block.
		switch {
		case r.current.Buf.IdleHeader():
			r.current.Start, r.current.End = 0, 0
		case !r.bulk || len(r.current.Buf.B) != core.RecvBlockSize:
			r.current.Buf.Unref()
			r.current = core.Span{}
		case space >= core.RecvIdleSize:
		case r.current.Buf.Refs() == 1:
			r.current.Start, r.current.End = 0, 0
		default:
			r.current.Buf.Unref()
			r.current = core.Span{}
		}
	case space == 0 || r.bulk && len(r.current.Buf.B) == core.RecvIdleSize:
		// A header followed by a separate bulk write can go straight
		// to the second prepaid block without splitting its payload.
		r.carry, r.current = r.current, core.Span{}
	}
}

func (r *byteReceiver) release() {
	for _, v := range [...]core.Span{r.carry, r.current} {
		if v.Buf != nil {
			v.Buf.Unref()
		}
	}
}
