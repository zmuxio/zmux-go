package zmux

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// The views zmux puts over a carrier half to replay what it read
// (PrefixedPipe, a carrier the listener accepted after its prefix, and
// Takeover.Pipe and Takeover.Conn) forward the capabilities of the half they
// view, so that a carrier keeps what it offers through every view. They do
// so through one mechanism, the embedded halfCaps (every view) and sendCaps
// (the sending half and the net.Conn view of Takeover); a capability is added here, and to
// the classification of carrierview_test.go, which fails for an exported
// interface of this package that is not classified.
//
// A view implements every capability of its set whether or not the half it
// views does; where that half lacks one, the method reports the absence in
// the capability's own terms: no TLS (a zero ConnectionState), false
// (adapter.CarrierSecure, ReportsFailure, TLSRecords), nil (CarrierConn, PhysicalCarrier,
// adapter.CarrierPeer, HandshakeContext), 0 (MaxRecord: no bound), not known
// (Unsent), errors.ErrUnsupported (CloseWrite,
// ExportKeyingMaterial), a zero CarrierHalfSource (LaneSource), nothing to
// do (RecordCloseCode, CarrierTaken).
// Abort closes the connection (below TLS for a TLS connection), and
// WriteBuffers and WriteMessages write one buffer or message at a time.
// The framing capabilities (MessageReader, adapter.MessageWriter) are a view's
// own, by the carrier's framing. Capabilities that run zmux sessions on
// a carrier (adapter.LaneOpener, adapter.DatagramChannel and its optional capabilities,
// EarlyClientCarrier, adapter.EarlyServerCarrier, CarrierRecordMode, adapter.RecordSealer,
// adapter.RecordOpener) are not forwarded: a replayed carrier that zmux goes on
// with has its own sending half, where they are found, and a taken-over one
// reaches them through Unwrap, which returns the half under a view.
// Reading through Unwrap before the replayed bytes were read skips them.

// carrierView is a view of a carrier half.
type carrierView interface{ viewedHalf() any }

// unprefixed is the half under the views of x (x when it is none).
func unprefixed(x any) any {
	for {
		v, ok := x.(carrierView)
		if !ok {
			return x
		}
		x = v.viewedHalf()
	}
}

// halfCaps forwards the capabilities of every view to h, the half under
// the view (never a view itself).
type halfCaps struct {
	h     any
	taken func()
}

func viewOf(x any) halfCaps {
	if v, ok := x.(interface{ caps() halfCaps }); ok {
		return v.caps()
	}
	return halfCaps{h: x}
}

func (c halfCaps) caps() halfCaps { return c }

func (c halfCaps) viewedHalf() any { return c.h }

func (c halfCaps) CarrierInput() *carrierio.Input { return carrierio.InputOf(c.h) }

// ConnectionState is the viewed half's (adapter.ConnectionStater).
func (c halfCaps) ConnectionState() tls.ConnectionState {
	if s, ok := c.h.(adapter.ConnectionStater); ok {
		return s.ConnectionState()
	}
	return tls.ConnectionState{}
}

// HandshakeContext runs the viewed half's handshake (adapter.Handshaker); nil at
// once without one.
func (c halfCaps) HandshakeContext(ctx context.Context) error {
	if h, ok := c.h.(adapter.Handshaker); ok {
		return h.HandshakeContext(ctx)
	}
	return nil
}

// ExportKeyingMaterial exports from the viewed half's exporter, as
// Exporter finds it on that half.
func (c halfCaps) ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error) {
	if e, ok := exporterOf(c.h); ok {
		return e.ExportKeyingMaterial(label, context, length)
	}
	return nil, errors.ErrUnsupported
}

// CarrierSecure is the viewed half's declaration (adapter.CarrierSecure).
func (c halfCaps) CarrierSecure() bool {
	s, ok := c.h.(adapter.CarrierSecure)
	return ok && s.CarrierSecure()
}

// ReportsFailure is the viewed half's (adapter.FailureReporter).
func (c halfCaps) ReportsFailure() bool {
	f, ok := c.h.(adapter.FailureReporter)
	return ok && f.ReportsFailure()
}

// CarrierConn is the viewed half's carrier connection (adapter.CarrierConner).
func (c halfCaps) CarrierConn() any {
	if cc, ok := c.h.(adapter.CarrierConner); ok {
		return cc.CarrierConn()
	}
	return nil
}

// PhysicalCarrier forwards the viewed half's physical connection identity.
func (c halfCaps) PhysicalCarrier() any {
	if physical, ok := c.h.(PhysicalCarrier); ok {
		return physical.PhysicalCarrier()
	}
	return nil
}

// RecordCloseCode passes the code to the viewed half (CloseCodeRecorder).
func (c halfCaps) RecordCloseCode(code ApplicationErrorCode, reason string) {
	if r, ok := c.h.(CloseCodeRecorder); ok {
		r.RecordCloseCode(code, reason)
	}
}

// MaxRecord is the viewed half's record bound (adapter.CarrierRecordLimit).
func (c halfCaps) MaxRecord() int {
	if l, ok := c.h.(adapter.CarrierRecordLimit); ok {
		return l.MaxRecord()
	}
	return 0
}

// CarrierPeer is the viewed half's authenticated peer (adapter.CarrierPeer).
func (c halfCaps) CarrierPeer() any {
	if p, ok := c.h.(adapter.CarrierPeer); ok {
		return p.CarrierPeer()
	}
	return nil
}

// CarrierTaken tells the viewed half that the listener took the carrier
// (adapter.CarrierTaker).
func (c halfCaps) CarrierTaken() {
	if c.taken != nil {
		c.taken()
		return
	}
	if t, ok := c.h.(adapter.CarrierTaker); ok {
		t.CarrierTaken()
	}
}

// sendCaps forwards, beside halfCaps, the capabilities of a sending half
// to the viewed one (the views of Takeover: its sending half, Conn).
type sendCaps struct {
	halfCaps
	o *halfOwner
}

func (c sendCaps) writer() io.Writer { return c.h.(io.Writer) }

func (c sendCaps) LaneSource() CarrierHalfSource {
	if source, ok := c.h.(LaneSource); ok {
		return source.LaneSource()
	}
	return CarrierHalfSource{}
}

// CloseWrite half-closes the viewed half (adapter.CloseWriter).
func (c sendCaps) CloseWrite() error {
	if cw, ok := c.h.(adapter.CloseWriter); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

// Abort aborts the viewed half (adapter.Aborter); without one it closes the
// connection below TLS for a TLS connection, else the half.
func (c sendCaps) Abort(cause error) {
	switch x := c.h.(type) {
	case adapter.Aborter:
		x.Abort(cause)
	case adapter.NetConner:
		_ = x.NetConn().Close()
	default:
		c.o.closeW()
	}
}

// TLSRecords reports whether the viewed half's bytes go into a TLS
// record layer (TLSRecordCarrier, or a *tls.Conn).
func (c sendCaps) TLSRecords() bool { return tlsRecords(c.writer()) }

// BoundsUnsent preserves the sending half's admission policy.
func (c sendCaps) BoundsUnsent() bool {
	b, ok := c.h.(adapter.BoundedSender)
	return ok && b.BoundsUnsent()
}

// Unsent is the viewed half's (adapter.UnsentReporter).
func (c sendCaps) Unsent() (uint64, bool) {
	if u, ok := c.h.(adapter.UnsentReporter); ok {
		return u.Unsent()
	}
	return 0, false
}

// CarrierSampler is for internal use by zmux modules.
func (c sendCaps) CarrierSampler() *carrierstats.Sampler {
	if sampler := carrierstats.ProviderOf(c.h); sampler != nil {
		return sampler
	}
	if w, ok := c.h.(io.WriteCloser); ok {
		return carrierstats.SocketSampler(w)
	}
	return nil
}

// WriteBuffers writes through the viewed half's WriteBuffers
// (adapter.BuffersWriter), else one Write per buffer.
func (c sendCaps) WriteBuffers(bufs [][]byte) (int, error) {
	if b, ok := c.h.(adapter.BuffersWriter); ok {
		return b.WriteBuffers(bufs)
	}
	n := 0
	for _, b := range bufs {
		m, err := c.writer().Write(b)
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// The views. A view of a receiving half is a prefixReader (byte stream),
// a prefixMessages (message-framed) or a readOnly (the receiving side of a
// carrier whose halves are one value: it closes nothing); prefixedConn is
// the net.Conn view of Takeover.Conn, and the owned* views below are the
// halves of Takeover.Pipe.

// prefixReader returns pre before the rest of r.
type prefixReader struct {
	halfCaps
	r     io.ReadCloser
	first atomic.Pointer[bytePrefix]
	mu    sync.Mutex
}

type bytePrefix struct {
	end  error
	next *bytePrefix
	view core.Span
}

func (p *prefixReader) Read(b []byte) (int, error) {
	if p.first.Load() != nil {
		p.mu.Lock()
		if first := p.first.Load(); first != nil {
			n := copy(b, first.view.Bytes())
			first.view.Start += n
			if first.view.Len() != 0 {
				p.mu.Unlock()
				return n, nil
			}
			p.first.Store(first.next)
			first.next = nil
			p.mu.Unlock()
			first.release()
			return n, first.end
		}
		p.mu.Unlock()
	}
	return p.r.Read(b)
}

func (p *prefixReader) take(whole bool) *bytePrefix {
	p.mu.Lock()
	defer p.mu.Unlock()
	if first := p.first.Load(); first != nil {
		if whole {
			p.first.Store(nil)
		} else {
			p.first.Store(first.next)
			first.next = nil
		}
		return first
	}
	return nil
}

func (p *bytePrefix) release() {
	for node := p; node != nil; node = node.next {
		if node.view.Buf != nil {
			node.view.Buf.Unref()
		}
	}
}

func (p *prefixReader) Close() error {
	releasePrefixes(p)
	return p.r.Close()
}

// Unwrap returns the carrier's own receiving half.
func (p *prefixReader) Unwrap() io.ReadCloser { return p.h.(io.ReadCloser) }

// prefixMessages returns the first message before the rest.
type prefixMessages struct {
	halfCaps
	r     io.ReadCloser
	first atomic.Pointer[ReceivedMessage]
}

func (p *prefixMessages) Read(_ []byte) (int, error) { return 0, errors.New("zmux: message carrier") }
func (p *prefixMessages) Close() error {
	releasePrefixes(p)
	return p.r.Close()
}

func releasePrefixes(r io.Reader) {
	switch p := r.(type) {
	case *prefixReader:
		p.take(true).release()
		releasePrefixes(p.r)
	case *prefixMessages:
		if first := p.first.Swap(nil); first != nil {
			first.Release()
		}
		releasePrefixes(p.r)
	case readOnly:
		releasePrefixes(p.r)
	case *ownedReader:
		releasePrefixes(p.r)
	case *ownedMessages:
		releasePrefixes(p.r)
	}
}

// takeBytePrefix follows the transparent byte views until it finds a
// stored range. Read transformations still consume it through Read.
func takeBytePrefix(r io.Reader) *bytePrefix {
	switch p := r.(type) {
	case *prefixReader:
		if first := p.take(false); first != nil {
			return first
		}
		return takeBytePrefix(p.r)
	case readOnly:
		return takeBytePrefix(p.r)
	case *ownedReader:
		return takeBytePrefix(p.r)
	}
	return nil
}
func (p *prefixMessages) ReadMessage(limit int) (ReceivedMessage, error) {
	if m := p.first.Swap(nil); m != nil {
		if m.Len() > limit {
			m.Release()
			return ReceivedMessage{}, ErrMessageTooLarge
		}
		return m.delivery(nil)
	}
	m, err := readMessage(p.r, limit)
	return m.delivery(err)
}

// Unwrap returns the carrier's own receiving half.
func (p *prefixMessages) Unwrap() io.ReadCloser { return p.h.(io.ReadCloser) }

// readOnly closes nothing: the carrier is closed through its write half.
type readOnly struct {
	halfCaps
	r io.ReadCloser
}

func (r readOnly) Read(b []byte) (int, error) { return r.r.Read(b) }
func (r readOnly) Close() error               { return nil }

func (r readOnly) ReadMessage(limit int) (ReceivedMessage, error) {
	m, err := readMessage(r.r, limit)
	return m.delivery(err)
}

// Unwrap returns the carrier's own receiving half.
func (r readOnly) Unwrap() io.ReadCloser { return r.h.(io.ReadCloser) }

// prefixConn returns the view of c that Takeover.Conn is: prefix read
// before the rest of c, its Close through o (the halves' one owner). Once
// the prefix is consumed, WriteTo and ReadFrom use c's own (splice and
// sendfile where c offers them).
func prefixConn(c net.Conn, prefix []byte, o *halfOwner) *prefixedConn {
	return &prefixedConn{Conn: c, sendCaps: sendCaps{viewOf(c), o}, pre: prefix}
}

type prefixedConn struct {
	net.Conn
	sendCaps
	pre []byte
}

// Close closes the connection, once, through its owner.
func (p *prefixedConn) Close() error { p.o.closeAll(); return nil }

// NetConn is the connection below the viewed one (as a TLS connection's
// NetConn), or the viewed connection itself when it names none.
func (p *prefixedConn) NetConn() net.Conn {
	if n, ok := p.Conn.(adapter.NetConner); ok {
		return n.NetConn()
	}
	return p.Conn
}

func (p *prefixedConn) Read(b []byte) (int, error) {
	if len(p.pre) > 0 {
		n := copy(b, p.pre)
		p.pre = p.pre[n:]
		return n, nil
	}
	return p.Conn.Read(b)
}

// WriteTo writes the prefix, then copies c to w through w's ReadFrom.
func (p *prefixedConn) WriteTo(w io.Writer) (int64, error) {
	var n int64
	if len(p.pre) > 0 {
		m, err := w.Write(p.pre)
		n += int64(m)
		p.pre = p.pre[m:]
		if err != nil {
			return n, err
		}
	}
	m, err := io.Copy(w, p.Conn)
	return n + m, err
}

// ReadFrom writes r to c through c's ReadFrom where it has one.
func (p *prefixedConn) ReadFrom(r io.Reader) (int64, error) {
	if rf, ok := p.Conn.(io.ReaderFrom); ok {
		return rf.ReadFrom(r)
	}
	return io.Copy(struct{ io.Writer }{p.Conn}, r)
}

// Unwrap returns the connection under the view; reading it before the
// replayed bytes are read skips them.
func (p *prefixedConn) Unwrap() net.Conn { return p.Conn }

// halfOwner is the one closer of a taken-over carrier's halves (Takeover):
// the views' Close, zmux's close when Fallback returns and the setup's
// closer all close through it, each half once, whoever asks first. A
// receiving half that is the sending half's value is closed with it.
type halfOwner struct {
	taken        func()
	r, w         io.Closer // r nil when it is w; nil for a missing half
	rOnce, wOnce sync.Once
	rDone, wDone atomic.Bool
}

func newHalfOwner(p PipeIO) *halfOwner {
	o := &halfOwner{}
	if p.W != nil {
		o.w = p.W
	}
	if p.R != nil && !carrierio.SameHalf(p.R, p.W) {
		o.r = p.R
	}
	return o
}

func (o *halfOwner) closeR() {
	o.rOnce.Do(func() {
		if o.r != nil {
			carrierio.CloseHalf(o.r)
		}
		o.rDone.Store(true)
	})
}

func (o *halfOwner) closeW() {
	o.wOnce.Do(func() {
		if o.w != nil {
			carrierio.CloseHalf(o.w)
		}
		o.wDone.Store(true)
	})
}

func (o *halfOwner) closeAll() { o.closeW(); o.closeR() }

// closed reports that every half was closed: the carrier has ended. A
// receiving half of the sending half's value ends with it.
func (o *halfOwner) closed() bool { return o.wDone.Load() && (o.r == nil || o.rDone.Load()) }

// The halves of Takeover.Pipe: the carrier's own, their Close through the
// owner. A view of the receiving half (prefixReader, prefixMessages) is
// put over ownedReader or ownedMessages.

// ownedReader is a byte-stream receiving half.
type ownedReader struct {
	halfCaps
	r io.Reader
	o *halfOwner
}

func (r *ownedReader) Read(b []byte) (int, error) { return r.r.Read(b) }
func (r *ownedReader) Close() error               { r.o.closeR(); return nil }

// Unwrap returns the carrier's own receiving half.
func (r *ownedReader) Unwrap() io.ReadCloser { return r.h.(io.ReadCloser) }

// ownedMessages is a message-framed receiving half.
type ownedMessages struct {
	halfCaps
	r io.ReadCloser
	o *halfOwner
}

func (r *ownedMessages) Read(_ []byte) (int, error) { return 0, errors.New("zmux: message carrier") }
func (r *ownedMessages) Close() error               { r.o.closeR(); return nil }
func (r *ownedMessages) ReadMessage(limit int) (ReceivedMessage, error) {
	return r.r.(MessageReader).ReadMessage(limit)
}

// Unwrap returns the carrier's own receiving half.
func (r *ownedMessages) Unwrap() io.ReadCloser { return r.h.(io.ReadCloser) }

// ownedWriter is a byte-stream sending half.
type ownedWriter struct {
	sendCaps
}

func (w *ownedWriter) Write(b []byte) (int, error) { return w.writer().Write(b) }
func (w *ownedWriter) Close() error                { w.o.closeW(); return nil }

// Unwrap returns the carrier's own sending half.
func (w *ownedWriter) Unwrap() io.WriteCloser { return w.h.(io.WriteCloser) }

// ownedMessageWriter is a message-framed sending half.
type ownedMessageWriter struct {
	sendCaps
}

func (w *ownedMessageWriter) Write(_ []byte) (int, error) {
	return 0, errors.New("zmux: message carrier")
}
func (w *ownedMessageWriter) Close() error { w.o.closeW(); return nil }
func (w *ownedMessageWriter) WriteMessage(b []byte) error {
	return w.h.(adapter.MessageWriter).WriteMessage(b)
}

// WriteMessages writes through the half's WriteMessages
// (adapter.MessageBatchWriter), else one WriteMessage per message.
func (w *ownedMessageWriter) WriteMessages(msgs [][]byte) error {
	if b, ok := w.h.(adapter.MessageBatchWriter); ok {
		return b.WriteMessages(msgs)
	}
	for _, m := range msgs {
		if err := w.WriteMessage(m); err != nil {
			return err
		}
	}
	return nil
}

// Unwrap returns the carrier's own sending half.
func (w *ownedMessageWriter) Unwrap() io.WriteCloser { return w.h.(io.WriteCloser) }

// takeoverPipe is p as Takeover.Pipe gives it: halves closed through o,
// prefix replayed; conn is the view of Takeover.Conn when p is one
// net.Conn byte stream (both halves are then that view).
func takeoverPipe(p PipeIO, prefix []byte, o *halfOwner) (q PipeIO) {
	q = p
	q.own = nil
	if nc, ok := p.R.(net.Conn); ok && p.Framing != FramingRecords && carrierio.SameHalf(p.W, p.R) {
		conn := prefixConn(nc, prefix, o)
		conn.taken = o.taken
		q.R, q.W = conn, conn
		return q
	}
	records := p.Framing == FramingRecords
	if p.R != nil {
		caps := viewOf(p.R)
		caps.taken = o.taken
		if records {
			q.R = &ownedMessages{halfCaps: caps, r: p.R, o: o}
		} else {
			q.R = &ownedReader{halfCaps: caps, r: p.R, o: o}
		}
	}
	if p.W != nil {
		if records {
			q.W = &ownedMessageWriter{sendCaps: sendCaps{viewOf(p.W), o}}
		} else {
			q.W = &ownedWriter{sendCaps: sendCaps{viewOf(p.W), o}}
		}
	}
	return withPrefix(q, prefix)
}
