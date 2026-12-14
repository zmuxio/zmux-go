package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// capsuleDatagram is the RFC 9297 DATAGRAM capsule type.
const capsuleDatagram = wire.CapsuleDatagram

// DefaultMaxPacket is the default PacketOptions.MaxPacket.
const DefaultMaxPacket = 65535

// packetChunk is the most a PacketStream reads from its stream at once.
const packetChunk = 64 << 10

// PacketPolicy chooses the outgoing representation for packets.
// See PacketOptions and SpliceOptions for how each applies the policy.
type PacketPolicy uint8

const (
	// PacketPreferDatagram sends a packet as a datagram when the stream
	// can, and as a capsule in the stream when the session or next hop has
	// no datagrams or the packet exceeds the structural datagram limit
	// negotiated with the peer. A packet that exceeds only the current
	// path or record limit (a TLS record, say) is refused with
	// *DatagramTooLargeError and counted in DroppedTooLarge. A datagram
	// that the send queue, a limiter or its deadline drops is lost; it is
	// never resent as a capsule.
	PacketPreferDatagram PacketPolicy = iota
	// PacketStreamOnly sends every packet as a capsule: in order and
	// reliably.
	PacketStreamOnly
	// PacketDatagramOnly sends every packet as a datagram; one that does
	// not fit fails with *DatagramTooLargeError, and without datagrams
	// every packet fails with ErrNotNegotiated.
	PacketDatagramOnly
)

// String returns the policy's name ("prefer datagram").
func (p PacketPolicy) String() string {
	switch p {
	case PacketPreferDatagram:
		return "prefer datagram"
	case PacketStreamOnly:
		return "stream only"
	case PacketDatagramOnly:
		return "datagram only"
	}
	return "PacketPolicy(?)"
}

func (p PacketPolicy) representation() core.DatagramRepresentation {
	switch p {
	case PacketPreferDatagram:
		return core.DatagramOrCapsule
	case PacketStreamOnly:
		return core.CapsuleOnly
	default:
		return core.DatagramOnly
	}
}

// PacketForm is how TryWritePacket sent a packet.
type PacketForm uint8

const (
	// PacketFormDatagram is a packet admitted as a datagram.
	PacketFormDatagram PacketForm = iota + 1
	// PacketFormCapsule is a capsule committed whole to the stream's send
	// buffer; it is sent reliably from there.
	PacketFormCapsule
	// PacketFormCapsuleQueued is a queued capsule. It is committed when
	// the stream drains, or dropped later (queue_overflow, deadline,
	// flow_closed, or no_eligible_path for guarded packets), which only
	// the counters report.
	PacketFormCapsuleQueued
)

// String returns the form's name ("capsule_queued").
func (f PacketForm) String() string {
	switch f {
	case PacketFormDatagram:
		return "datagram"
	case PacketFormCapsule:
		return "capsule"
	case PacketFormCapsuleQueued:
		return "capsule_queued"
	}
	return "PacketForm(?)"
}

// PacketOptions configure a PacketStream; the zero value is the default.
type PacketOptions struct {
	// MaxPacket is the largest payload, in bytes and without the Context
	// ID, that the stream sends and accepts (0: DefaultMaxPacket). Both
	// ends use the same value: a received capsule above it ends the stream
	// with ZMUX_PACKET_ERROR. Negative is invalid.
	MaxPacket int
	// Policy chooses how packets are sent (PacketPreferDatagram).
	Policy PacketPolicy
}

// Packet is a packet of a PacketStream.
type Packet struct {
	// Data is the payload.
	Data []byte
	// ContextID is the RFC 9297 Context ID (0 by default).
	ContextID uint64
	// Datagram reports that the packet arrived as a datagram rather than
	// as a capsule in the stream.
	Datagram bool
}

// PacketStats are the counts of a PacketStream. The send counts belong to
// the session core; the receive counts to the PacketStream.
type PacketStats struct {
	// SentDatagrams counts the datagrams handed to a carrier, SentCapsules
	// the capsules committed to the stream (each once).
	SentDatagrams, SentCapsules uint64
	// DroppedTooLarge counts the packets of any policy not sent because
	// they did not fit; DroppedLimited those the session's datagram send
	// limiter refused.
	DroppedTooLarge, DroppedLimited uint64
	// QueuedCapsules counts the capsules that were queued rather than
	// committed at once.
	QueuedCapsules uint64
	// DroppedOverflow counts the stream's packets, of either form, dropped
	// as the oldest to fit a newer one within DatagramStreamBytes (an
	// evicted datagram is also in the session's DatagramsDroppedSend);
	// DroppedDeadline the capsules whose deadline passed in the queue;
	// DroppedClosed the capsules queued when the sending part or the
	// session ended (flow_closed).
	DroppedOverflow, DroppedDeadline, DroppedClosed uint64
	// PendingCapsuleBytes is the payload of the capsules queued or
	// committed but not yet written (a gauge).
	PendingCapsuleBytes uint64
	// ReceivedDatagrams and ReceivedCapsules count the packets received
	// each way; SkippedCapsules the capsules of other types skipped.
	ReceivedDatagrams, ReceivedCapsules, SkippedCapsules uint64
}

var (
	// ErrPacketTooLarge is returned for a packet above MaxPacket.
	ErrPacketTooLarge = errors.New("zmux: packet above MaxPacket")
	// ErrMalformedPacket is returned once a PacketStream received bytes
	// that are not a valid capsule sequence (a capsule above MaxPacket, or
	// the stream ending inside a capsule); the stream was reset and
	// stopped with ZMUX_PACKET_ERROR.
	ErrMalformedPacket = errors.New("zmux: malformed packet stream")

	errCapsuleOversized = fmt.Errorf("%w: capsule above the bound", ErrMalformedPacket)
	errCapsuleTruncated = fmt.Errorf("%w: stream ended inside a capsule", ErrMalformedPacket)
)

// PacketStream carries packets on a bidirectional stream (EXTENSIONS.md
// Section 12): each packet goes either as a datagram of the stream or as
// an RFC 9297 DATAGRAM capsule in its bytes, with the same Context ID and
// payload. Packets sent as datagrams may be lost or reordered relative to
// the others; those sent as capsules arrive in order. Capsules of other
// types are skipped.
//
// Capsules wait in one queue of the session, shared by WritePacket and
// TryWritePacket, and move whole into the stream as it drains; the stream
// order is the queue order. Datagrams and capsules share the stream and
// session queue limits. A packet that needs space evicts the oldest queued
// datagrams and TryWritePacket capsules. If protected entries still leave
// too little space, the new packet is admitted over the queue limits.
//
// A PacketStream owns its stream: once wrapped, the stream's bytes and
// datagrams are read and written only through it. Its deadlines still
// apply. ReadPacket and WritePacket may run concurrently with each other
// (one reader and one writer); concurrent calls of the same method are
// serialized. TryWritePacket, Close, CancelRead, CancelWrite and Stats may
// be called at any time.
type PacketStream struct {
	st   *Stream
	rerr error  // the read side ended for good (under rmu)
	dst  []byte // payload of the capsule being read
	ch   Chunk  // bytes read from the stream, from off on unparsed
	cur  capsuleHeader
	off  int
	got  uint64 // value bytes of cur consumed
	max  int
	hn   int // bytes in hdr
	rmu  sync.Mutex
	wmu  sync.Mutex // one blocking writer waits on the stream at a time
	cnt  packetCounters
	hdr  [3 * 8]byte
	// inValue: the header of cur is complete; dstOwned: dst is not the
	// caller's buffer.
	inValue, dstOwned bool
	policy            PacketPolicy
}

// packetCounters are the receive counts.
type packetCounters struct {
	recvDgram, recvCapsule, skipped atomic.Uint64
}

// NewPacketStream wraps a bidirectional stream, opened or accepted, as a
// packet stream (opts nil: the defaults). The application agrees on the
// stream's use with its peer, for example in the preamble.
func NewPacketStream(st *Stream, opts *PacketOptions) (*PacketStream, error) {
	var o PacketOptions
	if opts != nil {
		o = *opts
	}
	if o.MaxPacket < 0 {
		return nil, fmt.Errorf("%w: negative PacketOptions.MaxPacket", ErrInvalidConfig)
	}
	if o.Policy > PacketDatagramOnly {
		return nil, fmt.Errorf("%w: unknown PacketOptions.Policy %d", ErrInvalidConfig, o.Policy)
	}
	if o.MaxPacket == 0 {
		o.MaxPacket = DefaultMaxPacket
	}
	if st == nil || st.h == nil {
		return nil, net.ErrClosed
	}
	h := st.h
	h.c.locked(func() { h.c.s.EnablePacketStream(h.st, o.MaxPacket) })
	return &PacketStream{st: st, max: o.MaxPacket, policy: o.Policy}, nil
}

// WritePacket sends a packet with Context ID contextID (0 when the
// application uses none) as the policy says. A datagram never blocks; a
// capsule enters the stream's capsule queue and waits there, never
// dropped for a newer packet, until it is committed whole to the stream,
// ctx ends or the write deadline passes. A ctx that has ended before the
// call sends nothing, and a capsule given up before it was committed is
// never sent and leaves the stream usable.
func (p *PacketStream) WritePacket(ctx context.Context, contextID uint64, b []byte) error {
	return p.WritePacketWith(ctx, contextID, b, DatagramSendOptions{})
}

// WritePacketWith applies the datagram options for one hop.
func (p *PacketStream) WritePacketWith(ctx context.Context, contextID uint64, b []byte, o DatagramSendOptions) error {
	if p == nil || p.st == nil {
		return net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err // ended before any byte: nothing is sent later
	}
	p.wmu.Lock()
	defer p.wmu.Unlock()
	_, w, err := p.send(ctx, contextID, b, o, true)
	if w == nil || err != nil {
		return err
	}
	h := p.st.h
	c := h.c
	cut, err := h.waitOn(ctx, waitWrite, func() (bool, error) { return w.Done() }, nil)
	if cut {
		c.locked(func() {
			if !c.s.CancelCapsule(h.st, w) {
				if _, e := w.Done(); e == nil {
					err = nil // committed meanwhile: it is sent
				}
			}
		})
	}
	return err
}

// TryWritePacket sends a packet as WritePacket does without ever waiting:
// a capsule that cannot be committed at once is queued
// (PacketFormCapsuleQueued) and may be dropped later as the oldest when
// the stream's DatagramStreamBytes budget overflows. Errors are those of
// WritePacket that need no wait.
func (p *PacketStream) TryWritePacket(contextID uint64, b []byte) (PacketForm, error) {
	return p.TryWritePacketWith(contextID, b, DatagramSendOptions{})
}

// TryWritePacketWith applies the datagram options for one hop.
func (p *PacketStream) TryWritePacketWith(contextID uint64, b []byte, o DatagramSendOptions) (PacketForm, error) {
	f, _, err := p.send(context.Background(), contextID, b, o, false)
	return f, err
}

func (p *PacketStream) send(ctx context.Context, contextID uint64, b []byte, o DatagramSendOptions, wait bool) (PacketForm, *core.CapsuleWait, error) {
	if p == nil || p.st == nil {
		return 0, nil, net.ErrClosed
	}
	if err := o.validate(); err != nil {
		return 0, nil, err
	}
	defer runtime.KeepAlive(p.st)
	if contextID > varint.MaxVarint {
		return 0, nil, fmt.Errorf("%w: Context ID above 2^62-1", ErrInvalidConfig)
	}
	h := p.st.h
	req := core.DatagramRequest{
		Stream: h.st, Context: contextID, Payload: b, Options: h.c.clk.datagramOptions(o), At: h.c.clk.now(),
		Representation: p.policy.representation(), PacketMax: p.max,
	}
	if !wait {
		return h.c.admitPacket(ctx, req, false)
	}
	var funding *core.BudgetWait
	defer func() { funding.Recycle() }()
	var deadline core.Time
	req.Funding, req.WaitDeadline = &funding, &deadline
	for {
		if h.writeDeadlinePassed() {
			return 0, nil, os.ErrDeadlineExceeded
		}
		h.c.locked(func() { h.wsig.Arm() })
		form, w, err := h.c.admitPacket(ctx, req, true)
		if funding == nil {
			h.wsig.Leave()
			return form, w, err
		}
		var timer timeshim.Timer
		if deadline != core.Never {
			timer = h.c.clk.afterFuncAt(deadline, h.wsig.Fire)
		}
		select {
		case <-h.wsig.C:
		case <-funding.Done():
		case <-ctx.Done():
		case <-h.c.done:
		}
		h.wsig.Leave()
		if timer != nil {
			timer.Stop()
		}
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
}

// ReadPacket returns the next packet, waiting until ctx ends or the read
// deadline passes; io.EOF once the peer finished the stream at a capsule
// boundary and no datagram is queued. A capsule's payload is read into buf
// when it fits (Data is then buf[:n]) and into a new slice otherwise; a
// datagram's payload is returned in its own slice. Malformed stream bytes
// reset and stop the stream with ZMUX_PACKET_ERROR and fail this and every
// later call with ErrMalformedPacket. An interrupted call loses nothing:
// the next one continues the capsule in progress.
func (p *PacketStream) ReadPacket(ctx context.Context, buf []byte) (Packet, error) {
	defer runtime.KeepAlive(p.st)
	p.rmu.Lock()
	defer p.rmu.Unlock()
	h := p.st.h
	if p.rerr != nil {
		if errors.Is(p.rerr, io.EOF) {
			// A datagram that arrived before the end still goes first.
			if cx, d, ok := h.tryPacket(); ok {
				p.cnt.recvDgram.Add(1)
				return Packet{Data: d, ContextID: cx, Datagram: true}, nil
			}
		}
		return Packet{}, p.rerr
	}
	for {
		if !p.inValue && p.hn == 0 && p.off == len(p.ch.Data) {
			// At a capsule boundary with nothing buffered: a queued
			// datagram goes first.
			p.ch.Release()
			p.off = 0
			cx, d, ok, err := h.waitPacket(ctx)
			if err != nil {
				return Packet{}, err
			}
			if ok {
				p.cnt.recvDgram.Add(1)
				return Packet{Data: d, ContextID: cx, Datagram: true}, nil
			}
		}
		if !p.inValue {
			if err := p.readHeader(); err != nil {
				return Packet{}, p.fail(err)
			}
			if !p.inValue {
				if err := p.fill(ctx, true); err != nil {
					return Packet{}, p.readErr(err)
				}
				continue
			}
			if p.cur.typ == capsuleDatagram {
				if p.cur.payload <= uint64(cap(buf)) {
					p.dst, p.dstOwned = buf[:p.cur.payload], false
				} else {
					p.dst, p.dstOwned = make([]byte, p.cur.payload), true
				}
			}
		}
		avail := p.ch.Data[p.off:]
		k := min(uint64(len(avail)), p.cur.payload-p.got)
		if p.cur.typ == capsuleDatagram {
			copy(p.dst[p.got:], avail[:k])
		}
		p.off += int(k)
		p.got += k
		if p.got == p.cur.payload {
			p.inValue, p.hn, p.got = false, 0, 0
			if p.cur.typ != capsuleDatagram {
				p.cnt.skipped.Add(1)
				continue
			}
			pk := Packet{Data: p.dst, ContextID: p.cur.cx}
			p.dst = nil
			p.cnt.recvCapsule.Add(1)
			return pk, nil
		}
		if err := p.fill(ctx, false); err != nil {
			return Packet{}, p.readErr(err)
		}
	}
}

// readHeader moves header bytes from the chunk into hdr until the header
// is complete (inValue) or the chunk is used up.
func (p *PacketStream) readHeader() error {
	for {
		h, need, err := parseCapsuleHeader(p.hdr[:p.hn], p.max, packetUnknownLimit(p.max))
		if err != nil {
			return err
		}
		if need == 0 {
			p.cur, p.inValue, p.got = h, true, 0
			return nil
		}
		avail := p.ch.Data[p.off:]
		if len(avail) == 0 {
			return nil
		}
		k := copy(p.hdr[p.hn:p.hn+min(need, len(avail))], avail)
		p.hn += k
		p.off += k
	}
}

// fill replaces the used-up chunk with the stream's next bytes. The end of
// the stream inside a capsule is malformed.
func (p *PacketStream) fill(ctx context.Context, header bool) error {
	p.ch.Release()
	p.off = 0
	ch, err := p.st.h.readChunk(ctx, packetChunk)
	if errors.Is(err, io.EOF) && (p.inValue || header && p.hn > 0) {
		return errCapsuleTruncated
	}
	if err != nil {
		return err
	}
	p.ch = ch
	return nil
}

// readErr ends the call on err: a malformed stream is failed, an
// interruption keeps the capsule in progress, any other end is final.
func (p *PacketStream) readErr(err error) error {
	switch {
	case errors.Is(err, ErrMalformedPacket):
		return p.fail(err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, os.ErrDeadlineExceeded):
		if p.inValue && !p.dstOwned && p.dst != nil {
			// The caller may reuse its buffer before the next call.
			own := make([]byte, len(p.dst))
			copy(own, p.dst[:p.got])
			p.dst, p.dstOwned = own, true
		}
		return err
	}
	p.ch.Release()
	p.rerr = err
	return err
}

// fail ends a malformed stream with ZMUX_PACKET_ERROR in both directions.
func (p *PacketStream) fail(err error) error {
	p.ch.Release()
	p.dst = nil
	p.rerr = err
	h := p.st.h
	h.cancelWrite(StreamPacketError)
	h.cancelRead(StreamPacketError)
	return err
}

// Close finishes the sending part (FIN) after the capsules committed to
// the stream; capsules still queued are dropped (flow_closed) and a
// waiting WritePacket fails. Packets can still be read.
func (p *PacketStream) Close() error { return p.st.Close() }

// CancelWrite resets the sending part with code; queued and committed
// capsules are discarded.
func (p *PacketStream) CancelWrite(code StreamErrorCode) { p.st.CancelWrite(code) }

// CancelRead stops the receiving part with code.
func (p *PacketStream) CancelRead(code StreamErrorCode) { p.st.CancelRead(code) }

// Stats returns the stream's packet counts.
func (p *PacketStream) Stats() PacketStats {
	h := p.st.h
	var sc core.PacketSendStats
	h.c.locked(func() { sc = h.c.s.PacketStats(h.st) })
	c := &p.cnt
	return PacketStats{
		SentDatagrams: sc.SentDatagrams, SentCapsules: sc.SentCapsules,
		DroppedTooLarge: sc.DroppedTooLarge, DroppedLimited: sc.DroppedLimited,
		QueuedCapsules: sc.QueuedCapsules, DroppedOverflow: sc.DroppedOverflow,
		DroppedDeadline: sc.DroppedDeadline, DroppedClosed: sc.DroppedClosed,
		PendingCapsuleBytes: sc.PendingCapsuleBytes,
		ReceivedDatagrams:   c.recvDgram.Load(), ReceivedCapsules: c.recvCapsule.Load(),
		SkippedCapsules: c.skipped.Load(),
	}
}

// capsuleHeader is a parsed capsule header (wire.CapsuleHeader).
type capsuleHeader struct {
	typ, cx, payload uint64
	n                int // header bytes
}

func packetUnknownLimit(maxPayload int) uint64 { return min(MaxRecordSize, uint64(maxPayload)+8) }

// parseCapsuleHeader is wire.ParseCapsuleHeader with the package's errors.
func parseCapsuleHeader(b []byte, limit int, maxUnknown uint64) (capsuleHeader, int, error) {
	h, need, err := wire.ParseCapsuleHeader(b, limit, maxUnknown)
	switch {
	case errors.Is(err, wire.ErrCapsuleOversized):
		err = errCapsuleOversized
	case errors.Is(err, wire.ErrCapsuleTruncated):
		err = errCapsuleTruncated
	}
	return capsuleHeader{typ: h.Type, cx: h.Context, payload: h.Payload, n: h.Len}, need, err
}

// waitPacket waits until the stream has a datagram (returned, ok true) or
// bytes or its end to read (ok false).
func (h *handle) waitPacket(ctx context.Context) (uint64, []byte, bool, error) {
	h.rmu.Lock()
	defer h.rmu.Unlock()
	h.dmu.Lock()
	defer h.dmu.Unlock()
	c := h.c
	var cx uint64
	var d []byte
	var ok bool
	err := h.awaitRead(ctx, waitPacket, func() (bool, error) {
		c.s.SetNow(c.clk.now()) // sojourns are current (DatagramQueueDelay)
		if cx, d, ok = c.s.RecvStreamDatagram(h.st); ok {
			return true, nil
		}
		n, end := c.s.ReadReady(h.st)
		return n > 0 || end, nil
	})
	return cx, d, ok, err
}

// tryPacket returns a queued stream datagram without waiting.
func (h *handle) tryPacket() (uint64, []byte, bool) {
	h.rmu.Lock()
	defer h.rmu.Unlock()
	return lockedTriple(h.c, func() (uint64, []byte, bool) {
		h.c.s.SetNow(h.c.clk.now()) // sojourns are current (DatagramQueueDelay)
		return h.c.s.RecvStreamDatagram(h.st)
	})
}
