package core

import (
	"sync"
	"sync/atomic"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// SpliceReadState describes the application byte coordinate of the next
// read and any announced FIN or reset boundary.
type SpliceReadState struct {
	Reset                  *StreamError
	Ready, Offset, ResetAt uint64
	End, FIN               bool
}

func (s *Session) SpliceReadState(st *Stream) SpliceReadState {
	r := &st.rcv
	n, end := s.ReadReady(st)
	state := SpliceReadState{Ready: n, Offset: st.cnt.appRead, End: end, FIN: r.finKnown && !r.reset}
	if r.reset {
		state.Reset = r.errState
		state.ResetAt = st.ext.resetRel - min(st.ext.resetRel, r.preSize)
	}
	return state
}

// SpliceBindable reports whether the application's two halves are
// available for a relay. A pending peer FIN or reset is still readable.
func (s *Session) SpliceBindable(st *Stream) bool {
	read, write := st.AppDirections()
	return read && write
}

// SpliceWriteOffset includes data written by the application before splice.
// The protocol core adds the wire preamble when encoding the boundary.
func (s *Session) SpliceWriteOffset(st *Stream) uint64 { return st.snd.appWritten }

// SpliceResetBoundary preserves a complete application prefix without
// extending it to an incomplete capsule. An earlier application promise
// remains valid.
func (s *Session) SpliceResetBoundary(st *Stream, boundary uint64) {
	sp := &st.snd
	sp.boundary = max64(sp.boundary, min64(sp.appWritten, boundary))
	sp.hasBound = true
}

// SpliceResetAt reports whether the peer can receive RESET_STREAM_AT.
func (s *Session) SpliceResetAt() bool { return s.peer.Has&wire.HasResetAt != 0 }

func (s *Session) canUseCapsule(st *Stream, cx uint64, size int, strict bool, deadline, now Time) bool {
	if strict || st == nil || st.flowEnded() || s.err != nil || deadline <= now ||
		s.datagramExhausted() || cx > varint.MaxVarint {
		return false
	}
	return size > s.streamDatagramLimit(st, cx)
}

// streamDatagramLimit returns the payload bound a DATAGRAM of st can be sent
// with now: the negotiated frame limit capped by the records and carrier
// channels of the paths. Until the session is established it is the most any
// record holds.
func (s *Session) streamDatagramLimit(st *Stream, cx uint64) int {
	if !s.Established() {
		return wire.MaxRecordSize - 1
	}
	if !s.feat.Family || s.peerMaxDgram == 0 || !st.bidi {
		return -1
	}
	return s.datagramPayloadNow(varint.SizeVarint(s.datagramStreamID(st)+1)+varint.SizeVarint(cx), 0)
}

// SpliceFlushPrefix starts the ordinary-reset fallback and returns the wire
// target for the complete application prefix.
func (s *Session) SpliceFlushPrefix(st *Stream, boundary uint64) (uint64, error) {
	_, err := s.Flush(st)
	if err != nil {
		return 0, err
	}
	return st.snd.preLen + boundary, nil
}

// SpliceDatagramClass prices the group in the target's current state before
// the direction asks its limiter. Admission rechecks the choice under lock.
func (s *Session) SpliceDatagramClass(r DatagramRequest, members []DatagramGroupMember) (DatagramAdmission, error) {
	plan, class, err := s.planDatagramGroup(r, members)
	if r.Egress != nil && err == nil {
		*r.Egress = plan.egress
	}
	return class, err
}

// DatagramGroupMember is an owned view of one child of a transformed datagram.
type DatagramGroupMember struct {
	Payload []byte
	Backing *Buf
	Queued  bool
}

func (s *Session) planDatagramGroup(r DatagramRequest, members []DatagramGroupMember) (datagramPlan, DatagramAdmission, error) {
	largest := 0
	for _, member := range members {
		largest = max(largest, len(member.Payload))
	}
	plan, result, err := s.planDatagram(r, largest)
	if err == nil && r.Representation != CapsuleOnly && (!plan.egress.Guarded() || result == DatagramQueued) && s.feat.Family && s.dg != nil &&
		uint64(len(members)) > datagramSequenceSpace-s.dg.nextSequence {
		return plan, DatagramRefused, s.rejectDatagram(DatagramDropSequenceExhausted)
	}
	return plan, result, err
}

// AdmitDatagramGroup chooses one representation and reserves all children
// before any child can enter the datagram queue.
func (s *Session) AdmitDatagramGroup(r DatagramRequest, members []DatagramGroupMember) (DatagramAdmission, error) {
	for i := range members {
		members[i].Queued = false
	}
	plan, result, err := s.planDatagramGroup(r, members)
	if r.Egress != nil && err == nil {
		*r.Egress = plan.egress
	}
	if err != nil || result != DatagramQueued {
		return result, err
	}
	s.pruneDatagramHeads()
	d := s.dgState()
	total := 0
	for _, member := range members {
		total += len(member.Payload)
	}
	if !s.sendFits(r.Stream, len(members), total) {
		return DatagramRefused, s.rejectDatagram(DatagramDropQueueOverflow)
	}
	type child struct {
		layout originalLayout
		view   dgramView
	}
	var one [1]child
	children := one[:]
	if len(members) != 1 {
		children = make([]child, len(members))
	}
	var need int64
	for i, member := range members {
		r.Payload, r.Backing = member.Payload, member.Backing
		children[i].layout = s.originalLayout(r, plan.prefixLen)
		need += children[i].layout.cost()
	}
	if !s.fundWhole(s.datagramMemory, need, int64(len(members))*originalCost, false, r.Funding, r.prior) {
		return DatagramRefused, s.refuseForMemory(r, len(members))
	}
	var copied uint64
	late := false
	defer func() {
		for i := range children {
			children[i].view.unref()
		}
	}()
	for i, m := range members {
		view, n := children[i].layout.allocate(s.datagramMemory, plan.prefix[:plan.prefixLen], m.Payload)
		children[i].view = view
		copied += uint64(n)
		late = late || s.originalLate(r.Stream, plan, view)
	}
	if late {
		return DatagramRefused, s.rejectDatagram(DatagramDropDeadline)
	}
	if err := s.pinDatagramStream(r.Stream); err != nil {
		return DatagramRefused, err
	}
	s.evictCopiesFor(len(members), total)
	first := 0
	if f := d.flows[r.Stream]; f != nil {
		first = len(f.queue)
	}
	var f *datagramFlow
	for i := range members {
		r.Payload = members[i].Payload
		entry := s.datagramEntry(r, plan, children[i].view, d)
		s.attachDatagramHandoff(&entry, r)
		f = d.appendDatagram(entry)
		members[i].Queued = true
	}
	if f != nil {
		s.routeEnqueuedDatagrams(f, first)
	}
	if r.PayloadCopied != nil {
		*r.PayloadCopied += copied
	}
	return DatagramQueued, nil
}

// SpliceReadBudget describes the destination reservation before a read.
// Existing roots need no additional capacity in the assembly.
type SpliceReadBudget struct {
	Remaining int
	Existing  map[*Buf]struct{}
	// When the input needs a queue slot, an existing queue root is free there.
	ForQueue       bool
	QueueRemaining int
	Queued         map[*Buf]int
}

func (r SpliceReadBudget) fits(b *Buf) bool {
	_, shared := r.Existing[b]
	return (shared || cap(b.B) <= r.Remaining) && (!r.ForQueue || r.Queued[b] > 0 || cap(b.B) <= r.QueueRemaining)
}

func (r SpliceReadBudget) fitsNew(capacity int) bool {
	return capacity <= r.Remaining && (!r.ForQueue || capacity <= r.QueueRemaining)
}

// PeekSplice pins the first immutable range without advancing credit.
// A packed or unlendable range may need a bounded independent copy.
// The stream's application offset is the generation of this range.
func (s *Session) PeekSplice(st *Stream, off uint64, limit, backing int) (Span, bool) {
	if off != st.cnt.appRead || limit <= 0 || st.rcv.stopped {
		return Span{}, false
	}
	ready, _ := s.ReadReady(st)
	limit = min(limit, int(min(ready, uint64(limit))), backing)
	if limit <= 0 {
		return Span{}, false
	}
	r := &st.rcv
	v := r.buf.front(r.readOff, limit)
	if r.buf.slab == nil && cap(v.Buf.B) <= backing {
		if a := r.buf.memory.accountFor(v.Buf); a != nil && v.Buf.borrowRoot(a) {
			return v, false
		}
	}
	b := NewBuf(make([]byte, v.Len()))
	copy(b.B, v.Bytes())
	return b.Span(0, v.Len()), true
}

// CommitSplice advances only the accepted part of the current range.
// Repacking can change the backing while the pinned bytes remain valid.
// A reset may have cut the range since the peek: what is left of it is
// consumed, and SpliceReadState reports the reset.
func (s *Session) CommitSplice(st *Stream, off uint64, n int) bool {
	if off != st.cnt.appRead || n <= 0 {
		return false
	}
	ready, _ := s.ReadReady(st)
	if uint64(n) > ready {
		if !st.rcv.reset {
			return false
		}
		n = int(ready)
		if n == 0 {
			return true
		}
	}
	took, _, _, err := s.consume(st, nil, n, true, &spliceRead{commit: true})
	return err == nil && took == n
}

// SpliceReadChunk transfers the receive loan at the same commit that advances
// credit. A refusal leaves the entire range available to an ordinary read.
func (s *Session) SpliceReadChunk(st *Stream, limit int, budget SpliceReadBudget) (Span, *SpliceLease, bool, error) {
	read := spliceRead{budget: budget}
	_, v, fin, err := s.consume(st, nil, max(0, limit), true, &read)
	return v, read.lease, fin, err
}

type spliceRead struct {
	commit bool
	budget SpliceReadBudget
	lease  *SpliceLease
}

// SpliceLease holds the external pin and descriptor transferred with an
// input range. Its children share both until the final range is released.
// The session's physical allowance covers ordinary and transferred pins.
type SpliceLease struct {
	account *recvAccount
	root    *Buf
	refs    atomic.Int64
}

// Reuse descriptors after the last child releases its view. Cleared
// descriptors retain neither a receive account nor a backing allocation.
var spliceLeasePool = sync.Pool{New: func() any { return new(SpliceLease) }}

func (a *recvAccount) spliceLease(b *Buf) *SpliceLease {
	if a == nil || !b.borrow() {
		return nil
	}
	a.spliceMu.Lock()
	defer a.spliceMu.Unlock()
	if a.splicePins == nil {
		a.splicePins = make(map[*Buf]int)
	}
	a.splicePins[b]++
	lease := spliceLeasePool.Get().(*SpliceLease)
	lease.account, lease.root = a, b
	lease.refs.Store(1)
	return lease
}

func (l *SpliceLease) Retain() {
	if l != nil {
		l.refs.Add(1)
	}
}
func (l *SpliceLease) Release() {
	if l == nil || l.refs.Add(-1) != 0 {
		return
	}
	a, b := l.account, l.root
	a.spliceMu.Lock()
	a.splicePins[b]--
	if a.splicePins[b] == 0 {
		delete(a.splicePins, b)
	}
	a.spliceMu.Unlock()
	b.ReturnView()
	l.account, l.root = nil, nil
	spliceLeasePool.Put(l)
}

func (rb *recvBuf) takeSplice(off uint64, limit int, read *spliceRead) (int, Span, error) {
	if read.commit {
		for used := 0; used < limit; {
			pos := off + uint64(used)
			n := rb.front(pos, limit-used).Len()
			if n == 0 {
				return used, Span{}, ErrInvalid
			}
			rb.advance(pos, n)
			used += n
		}
		return limit, Span{}, nil
	}
	v := rb.front(off, limit)
	n := v.Len()
	if n == 0 {
		return 0, Span{}, nil
	}
	if rb.slab != nil {
		v = rb.loanSpan(v)
		if v.Buf == nil {
			return 0, Span{}, ErrReceiveLoanLimit
		}
		defer v.Buf.Unref()
	}
	b := v.Buf
	lease := rb.memory.accountFor(b).spliceLease(b)
	if lease == nil {
		return 0, Span{}, ErrReceiveLoanLimit
	}
	if !read.budget.fits(b) {
		lease.Release()
		return 0, Span{}, ErrReceiveLoanLimit
	}
	read.lease = lease
	b.Ref()
	rb.advance(off, n)
	return n, v, nil
}

func (s *Session) spliceDatagramHead(st *Stream) *streamDgrams {
	q := st.dg
	if q == nil {
		return nil
	}
	if q.expiry.index != 0 && q.expiry.at <= s.now {
		s.expireFlowItems(st, s.now)
	}
	for len(q.q) > 0 && q.cd.drop(q.at[0], s.now, s.cfg.DgramTarget, len(q.q) == 1) {
		if e := s.popStreamDatagram(q); e.buf != nil {
			e.buf.Unref()
		}
		s.stats.DatagramReceiveDrops.CoDel++
		s.dropRecv(1)
		st.x().dgDropped++
	}
	if len(q.q) == 0 {
		q.cd.idle()
		return nil
	}
	return q
}

// SpliceDatagramInput is the result of a single committed source read.
type SpliceDatagramInput struct {
	Data     []byte
	Backing  *Buf
	Lease    *SpliceLease
	Context  uint64
	Order    uint64 // the arrival position SpliceDatagramMark compares with
	Expires  Time
	Copied   int
	TooLarge bool
}

// SpliceDatagramMark is the arrival position of the newest datagram.
func (s *Session) SpliceDatagramMark() uint64 {
	if s.dg == nil {
		return 0
	}
	return s.dg.recvOrder
}

// SpliceDatagramBefore reports whether a datagram of st that arrived no
// later than mark is still queued.
func (s *Session) SpliceDatagramBefore(st *Stream, mark uint64) bool {
	return st.dg != nil && len(st.dg.q) != 0 && st.dg.q[0].order <= mark
}

// TakeSpliceDatagram checks the external borrow and destination room before
// retiring the receive charge. Oversized input can be consumed as a drop
// without borrowing its backing or allocating a copy.
func (s *Session) TakeSpliceDatagram(st *Stream, maxPayload int, budget SpliceReadBudget) (SpliceDatagramInput, bool) {
	q := s.spliceDatagramHead(st)
	if q == nil {
		return SpliceDatagramInput{}, false
	}
	e := q.q[0]
	in := SpliceDatagramInput{Data: e.data, Backing: e.buf, Expires: e.expires, Context: e.context, Order: e.order}
	if len(e.data) > maxPayload {
		in.TooLarge, in.Backing, in.Data = true, nil, nil
	} else if b := e.buf; b != nil {
		a := s.conn.rx.accountFor(b)
		lease := a.spliceLease(b)
		//goland:noinspection GoMaybeNil // a is dereferenced only when lease != nil, which needs a != nil
		if lease == nil {
			s.dg.spliceBorrowRefused++
		} else if used := a.loaned.Load(); used > 0 {
			s.dg.spliceBorrowPeak = max(s.dg.spliceBorrowPeak, uint64(used))
		}
		switch {
		case lease != nil && budget.fits(b):
			in.Lease = lease
			root := s.dg.recvBacking[b]
			if root.items != 0 && !root.transferred {
				root.transferred = true
				s.dg.recvBacking[b] = root
				s.dg.spliceTransfers += uint64(cap(b.B))
			}
		default:
			lease.Release()
			if !budget.fitsNew(len(e.data)) {
				return SpliceDatagramInput{}, false
			}
			in.Backing = copyBacking(s.datagramMemory, e.data)
			if in.Backing == nil {
				return SpliceDatagramInput{}, false
			}
			in.Data, in.Copied = in.Backing.B, len(e.data)
		}
	} else if len(e.data) != 0 {
		if !budget.fitsNew(cap(e.data)) {
			return SpliceDatagramInput{}, false
		}
		in.Backing = NewBuf(e.data)
	}
	s.consumeStreamDatagram(st, q)
	if e.buf != nil && in.Backing != e.buf {
		e.buf.Unref()
	}
	return in, true
}

func (q *streamDgrams) armExpiry() {
	next := Never
	for _, e := range q.q {
		if e.expires != 0 {
			next = min(next, e.expires)
		}
	}
	q.deadlines.Set(&q.expiry, next)
}

func (s *Session) expireFlowItems(st *Stream, now Time) {
	q := st.dg
	keep, size := 0, uint64(0)
	for i, e := range q.q {
		if e.expires == 0 || e.expires > now {
			q.q[keep], q.at[keep] = e, q.at[i]
			keep++
			continue
		}
		size += e.cost()
		if !q.detached {
			s.unaccountReceivedDatagram(e)
		}
		if e.buf != nil {
			e.buf.Unref()
		}
		q.expired++
		s.stats.DatagramReceiveDrops.Expiry++
		st.x().dgDropped++
		s.dropRecv(1)
	}
	clear(q.q[keep:])
	q.q, q.at = q.q[:keep], q.at[:keep]
	q.shrink(s.dg, size)
	if q.deadlines != nil {
		q.armExpiry()
	}
}

// SpliceReceiveState describes the source ledger at a read boundary.
type SpliceReceiveState struct {
	Held, Transferred, PeakBorrowed, BorrowRefused, Expired uint64
	Queued                                                  int
	OwnsRoot, SpliceOwnsRoot                                bool
}

func (s *Session) SpliceReceiveState(st *Stream, b *Buf) (v SpliceReceiveState) {
	if d := s.dg; d != nil {
		v.Held, v.Transferred, v.PeakBorrowed, v.BorrowRefused = d.recvCapacity, d.spliceTransfers, d.spliceBorrowPeak, d.spliceBorrowRefused
		for root := range d.recvBacking {
			if root.hasSpliceLease() {
				v.Held -= uint64(cap(root.B))
			}
		}
		v.SpliceOwnsRoot = b.hasSpliceLease()
		v.OwnsRoot = !v.SpliceOwnsRoot && d.recvBacking[b].items != 0
	}
	if q := st.dg; q != nil {
		v.Queued, v.Expired = len(q.q), q.expired
	}
	return v
}

func (b *Buf) hasSpliceLease() bool {
	if b == nil {
		return false
	}
	a := b.account.Load()
	if a == nil {
		return false
	}
	a.spliceMu.Lock()
	defer a.spliceMu.Unlock()
	return a.splicePins[b] != 0
}
