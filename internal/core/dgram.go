package core

import (
	"container/list"
	"math"
	"runtime"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// dgramState holds the datagram queues.
type dgramState struct {
	receiveDeadlines                                       DeadlineQueue[*Stream]
	spliceTransfers, spliceBorrowPeak, spliceBorrowRefused uint64
	flows                                                  map[*Stream]*datagramFlow
	recvBacking                                            map[*Buf]datagramReceiveRoot
	heldIDs                                                map[uint64]*pendingFlow
	reportTimers                                           DeadlineQueue[datagramReport]
	expiry                                                 DeadlineQueue[datagramExpiry]
	reportTimes                                            []Time
	reportFrame                                            []byte
	reportRanges                                           []byte
	active, waiting, check                                 []*datagramFlow
	oldest                                                 DeadlineQueue[evictSource] // keyed by admission
	turns                                                  Time                       // the last turn given to a flow
	trim                                                   Deadline[datagramExpiry]   // while pressure lasts
	looseCount, looseBytes                                 int                        // queued capsules without a blocking writer
	recv                                                   []receivedDgram
	recvAt                                                 []Time // when each of recv was queued
	recvW                                                  []*Signal
	sendW                                                  []datagramWait
	limited                                                map[*Stream]*pendingFlow
	held, requests                                         list.List
	largest                                                recvHeap
	session                                                recvRank
	recvOrder                                              uint64
	window                                                 datagramWindow
	pathGate                                               gate
	recvCd                                                 codel // the session queue's sojourn bound
	reportLimit                                            int
	copyCount, copyBytes                                   int
	nextSequence                                           uint64
	nextAdmission                                          uint64
	capsuleCount, capsuleBytes                             int
	sendCount, sendBytes                                   int
	idleFlow                                               *datagramFlow
	nativeCount, nativeBytes                               int // datagrams and copies retained by channel receipts
	recvEntries                                            uint64
	recvCapacity                                           uint64
	recvSize                                               uint64 // sum of all receive queues, receiveEntryCost included
	reportWoken                                            bool
}

// receivedDgram stores parsed Context separately. While in the source
// session its backing is accounted once, irrespective of queue aliases.
type receivedDgram struct {
	at      Time
	funded  bool
	private bool // exact payload allocated by retainReceivedDatagram
	order   uint64
	expires Time
	buf     *Buf
	data    []byte
	context uint64
}

type datagramReceiveRoot struct {
	items       int
	transferred bool
}

func (s *Session) retainReceivedDatagram(cx uint64, data []byte, buf *Buf) (receivedDgram, bool) {
	d := s.dgState()
	if !s.datagramMemory.adjust(receiveEntryCost) {
		s.packetStats().DatagramsDroppedResource++
		return receivedDgram{}, false
	}
	d.recvEntries++
	p := receivedDgram{data: data, context: cx, funded: true}
	if len(data) == 0 {
		p.data = nil
		return p, true
	}
	if buf == nil || d.recvBacking[buf].items == 0 && uint64(cap(buf.B)) > s.cfg.DgramRecvSize-min64(d.recvCapacity, s.cfg.DgramRecvSize) ||
		!sameDomain(buf.memory.Load(), s.datagramMemory) || !buf.charge(s.datagramMemory) {
		if s.datagramMemory == nil {
			p.data = append([]byte(nil), data...)
			return p, true
		}
		buf = copyBacking(s.datagramMemory, data)
		if buf == nil {
			s.packetStats().DatagramsDroppedResource++
			s.unaccountReceivedDatagram(p)
			return receivedDgram{}, false
		}
		p.data = buf.B
		p.private = true
	} else {
		buf.Ref()
	}
	p.buf = buf
	if d.recvBacking == nil {
		d.recvBacking = make(map[*Buf]datagramReceiveRoot)
	}
	root := d.recvBacking[buf]
	if root.items == 0 {
		d.recvCapacity += uint64(cap(buf.B))
	}
	root.items++
	d.recvBacking[buf] = root
	return p, true
}

func (s *Session) unaccountReceivedDatagram(p receivedDgram) {
	if p.funded {
		s.dg.recvEntries--
		s.datagramMemory.adjust(-receiveEntryCost)
	}
	if p.buf == nil {
		return
	}
	d := s.dg
	root := d.recvBacking[p.buf]
	if root.items--; root.items != 0 {
		d.recvBacking[p.buf] = root
	} else {
		delete(d.recvBacking, p.buf)
		d.recvCapacity -= uint64(cap(p.buf.B))
	}
}

func (s *Session) dropReceivedDatagram(p receivedDgram) {
	s.unaccountReceivedDatagram(p)
	if p.buf != nil {
		p.buf.Unref()
	}
}

func (p receivedDgram) relinquish() []byte {
	if p.buf == nil {
		return p.data
	}
	if p.private && p.buf.Refs() == 1 {
		p.buf.Unref()
		return p.data
	}
	b := append([]byte(nil), p.data...)
	p.buf.Unref()
	return b
}

// outDgram is a queued datagram: its encoded data (flow prefix + payload)
// and, for a stream datagram, its stream, whose opening frame it must not
// overtake.
type outDgram struct {
	egress    PacketEgressSelection
	reserved  *pipeShape
	st        *Stream
	handoff   *Handoff
	data      dgramView
	opts      DatagramOptions
	deadline  Time
	wait      queuedWait
	admission uint64
	n         int  // payload bytes (data without the flow and context prefix)
	at        Time // when it was queued (DgramTarget)
}

// countSent counts a datagram handed to the carrier of p.
func (s *Session) countSent(p *Pipe, st *Stream, n int) {
	p.datagramBytesSent += uint64(n)
	s.stats.DatagramsSent++
	s.stats.DatagramBytesSent += uint64(n)
	if st != nil {
		c := st.x()
		c.dgSent++
		c.dgBytesSent += uint64(n)
	}
}

// ChannelOut is a channel datagram that PollChannel hands to the driver:
// Frame is sent outside the lock, Failed set when the carrier refused it,
// and ChannelDone then counts it.
type ChannelOut struct {
	*channelReceipt
	Frame                    []byte
	Deadline                 Time
	Failed, Expired, Unknown bool
	TooLarge                 bool // refused for its size
}

// A value copied by an adapter keeps the original completion identity.
type channelReceipt struct {
	backing *Buf
	pipe    *Pipe
	shape   *pipeShape
	pay     shapeacct.Payment // the increment: its padding
	second  int64             // its dispatch bin
	handoff *Handoff
	stream  *Stream
	obs     obsDispatch
	flow    *datagramFlow
	payload int
	seq     uint64
	charged int64
	replica bool

	// What an original needs to return to its queue.
	records   bool  // a record may carry it as well
	head      uint8 // bytes of its data before the payload: three varints at most
	admission uint64
	at        Time
}

// ready reports whether the datagram may go now; dead reports one of a
// stream that will never open (cancelled before its first frame).
func (o *outDgram) ready() (ok, dead bool) {
	if o.st == nil || o.st.opened {
		return true, false
	}
	return false, o.st.cancelled
}

func (d *dgramState) wakeAll(s *Session) {
	for _, w := range d.recvW {
		s.wake(w)
	}
	d.recvW = nil
	for _, w := range d.sendW {
		w.sig.Funding.Cancel()
		s.wake(w.sig)
	}
	d.sendW = nil
}

func (c ChannelUse) resolved() bool {
	return c.Limit > 0 || c.Limit == carrierio.UnknownDatagramLimit
}

// size is the largest channel datagram the path takes: the room, which
// follows the path MTU, or the hard limit while the channel takes none.
func (c ChannelUse) size() int {
	if c.Room <= 0 {
		return c.Limit
	}
	if c.Limit < 0 {
		return c.Room
	}
	return min(c.Limit, c.Room)
}

// supports reports whether a datagram may use the channel when it is ready.
func (c ChannelUse) supports(n int) bool {
	size := c.size()
	return size < 0 || size > 0 && wire.ChannelDatagramLen(c.HasID, c.ID, n) <= size
}

// takes reports whether a DATAGRAM fits in the current room.
func (c ChannelUse) takes(n int) bool {
	return c.Room > 0 && wire.ChannelDatagramLen(c.HasID, c.ID, n) <= c.Room
}

// channelOf reads the attachment's latest capacity snapshot.
func (s *Session) channelOf(p *Pipe) ChannelUse {
	if !s.feat.CarrierDatagrams || p == nil || p.out == nil || p.out.failed {
		return ChannelUse{}
	}
	l := p.out.lane(0)
	if l == nil || !l.info.Channel {
		return ChannelUse{}
	}
	c := p.chUse
	if c.Limit == carrierio.UnknownDatagramLimit {
		// The peer limits the frame. The Pipe Stream ID is outside it.
		id := wire.ChannelDatagramLen(c.HasID, c.ID, 0) - 1
		c.Limit = int(min(s.peerMaxDgram+uint64(id), uint64(math.MaxInt)))
		c.Room = min(c.Room, c.Limit)
	}
	return c
}

// A capacity snapshot may briefly have no usable channel. Retain its last
// resolved binding so a changed stream ID still expires the old evidence.
type datagramChannelBinding struct {
	id           uint64
	hasID, known bool
}

func (s *Session) updateDatagramChannel(p *Pipe, use ChannelUse) {
	if !use.resolved() {
		return
	}
	binding := datagramChannelBinding{hasID: use.HasID, known: true}
	if use.HasID {
		binding.id = use.ID
	}
	if p.chBinding.known && p.chBinding != binding {
		if p.sh != nil {
			p.sh.cancelNative(shaping.ReasonStaleGeneration)
		}
		s.expireDatagramSource(p, true)
	}
	p.chBinding = binding
}

// SetChannelSignal sets the signal that wakes the sender of a pipe's
// datagram channel.
func (s *Session) SetChannelSignal(pipe uint64, sig *Signal) {
	if p := s.pipe(pipe); p != nil {
		p.chSig = sig
		p.chUse, p.chRoom = ChannelUse{Limit: -1}, 0
	}
}

// PollChannel appends to dst the channel datagrams due on the datagram
// channel of pipe, each a new slice the driver sends outside the lock and
// in order; live is false once the pipe can send no
// more. use is what the channel takes now, read by the driver outside the
// lock; the core decides with it until the next poll. ChannelDone counts
// the datagrams once the driver tried them.
func (s *Session) PollChannel(pipe uint64, use ChannelUse, dst []ChannelOut, now Time) (_ []ChannelOut, live bool) {
	s.SetNow(now)
	p := s.pipe(pipe)
	if p == nil || p.out == nil || p.out.failed || s.state >= StateClosing {
		return dst, false
	}
	if p.chUse != use || !p.chBinding.known && use.resolved() {
		if p.sh != nil {
			p.sh.settleNativeCopyDelay()
		}
		s.updateDatagramChannel(p, use)
		same := p.chUse
		same.Room = use.Room
		roomOnly := same == use && (use.Room <= 0 || use.Room >= p.chRoom)
		p.chUse = use
		if use.Room > 0 {
			p.chRoom = use.Room
		}
		if p.sh != nil {
			p.sh.startNativeCopyDelay(s.channelOf(p))
		}
		s.noteDatagramRoute(roomOnly)
		s.pruneDatagramHeads()
		s.wakeDatagramCopy(p)
	}
	if !s.Established() || !maySend(p, false) {
		return dst, true
	}
	ch := s.channelOf(p)
	ps := p.sh
	if ps != nil && ps.native.pending() {
		ps.validateNative(ch)
	}
	if ps != nil && ps.delayActive {
		ps.refreshRecordCopyDelay()
	}
	s.pruneDatagramHeads()
	if ch.Room <= 0 || s.dg == nil || s.dg.sendCount == 0 && p.datagramCopies.n == 0 {
		return dst, true
	}
	if s.shp != nil {
		ps = s.shapeOf(p)
		if ps != nil {
			ps.shapeEventsDue(s.now)
		}
	}
	for {
		var f *datagramFlow
		if ps != nil && ps.native.pending() {
			f = ps.native.flow
		} else if !s.datagramExhausted() {
			f = s.nextDatagram(p, true, 7)
		}
		if f != nil {
			f.advancePass()
			if s.datagramCoDel(f) {
				continue
			}
			o := &f.queue[0]
			if !ch.takes(s.datagramDataLen(o)) {
				if ps == nil || !ps.native.pending() {
					// A wider Sequence can outgrow the path its head was given.
					s.undoPass(f)
					s.routeDatagram(f)
					if f.route.pipe != p || !f.route.channel {
						s.pruneDatagramHeads()
						continue
					}
				}
				break
			}
			if o.reserved != nil && o.reserved != ps {
				o.reserved.clearNative()
			}
			var pm shapeacct.Payment
			pad, clipped, ready := s.nativePadding(ps, ch, s.datagramDataLen(o), f, nil, o.deadline, &pm)
			if !ready {
				break
			}
			data := s.datagramData(o)
			out, ok := s.channelOut(p, ps, ch, data, pad, &pm, clipped, o.st, o.n, o.handoff, s.dg.nextSequence, o.deadline, f)
			if !ok {
				s.dropDatagram(f, DatagramDropMemory)
				continue
			}
			out.head, out.admission, out.at = uint8(len(data.head)), o.admission, o.at
			out.records = o.opts.Carrier != DatagramRequireNative && !o.egress.Guarded()
			dst = append(dst, out)
			s.commitDatagram(p, o, data, true)
			s.removeDatagram(f, true)
		} else {
			c := s.useDatagramCopy(p, true)
			if c == nil {
				break
			}
			var pm shapeacct.Payment
			pad, clipped, ready := s.nativePadding(ps, ch, c.data.len(), nil, c, c.deadline, &pm)
			if !ready {
				break
			}
			out, ok := s.channelOut(p, ps, ch, c.data, pad, &pm, clipped, c.st, c.payload, c.handoff, c.sequence, c.deadline, nil)
			if !ok {
				s.removeDatagramCopy(p)
				s.stats.DatagramCopyBudgetDropped++
				continue
			}
			dst = append(dst, out)
			s.countDatagramCopy(p, true)
		}
		// A planner observes the outcome of this dispatch before selecting the
		// next unit. Keep the batched channel path for sessions without one.
		if ps != nil && (ps.datagram != nil || ps.caps&shaping.CapOutbound != 0) {
			break
		}
	}
	return dst, true
}

// channelOut dispatches a channel datagram with pad bytes of padding, which
// pm reserved; clipped is the padding its charge could not pay.
func (s *Session) channelOut(p *Pipe, ps *pipeShape, ch ChannelUse, data dgramView, pad int, pm *shapeacct.Payment, clipped uint64, st *Stream, n int, handoff *Handoff, seq uint64, deadline Time, flow *datagramFlow) (ChannelOut, bool) {
	b := s.book()
	nBytes := int64(wire.ChannelDatagramLen(ch.HasID, ch.ID, data.len()) + pad)
	frame, backing := data.nativeBacking(ch, pad, int(nBytes))
	if backing == nil && !s.datagramMemory.adjust(nBytes) {
		b.Settle(pm)
		return ChannelOut{}, false
	}
	b.Commit(pm)
	if clipped != 0 {
		b.Clip(scopeOf(p), clipped)
	}
	s.datagramDispatchPending(p, seq)
	// Transfer the queue charge to the receipt before removing the entry.
	s.dg.nativeCount++
	s.dg.nativeBytes += n
	if flow != nil {
		flow.nativeCount++
		flow.nativeBytes += n
	}
	if backing == nil {
		frame = data.channelDatagram(ch, pad)
	}
	var obs obsDispatch
	if p.sh != nil && p.sh.sh != nil {
		obs = p.sh.obs.dispatch(len(frame))
	}
	return ChannelOut{Frame: frame, Deadline: deadline, channelReceipt: &channelReceipt{backing: backing, stream: st, payload: n,
		replica: flow == nil, flow: flow, pipe: p, seq: seq, shape: ps, pay: *pm, second: s.shapeSecond(), handoff: handoff.hold(), charged: nBytes, obs: obs}}, true
}

// ChannelDone counts the channel datagrams of out that PollChannel
// returned: sent, or dropped when the carrier refused them.
func (s *Session) ChannelDone(out []ChannelOut, now Time) {
	s.SetNow(now)
	for i := range out {
		x := &out[i]
		if x.channelReceipt == nil || x.pipe == nil {
			continue
		}
		requeued := x.Failed && x.TooLarge && !x.Expired && s.requeueAsRecord(x)
		if !requeued {
			x.handoff.datagramDone(!x.Failed)
		}
		x.handoff = nil
		if x.Failed {
			x.obs.progress(0, true)
		} else {
			x.obs.progress(len(x.Frame), true)
		}
		s.datagramDispatchDone(x.pipe, x.seq, x.Failed)
		switch {
		case x.Failed:
			reason := shaping.ReasonCarrierRejected
			if x.Expired {
				reason = shaping.ReasonApplicationExpired
			}
			s.shapeReason(reason)
			switch {
			case requeued:
			case x.replica:
				s.stats.DatagramCopyPathDropped++
			case x.Expired || x.Deadline <= s.now:
				s.countSendDrop(DatagramDropDeadline)
			case x.TooLarge:
				s.countSendDrop(DatagramDropTooLarge)
			default:
				s.countSendDrop(DatagramDropCarrier)
			}
		case x.replica:
			s.stats.DatagramCopiesSent++
			s.stats.DatagramCopyBytes += uint64(x.payload)
			x.pipe.datagramBytesSent += uint64(x.payload)
		default:
			s.countSent(x.pipe, x.stream, x.payload)
			s.earnOwn(x.pipe, uint64(x.payload))
		}
		b := s.book()
		if !x.Failed {
			extra := x.pay.Left()
			b.Ordinary(scopeOf(x.pipe), x.second, uint64(x.charged)-extra, false)
			b.Prove(&x.pay, extra)
			b.Settle(&x.pay)
			if !x.replica {
				s.outbound(x.shape, 0, len(x.Frame), shaping.NativeDatagram, true, false)
			}
			s.stats.DatagramsSentChannel++
			if s.pipe(x.pipe.id) == x.pipe {
				s.memberBytes(x.pipe, true, uint64(len(x.Frame)))
			}
		} else {
			if x.Unknown {
				b.Unknown(&x.pay, x.pay.Left())
			}
			b.Settle(&x.pay)
		}
		switch {
		case requeued: // the entry holds the storage
		case x.backing != nil:
			x.backing.Unref()
		default:
			s.datagramMemory.adjust(-x.charged)
		}
		x.backing = nil
		s.dg.nativeCount--
		s.dg.nativeBytes -= x.payload
		if f := x.flow; f != nil {
			f.nativeCount--
			f.nativeBytes -= x.payload
			s.dg.releaseDatagramFlow(f)
		}
		s.wakeSendRoom(1)
		x.pipe, x.shape, x.flow = nil, nil, nil
	}
}

// ReceiveChannelDatagram processes a channel datagram received for pipe,
// its Pipe Stream ID removed. It is not a record: it
// advances no PIPE_ACK position, is not charged to the no-effect budget
// and restarts no idle timer.
func (s *Session) ReceiveChannelDatagram(pipe uint64, frame []byte, now Time) {
	s.SetNow(now)
	if s.state >= StateClosing {
		return
	}
	p := s.pipe(pipe)
	if !mayReceive(p) || !s.hasPeer() || !s.feat.CarrierDatagrams {
		s.dropRecv(1)
		return
	}
	var f wire.Frame
	if e := wire.DecodeChannelFrame(frame, &f, s.feat.CarrierDatagramPadding); e != nil {
		s.failLocal(e)
		return
	}
	if e := wire.CheckGate(&f, &s.gates); e != nil {
		s.failLocal(e)
		return
	}
	if e := s.onDatagram(p, &f, nil, true); e != nil {
		s.failLocal(e)
		return
	}
	//goland:noinspection GoMaybeNil // mayReceive refuses a pipe that is gone
	if p.mp != nil {
		s.receiveProgress(p)
	}
	s.memberBytes(p, false, uint64(len(frame)))
}

type streamDgrams struct {
	recvRank
	deadlines *DeadlineQueue[*Stream]
	expiry    Deadline[*Stream]
	expired   uint64
	q         []receivedDgram
	at        []Time // when each was queued

	cd       codel // the queue's sojourn bound (DgramTarget)
	detached bool
}

// pop removes the oldest datagram of the queue.
func (q *streamDgrams) pop(d *dgramState) receivedDgram {
	e := q.q[0]
	q.q[0] = receivedDgram{}
	q.q = q.q[1:]
	q.at = q.at[1:]
	q.shrink(d, e.cost())
	if len(q.q) == 0 && q.deadlines != nil {
		q.deadlines.Cancel(&q.expiry)
	}
	return e
}

// popRecv removes the oldest datagram of the session queue.
func (d *dgramState) popRecv() receivedDgram {
	e := d.recv[0]
	d.recv[0] = receivedDgram{}
	d.recv = d.recv[1:]
	d.recvAt = d.recvAt[1:]
	d.resize(&d.session, d.session.size-e.cost(), headOrder(d.recv))
	return e
}

type datagramWait struct {
	sig *Signal
	st  *Stream
	n   int
}

// Prefer the oldest request that fits both scopes. A stream blocked on
// its own protected entries cannot strand an unrelated session sender.
func (s *Session) wakeSendRoom(n int) {
	d := s.dg
	if d == nil {
		return
	}
	for i := 0; n > 0 && i < len(d.sendW); {
		w := d.sendW[i]
		if w.sig.Funding != nil || (w.st == nil || !w.st.flowEnded()) && !s.datagramRoom(w.st, w.n) {
			i++
			continue
		}
		d.removeSender(i)
		s.wake(w.sig)
		n--
	}
}

func (d *dgramState) removeSender(i int) {
	copy(d.sendW[i:], d.sendW[i+1:])
	d.sendW[len(d.sendW)-1] = datagramWait{}
	d.sendW = d.sendW[:len(d.sendW)-1]
}

func (s *Session) dgState() *dgramState {
	if s.dg == nil {
		s.packetStats()
		if s.datagramMemory == nil && s.sendMemory != nil {
			s.datagramMemory = newBudgetAllowance(s.sendMemory.b, 0)
			s.datagramMemory.kind = datagramAllowance
		}
		s.dg = &dgramState{nextSequence: s.cfg.traceDatagramSequence()}
		s.updateDatagramReportLimit()
	}
	return s.dg
}

// MaxDatagramPayload reports the largest payload the session can admit.
func (s *Session) MaxDatagramPayload(flowLen int) int {
	if !s.Established() || s.peerMaxDgram == 0 || s.datagramExhausted() {
		return 0
	}
	record, limit, _ := s.datagramCapacity(nil)
	return s.payloadCeiling(flowLen, record, limit)
}

// DatagramCeiling uses framing limits, independent of scheduling and MTU.
func (s *Session) DatagramCeiling(st *Stream, context uint64) int {
	h := 1
	if st != nil {
		if !s.feat.Family || !st.bidi || context > varint.MaxVarint {
			return 0
		}
		h = streamDgramPrefixLen(st, context)
	}
	return s.payloadCeiling(h, s.dgRecord, s.dgLimit)
}

// refreshDatagramCeiling runs on topology or channel changes. The current
// room for the Sequence and the stream prefix are deducted only at query time.
func (s *Session) refreshDatagramCeiling() {
	if !s.Established() || s.peerMaxDgram == 0 {
		return
	}
	s.dgRecord, s.dgLimit = 0, 0
	for _, p := range s.pipes {
		if p == nil || p.out == nil || p.out.failed || p.mp != nil && p.mp.retired {
			continue
		}
		for _, l := range p.out.lanes {
			if l.lane == 0 && l.confirmed && !l.shut {
				s.dgRecord = max(s.dgRecord, s.recMax(l))
			}
		}
		if c := s.channelOf(p); c.Limit > 0 {
			s.dgLimit = max(s.dgLimit, c.Limit-wire.ChannelDatagramLen(c.HasID, c.ID, 0))
		}
	}
}

func (s *Session) payloadCeiling(flowLen, record, limit int) int {
	if record == 0 {
		record = min(int(s.peerMaxRecord), wire.RecordFloor)
	}
	return s.datagramPayload(flowLen, record, limit)
}

// datagramPayload reserves the widest Sequence, so that the sizes an
// application takes as its MTU stay the same as the sequence grows.
func (s *Session) datagramPayload(flowLen, record, channel int) int {
	if !s.Established() || s.peerMaxDgram == 0 || s.datagramExhausted() {
		return 0
	}
	m := 0
	if record > 0 {
		m = datagramDataMax(min(s.peerMaxDgram, uint64(record)), false)
	}
	if channel > 0 {
		m = max(m, min(channel, int(s.peerMaxDgram-1)))
	}
	if s.feat.Family {
		m -= flowLen + datagramVarintRoom
	}
	return max(m, 0)
}

// noteDatagramPath refreshes admission ceilings, reports changes in usable payload
// and drops the heads that no path takes any more.
func (s *Session) noteDatagramPath() {
	s.noteDatagramRoute(false)
	s.pruneDatagramHeads()
}

// noteDatagramRoute follows a change of the paths, or only of the room
// that a channel reports. Less room that is left takes heads off their
// route, no room stops the channel as a whole.
func (s *Session) noteDatagramRoute(roomOnly bool) {
	if !s.Established() {
		return
	}
	s.refreshDatagramCeiling()
	if roomOnly {
		s.routeWaitingDatagrams()
	} else {
		s.routeDatagrams()
	}
	_, path, native, nativeAvailable := s.DatagramPath(nil, 0)
	if path != s.dgPath || native != s.dgNative || nativeAvailable != s.dgNativeAvailable {
		s.dgPath, s.dgNative, s.dgNativeAvailable = path, native, nativeAvailable
		s.emit(Event{Kind: EvDatagramPath, Count: uint64(path), Code: uint64(native), Native: nativeAvailable})
	}
}

func streamDgramPrefixLen(st *Stream, context uint64) int {
	idLen := datagramVarintRoom
	if st.idSet {
		idLen = varint.SizeVarint(st.id + 1)
	}
	return idLen + varint.SizeVarint(context)
}

// TrySendDatagram queues a datagram; a full queue drops its oldest entry
// (never blocks). stream is nil for a session datagram.
func (s *Session) TrySendDatagram(st *Stream, context uint64, p []byte, o DatagramOptions, at Time) error {
	_, err := s.AdmitDatagram(DatagramRequest{Stream: st, Context: context, Payload: p, Options: o, At: at})
	return err
}

// DatagramRepresentation describes the representation allowed by the host API.
type DatagramRepresentation uint8

const (
	DatagramOnly DatagramRepresentation = iota
	DatagramOrCapsule
	CapsuleOnly
)

type DatagramAdmission uint8

const (
	DatagramRefused DatagramAdmission = iota
	DatagramQueued
	DatagramCapsule
	DatagramWaiting
)

type DatagramDropReason string

const (
	DatagramDropDeadline          DatagramDropReason = "deadline"
	DatagramDropNoNativePath      DatagramDropReason = "no_native_path"
	DatagramDropNoEligiblePath    DatagramDropReason = "no_eligible_path"
	DatagramDropLimiter           DatagramDropReason = "limiter"
	DatagramDropQueueOverflow     DatagramDropReason = "queue_overflow"
	DatagramDropSequenceExhausted DatagramDropReason = "sequence_exhausted"
	// DatagramDropCoDel is a queued datagram CoDel dropped as it left.
	DatagramDropCoDel DatagramDropReason = "codel"
	// DatagramDropTooLarge is a queued datagram that outgrew every path.
	DatagramDropTooLarge DatagramDropReason = "too_large"
	// DatagramDropMemory is a datagram the memory budget had no room for
	// when it was to leave.
	DatagramDropMemory DatagramDropReason = "memory"
	// DatagramDropCarrier is a datagram the carrier's channel refused.
	DatagramDropCarrier DatagramDropReason = "carrier"
	// DatagramDropNotNegotiated is a datagram queued for a peer that then
	// turned out not to take it.
	DatagramDropNotNegotiated DatagramDropReason = "not_negotiated"
)

type DatagramDroppedError struct{ Reason DatagramDropReason }

func (e DatagramDroppedError) Error() string { return "zmux: datagram dropped: " + string(e.Reason) }

func (s *Session) rejectDatagram(reason DatagramDropReason) error {
	s.countSendDrop(reason)
	return DatagramDroppedError{Reason: reason}
}

// DatagramDrops counts the datagrams dropped on the send side, by reason.
// Every DatagramDropReason has its field, and their sum is
// DatagramsDroppedSend.
type DatagramDrops struct {
	NoNativePath, NoEligiblePath, QueueOverflow, Limiter, CoDel uint64
	Expiry, SequenceExhausted, FlowClosed, TooLarge             uint64
	Memory, Carrier, NotNegotiated                              uint64
}

// countSendDrop counts one send-side datagram drop, in the total and under
// its reason.
func (s *Session) countSendDrop(reason DatagramDropReason) {
	s.packetStats().DatagramsDroppedSend++
	d := &s.packetStats().DatagramSendDrops
	switch reason {
	case DatagramDropNoNativePath:
		d.NoNativePath++
	case DatagramDropNoEligiblePath:
		d.NoEligiblePath++
	case DatagramDropQueueOverflow:
		d.QueueOverflow++
	case DatagramDropLimiter:
		d.Limiter++
	case DatagramDropCoDel:
		d.CoDel++
	case DatagramDropDeadline:
		d.Expiry++
	case DatagramDropSequenceExhausted:
		d.SequenceExhausted++
	case DatagramDropFlowClosed:
		d.FlowClosed++
	case DatagramDropTooLarge:
		d.TooLarge++
	case DatagramDropMemory:
		d.Memory++
	case DatagramDropCarrier:
		d.Carrier++
	case DatagramDropNotNegotiated:
		d.NotNegotiated++
	}
}

// rejectCapsule is rejectDatagram for a packet already in capsule form:
// it counts in CapsulesDroppedSend, never in DatagramsDroppedSend.
func (s *Session) rejectCapsule(st *Stream, reason DatagramDropReason) error {
	if st != nil && st.optional().pkt != nil {
		s.countCapsuleDrop(st.optional().pkt, reason)
	} else if reason == DatagramDropDeadline {
		s.packetStats().CapsulesDroppedSend.Deadline++
	}
	return DatagramDroppedError{Reason: reason}
}

// DatagramRequest contains a single hop's admission inputs.
type DatagramRequest struct {
	Stream         *Stream
	Context        uint64
	Payload        []byte
	Backing        *Buf
	Options        DatagramOptions
	At             Time
	PacketMax      int                    // positive for packet egress policy users
	Egress         *PacketEgressSelection // optional output of the admission plan
	Representation DatagramRepresentation
	Limited, Owned bool
	Report         func(sent, unsent int)
	FirstDatagram  func(native bool)
	// PayloadCopied accumulates actual send-queue payload copies during admission.
	PayloadCopied *uint64
	Wait          *Signal
	WaitDeadline  *Time
	Funding       **BudgetWait
	prior         *BudgetWait
}

// AdmitDatagram decides representation and queues an original in the same owner commit.
func (s *Session) AdmitDatagram(r DatagramRequest) (DatagramAdmission, error) {
	plan, result, err := s.planDatagram(r, len(r.Payload))
	if err != nil {
		return result, err
	}
	if r.Egress != nil {
		*r.Egress = plan.egress
	}
	if result != DatagramQueued {
		return result, nil
	}
	return s.admitOriginal(r, plan)
}

// refuseForMemory reports n datagrams that the memory budget has no room
// for, and counts them unless the caller waits for it.
func (s *Session) refuseForMemory(r DatagramRequest, n int) error {
	if r.Funding == nil || *r.Funding == nil {
		s.packetStats().PacketResourceRefusals += uint64(n)
	}
	return ErrMemoryBudget
}

func (s *Session) admitOriginal(r DatagramRequest, plan datagramPlan) (DatagramAdmission, error) {
	s.pruneDatagramHeads()
	if r.Wait != nil {
		s.unlinkDatagramWait(r.Wait)
		if !s.datagramRoom(r.Stream, len(r.Payload)) {
			return s.waitOriginal(r, plan.deadline)
		}
	}
	d := s.dgState()
	layout := s.originalLayout(r, plan.prefixLen)
	if !s.fundWhole(s.datagramMemory, layout.cost(), originalCost, false, r.Funding, r.prior) {
		if r.Funding != nil && *r.Funding != nil {
			return s.waitOriginal(r, plan.deadline)
		}
		return DatagramRefused, s.refuseForMemory(r, 1)
	}
	data, copied := layout.allocate(s.datagramMemory, plan.prefix[:plan.prefixLen], r.Payload)
	defer data.unref()
	if s.originalLate(r.Stream, plan, data) {
		return DatagramRefused, s.rejectDatagram(DatagramDropDeadline)
	}
	if err := s.pinDatagramStream(r.Stream); err != nil {
		return DatagramRefused, err
	}
	result, err := s.commitDatagramAdmission(r, plan, data, d)
	if result == DatagramQueued && r.PayloadCopied != nil {
		*r.PayloadCopied += uint64(copied)
	}
	return result, err
}

type datagramPlan struct {
	egress    PacketEgressSelection
	options   DatagramOptions
	deadline  Time
	prefix    [3 * datagramVarintRoom]byte // Sequence, Flow, Context
	prefixLen int
}

func (s *Session) planDatagram(r DatagramRequest, largest int) (datagramPlan, DatagramAdmission, error) {
	var plan datagramPlan
	st, context := r.Stream, r.Context
	if s.err != nil {
		return plan, DatagramRefused, s.err
	}
	if st != nil && st.flowEnded() {
		return plan, DatagramRefused, &StreamError{Kind: StreamClosedLocally, StreamID: st.id}
	}
	if context > varint.MaxVarint {
		return plan, DatagramRefused, ErrInvalid
	}
	o := s.DatagramOptions(st, r.Options)
	strict := o.Carrier == DatagramRequireNative
	if r.Representation == CapsuleOnly && strict {
		return plan, DatagramRefused, ErrInvalid
	}
	deadline, err := o.ResolveDeadline(r.At)
	if err != nil {
		return plan, DatagramRefused, err
	}
	if deadline <= s.now {
		if r.Representation == CapsuleOnly {
			return plan, DatagramRefused, s.rejectCapsule(st, DatagramDropDeadline)
		}
		return plan, DatagramRefused, s.rejectDatagram(DatagramDropDeadline)
	}
	plan.deadline = deadline
	if r.Representation == CapsuleOnly {
		return plan, DatagramCapsule, nil
	}
	guarded := r.PacketMax > 0 && st != nil && st.optional().packetEgress != nil
	if !s.Established() {
		if guarded {
			// A packet egress selection must name an actual path.
			return plan, DatagramRefused, ErrNotEstablished
		}
		if r.Representation == DatagramOrCapsule && s.canUseCapsule(st, context, largest, strict, deadline, s.now) {
			return plan, DatagramCapsule, nil
		}
		if r.Limited {
			return plan, DatagramRefused, s.rejectDatagram(DatagramDropLimiter)
		}
		if largest > wire.MaxRecordSize-1 {
			return plan, DatagramRefused, &DatagramTooLargeError{Max: wire.MaxRecordSize - 1}
		}
		// Reserve prefix space in the original backing. The final family,
		// role, stream ID and available paths are unknown until commit.
		plan.options, plan.deadline = o, deadline
		plan.prefixLen = datagramVarintRoom + 1 // sequence and Flow 0
		if st != nil {
			plan.prefixLen = len(varint.AppendVarint(plan.prefix[:2*datagramVarintRoom], context))
		}
		return plan, DatagramQueued, nil
	}
	if !guarded {
		if result, err := s.planOrdinaryDatagram(r, largest, o, deadline); result != DatagramQueued {
			return plan, result, err
		}
	}
	prefix := plan.prefix[:0]
	if s.feat.Family {
		prefix = plan.prefix[:datagramVarintRoom] // leading room for the sequence assigned at dispatch
	}
	if st != nil {
		id := s.datagramStreamID(st)
		if id >= varint.MaxVarint {
			return plan, DatagramRefused, ErrStreamLimit
		}
		prefix = varint.AppendVarint(prefix, id+1)
		prefix = varint.AppendVarint(prefix, context)
	} else if s.feat.Family {
		prefix = append(prefix, 0)
	}
	plan.options, plan.deadline, plan.prefixLen = o, deadline, len(prefix)
	if guarded {
		return s.planPacketEgress(r, plan, largest)
	}
	flowLen := max(0, len(prefix)-datagramVarintRoom)
	m := s.MaxDatagramPayload(flowLen)
	data, reason := s.datagramDataNow(o.Carrier)
	if s.feat.Family {
		data -= flowLen + s.datagramSequenceWidth()
	}
	if largest > min(m, data) {
		m = min(m, s.datagramPayloadNow(flowLen, o.Carrier))
		if reason == DatagramDropNoNativePath {
			return plan, DatagramRefused, s.rejectDatagram(reason)
		}
		return plan, DatagramRefused, &DatagramTooLargeError{Max: m}
	}
	return plan, DatagramQueued, nil
}

// datagramPayloadNow is the largest payload that the paths take as they are,
// at every width of the Sequence.
func (s *Session) datagramPayloadNow(flowLen int, carrier uint8) int {
	data, _ := s.datagramDataNow(carrier)
	if s.feat.Family {
		data -= flowLen + datagramVarintRoom
	}
	return min(s.MaxDatagramPayload(flowLen), max(data, 0))
}

// datagramStreamID is st's identifier, or the one it gets if it opens now.
func (s *Session) datagramStreamID(st *Stream) uint64 {
	if st.idSet {
		return st.id
	}
	return streamID(s.loc[typeIndex(st.bidi)].next, st.bidi, s.role == RoleResponder)
}

func (s *Session) planOrdinaryDatagram(r DatagramRequest, largest int, o DatagramOptions, deadline Time) (DatagramAdmission, error) {
	st := r.Stream
	strict := o.Carrier == DatagramRequireNative
	if s.datagramExhausted() {
		return DatagramRefused, s.rejectDatagram(DatagramDropSequenceExhausted)
	}
	if r.Representation == DatagramOrCapsule && s.canUseCapsule(st, r.Context, largest, strict, deadline, s.now) {
		return DatagramCapsule, nil
	}
	if s.peerMaxDgram == 0 || st != nil && (!s.feat.Family || !st.bidi) {
		return DatagramRefused, ErrNotNegotiated
	}
	if strict && !s.feat.CarrierDatagrams {
		return DatagramRefused, s.rejectDatagram(DatagramDropNoNativePath)
	}
	if r.Limited {
		return DatagramRefused, s.rejectDatagram(DatagramDropLimiter)
	}
	return DatagramQueued, nil
}

func (s *Session) pinDatagramStream(st *Stream) error {
	if s.Established() && st != nil && !st.idSet {
		_, err := s.PinID(st)
		return err
	}
	return nil
}

// A paid root needs only a header. Otherwise reserve the exact copy
// with its descriptor so a refusal cannot leave a caller's root charged.
type originalLayout struct {
	root        *Buf
	size, lead  int
	copyPayload bool
}

func (s *Session) originalLayout(r DatagramRequest, header int) originalLayout {
	buf := r.Backing
	if r.Owned && buf != nil {
		a := buf.memory.Load()
		space := min(s.datagramSendRoom(), s.streamSendRoom(r.Stream))
		if sameDomain(a, s.datagramMemory) && (a != nil || s.datagramMemory == nil) &&
			(cap(buf.B)+header <= space || len(r.Payload)+header > space) {
			return originalLayout{root: buf, size: header}
		}
	} else if r.Owned && s.datagramMemory == nil {
		return originalLayout{size: header}
	}
	lead := 0
	if s.feat.CarrierDatagrams || !s.Established() {
		lead = wire.ChannelDatagramLen(true, varint.MaxVarint, 0)
	}
	return originalLayout{size: lead + header + len(r.Payload), lead: lead, copyPayload: true}
}

func (l originalLayout) cost() int64 { return int64(l.size) + originalCost }

func (l originalLayout) allocate(a *budgetAllowance, prefix, p []byte) (dgramView, int) {
	storage := reservedBacking(a, l.size)
	storage.descriptor = uint16(originalCost)
	body := storage.B[l.lead:]
	copy(body, prefix)
	copied := 0
	if l.copyPayload {
		copied = copy(body[len(prefix):], p)
		p = body[len(prefix):]
	}
	if l.root != nil {
		l.root.Ref()
	}
	return dgramView{head: body[:len(prefix):len(prefix)], payload: p, buf: l.root, storage: storage}, copied
}

func (s *Session) originalLate(st *Stream, plan datagramPlan, data dgramView) bool {
	o := outDgram{egress: plan.egress, data: data, st: st, n: len(data.payload), opts: plan.options, deadline: plan.deadline, at: s.now}
	ready, _ := o.ready()
	return ready && s.Established() && s.datagramPathFor(&o, true).late
}

func (s *Session) commitDatagramAdmission(r DatagramRequest, plan datagramPlan, data dgramView, d *dgramState) (DatagramAdmission, error) {
	if !s.makePacketRoom(r.Stream, len(r.Payload)) {
		s.countPacketOverflow(r.Stream)
		return DatagramRefused, s.rejectDatagram(DatagramDropQueueOverflow)
	}
	entry := s.datagramEntry(r, plan, data, d)
	s.enqueueDatagram(entry)
	f := d.flows[r.Stream]
	accepted := f != nil && len(f.queue) != 0 && f.queue[len(f.queue)-1].admission == entry.admission
	if !accepted {
		return DatagramRefused, DatagramDroppedError{Reason: DatagramDropQueueOverflow}
	}
	s.attachDatagramHandoff(&f.queue[len(f.queue)-1], r)
	return DatagramQueued, nil
}

func (s *Session) datagramEntry(r DatagramRequest, plan datagramPlan, data dgramView, d *dgramState) outDgram {
	d.nextAdmission++
	entry := outDgram{egress: plan.egress, data: data, st: r.Stream, n: len(r.Payload), at: s.now, deadline: plan.deadline, opts: plan.options, admission: d.nextAdmission}
	data.ref()
	return entry
}

func (s *Session) attachDatagramHandoff(entry *outDgram, r DatagramRequest) {
	var pq *packetQueue
	if r.Stream != nil {
		pq = r.Stream.optional().pkt
	}
	if r.Report != nil && len(r.Payload) != 0 || r.FirstDatagram != nil || pq != nil {
		ticket := s.newHandoff(len(r.Payload), r.Report)
		ticket.datagram, ticket.pkt = r.FirstDatagram, pq
		entry.handoff = ticket
	}
}

// closeDatagramSends releases the session's sends that will never dispatch.
func (s *Session) closeDatagramSends() {
	if d := s.dg; d != nil {
		for len(d.active) != 0 {
			s.dropDatagrams(d.active[len(d.active)-1], func(*outDgram) (DatagramDropReason, bool) { return DatagramDropFlowClosed, true })
		}
		for _, p := range s.pipes {
			s.dropDatagramCopies(p)
		}
	}
}

// writeDatagram adds one Flow head of at least the given urgency to the
// current record batch, or without one a waiting copy of at least the
// urgency copies.
func (s *Session) writeDatagram(w *recWriter, p *Pipe, urgency uint8, copies int) (sent, full bool) {
	s.pruneDatagramHeads()
	for f := s.nextDatagram(p, false, urgency); f != nil; f = s.nextDatagram(p, false, urgency) {
		f.advancePass()
		if s.datagramCoDel(f) {
			continue
		}
		o := &f.queue[0]
		// Keep a guarded frame in this turn's first carrier handoff. An
		// ordinary shaped layout can park a suffix across owner turns.
		guardedRecord := o.egress.Guarded() && w.exact
		if guardedRecord {
			w.end()
			if len(w.b.writes) != 0 || w.pendingFlush != nil {
				w.capped = true
				return false, true
			}
		}
		if o.reserved != nil {
			o.reserved.clearNative()
		}
		data := s.datagramData(o)
		if s.datagramExhausted() && o.opts.Carrier != datagramRecordOnly {
			s.dropDatagram(f, DatagramDropSequenceExhausted)
			continue
		}
		sent, never := w.datagram(data, o.handoff, s.peerMaxDgram, o.n)
		if never {
			s.dropDatagram(f, DatagramDropTooLarge)
			continue
		}
		if !sent {
			s.undoPass(f)
			return false, true
		}
		s.countSent(p, o.st, o.n)
		s.commitDatagram(p, o, data, false)
		s.removeDatagram(f, true)
		if guardedRecord {
			// The DATAGRAM is indivisible, so this group has no suffix.
			w.end()
		}
		return true, false
	}
	if c := s.useDatagramCopy(p, false); c != nil && int(s.datagramUrgency(c.st)) <= copies {
		sent, never := w.datagram(c.data, c.handoff, s.peerMaxDgram, -1)
		if never {
			s.removeDatagramCopy(p)
			s.stats.DatagramCopyPathDropped++
			return false, false
		}
		if sent {
			s.countDatagramCopy(p, false)
		}
		return sent, !sent
	}
	return false, false
}

// sendEntries counts what the send side holds: queued originals, copies
// waiting for dispatch, native submissions not settled yet and capsules.
func (d *dgramState) sendEntries() int {
	return d.capsuleCount + d.sendCount + d.nativeCount + d.copyCount
}

// datagramSendSlots and datagramSendRoom are what remains of send_queue
// (MaxInt without a count) and send_bytes. Every entry costs its payload
// plus sendEntryCost.
func (s *Session) datagramSendSlots() int {
	if s.cfg.DgramSendQ <= 0 {
		return math.MaxInt
	}
	return s.cfg.DgramSendQ - s.dg.sendEntries()
}

func (s *Session) datagramSendRoom() int {
	d := s.dg
	return s.cfg.DatagramSendBytes - d.capsuleBytes - d.sendBytes - d.copyBytes - d.nativeBytes - d.sendEntries()*sendEntryCost
}

// Queue room and backing have distinct wake sources. Both wait on
// flow termination, including a physical offer still in transit.
func (s *Session) waitOriginal(r DatagramRequest, deadline Time) (DatagramAdmission, error) {
	if r.Wait != nil {
		r.Wait.Drain()
		d := s.dgState()
		d.sendW = append(d.sendW, datagramWait{r.Wait, r.Stream, len(r.Payload)})
	}
	*r.WaitDeadline = deadline
	return DatagramWaiting, nil
}

// releaseDatagramWaits unlinks only the closing flow's operations.
func (s *Session) releaseDatagramWaits(st *Stream) {
	d := s.dg
	if d == nil || len(d.sendW) == 0 {
		return
	}
	keep := d.sendW[:0]
	for _, w := range d.sendW {
		if w.st != st {
			keep = append(keep, w)
			continue
		}
		w.sig.Funding.Cancel()
		s.wake(w.sig)
	}
	clear(d.sendW[len(keep):])
	d.sendW = keep
}

func (s *Session) unlinkDatagramWait(sig *Signal) {
	if d := s.dg; d != nil {
		for i, w := range d.sendW {
			if w.sig == sig {
				d.removeSender(i)
				break
			}
		}
	}
}

// CancelDatagramSendWait passes on a wake if cancellation won the select.
func (s *Session) CancelDatagramSendWait(sig *Signal) {
	s.unlinkDatagramWait(sig)
	s.wakeSendRoom(1)
}

// onDatagram processes a received DATAGRAM, from a carrier datagram
// channel when ch is set.
func (s *Session) onDatagram(p *Pipe, f *wire.Frame, buf *Buf, ch bool) *wire.Error {
	data := f.Data
	s.dgState()
	var seq, flow, context uint64
	if s.feat.Family {
		var n int
		seq, n = varint.ConsumeVarint(data)
		if n == 0 {
			return wire.ErrProto("truncated datagram sequence")
		}
		data = data[n:]
		s.expireHeld(s.now)
		// Check the window before inspecting Flow, so a malformed duplicate
		// cannot affect the session. Valid duplicates still feed reports.
		duplicate := s.duplicateDatagram(seq)
		var err *wire.Error
		flow, context, data, err = s.parseDatagramFlow(data)
		if err != nil {
			if duplicate {
				return nil
			}
			return err
		}
		s.advanceDatagramWindow(seq)
		s.datagramArrival(p, ch, seq)
		p.datagramBytesReceived += uint64(len(data))
		if duplicate {
			return nil
		}
	} else {
		p.datagramBytesReceived += uint64(len(data))
	}
	if uint64(len(data)) > s.cfg.DgramRecvSize {
		var target *Stream
		if flow > 0 {
			target = s.streams[flow-1]
		}
		s.overflow(target)
		return nil
	}
	if flow == 0 {
		if e, ok := s.retainReceivedDatagram(0, data, buf); ok {
			s.countReceived(ch)
			s.receivedDatagram(nil, seq, e)
		} else {
			s.dropRecv(1)
		}
		return nil
	}
	id := flow - 1
	st := s.streams[id]
	if st == nil && !isLocalID(id, s.role) && id>>2 >= s.rem[0].opened {
		if e, ok := s.retainReceivedDatagram(context, data, buf); ok {
			s.holdDatagram(id, seq, e, ch)
		} else {
			s.dropRecv(1)
		}
		return nil
	}
	if st == nil || st.flowEnded() || st.rcv.stopped {
		s.dropRecv(1)
		return nil
	}
	if e, ok := s.retainReceivedDatagram(context, data, buf); ok {
		s.countReceived(ch)
		s.receivedDatagram(st, seq, e)
	} else {
		st.x().dgDropped++
		s.dropRecv(1)
	}
	return nil
}

func (s *Session) parseDatagramFlow(data []byte) (flow, context uint64, payload []byte, err *wire.Error) {
	flow, n := varint.ConsumeVarint(data)
	if n == 0 {
		return 0, 0, nil, wire.ErrProto("truncated datagram flow")
	}
	data = data[n:]
	if flow == 0 {
		return flow, 0, data, nil
	}
	context, n = varint.ConsumeVarint(data)
	if n == 0 {
		return 0, 0, nil, wire.ErrProto("truncated datagram context")
	}
	id := flow - 1
	if !isBidiID(id) {
		return 0, 0, nil, wire.ErrProto("datagram flow names a unidirectional stream")
	}
	if isLocalID(id, s.role) {
		if id>>2 >= s.loc[0].next {
			return 0, 0, nil, wire.ErrProto("datagram flow names an unopened local stream")
		}
	} else if id>>2 >= s.rem[0].limit {
		return 0, 0, nil, wire.ErrProto("datagram flow beyond the stream limit")
	}
	return flow, context, data[n:], nil
}

// countReceived counts a datagram that is delivered to a receive queue
// (or to the receive limiter); one dropped before, on arrival or while
// held, counts in DatagramsDroppedRecv only.
func (s *Session) countReceived(ch bool) {
	s.stats.DatagramsReceived++
	if ch {
		s.stats.DatagramsReceivedChannel++
	}
}

// holdDatagram holds a datagram for the peer stream id, not opened yet,
// within the byte limit. A datagram is held for one smoothed RTT, but not
// past one held after it, so that the held datagrams expire in arrival
// order.
func (s *Session) holdDatagram(id, seq uint64, e receivedDgram, ch bool) {
	d := s.dg
	if limit := s.cfg.traceDatagramHoldCount(); limit != nil && d.held.Len() >= *limit {
		s.dropReceivedDatagram(e)
		return
	}
	// A measured RTT of zero still leaves the opening frame one timer tick to arrive.
	hold := maxD(s.srtt(), limGranularity)
	if v := s.cfg.traceDatagramHoldTime(); v > 0 {
		hold = v
	}
	until := s.now.Add(hold)
	if tail := d.held.Back(); tail != nil {
		until = max(until, tail.Value.(*pendingItem).until)
	}
	s.stageReceive(nil, id, seq, e, until, ch)
}

// heldDeadline is when the first held datagram expires: the oldest.
func (s *Session) heldDeadline() Time {
	if s.dg == nil {
		return Never
	}
	at := s.dg.receiveDeadlines.Next()
	if p := pendingHead(&s.dg.held); p != nil {
		at = min(at, p.until)
	}
	return at
}

// expireHeld drops the held datagrams whose stream did not open within
// one smoothed RTT.
func (s *Session) expireHeld(now Time) {
	d := s.dg
	if d == nil {
		return
	}
	for {
		deadline := d.receiveDeadlines.PopDue(now)
		if deadline == nil {
			break
		}
		s.expireFlowItems(deadline.Value, now)
	}
	for p := pendingHead(&d.held); p != nil && p.until <= now; p = pendingHead(&d.held) {
		s.stats.DatagramReceiveDrops.Expiry++
		s.dropHeld(p)
	}
}

// receivedDatagram queues a datagram, or holds it for the receive limiter.
func (s *Session) receivedDatagram(st *Stream, seq uint64, e receivedDgram) {
	d := s.dg
	if s.cfg.DgramRecvLimited {
		s.stageReceive(st, 0, seq, e, 0, false)
		return
	}
	if s.queueDatagram(st, e) && s.feat.Family {
		d.window.set(seq, true)
	}
}

// queueDatagram puts a datagram in its stream's or the session's queue.
func (s *Session) queueDatagram(st *Stream, e receivedDgram) bool {
	d := s.dgState()
	if uint64(len(e.data)) > s.cfg.DgramRecvSize {
		s.dropReceivedDatagram(e)
		s.overflow(st)
		return false
	}
	if e.order == 0 {
		e.order, e.at = d.order(), s.now
	}
	if s.state >= StateClosing {
		s.dropReceivedDatagram(e)
		return false
	}
	if st != nil {
		if st.flowEnded() || st.rcv.stopped {
			s.dropReceivedDatagram(e)
			s.dropRecv(1)
			return false
		}
		if st.dg == nil {
			st.dg = &streamDgrams{}
			st.dg.st = st
		}
		st.x().dgReceived++
		st.dg.q, st.dg.at = insertReceived(st.dg.q, st.dg.at, e)
		d.resize(&st.dg.recvRank, st.dg.size+e.cost(), headOrder(st.dg.q))
		s.trimDestination(&st.dg.recvRank, e.cost())
		if len(st.dg.q) == 0 {
			return false
		}
		if e.expires != 0 {
			q := st.dg
			q.deadlines = &d.receiveDeadlines
			q.expiry.Value = st
			if q.expiry.index == 0 || e.expires < q.expiry.at {
				q.deadlines.Set(&q.expiry, e.expires)
			}
		}
		s.dgramChanged(st)
		return true
	}
	d.recv, d.recvAt = insertReceived(d.recv, d.recvAt, e)
	d.resize(&d.session, d.session.size+e.cost(), headOrder(d.recv))
	s.trimDestination(&d.session, e.cost())
	if s.Established() && len(d.recvW) > 0 {
		s.wake(d.recvW[0])
	}
	return len(d.recv) > 0 // trimmed from the front: e is last to go
}

// DropReceivedDatagrams counts n received datagrams that the host dropped
// before handing them to the session.
func (s *Session) DropReceivedDatagrams(n uint64) { s.dropRecv(n) }

func (s *Session) dropRecv(n uint64) {
	s.packetStats().DatagramsDroppedRecv += n
	// The count is cumulative: drops in a row update the one event not yet
	// taken, so a flood of drops queues one event, not one per datagram.
	if k := len(s.events); k > s.evHead && s.events[k-1].Kind == EvDatagramDropped {
		s.events[k-1].Count = s.packetStats().DatagramsDroppedRecv
		return
	}
	s.emit(Event{Kind: EvDatagramDropped, Count: s.packetStats().DatagramsDroppedRecv})
}

// RecvDatagram pops a session datagram; ok is false when none waits.
// Datagrams queued longer than DgramTarget allows are dropped on the way
// (CoDel), counted.
func (s *Session) RecvDatagram() ([]byte, bool) {
	d := s.dg
	if !s.Established() || d == nil {
		return nil, false
	}
	for len(d.recv) > 0 && d.recvCd.drop(d.recvAt[0], s.now, s.cfg.DgramTarget, len(d.recv) == 1) {
		s.dropReceivedDatagram(d.popRecv())
		s.stats.DatagramReceiveDrops.CoDel++
		s.dropRecv(1)
	}
	if len(d.recv) == 0 {
		d.recvCd.idle()
		return nil, false
	}
	e := d.popRecv()
	s.unaccountReceivedDatagram(e)
	s.stats.DatagramBytesReceived += uint64(len(e.data))
	return e.relinquish(), true
}

// WaitDatagram registers sig for a session datagram.
func (s *Session) WaitDatagram(sig *Signal) { s.dgState().recvW = append(s.dgState().recvW, sig) }

// CancelDatagramWait removes sig.
func (s *Session) CancelDatagramWait(sig *Signal) {
	if s.dg != nil {
		s.dg.recvW = removeSig(s.dg.recvW, sig)
	}
}

// RecvStreamDatagram pops a stream datagram, dropping on the way those
// queued longer than DgramTarget allows (CoDel), counted.
func (s *Session) RecvStreamDatagram(st *Stream) (uint64, []byte, bool) {
	q := s.spliceDatagramHead(st)
	if q == nil {
		return 0, nil, false
	}
	e := s.consumeStreamDatagram(st, q)
	return e.context, e.relinquish(), true
}

func (s *Session) consumeStreamDatagram(st *Stream, q *streamDgrams) receivedDgram {
	e := s.popStreamDatagram(q)
	s.stats.DatagramBytesReceived += uint64(len(e.data))
	st.x().dgBytesReceived += uint64(len(e.data))
	return e
}

func (s *Session) popStreamDatagram(q *streamDgrams) receivedDgram {
	e := q.pop(s.dg)
	if !q.detached {
		s.unaccountReceivedDatagram(e)
	}
	return e
}

// StreamDatagramsEnded reports whether no stream datagram can arrive any
// more: the session ended (err), both application directions ended or its
// receiving part stopped (no error: the flow's end).
func (s *Session) StreamDatagramsEnded(st *Stream) (bool, error) {
	if s.err != nil {
		return true, s.err
	}
	return st.flowEnded() || st.rcv.stopped, nil
}

// endStreamDgrams ends the datagram flow of a discarded stream. The
// datagrams that arrived before the end stay in the queue, bound by the
// stream queue limits and owned by the application's handle, which reads
// them (RecvStreamDatagram) and frees them with itself; the handle is
// what the application reads the stream's data through, so a datagram
// reader running beside it does not lose them to the automatic release.
// Datagrams arriving later are dropped and counted (queueDatagram).
func (s *Session) endStreamDgrams(st *Stream) {
	if q := st.dg; q != nil {
		if len(q.q) == 0 && q.pending == nil {
			st.dg = nil
		} else if !q.detached && s.state == StateClosed {
			// The application can drain the final queue after close.
			// Remove the session's aliases but keep the backing charged
			// while the handle still owns it. pop clears transferred slots.
			for _, e := range q.q {
				s.unaccountReceivedDatagram(e)
			}
			if q.deadlines != nil {
				q.deadlines.Cancel(&q.expiry)
				q.deadlines = nil
				q.expiry.Value = nil
			}
			size := q.size
			s.dg.resize(&q.recvRank, 0, 0)
			q.size = size
			q.detached = true
			runtime.AddCleanup(q, releaseDetachedDatagrams, q.q)
		}
	}
	s.dgramChanged(st)
}

func releaseDetachedDatagrams(items []receivedDgram) {
	for _, e := range items {
		if e.buf != nil {
			e.buf.Unref()
		}
	}
}

func (s *Session) closeDatagramReceives() {
	if d := s.dg; d != nil {
		for p := pendingHead(&d.held); p != nil; p = pendingHead(&d.held) {
			s.dropHeld(p)
		}
		for len(d.recv) != 0 {
			s.dropReceivedDatagram(d.popRecv())
		}
		for _, f := range d.limited {
			for p := f.head(); p != nil; p = f.head() {
				s.removePending(p, true)
			}
		}
		// An ended stream may still have a readable handle. Charge its
		// queue to the session until the session itself ends.
		for len(d.largest) > 0 {
			s.endStreamDgrams(d.largest[0].st)
		}
	}
}

// waitsFor reports a queued datagram of st.
func (d *dgramState) waitsFor(st *Stream) bool {
	if d != nil {
		f := d.flows[st]
		return f != nil && len(f.queue) != 0
	}
	return false
}

// Concurrent limiter completions may arrive out of order.
func insertReceived(q []receivedDgram, at []Time, e receivedDgram) ([]receivedDgram, []Time) {
	i := len(q)
	q = append(q, e)
	at = append(at, e.at)
	for i > 0 && q[i-1].order > e.order {
		q[i], at[i] = q[i-1], at[i-1]
		i--
	}
	q[i], at[i] = e, e.at
	return q, at
}
