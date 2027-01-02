package core

import (
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// lookupStream resolves the stream a frame references, opening peer streams
// implicitly. It returns nil without error for a
// discarded stream (crossing frame). opens is whether the
// frame may open a peer stream of this direction.
func (s *Session) lookupStream(id uint64, opens bool) (*Stream, *wire.Error) {
	if st := s.streams[id]; st != nil {
		return st, nil
	}
	idx := id >> 2
	t := typeIndex(isBidiID(id))
	if isLocalID(id, s.role) {
		if idx >= s.loc[t].next {
			return nil, wire.NewError(wire.StreamStateError, "frame for an unopened local stream", "stream", id)
		}
		return nil, nil
	}
	rc := &s.rem[t]
	if idx < rc.opened {
		return nil, nil
	}
	if !opens {
		return nil, wire.NewError(wire.StreamStateError, "frame in the wrong direction", "stream", id)
	}
	if idx >= rc.limit {
		return nil, wire.NewError(wire.StreamLimitError, "stream opened beyond the limit",
			"stream", id, "limit", rc.limit)
	}
	var last *Stream
	for i := rc.opened; i <= idx; i++ {
		nid := streamID(i, t == 0, s.role == RoleInitiator)
		st := s.newStream(t == 0, false)
		if rc.slots != 0 {
			s.peerIndex(int64(st.indexCost()))
			st.snd.indexFunded = true
		}
		st.id, st.idSet, st.opened = nid, true, true
		st.urgency, st.incr = 3, true
		s.streams[nid] = st
		s.streamCapacity = max(s.streamCapacity, len(s.streams))
		if s.shp != nil {
			s.shapeStream(shaping.EventStreamOpen, nid)
		}
		st.applyPeerParams()
		s.stats.StreamsOpenedRemote++
		if s.ga.sent && i >= s.ga.sentWater[t] {
			s.stackRejectStream(st)
		} else if !s.feat.Preamble {
			s.offer(st)
		}
		s.releaseHeld(st)
		last = st
	}
	rc.opened = idx + 1
	if s.peerStreamGrowthReady(t) {
		s.wakeAllWriters()
	}
	return last, nil
}

// offer queues a peer stream for accept.
func (s *Session) offer(st *Stream) {
	if st.offered || st.stackReject {
		return
	}
	st.offered = true
	t := typeIndex(st.bidi)
	if idx := st.id>>2 + 1; idx > s.ga.maxOffered[t] {
		s.ga.maxOffered[t] = idx
	}
	s.ensureStreamQueues()
	s.acceptQ[t].push(st)
	if s.Established() && len(s.acceptW[t]) > 0 {
		s.wake(s.acceptW[t][0])
	}
}

// stackRejectStream rejects a peer stream with ZMUX_REJECTED on both parts
// without offering it.
func (s *Session) stackRejectStream(st *Stream) {
	st.stackReject = true
	if st.hasS {
		st.snd.errState = &StreamError{Kind: StreamRejected, StreamID: st.id}
		s.startReset(st, wire.CodeRejected, false)
	}
	s.stopRecv(st, wire.CodeRejected)
}

// HasAccept reports whether a handler can still claim an offer during a read drain.
func (s *Session) HasAccept(bidi bool) bool {
	return s.streamQueues != nil && s.acceptQ[typeIndex(bidi)].n != 0
}

// TryAccept pops an offered peer stream; ok is false when none waits.
// The first call for unidirectional streams raises staged credit while open.
func (s *Session) TryAccept(bidi bool) (*Stream, bool) {
	if s.state >= StateClosing && !s.drain.on {
		return nil, false
	}
	t := typeIndex(bidi)
	if !bidi && !s.drain.on {
		s.unstageUni()
	}
	if !s.Established() || s.streamQueues == nil {
		return nil, false
	}
	st := s.acceptQ[t].pop()
	if st == nil {
		return nil, false
	}
	st.accepted = true
	if st.rcv.drainWait {
		s.drainRead(st, true)
	}
	s.maybeDiscard(st)
	if len(s.acceptW[t]) > 0 && s.acceptQ[t].n > 0 {
		s.wake(s.acceptW[t][0])
	}
	return st, true
}

// WaitAccept registers sig for an offered stream of the type.
func (s *Session) WaitAccept(bidi bool, sig *Signal) {
	t := typeIndex(bidi)
	if !bidi {
		s.unstageUni()
	}
	s.ensureStreamQueues()
	s.acceptW[t] = append(s.acceptW[t], sig)
}

// WakeAcceptWaiters signals every blocked accept of this direction to recheck ownership.
func (s *Session) WakeAcceptWaiters(bidi bool) {
	if s.streamQueues == nil {
		return
	}
	for _, w := range s.acceptW[typeIndex(bidi)] {
		s.wake(w)
	}
}

// CancelAcceptWait removes sig.
func (s *Session) CancelAcceptWait(bidi bool, sig *Signal) {
	if s.streamQueues == nil {
		return
	}
	t := typeIndex(bidi)
	s.acceptW[t] = removeSig(s.acceptW[t], sig)
	if s.Established() && len(s.acceptW[t]) > 0 && s.acceptQ[t].n > 0 {
		s.wake(s.acceptW[t][0])
	}
}

// unstageUni raises staged unidirectional credit on the first accept.
func (s *Session) unstageUni() {
	rc := &s.rem[1]
	if !rc.staged {
		return
	}
	rc.staged = false
	if s.ga.sent {
		return
	}
	rc.initial = max(rc.initial, rc.floor)
	s.receiveCapacityChanged()
	rc.activating = rc.initial < rc.target
	if rc.activating {
		s.growPeerStreams(1)
	}
	if s.queuePeerStreamCredit(1) {
		s.wakeAllWriters()
	}
}

// onStream processes a STREAM frame. It returns whether the frame had an
// effect (for the no-effect budget, NE-5).
func (s *Session) onStream(f *wire.Frame, payload Input) (bool, *wire.Error) {
	st, err := s.lookupStream(f.StreamID, true)
	if err != nil {
		return false, err
	}
	if st == nil {
		return true, nil // discarded stream: ignored, never chargeable
	}
	if !st.hasR {
		return false, wire.NewError(wire.StreamStateError, "STREAM on a send-only stream", "stream", st.id)
	}
	r := &st.rcv
	off := f.Offset
	end := off + uint64(f.DataLen())
	if r.finKnown && (end > r.final || f.Fin && end != r.final) {
		return false, wire.NewError(wire.FinalSizeError, "data beyond the final size", "stream", st.id,
			"offset", off, "length", f.DataLen(), "limit", r.final)
	}
	if f.Fin && end < r.highest {
		return false, wire.NewError(wire.FinalSizeError, "final size below received data", "stream", st.id)
	}
	if end > r.adv {
		return false, wire.NewError(wire.FlowControlError, "stream data beyond the limit", "stream", st.id,
			"offset", off, "length", f.DataLen(), "limit", r.adv)
	}
	if !s.feat.Multipath && off != r.highest && (!r.reset || off < r.highest) {
		return false, wire.NewError(wire.ProtocolViolation, "out-of-order stream data", "stream", st.id,
			"offset", off, "length", f.DataLen())
	}
	top := r.highest
	if r.finKnown {
		top = max64(top, r.final)
	}
	if end > top {
		if s.conn.recv+(end-top) > s.conn.adv {
			return false, wire.NewError(wire.FlowControlError, "session data beyond the limit", "stream", st.id,
				"limit", s.conn.adv)
		}
		s.conn.recv += end - top
	}
	if s.feat.Multipath {
		s.countDuplicate(r, off, end)
	}
	effect := end > r.highest || f.Fin && !r.finKnown
	r.highest = max64(r.highest, end)
	if f.Fin && !r.finKnown {
		r.finKnown, r.final = true, end
		if r.state == recvRecv {
			r.state = recvSizeKnown
		}
	}
	// Preamble of a peer stream.
	if !st.local && s.feat.Preamble && !r.preDone && off == 0 {
		var pre wire.Preamble
		if e := wire.ParsePreambleParts(payload.Bytes(), s.cfg.Local.Preamble, &pre); e != nil {
			return false, e
		}
		effect = true
		r.preDone, r.preSize = true, uint64(pre.Size)
		if v := copyPreamble(&pre); v != nil {
			st.x().peerPre = v
		}
		if pre.HasPriority && st.hasS && st.bidi {
			st.urgency, st.incr = pre.Urgency, pre.Incr
			s.datagramPriority(st)
		}
		if e := s.checkPreambleReset(st); e != nil {
			return false, e
		}
		// Bytes buffered before the preamble that overlap it leave the
		// buffer through the one accounting path.
		if d := r.buf.discard(r.preSize); d > 0 {
			s.bufSub(d)
		}
		newPre := uint64(pre.Size) - r.arrived.covered(0, uint64(pre.Size))
		r.arrived.add(0, uint64(pre.Size), &s.conn.rx)
		s.releaseUnbuffered(newPre)
		r.readOff = max64(r.readOff, r.preSize)
		payload = payload.Slice(pre.Size, payload.Len())
		off = uint64(pre.Size)
		if !r.stopped {
			s.offer(st)
		}
	}
	if payload.Len() > 0 {
		lo := max64(off, r.readOff)
		if r.stopped {
			lo = off
		}
		hi := end
		if r.reset {
			hi = min64(hi, st.ext.resetRel)
		}
		if lo < hi {
			nb := r.arrived.add(lo, hi, &s.conn.rx)
			if nb > 0 {
				effect = true
			}
			if r.stopped || st.stackReject {
				s.releaseUnbuffered(nb)
			} else if nb > 0 {
				views := payload.Slice(int(lo-off), int(hi-off))
				var stored uint64
				for start := 0; start < views.Len(); {
					v := views.spanAt(start)
					stored += r.buf.insert(lo+uint64(start), v.Buf, v.Start, v.Len())
					start += v.Len()
				}
				s.compactReceives(views.spanAt(0).Buf)
				s.bufAdd(stored)
				if stored < nb {
					s.releaseUnbuffered(nb - stored)
				}
			}
		}
		if end > hi && r.reset {
			// Bytes above the Reliable Size after a reset: dropped; their
			// credit was released with the reset's gap.
			r.arrived.add(max64(hi, off), end, &s.conn.rx)
		}
	}
	if s.conn.rx.refused {
		return false, wire.NewError(wire.ExcessiveLoad, "receive backing budget exhausted")
	}
	if f.Fin && !r.preDone && s.feat.Preamble && !st.local && end == 0 && !r.stopped {
		return false, wire.NewError(wire.ProtocolViolation, "opener's sending part has final size 0", "stream", st.id)
	}
	if s.cfg.TraceStreams && s.rxPipe != nil && s.mp != nil && !r.stopped && !r.reset {
		s.traceStreamGap(st, f)
	}
	s.recvProgress(st)
	if !effect && (f.DataLen() > 0 || !f.Fin) && !s.feat.Multipath {
		return false, nil
	}
	return effect || st.opened, nil
}

func copyPreamble(p *wire.Preamble) *peerPreamble {
	if !p.HasOpenInfo && !p.HasPriority && !p.PipeCarrier && len(p.App) == 0 {
		return nil // an empty preamble is no preamble
	}
	pp := &peerPreamble{hasOpenInfo: p.HasOpenInfo, hasPrio: p.HasPriority, urgency: p.Urgency,
		incr: p.Incr, pipeCarrier: p.PipeCarrier}
	if p.HasOpenInfo {
		pp.openInfo = append([]byte{}, p.OpenInfo...)
	}
	for _, t := range p.App {
		pp.app = append(pp.app, wire.TLV{Type: t.Type, Value: append([]byte{}, t.Value...)})
	}
	return pp
}

// checkPreambleReset enforces that a reset never cuts into the stream
// preamble, once both the preamble size and the reset are known.
func (s *Session) checkPreambleReset(st *Stream) *wire.Error {
	r := &st.rcv
	if st.local || !s.feat.Preamble || r.stopSent || r.stopped || !r.reset {
		return nil
	}
	if r.preDone && st.ext.resetRel < r.preSize {
		return wire.NewError(wire.ProtocolViolation, "reset below the preamble", "stream", st.id)
	}
	return nil
}

// unread reports whether the part holds received data the application has
// not read, or an end it has not been told of: a FIN whose data all arrived,
// or a reset (the states before DATA_READ and RESET_READ).
func (r *recvPart) unread() bool {
	return r.buf.contiguous(r.readOff) > r.readOff || r.state == recvDataRecvd || r.state == recvResetRecvd
}

// recvProgress updates the receiving state after input and wakes the reader.
func (s *Session) recvProgress(st *Stream) {
	r := &st.rcv
	if r.finKnown && r.state == recvSizeKnown && r.arrived.prefix() >= r.final {
		r.state = recvDataRecvd
	}
	if r.stopped && (r.state == recvDataRecvd || r.state == recvResetRecvd) {
		if r.state == recvDataRecvd {
			r.state = recvDataRead
		} else {
			r.state = recvResetRead
		}
		s.maybeDiscard(st)
		s.drainRead(st, false)
	}
	s.recvChanged(st)
	s.streamCreditChanged(st)
}

// onReset processes RESET_STREAM (at=false) or RESET_STREAM_AT.
func (s *Session) onReset(f *wire.Frame, at bool) (bool, *wire.Error) {
	st, err := s.lookupStream(f.StreamID, true)
	if err != nil || st == nil {
		return st == nil && err == nil, err
	}
	if !st.hasR {
		return false, wire.NewError(wire.StreamStateError, "reset of a send-only stream", "stream", st.id)
	}
	r := &st.rcv
	rel := uint64(0)
	if at {
		rel = f.Reliable
	}
	if r.finKnown && f.FinalSize != r.final || f.FinalSize < r.highest {
		return false, wire.NewError(wire.FinalSizeError, "final size changed", "stream", st.id)
	}
	if f.FinalSize > r.adv {
		return false, wire.NewError(wire.FlowControlError, "final size beyond the limit", "stream", st.id)
	}
	if r.reset && f.Code != st.ext.resetCode {
		return false, wire.NewError(wire.StreamStateError, "reset changes the error code", "stream", st.id)
	}
	top := r.highest
	if r.finKnown {
		top = max64(top, r.final)
	}
	if f.FinalSize > top {
		s.conn.recv += f.FinalSize - top
		if s.conn.recv > s.conn.adv {
			return false, wire.NewError(wire.FlowControlError, "session data beyond the limit", "stream", st.id)
		}
	}
	if !st.local && s.feat.Preamble && !r.stopSent && !r.stopped {
		if !at || f.FinalSize == 0 {
			return false, wire.NewError(wire.ProtocolViolation, "opener reset without the preamble", "stream", st.id)
		}
	}
	effect := !r.reset || rel < st.ext.resetRel
	if !effect {
		return false, nil
	}
	if !r.reset {
		st.x().relLo = 1<<62 - 1
		r.reset, st.ext.resetCode, st.ext.resetRel = true, f.Code, rel
	} else {
		st.ext.resetRel = min64(st.ext.resetRel, rel)
	}
	if !r.finKnown {
		r.finKnown, r.final = true, f.FinalSize
	}
	if e := s.checkPreambleReset(st); e != nil {
		return false, e
	}
	s.forgetStreamGap(st.id)
	// Release the gap the reset makes undeliverable.
	lo, hi := st.ext.resetRel, min64(st.ext.relLo, r.final)
	if lo < hi {
		gap := (hi - lo) - r.arrived.covered(lo, hi)
		st.ext.relLo = lo
		s.releaseUnbuffered(gap)
	}
	if d := r.buf.discardFrom(max64(st.ext.resetRel, r.readOff)); d > 0 {
		s.bufSub(d)
	}
	if !st.recvDone() {
		r.state = recvResetRecvd
		r.errState = &StreamError{Kind: StreamReset, StreamID: st.id, Code: st.ext.resetCode, Remote: true,
			Reliable: st.ext.resetRel}
		if st.ext.resetCode == wire.CodeRejected && st.local {
			r.errState.Kind = StreamRejected
		}
	}
	s.recvProgress(st)
	return true, nil
}

// Read copies contiguous data into p. It returns (0, false, nil) when the
// caller waits for its read slot (recvChanged).
func (s *Session) Read(st *Stream, p []byte) (int, bool, error) {
	n, _, fin, err := s.consume(st, p, len(p), false, nil)
	return n, fin, err
}

// consume commits both copied and loaned reads. A failed loan reservation
// leaves the queue, stream offset and credit intact.
func (s *Session) consume(st *Stream, dst []byte, limit int, loan bool, splice *spliceRead) (int, Span, bool, error) {
	if !st.hasR {
		return 0, Span{}, false, ErrInvalid
	}
	r := &st.rcv
	if r.stopped {
		return 0, Span{}, false, &StreamError{Kind: StreamClosedLocally, StreamID: st.id, Code: st.ext.stopCode}
	}
	if r.state == recvDataRead {
		return 0, Span{}, true, nil
	}
	if r.state == recvResetRead {
		return 0, Span{}, false, r.errState
	}
	if r.reset {
		limit = int(min(uint64(limit), st.ext.resetRel-min(st.ext.resetRel, r.readOff)))
	}
	var n int
	var data Span
	var err error
	if splice != nil {
		n, data, err = r.buf.takeSplice(r.readOff, limit, splice)
	} else {
		n, data, err = r.buf.consume(r.readOff, dst, limit, loan)
	}
	if err != nil {
		return 0, Span{}, false, err
	}
	if n > 0 {
		r.readOff += uint64(n)
		s.stats.AppBytesRead += uint64(n)
		st.cnt.appRead += uint64(n)
		s.bufSub(uint64(n))
		s.tuneRead(st, uint64(n))
		s.streamCreditChanged(st)
		if r.drainWait {
			s.drainRead(st, true)
		}
		if r.reset {
			return n, data, false, nil
		}
	}
	if r.reset && r.readOff >= st.ext.resetRel {
		r.state = recvResetRead
		s.maybeDiscard(st)
		s.drainRead(st, true)
		return 0, Span{}, false, r.errState
	}
	if r.finKnown && r.readOff == r.final && !r.reset {
		r.state = recvDataRead
		s.maybeDiscard(st)
		s.drainRead(st, true)
		// Loan callers receive the final span first and EOF on the next call.
		return n, data, !loan || n == 0, nil
	}
	if n == 0 && s.err != nil {
		return 0, Span{}, false, s.err
	}
	return n, data, false, nil
}

// Readable reports how many bytes a Read would return now.
func (s *Session) Readable(st *Stream) uint64 {
	r := &st.rcv
	return r.buf.contiguous(r.readOff) - r.readOff
}

// Stop abandons the receiving part with code (Stop).
func (s *Session) Stop(st *Stream, code uint64) {
	if !st.hasR {
		return
	}
	s.stopRecv(st, code)
	s.maybeDiscard(st)
}

// StopInvalidPacket reports packet framing failure even when FIN made the
// last invalid bytes visible during the final read.
func (s *Session) StopInvalidPacket(st *Stream) {
	r := &st.rcv
	if st.idSet && st.hasR && !st.discarded && !st.cancelled && !r.stopped && (r.state == recvDataRead || r.state == recvDataRecvd) {
		st.x().stopCode = wire.CodePacketError
		s.queueCtl(st, ctlStop)
		s.stopRecv(st, wire.CodePacketError)
		r.stopped = true
		s.maybeDiscard(st)
		return
	}
	s.Stop(st, wire.CodePacketError)
}

func (s *Session) stopRecv(st *Stream, code uint64) {
	r := &st.rcv
	if r.stopped || r.state == recvDataRead || r.state == recvResetRead {
		return
	}
	r.stopped, st.x().stopCode = true, code
	s.forgetStreamGap(st.id)
	if d := r.buf.clear(); d > 0 {
		s.bufSub(d)
	}
	if r.drainWait {
		s.drainRead(st, false)
	}
	if r.finKnown {
		r.readOff = r.final
	} else {
		r.readOff = r.highest
	}
	if !st.cancelled && (r.state == recvRecv || r.state == recvSizeKnown) {
		s.queueCtl(st, ctlStop)
	}
	s.recvProgress(st)
	s.dgramChanged(st) // the stream's datagram flow ended with the part
}

// StreamObserver retires driver timers and cleanup under the session lock.
type StreamObserver interface {
	StreamDirectionsChanged(read, write bool)
}

func (st *Stream) SetObserver(o StreamObserver) { st.observer = o }

// AppDirections reports which halves still accept application operations.
// A pending capsule can delay FIN transmission after Close.
func (st *Stream) AppDirections() (read, write bool) {
	if st.discarded {
		return false, false
	}
	read = !st.recvDone() && !st.rcv.stopped
	write = !st.sendDone() && st.canWrite()
	return read, write
}

func (st *Stream) recvDone() bool {
	return !st.hasR || st.rcv.state == recvDataRead || st.rcv.state == recvResetRead
}

func (st *Stream) sendDone() bool {
	return !st.hasS || st.snd.state == sendDataRecvd || st.snd.state == sendResetRecvd
}

func (st *Stream) flowEnded() bool {
	read, write := st.AppDirections()
	return !read && !write
}

// Release abandons the unfinished directions of an orphan.
func (s *Session) Release(st *Stream) {
	read, write := st.AppDirections()
	if write {
		s.Reset(st, wire.CodeCancelled)
	}
	if read {
		s.Stop(st, 0)
	}
}

// Reject declines an accepted stream before reading.
func (s *Session) Reject(st *Stream) {
	read, write := st.AppDirections()
	if write {
		st.snd.errState = &StreamError{Kind: StreamRejected, StreamID: st.id}
		s.startReset(st, wire.CodeRejected, false)
	}
	if read {
		s.Stop(st, wire.CodeRejected)
	}
}

func (st *Stream) notifyDirections(read, write bool) {
	if o := st.observer; o != nil {
		if !read && !write {
			st.observer = nil
		}
		o.StreamDirectionsChanged(read, write)
	}
}

// maybeDiscard retires application waits as directions end. Protocol state
// lives until delivery is settled and a peer stream has left the accept queue.
func (s *Session) maybeDiscard(st *Stream) {
	if st.discarded {
		return
	}
	read, write := st.AppDirections()
	if !read && !write {
		s.releaseDatagramWaits(st)
		s.dgramChanged(st)
	}
	st.notifyDirections(read, write)
	if !st.idSet || !st.sendDone() || !st.recvDone() {
		return
	}
	if !st.local && !st.accepted && !st.stackReject && (st.offered || s.err == nil) {
		return
	}
	if st.ctl&ctlStop != 0 && st.ext.stopCode == wire.CodePacketError {
		return
	}
	s.clearStreamTrial(st)
	st.discarded = true
	st.releaseIndex()
	st.cnt.received = st.receivedBytes()
	st.rcv.arrived.freeIndex()
	s.syncUnsent(st)
	delete(s.streams, st.id)
	s.trimStreams(false)
	if s.shp != nil {
		s.shapeStream(shaping.EventStreamEnd, st.id)
	}
	s.sched.remove(st)
	s.unlinkCtl(st)
	s.unlinkCopyMSD(st)
	s.unbindLane(st)
	if st.hasR {
		if d := st.rcv.buf.clear(); d > 0 {
			s.bufSub(d)
		}
	}
	if st.local && st.bidi && st.hasR {
		s.localWindowChanged(st, st.rcv.window, 0)
	}
	if !st.local {
		s.discardPeerStream(typeIndex(st.bidi))
	}
	s.endStreamDgrams(st) // a datagram waiter sees the end; the queue stays
	// A graceful shutdown closes once its last stream is gone: checked by
	// Settle, after the operation that discarded the stream.
	if s.ga.closeWhenDone {
		s.ga.recheck = true
	}
}

func (s *Session) unlinkCtl(st *Stream) {
	if !st.inCtl {
		return
	}
	s.clearCtl(st, st.ctl)
	st.inCtl = false
	if st.ctlPrev == nil {
		s.ctlHead = st.ctlNext
	} else {
		st.ctlPrev.ctlNext = st.ctlNext
	}
	if st.ctlNext == nil {
		s.ctlTail = st.ctlPrev
	} else {
		st.ctlNext.ctlPrev = st.ctlPrev
	}
	st.ctlNext, st.ctlPrev = nil, nil
}

// markCopyMSD lists st for a copy of its latest MAX_STREAM_DATA in the
// redundant snapshot.
func (s *Session) markCopyMSD(st *Stream) {
	if st.copyMSD {
		return
	}
	st.copyMSD = true
	x := st.x()
	x.copyPrev, x.copyNext = nil, s.copyHead
	if s.copyHead != nil {
		s.copyHead.ext.copyPrev = st
	}
	s.copyHead = st
}

// unlinkCopyMSD takes st off the copy list.
func (s *Session) unlinkCopyMSD(st *Stream) {
	if !st.copyMSD {
		return
	}
	st.copyMSD = false
	if st.ext.copyPrev == nil {
		s.copyHead = st.ext.copyNext
	} else {
		st.ext.copyPrev.ext.copyNext = st.ext.copyNext
	}
	if st.ext.copyNext != nil {
		st.ext.copyNext.ext.copyPrev = st.ext.copyPrev
	}
	st.ext.copyNext, st.ext.copyPrev = nil, nil
}

// failAllStreams gives every stream the session error (close).
func (s *Session) failAllStreams() {
	s.wakeStreams()
}

// releaseAll drops every buffer of the session (CLOSED).
func (s *Session) releaseAll() {
	s.closePacketQueues()
	s.closeDatagramSends()
	s.closeDatagramReceives()
	// Each stream leaves the scheduler and the control list through their
	// own exits, so its links never claim a membership the lists dropped.
	drop := func(st *Stream) {
		s.clearStreamTrial(st)
		st.discarded = true
		st.rcv.drainWait = false
		st.notifyDirections(false, false)
		s.endStreamDgrams(st)
		if st.hasR {
			st.cnt.received = st.receivedBytes()
			st.rcv.arrived.freeIndex()
			st.rcv.buf.clear()
		}
		if st.hasS {
			st.snd.wwait, st.snd.pending = false, 0
			if m := st.snd.mps; m != nil && m.firstCopy != nil {
				s.refreshCopies(m, 0, st.snd.q.end, true)
			}
			st.snd.q.drop()
		}
		st.releaseIndex()
		s.sched.remove(st)
		s.unlinkCtl(st)
		s.unlinkCopyMSD(st)
		s.syncUnsent(st)
	}
	for id, st := range s.streams {
		drop(st)
		if !st.local && !st.accepted {
			delete(s.streams, id)
		}
	}
	for _, st := range s.provisionalStreams() {
		st.reservePreamble(0)
		drop(st)
	}
	s.conn.buffered = 0
	if s.ack != nil {
		s.ack.pending, s.ack.spare = nil, nil
	}
	if s.mp != nil {
		s.mp.backupAck = nil
		s.mp.gaps = gapCharges{}
		s.mp.retained, s.mp.gap, s.mp.preFlight = 0, 0, 0
	}
	s.conn.rx.account.memory.adjust(-int64(s.conn.rx.metadata()))
	s.conn.rx.recvIndex = nil
	s.sched = scheduler{}
	s.ctlHead, s.ctlTail, s.copyHead = nil, nil, nil
}

// localWindow is the initial receive window the local parameters give a
// stream's receiving part: what the peer is told when the stream opens.
func (s *Session) localWindow(st *Stream) uint64 {
	l := &s.cfg.Local
	switch {
	case !st.bidi:
		return l.MaxStreamDataUni
	case st.local:
		return l.MaxStreamDataBidiLoc
	default:
		return l.MaxStreamDataBidiRem
	}
}

// ReceiveWindow returns a receiving part's window settings as they were set:
// the initial window (SetReceiveWindow, else the session's), never the window
// auto-tuning has grown it to, and the cap (SetReceiveWindow, else the
// session's StreamWindowCap; 0: automatic).
func (s *Session) ReceiveWindow(st *Stream) (initial, limit uint64) {
	if x := st.ext; x != nil && x.initWin != 0 {
		return x.initWin, x.maxWin
	}
	return s.localWindow(st), s.cfg.StreamWindowCap
}

// MinConnWindow is the session receive window that memory admission grants
// at least (or the configured one when smaller), or refuses the session.
const MinConnWindow = 16 << 10

// SetReceiveWindow sets a receiving part's window: initial is advertised at
// once when it is above the window in force, limit caps auto-tuning (0: no
// cap but the session's memory allowance, whatever the session's configured
// cap is). An initial of 0 or a nonzero limit below initial is ErrInvalid and
// changes nothing.
// Credit already advertised is never withdrawn: an initial below the window in
// force changes only what ReceiveWindow reads back.
func (s *Session) SetReceiveWindow(st *Stream, initial, limit uint64) error {
	if initial == 0 || (limit != 0 && limit < initial) {
		return ErrInvalid
	}
	r := &st.rcv
	w := initial
	x := st.x()
	x.initWin, x.maxWin = w, limit
	if w > r.window {
		if !st.discarded {
			s.localWindowChanged(st, r.window, w)
		}
		r.window = w
		s.queueCtl(st, ctlMaxStreamData)
		s.wakeAllWriters()
	}
	return nil
}

// ReadChunk loans a contiguous view. ReleaseLoan ends the caller's ownership.
func (s *Session) ReadChunk(st *Stream, limit int) (Span, bool, error) {
	_, data, fin, err := s.consume(st, nil, min(max(limit, 0), int(s.cfg.Local.MaxRecordSize)), true, nil)
	return data, fin, err
}

// ReadReady reports the bytes a read would return now and whether, with
// none, the next read returns the part's end (FIN, reset, stop or the
// session's error) at once.
func (s *Session) ReadReady(st *Stream) (uint64, bool) {
	if !st.hasR {
		return 0, true
	}
	r := &st.rcv
	n := r.buf.contiguous(r.readOff) - r.readOff
	if r.reset {
		n = min64(n, st.ext.resetRel-min64(st.ext.resetRel, r.readOff))
	}
	if n > 0 {
		return n, false
	}
	end := r.stopped || r.state == recvDataRead || r.finKnown && r.readOff == r.final && !r.reset ||
		r.reset && r.readOff >= st.ext.resetRel || s.err != nil
	return 0, end
}

// countDuplicate counts the stream bytes of [off, end) that were received
// already, for the session and the pipe of the record (multipath).
func (s *Session) countDuplicate(r *recvPart, off, end uint64) {
	dup := r.arrived.covered(off, end)
	if dup == 0 {
		return
	}
	s.pathStats().BytesDuplicateReceived += dup
	if p := s.rxPipe; p != nil && p.mp != nil {
		p.mp.dupBytes += dup
	}
}
