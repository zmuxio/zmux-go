package core

// Retention of unacknowledged information: every
// ack-eliciting frame with a reinjection rule is logged per outbound lane with
// the position that ends its record; a PIPE_ACK pops the entries it covers
// (acked), a suspect or failed pipe turns the rest into "send this scope again"
// (lost).

type descKind uint8

const (
	dStream descKind = iota + 1
	dReset
	dStop
	dMaxData
	dMaxStreamData
	dMaxStreams
	dDataBlocked
	dStreamDataBlocked
	dStreamsBlocked
	dGoAway
	dPrio
	dStatus
	dAbandon
	dAbandonID // PIPE_ABANDON for an ID without attachment state; val: its code
)

type frameDesc struct {
	kind       descKind
	bidi       bool
	fin        bool
	trial      bool
	fresh      bool   // original STREAM range eligible for tracking
	ackSlot    bool   // only the first part of a split STREAM can open an ACK interval
	repair     bool   // an anticipatory prefix copy on a different pipe
	reinjected bool   // loss processed since the last recovery
	deferred   bool   // control repeat waiting for another pipe
	id         uint64 // stream ID, or pipe ID for PIPE_STATUS / PIPE_ABANDON
	off        uint64
	n          uint64
	val        uint64
}

type retained struct {
	end        uint64 // lane position after the record carrying the frame
	d          frameDesc
	sent       Time   // when the batch was handed to the carrier
	confirm    Time   // frozen prefix repair deadline, 0 for other entries
	order      uint64 // for one with a deadline: end in the pipe's send order
	source     *Pipe
	stream     *Stream
	prev, next *retained
}

// mpSend is the multipath side storage of a sending part.
type mpSend struct {
	firstCopy, lastCopy *copyRec
	demand              *demandEpisode
	demandState         demandEpisode
	prefix              prefixTrack
	rr                  []rrVal // own round-robin values
	gap                 uint64  // acknowledged above the first hole, still pinned
	ackStorage
	acked        rangeSet // acknowledged byte ranges
	resend       rangeSet // ranges to send again
	advanced     Time     // when the contiguous prefix last grew
	oppSent      rangeSet // bytes sent twice, before or after a suspicion
	copies       []sentCopies
	prefixCopies rangeSet // outstanding payload already handed to repair destinations
	repair       prefixRepair
	pick         pickAnswer // custom policy answer
	bind         binding    // affinity
	rrFill       rrFill     // the own round-robin chunk being filled
	openPipe     uint64     // the pipe of the opening frame or of its latest reinjected copy, when openSet
	openSet      bool
	openAcked    bool // the opening frame was acknowledged
	resetAcked   bool // RESET_STREAM_AT can be acknowledged before its reliable prefix
	finAcked     bool
	finResend    bool
	pickQueued   bool
}

func (sp *sendPart) mpState() *mpSend {
	if sp.mps == nil {
		sp.mps = &mpSend{}
	}
	return sp.mps
}

// logFrame records a frame of the record being built (multipath only).
func (w *recWriter) logFrame(d frameDesc) {
	if !w.retain {
		return
	}
	entry := recDesc{rec: w.recs, d: d}
	if g := w.group; g != nil {
		frame := len(g.frames)
		if !w.pend.on {
			frame--
		}
		entry.frame = frame
	}
	w.descs = w.descs[:len(w.descs)+1]
	w.descs[len(w.descs)-1] = entry
}

type recDesc struct {
	rec, frame int
	d          frameDesc
}

// retainBatch moves the logged frames of a batch into the lane's log.
func (s *Session) retainBatch(w *recWriter, ol *outLane, start, ahead uint64) {
	if len(w.descs) == 0 {
		return
	}
	m := s.mp
	// Descriptors follow wire order, including each rebased frozen part.
	rec, pos := 0, start
	var st *Stream
	var base delayBase
	if m != nil && m.dec != nil && m.dec.p == w.pipe && m.dec.g != nil && m.dec.g.base.now == s.now {
		base = m.dec.g.base
	}
	for _, rd := range w.descs {
		for rec <= rd.rec && rec < len(w.b.recs) {
			pos += uint64(recordPositionBytes(w.b.recs[rec].size))
			rec++
		}
		r := ol.log.commit(retained{end: pos, d: rd.d, sent: s.now})
		if rd.d.fresh {
			if st == nil || st.id != rd.d.id {
				st = s.sendOf(&rd.d)
			}
			if st != nil {
				//goland:noinspection GoMaybeNil // only a multipath session writes fresh frames
				if m.prefixScheduler == nil {
					// The scheduler has a separate, fixed share of the
					// history floor. Neither lane growth nor scratch may use it.
					if s.history != nil && !s.history.base.adjust(historySchedulerCost) {
						panic("zmux: missing prepaid prefix scheduler")
					}
					m.prefixScheduler = &prefixScheduler{}
				}
				if base.rtt == 0 {
					base = s.owdBase()
				}
				r.confirm = s.prefixDeadline(w.pipe, base, ahead, rd.d.n)
				s.scheduleJudgment()
				r.order = w.pipe.out.snd.so - (ol.pos - pos)
				ol.prefixCount++
				s.trackPrefix(st, w.pipe, r)
			}
		}
	}
	if s.cfg.TraceStreams {
		for _, rd := range w.descs {
			if d := rd.d; d.kind == dStream {
				s.emit(Event{Kind: EvStreamPlaced, Measurement: d.trial, Pipe: w.b.Pipe, Stream: d.id,
					Offset: d.off, Count: d.n, At: s.now})
			}
		}
	}
	w.descs = w.descs[:0]
}

// ackLog pops the entries a lane acknowledgement covers.
func (s *Session) ackLog(ol *outLane, pos uint64) {
	i, trial := 0, uint64(0)
	for i < ol.log.n && ol.log.at(i).end <= pos {
		if ol.log.at(i).confirm != 0 {
			r := ol.log.at(i)
			s.unlinkOriginal(r)
			ol.log.at(i).confirm = 0
			ol.prefixCount--
		}
		d := &ol.log.at(i).d
		if d.reinjected && d.kind != dStream {
			s.cancelRepair(d)
		}
		if d.trial {
			trial += d.n
		}
		s.acked(d)
		i++
	}
	ol.log.drop(i)
	ol.log.trial -= min(ol.log.trial, trial)
	if ol.log.n == 0 && ol.frozen == nil && ol.log.optional() {
		ol.log.release()
	}
}

// reinjectPipe marks the unacknowledged information of a pipe for sending
// again. A second loss notification before recovery covers only new entries.
func (s *Session) reinjectPipe(p *Pipe) {
	if p.out == nil {
		return
	}
	episode := false
	repair := s.closeFr.waitLanes && unackedStream(p)
	for _, ol := range p.out.lanes {
		for i := range ol.log.n {
			e := ol.log.at(i)
			if e.d.trial || e.d.reinjected && !e.d.deferred {
				continue
			}
			e.d.reinjected, e.d.deferred, episode = true, false, true
			if e.d.kind == dStream {
				if st := s.sendOf(&e.d); st != nil && st.snd.mps != nil {
					m := st.snd.mps
					switch m.repair.source {
					case p:
						s.releasePrefixTail(m)
						m.repair.source = nil
					case nil:
						// From here on the loss owns these bytes: a later
						// change of the target must not take them back.
						s.cancelPrefixTail(m)
					}
				}
			}
			s.lost(&e.d)
		}
	}
	if episode {
		s.subtractLive(p)
		s.pathStats().Reinjections++
		if repair {
			s.advanceCloseWait()
		}
	}
	s.checkKeepaliveSettled(p)
	s.wakeAllWriters()
}

// streamOf returns the stream a retained frame is about, nil once the
// stream was discarded: a retained frame outlives its stream, so every
// reader of a logged stream frame takes the stream through it.
func (s *Session) streamOf(d *frameDesc) *Stream { return s.streams[d.id] }

// sendOf is streamOf for a frame of the sending part (STREAM).
func (s *Session) sendOf(d *frameDesc) *Stream {
	if st := s.streamOf(d); st != nil && st.hasS {
		return st
	}
	return nil
}

// acked applies the acknowledgement of one frame.
func (s *Session) acked(d *frameDesc) {
	switch d.kind {
	case dStream:
		st := s.sendOf(d)
		if st == nil {
			return
		}
		sp := &st.snd
		m := sp.mpState()
		if d.n > 0 {
			s.ackPrefixRepair(m, d.off, d.off+d.n)
			s.releasePrefixCopy(m, d.off, d.off+d.n)
			before := st.preFlight()
			m.packAckIndex()
			fresh := m.acked.add(d.off, d.off+d.n)
			st.finishAckSlot(d)
			if sp.state != sendDataRecvd && sp.state != sendResetRecvd {
				s.mp.preFlight -= min(s.mp.preFlight, before-st.preFlight())
				s.mp.release(fresh)
				m.gap += fresh
				s.mp.gap += fresh
				if fresh > 0 && d.off > m.acked.prefix() {
					s.mp.gaps.mark(&sp.q, d.off, d.off+d.n)
				}
			}
			if m.resend.len() != 0 {
				m.resend.remove(d.off, d.off+d.n)
			}
			s.finishPrefixRepair(m)
		}
		if d.off == 0 && !m.openAcked {
			m.openAcked = true
			s.routeDatagramStream(st)
		}
		if d.fin {
			m.finAcked, m.finResend = true, false
		}
		if m.firstCopy != nil {
			s.refreshCopies(m, d.off, d.off+d.n, d.fin)
		}
		s.streamAckProgress(st)
		if !st.sendable() {
			s.sched.remove(st)
		}
	case dReset:
		if st := s.streamOf(d); st != nil && st.snd.resetSent && !st.sendDone() {
			if st.snd.resetRel == 0 {
				s.sendTerminal(st, sendResetRecvd)
			} else {
				st.snd.mpState().resetAcked = true
				s.streamAckProgress(st)
			}
		}
	case dPrio:
		if st := s.streamOf(d); st != nil && st.ext != nil && st.ext.reqSent == d.val {
			st.ext.reqAcked = d.val
		}
	case dAbandon:
		if p := s.pipe(d.id); p != nil && p.mp != nil {
			p.mp.abandonAcked = true
			p.mp.ackedAbandonAt = s.now
			s.maybeRetire(p)
			s.refreshPathTopology()
		}
	case dStatus:
		// The peer applied the request, a local hold included; the
		// acknowledgement may come on another pipe's lane.
		if p := s.pipe(d.id); p != nil && p.mp != nil && !p.mp.retired {
			s.keepaliveStatusAcked(p, d.val)
		}
	case dStop, dMaxData, dMaxStreamData, dMaxStreams, dDataBlocked, dStreamDataBlocked,
		dStreamsBlocked, dGoAway, dAbandonID:
		// Delivered; nothing waits on the acknowledgement.
	}
}

// streamAckProgress releases acknowledged bytes and finishes the part.
func (s *Session) streamAckProgress(st *Stream) {
	sp := &st.snd
	m := sp.mps
	pre := m.acked.prefix()
	if m.oppSent.len() > 0 {
		m.oppSent.remove(0, pre)
		for i := range m.copies {
			m.copies[i].sent.remove(0, pre)
		}
	}
	if pre > sp.q.base {
		m.advanced = s.now
		s.schedulePrefix(st, pre)
		rel := sp.q.base

		s.mp.gaps.release(&sp.q, pre)
		sp.q.release(min64(pre, sp.q.end))
		s.syncUnsent(st)
		released := min(m.gap, min64(sp.q.base, sp.sent)-min64(rel, sp.sent))
		m.gap -= released
		s.mp.gap -= released
		s.sendChanged(st)
	}
	if sp.reset {
		if m.resetAcked && pre >= sp.resetRel {
			s.sendTerminal(st, sendResetRecvd)
		}
	} else if sp.finSent && m.finAcked && pre >= sp.q.end {
		s.sendTerminal(st, sendDataRecvd)
	}
}

// lost turns one frame's information into pending sending.
func (s *Session) lost(d *frameDesc) {
	if d.trial {
		return
	}
	switch d.kind {
	case dStream:
		st := s.sendOf(d)
		if st == nil {
			return
		}
		sp := &st.snd
		if sp.state == sendDataRecvd || sp.state == sendResetRecvd {
			return
		}
		m := sp.mpState()
		lo, hi := d.off, d.off+d.n
		if sp.reset {
			hi = min64(hi, sp.resetRel)
		}
		if d.repair {
			s.releasePrefixCopy(m, lo, hi)
			s.finishPrefixRepair(m)
		}
		// A live optional copy covers the same STREAM bytes. An unsent
		// tail is ordinary reinjection once its source is lost.
		m.prefixCopies.gaps(lo, hi, func(a, b uint64) {
			m.acked.gaps(a, b, func(x, y uint64) { m.resend.add(x, y) })
		})
		if d.fin && !m.finAcked && !sp.reset {
			m.finResend = true
		}
		s.sched.reinstate(st)
	case dReset:
		if st := s.streamOf(d); st != nil && st.snd.reset && !st.sendDone() && (st.snd.mps == nil || !st.snd.mps.resetAcked) {
			s.queueCtl(st, ctlReset)
		}
	case dStop:
		if st := s.streamOf(d); st != nil && st.hasR && st.rcv.stopped &&
			st.rcv.state != recvDataRead && st.rcv.state != recvResetRead {
			s.queueCtl(st, ctlStop)
		}
	case dMaxData:
		s.pend.maxData = true
		s.pend.forceMaxData = true
	case dMaxStreamData:
		if st := s.streamOf(d); st != nil && st.hasR && st.rcv.state == recvRecv {
			st.forceMSD = true
			s.queueCtl(st, ctlMaxStreamData)
		}
	case dMaxStreams:
		s.rem[typeIndex(d.bidi)].resend = true
	case dDataBlocked:
		if s.conn.blocked == s.conn.sendMax+1 {
			s.pend.dataBlocked = true
		}
	case dStreamDataBlocked:
		if st := s.streamOf(d); st != nil && st.snd.blocked == st.snd.maxData+1 {
			s.queueCtl(st, ctlBlocked)
		}
	case dStreamsBlocked:
		t := typeIndex(d.bidi)
		if s.loc[t].blocked == s.loc[t].limit+1 {
			s.pend.streamsBlocked[t] = true
		}
	case dGoAway:
		if s.ga.sent {
			s.pend.goaway = true
		}
	case dPrio:
		if st := s.streamOf(d); st != nil && st.ext != nil && st.ext.reqAcked < st.ext.reqSeq {
			s.queueCtl(st, ctlPrio)
		}
	case dStatus:
		if p := s.pipe(d.id); p != nil && p.mp != nil && !p.mp.retired {
			s.statusLost(p, d.val)
		}
	case dAbandon:
		if p := s.pipe(d.id); p != nil && p.mp != nil && !p.mp.abandonAcked {
			s.mp.abandonQ.add(p)
		}
	case dAbandonID:
		// The same frame until acknowledged,
		// while the ID is still in the replay window.
		if m := s.mp; s.pipe(d.id) == nil && !m.stale(d.id) {
			s.prepareAdditional().pendAbandon[d.id] = pendingAbandon{code: d.val, repeated: true}
		}
	}
	s.wakeAllWriters()
}

// dropResend removes [lo, hi) from the resend set.
func (s *Session) dropResend(m *mpSend, lo, hi uint64) { m.resend.remove(lo, hi) }

// flightLimit is the space a pipe can use independently of old retention.
func (s *Session) flightLimit(p *Pipe) uint64 {
	l := s.limiterOf(p)
	if l == nil {
		flight := uint64(initialFlight)
		if r, ok := s.rateOf(p); ok {
			flight = 2 * bytesAt(r, p.mp.rtt.smoothed+s.maxAckDelay())
		}
		return max(uint64(s.cfg.SpreadChunk), flight)
	}
	pp := s.limParams(p)
	return l.cap(&pp)
}

func (s *Session) retransmitTarget() uint64 {
	var sum float64
	var limits uint64
	pd := s.maxAckDelay()
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || p.out == nil || !a.liveOut() {
			continue
		}
		r, _ := s.rateOf(p)
		sum += r * float64(a.rtt.smoothed+pd) / 1e9
		limits = satAdd(limits, s.flightLimit(p))
	}
	return max(1<<20, uint64(4*sum), limits)
}

func (s *Session) pipeAllowance(p *Pipe) uint64 {
	if p == nil || p.mp == nil || p.out == nil {
		return 0
	}
	n := s.flightLimit(p)
	f := s.placementFlight(p)
	return n - min(n, f-min(f, trialFlight(p)))
}

// A batch shares one snapshot and spends both allowances as it sends.
func (s *Session) retainedRoom(d *decision) uint64 {
	if d == nil || s.mp == nil {
		return ^uint64(0)
	}
	if d.budget == 0 {
		d.budget = s.retransmitTarget()
		d.pipeRoom = s.pipeAllowance(d.p)
	}
	return max(d.pipeRoom, d.budget-min(d.budget, s.mp.retained))
}

func (st *Stream) preFlight() uint64 {
	sp := &st.snd
	n := min(sp.preLen, sp.sent)
	if sp.mps != nil {
		n -= sp.mps.acked.covered(0, n)
	}
	return min(n, st.retained())
}

// advanceFlight is shared by Join early data and normal handoff.
// Every new byte already owns a funded backing.
func (s *Session) advanceFlight(st *Stream, end uint64) {
	sp := &st.snd
	s.conn.sent += end - sp.sent
	if s.mp != nil {
		s.mp.preFlight += min(end, sp.preLen) - min(sp.sent, sp.preLen)
		s.mp.retain(end - sp.sent)
		if sp.mps != nil && sp.mps.demand != nil && end > max(sp.sent, sp.preLen) {
			d := sp.mps.demand
			d.handed += end - max(sp.sent, sp.preLen)
			d.handoffs++
			if end >= sp.sendEnd() {
				sp.forgetDemand()
			}
		}
	}
	sp.sent = end
	s.syncUnsent(st)
}

func (st *Stream) retained() uint64 {
	sp := &st.snd
	n := sp.sent - min(sp.q.base, sp.sent)
	if sp.mps != nil {
		n -= min(n, sp.mps.gap)
	}
	return n
}

func (s *Session) releaseRetention(st *Stream) {
	if s.mp == nil {
		return
	}
	s.mp.preFlight -= min(s.mp.preFlight, st.preFlight())
	s.clearStreamTrial(st)
	s.mp.release(st.retained())
	if m := st.snd.mps; m != nil {
		s.mp.gaps.release(&st.snd.q, ^uint64(0))
		s.mp.gap -= m.gap
		m.gap = 0
	}
}

// Retention accounting (multipath only): stream bytes sent and not yet
// acknowledged, bounded by retransmitBudget. The methods are no-ops on a
// session without multipath (nil m).

// retain counts n newly sent stream bytes.
func (m *multiPath) retain(n uint64) {
	if m != nil {
		m.retained += n
	}
}

// release uncounts n acknowledged or dropped stream bytes.
func (m *multiPath) release(n uint64) {
	if m != nil {
		m.retained -= min64(m.retained, n)
	}
}

// capRetained caps n new stream bytes to what the retransmit budget still
// takes.
func (s *Session) capRetained(p *Pipe, n uint64) uint64 {
	if s.mp == nil {
		return n
	}
	// All n bytes, including the preamble, already own their backing.
	b := s.retransmitTarget()
	return min(n, max(b-min(b, s.mp.retained), s.pipeAllowance(p)))
}

// On an ordered carrier a second copy cannot overtake the first. Re-arm
// the log, including partly copied entries. If the pipe stalls again the
// other logs, not the boundaries of the old frames, tell us what survives.
func (s *Session) restoreRetained(p *Pipe) {
	if p.out == nil || p.mp.out != OutActive || p.mp.topologyOut {
		return
	}
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			d := &l.log.at(i).d
			if !d.trial && d.reinjected {
				d.reinjected, d.deferred = false, false
				s.cancelRepair(d)
			}
		}
	}
}

// Subtract live originals and copies only on a loss transition, never on
// the normal scheduling path. A control-only writer can still be suspect.
// Leave its repeats in the log until there is a usable destination.
func (s *Session) subtractLive(lost *Pipe) {
	alternative := false
	for _, p := range s.pipes {
		if p == lost || p.out == nil || p.mp == nil {
			continue
		}
		alternative = alternative || maySend(p, false)
		for _, l := range p.out.lanes {
			for i := range l.log.n {
				d := &l.log.at(i).d
				if !d.trial && !d.reinjected {
					s.cancelRepair(d)
				}
			}
		}
	}
	if lost != nil && (lost.mp.out == OutSuspect || lost.mp.out == OutActive && lost.mp.topologyOut) && !alternative {
		for _, l := range lost.out.lanes {
			for i := range l.log.n {
				d := &l.log.at(i).d
				if d.kind != dStream && d.reinjected {
					s.cancelRepair(d)
					d.deferred = true
					s.mp.deferredControl = true
				}
			}
		}
	}
}

func (s *Session) resumeControls() {
	s.mp.deferredControl = false
	for _, p := range s.pipes {
		if p.out == nil || p.mp == nil || p.mp.out == OutActive && !p.mp.topologyOut {
			continue
		}
		for _, l := range p.out.lanes {
			for i := range l.log.n {
				d := &l.log.at(i).d
				if d.deferred {
					d.deferred = false
					s.lost(d)
				}
			}
		}
	}
	s.subtractLive(nil)
}

// Cancel only the value already on the wire. A newer limit, request or
// GOAWAY phase still has to go out.
func (s *Session) cancelRepair(d *frameDesc) {
	if d.trial {
		return
	}
	st := s.streamOf(d)
	switch d.kind {
	case dStream:
		if st == nil || !st.hasS || st.snd.mps == nil {
			return
		}
		m := st.snd.mps
		if m.resend.len() == 0 && !m.finResend {
			return
		}
		// A speculative prefix has its own target and reservation.
		lo, hi := d.off, d.off+d.n
		if r := m.repair; r.sent < r.hi {
			s.dropResend(m, lo, min(hi, r.sent))
			s.dropResend(m, max(lo, r.hi), hi)
		} else {
			s.dropResend(m, lo, hi)
		}
		if d.fin {
			m.finResend = false
		}
		if !st.sendable() {
			s.sched.remove(st)
		}
	case dReset:
		if st != nil && st.snd.resetSent {
			s.clearCtl(st, ctlReset)
		}
	case dStop:
		if st != nil && st.rcv.stopSent {
			s.clearCtl(st, ctlStop)
		}
	case dPrio:
		if st != nil && st.ext != nil && st.ext.reqSeq == d.val {
			s.clearCtl(st, ctlPrio)
		}
	case dMaxData:
		if s.conn.adv == d.val {
			s.pend.forceMaxData = false
		}
	case dMaxStreamData:
		if st != nil && st.rcv.adv == d.val {
			st.forceMSD = false
		}
	case dMaxStreams:
		r := &s.rem[typeIndex(d.bidi)]
		if r.limit == d.val {
			r.resend = false
		}
	case dDataBlocked:
		if s.conn.sendMax == d.val {
			s.pend.dataBlocked = false
		}
	case dStreamDataBlocked:
		if st != nil && st.snd.maxData == d.val {
			s.clearCtl(st, ctlBlocked)
		}
	case dStreamsBlocked:
		t := typeIndex(d.bidi)
		if s.loc[t].limit == d.val {
			s.pend.streamsBlocked[t] = false
		}
	case dGoAway:
		if uint64(s.ga.phase) == d.val {
			s.pend.goaway = false
		}
	case dAbandon:
		if p := s.pipe(d.id); p != nil && p.mp != nil && p.mp.abandonSent {
			s.mp.abandonQ.remove(p)
		}
	case dAbandonID:
		if s.mp.additionalPipes != nil && s.mp.pendAbandon[d.id].repeated {
			delete(s.mp.pendAbandon, d.id)
		}
	case dStatus:
		if p := s.pipe(d.id); p != nil && p.mp != nil {
			a := p.mp
			for i, r := range a.statusQ {
				if r.seq == d.val {
					a.statusQ = append(a.statusQ[:i], a.statusQ[i+1:]...)
					break
				}
			}
			if len(a.statusQ) == 0 {
				s.mp.statusQ.remove(p)
			}
		}
	}
	if st != nil && st.ctl == 0 {
		s.unlinkCtl(st)
	}
}

// Charge an actual handoff once even when several lost copies overlap.
func (s *Session) chargeResend(st *Stream, lo, hi uint64) {
	for lo < hi {
		// Probe all cursors before scanning an unrelated pipe's history.
		next := s.chargeSource(st.id, lo, hi, false)
		if next == lo {
			next = s.chargeSource(st.id, lo, hi, true)
			if next == lo {
				return
			}
		}
		lo = next
	}
}

func (s *Session) chargeSource(id, lo, hi uint64, scan bool) uint64 {
	for _, p := range s.pipes {
		if p.out == nil || p.mp == nil || p.mp.out == OutActive && !p.mp.topologyOut {
			continue
		}
		for _, l := range p.out.lanes {
			if next := l.log.resendEnd(id, lo, hi, scan); next > lo {
				p.mp.reinjectedBytes += next - lo
				return next
			}
		}
	}
	return lo
}
