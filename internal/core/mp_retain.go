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
	fresh      bool   // original STREAM range eligible for tracking
	ackSlot    bool   // only the first part of a split STREAM can open an ACK interval
	repair     bool   // an anticipatory prefix copy on a different pipe
	reinjected bool   // this retained frame has already been scheduled again
	id         uint64 // stream ID, or pipe ID for PIPE_STATUS / PIPE_ABANDON
	off        uint64
	n          uint64
	val        uint64
}

type retained struct {
	end        uint64 // lane position after the record carrying the frame
	d          frameDesc
	sent       Time // when the batch was handed to the carrier
	confirm    Time // frozen prefix repair deadline, 0 for other entries
	source     *Pipe
	stream     *Stream
	prev, next *retained
}

// mpSend is the multipath side storage of a sending part.
type mpSend struct {
	demand      *demandEpisode
	demandState demandEpisode
	prefix      prefixTrack
	rr          []rrVal // own round-robin values
	gap         uint64  // acknowledged above the first hole, still pinned
	ackStorage
	acked        rangeSet // acknowledged byte ranges
	resend       rangeSet // ranges to send again
	oppSent      rangeSet // bytes handed off opportunistically (once each)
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
				if m.prefixScheduler == nil {
					// The scheduler has a separate, fixed share of the
					// history floor. Neither lane growth nor scratch may use it.
					if s.history != nil && !s.history.base.adjust(historySchedulerCost) {
						panic("zmux: missing prepaid prefix scheduler")
					}
					m.prefixScheduler = &prefixScheduler{}
				}
				r.confirm = s.prefixDeadline(w.pipe, ahead, rd.d.n)
				ol.prefixCount++
				s.trackPrefix(st, w.pipe, r)
			}
		}
	}
	if s.cfg.TraceStreams {
		for _, rd := range w.descs {
			if d := rd.d; d.kind == dStream {
				s.emit(Event{Kind: EvStreamPlaced, Pipe: w.b.Pipe, Stream: d.id,
					Offset: d.off, Count: d.n, At: s.now})
			}
		}
	}
	w.descs = w.descs[:0]
}

// ackLog pops the entries a lane acknowledgement covers.
func (s *Session) ackLog(ol *outLane, pos uint64) {
	i := 0
	for i < ol.log.n && ol.log.at(i).end <= pos {
		if ol.log.at(i).confirm != 0 {
			s.unlinkOriginal(ol.log.at(i))
			ol.log.at(i).confirm = 0
			ol.prefixCount--
		}
		s.acked(&ol.log.at(i).d)
		i++
	}
	ol.log.drop(i)
	if ol.log.n == 0 && ol.frozen == nil && ol.log.optional() {
		ol.log.release()
	}
}

// reinjectPipe marks the unacknowledged information of a pipe for sending
// again, at most once per entry.
func (s *Session) reinjectPipe(p *Pipe) {
	if p.out == nil {
		return
	}
	episode := false
	for _, ol := range p.out.lanes {
		for i := range ol.log.n {
			e := ol.log.at(i)
			if e.d.reinjected {
				continue
			}
			e.d.reinjected, episode = true, true
			if e.confirm != 0 {
				e.confirm = 0
				ol.prefixCount--
				if e.stream != nil {
					s.unlinkOriginal(e)
					s.checkPrefixAt(maxT(1, s.now))
				}
			}
			if e.d.kind == dStream {
				p.mp.reinjectedBytes += e.d.n
				if st := s.sendOf(&e.d); st != nil && st.snd.mps != nil {
					m := st.snd.mps
					if m.repair.source == p {
						s.releasePrefixTail(m)
						m.repair.source = nil
					}
				}
			}
			s.lost(&e.d)
		}
	}
	if episode {
		s.pathStats().Reinjections++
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
	}
	if pre > sp.q.base {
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

// retransmitTarget bounds the retained unacknowledged stream data: four
// times the summed delivery rate times (smoothed RTT + the peer's ack
// delay) of the live outbound pipes. Already queued data needs no grant.
func (s *Session) retransmitTarget() uint64 {
	var sum float64
	pd := 25 * Millisecond
	if s.ack != nil {
		pd = s.ack.peerDelay
	}
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || p.out == nil || !a.liveOut() {
			continue
		}
		r := p.out.snd.re.value()
		sum += r * float64(a.rtt.smoothed+pd) / 1e9
	}
	b := uint64(4 * sum)
	return max64(b, 1<<20)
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
func (s *Session) capRetained(n uint64) uint64 {
	if s.mp == nil {
		return n
	}
	// All n bytes, including the preamble, already own their backing.
	b := s.retransmitTarget()
	return min64(n, b-min64(b, s.mp.retained))
}
