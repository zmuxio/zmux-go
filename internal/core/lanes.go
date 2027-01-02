package core

import (
	"crypto/subtle"
	"slices"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// Lanes. A pipe whose carrier is
// a stream of a multi-stream connection may carry its records over several
// streams of that connection. The outbound side opens lanes on demand and
// binds stream directions to them; the inbound side attaches the lanes the
// peer opens, routed by the Lane Key.

// laneOut is the lane state of an outbound pipe.
type laneOut struct {
	laneOf       map[*Stream]laneSlot // index of the binding on its lane
	confirmTimer Deadline[*Pipe]      // only the pending lane needs confirmation
	asm          *Batch               // the batch being assembled for asmLane (nil: none)
	asmLane      *outLane

	pending  *outLane
	copies   copyQueue // same-pipe copies
	next     uint64    // next lane number
	lastData uint64    // last data lane to take a batch

	requested bool // a lane open is pending at the driver
	// openFailed: the last lane open failed and none opened since; no
	// direction waits for a lane then (a later open may still succeed)
	openFailed bool
	refused    bool
}

func (d *outDir) offerLanes(offered bool) {
	if offered {
		d.lo = new(laneOut)
	}
}

func (d *outDir) isCopy(l *outLane) bool { return d.lo != nil && d.lo.copies.lane == l }

// laneLimit is the number of lanes the peer accepts on our pipes.
func (s *Session) laneLimit() uint64 {
	if !s.feat.LanesOut {
		return 1
	}
	return s.peer.MaxLanes
}

// OutLanes returns the open outbound lanes of a pipe, lane 0 first.
func (s *Session) OutLanes(pipe uint64, dst []uint64) []uint64 {
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return dst
	}
	for _, l := range p.out.lanes {
		if !l.refused {
			dst = append(dst, l.lane)
		}
	}
	return dst
}

// Lane bindings. A stream direction binds to a lane of a pipe only once a
// batch carrying its sending frames was produced for that lane (bindBatch),
// up to the lane position after the batch; it never moves to another lane
// of the pipe while bound, a later batch on the same lane extends the end,
// and the lane's acknowledgement reaching the end releases it (lanesAcked).
// Choosing a lane (laneFor) changes nothing, so every lane's writer gets the
// same answer for a direction.
//
// Bind STREAM and, outside multipath, its sending controls on every lane:
// a direction with unacknowledged data on lane 0 from before the pipe had
// data lanes is bound there and stays until it is acknowledged.

// laneSlot points into the bound lane's dense list.
type laneSlot struct {
	lane  *outLane
	index int
}

// laneBind is a direction bound to a lane up to lane position end.
type laneBind struct {
	st  *Stream
	end uint64
}

// laneFor returns the lane stream direction st writes on now on pipe p:
// the lane it is bound to, or the lane of the batch being assembled that
// already carries it; lane 0 for the directions that go there; else the
// confirmed data lane with the fewest bound directions (the batch being
// assembled counting its directions as bound), then the fewest
// unacknowledged bytes, then the lowest number; lane 0 while there is
// none. It changes nothing.
func (s *Session) laneFor(p *Pipe, st *Stream) *outLane {
	d := p.out
	if l := d.boundLane(st); l != nil {
		return l
	}
	lane0 := d.lanes[0]
	if d.lo == nil || s.onLane0(st) || s.laneLimit() <= 1 {
		return lane0
	}
	var best *outLane
	bestN := 0
	for _, x := range d.lanes[1:] {
		if !d.dataLane(x) {
			continue
		}
		n := d.boundCount(x)
		if best == nil || n < bestN || n == bestN && x.pos-x.acked < best.pos-best.acked {
			best, bestN = x, n
		}
	}
	if best == nil {
		return lane0
	}
	return best
}

// boundLane returns the lane st is bound to, or the lane of the batch being
// assembled that carries it; nil when neither.
func (d *outDir) boundLane(st *Stream) *outLane {
	if d.lo == nil {
		return nil
	}
	if n, ok := d.lo.laneOf[st]; ok {
		return n.lane
	}
	if d.lo.asm != nil {
		if _, ok := d.lo.asm.touchedSet[st]; ok {
			return d.lo.asmLane
		}
	}
	return nil
}

// boundCount is the number of directions bound to lane x, with those the
// batch being assembled for it carries and that are not bound yet.
func (d *outDir) boundCount(x *outLane) int {
	n := len(x.boundSt)
	if d.lo != nil && d.lo.asm != nil && d.lo.asmLane == x {
		n += d.lo.asm.touchedUnbound
	}
	return n
}

// PIPE_LANE is governed only by the confirmation timer.
func (ol *outLane) inSendOrder() bool { return ol.lane == 0 || ol.confirmed }

// dataLane reports a lane that stream data may be placed on.
func (d *outDir) dataLane(x *outLane) bool {
	return x.lane != 0 && x.confirmed && !x.refused && !d.isCopy(x)
}

// lanePlace is the one decision whether lane ol of pipe p writes direction
// st now; the writer and the pending-data estimate both use it. other is
// another lane that writes st now, if one does. Without ol it decides for the
// lane st belongs to, which is then other in any case. want reports that a new
// data lane would be useful. It changes nothing.
func (s *Session) lanePlace(p *Pipe, ol *outLane, st *Stream) (writes bool, other *outLane, want bool) {
	l := s.laneFor(p, st)
	writes, want = s.laneWrites(p, l, st)
	switch {
	case ol == nil:
		return writes, l, want
	case l == ol:
		return writes, nil, want
	case writes:
		return false, l, want
	}
	return false, nil, want
}

// laneWrites reports whether l, the lane of direction st, writes it now. What
// ends a wait wakes the writers of the pipe: an acknowledgement (lanesAcked),
// the end of a lane open (finishLaneOpen) and a binding that goes (unbindLane).
func (s *Session) laneWrites(p *Pipe, l *outLane, st *Stream) (writes, want bool) {
	if l.lane == 0 && s.lane0Held(p, st) {
		// A data lane takes it once lane 0 acknowledges it.
		return false, false
	}
	// The chosen data lane has the fewest bindings.
	d := p.out
	if d.lo != nil && (l.lane == 0 || d.boundCount(l) != 0) && !s.onLane0(st) && d.boundLane(st) == nil {
		// Every data lane is taken, this one included: while another lane
		// can still come, the direction waits for it rather than share
		// this lane.
		return l.lane == 0 || !s.laneComing(p), true
	}
	return true, false
}

// lane0Held reports a direction that need not go on lane 0 but is bound
// there (its data went out before the pipe had a data lane) while a
// confirmed, usable data lane exists: lane 0 writes no more of it, so its
// binding ends once lane 0 acknowledges what it carried and placement then
// puts it on a data lane. Directions never move between data lanes.
func (s *Session) lane0Held(p *Pipe, st *Stream) bool {
	d := p.out
	if d.lo == nil {
		return false
	}
	if n, ok := d.lo.laneOf[st]; !ok || n.lane != d.lanes[0] || s.onLane0(st) {
		return false
	}
	for _, x := range d.lanes[1:] {
		// A queued copy only borrows the lane. Extending the binding
		// in the batch that queued it can keep the direction here forever.
		if x.confirmed && !x.refused && !x.shut {
			return true
		}
	}
	return false
}

// laneComing reports that the pipe can still get a data lane: one is
// requested or opening, or the peer accepts more, and the last open did
// not fail. A direction waits for a coming lane only while one can come,
// so an open the driver keeps failing never starves it.
func (s *Session) laneComing(p *Pipe) bool {
	lo := p.out.lo
	if lo == nil || lo.refused || s.state >= StateClosing {
		return false
	}
	if lo.openFailed {
		return false
	}
	return lo.requested || lo.pending != nil || uint64(len(p.out.lanes)) < s.laneLimit()
}

// onLane0 reports a stream direction that lane 0 carries: the redundant ones in
// multipath, urgency 0 to 2 without.
func (s *Session) onLane0(st *Stream) bool {
	if s.feat.Multipath {
		return s.redundant(st)
	}
	return st.urgency <= 2
}

func (d *outDir) touchDirection(b *Batch, st *Stream) {
	_, bound := d.lo.laneOf[st]
	b.touch(st, bound)
}

// bindBatch binds the directions whose sending frames a batch produced for
// lane ol of pipe p carried, up to end, the lane position after the batch.
func (s *Session) bindBatch(p *Pipe, ol *outLane, touched []*Stream, end uint64) {
	d := p.out
	if d.lo == nil {
		return
	}
	for _, st := range touched {
		if n, ok := d.lo.laneOf[st]; ok {
			if n.lane != ol {
				panic("zmux: a bound stream direction moved to another lane")
			}
			b := &ol.boundSt[n.index]
			b.end = max(b.end, end)
			continue
		}
		if d.lo.laneOf == nil {
			d.lo.laneOf = make(map[*Stream]laneSlot)
		}
		d.lo.laneOf[st] = laneSlot{lane: ol, index: len(ol.boundSt)}
		ol.boundSt = append(ol.boundSt, laneBind{st: st, end: end})
	}
}

// unbindLane drops a stream direction's lane bindings on every pipe.
func (s *Session) unbindLane(st *Stream) {
	for _, p := range s.pipes {
		d := p.out
		if d == nil || d.lo == nil {
			continue
		}
		n, ok := d.lo.laneOf[st]
		if !ok {
			continue
		}
		d.lo.removeBinding(n.lane, n.index)
		s.wakePipe(p) // another direction can take its place
	}
}

// forgetLaneBindings drops the bindings of a failed pipe: its lanes carry
// nothing more.
func (d *outDir) forgetLaneBindings() {
	if d.lo == nil {
		return
	}
	d.lo.laneOf = nil
	for _, l := range d.lanes {
		clear(l.boundSt)
		l.boundSt = l.boundSt[:0]
	}
}

func (lo *laneOut) removeBinding(ol *outLane, i int) {
	last := len(ol.boundSt) - 1
	delete(lo.laneOf, ol.boundSt[i].st)
	if i != last {
		lo.laneOf[ol.boundSt[last].st] = laneSlot{lane: ol, index: i}
	}
	ol.boundSt[i] = ol.boundSt[last]
	ol.boundSt[last] = laneBind{}
	ol.boundSt = ol.boundSt[:last]
}

// wantLane asks the driver for a new lane when the rules allow one.
func (s *Session) wantLane(p *Pipe) {
	d := p.out
	lo := d.lo
	if lo == nil || lo.refused || lo.requested || lo.pending != nil {
		return
	}
	if !s.Established() || d.lanes[0].acked == 0 || uint64(len(d.lanes)) >= s.laneLimit() || s.state >= StateClosing {
		return
	}
	lo.requested = true
	s.act(Action{Kind: ActOpenLane, Pipe: p.id})
}

// LaneOpened attaches the stream the driver opened for a requested lane
// and returns its lane number.
// sig wakes the lane's writer.
func (s *Session) LaneOpened(pipe uint64, info CarrierInfo, sig *WriteSignal) (uint64, bool) {
	p := s.pipe(pipe)
	if !s.Established() || p == nil || p.out == nil || s.state >= StateClosing {
		return 0, false
	}
	// An opener may have become available since the carrier was sampled.
	if p.out.lo == nil {
		if !s.feat.LanesOut || p.mp != nil && p.mp.mode == join.Sealed {
			return 0, false
		}
		p.out.offerLanes(true)
	}
	lo := p.out.lo
	lo.requested = false
	if lo.refused {
		return 0, false
	}
	lo.openFailed = false
	if lo.next == 0 {
		lo.next = 1
	}
	l := &outLane{lane: lo.next, info: info, laneFirst: true, sig: sig}
	lo.next++
	lo.pending = l
	lo.confirmTimer.Value = p
	s.laneTimers.Set(&lo.confirmTimer, s.now.Add(s.cfg.JoinTimeout))
	if len(p.out.lanes) == 1 {
		// Until the first extra lane, wire position and send order differ
		// only by the bootstrap bytes sent before PIPE_ACK was negotiated.
		zero, ps := p.out.lanes[0], &p.out.snd
		if outstanding := ps.so - ps.cum; outstanding > 0 {
			zero.segs.push(sendSeg{pos: zero.pos - outstanding, end: zero.pos, so: ps.cum})
		}
	}
	p.out.lanes = append(p.out.lanes, l)
	s.refreshCarrierBound(p)
	s.wakePipe(p)
	return l.lane, true
}

// LaneOpenFailed reports that a requested lane could not be opened now.
func (s *Session) LaneOpenFailed(pipe uint64) {
	if p := s.pipe(pipe); p != nil && p.out != nil && p.out.lo != nil {
		p.out.lo.requested, p.out.lo.openFailed = false, true
		s.finishLaneOpen(p, nil)
	}
}

// writeLaneFirst writes the PIPE_LANE record of a new lane.
func (s *Session) writeLaneFirst(w *recWriter, p *Pipe, ol *outLane) {
	key := s.peer.LaneKey[:]
	n := varint.SizeVarint(wire.TypePipeLane) + 16 + varint.SizeVarint(p.id) + varint.SizeVarint(ol.lane)
	if !w.frame(n, true, func(b []byte) []byte { return wire.AppendPipeLane(b, key, p.id, ol.lane) }) {
		return
	}
	ol.laneFirst = false
	w.end()
	w.closed = true // nothing else until the lane is confirmed
	w.laneOnly = true
}

// finishLaneOpen resolves a pending lane before reconsidering placement.
func (s *Session) finishLaneOpen(p *Pipe, ol *outLane) {
	lo := p.out.lo
	if ol != nil && lo.pending == ol {
		lo.pending = nil
		s.laneTimers.Cancel(&lo.confirmTimer)
	}
	s.wakeAllWriters()
}

// laneRefused handles a lane that ended before it was confirmed.
func (s *Session) laneRefused(p *Pipe, ol *outLane) {
	if ol.refused {
		return
	}
	ol.refused, ol.shut, p.out.lo.refused = true, true, true
	s.refreshCarrierBound(p)
	s.finishLaneOpen(p, ol)
	s.act(Action{Kind: ActResetLane, Pipe: p.id, Lane: ol.lane})
	s.checkLingerDone()
}

// lanesAcked runs after an acknowledgement advance on a lane.
func (s *Session) lanesAcked(p *Pipe, ol *outLane) {
	// A direction stays bound until its data on the lane is acknowledged.
	for i := 0; i < len(ol.boundSt); {
		if b := ol.boundSt[i]; b.end <= ol.acked {
			p.out.lo.removeBinding(ol, i)
			continue
		}
		i++
	}
	if s.mp != nil && s.mp.clock.relief.acked == ol {
		s.reliefAcked(ol)
	}
	if s.closeFr.waitLanes {
		if s.lanesCovered() {
			s.endLaneWait()
		} else if !p.out.failed && (s.feat.Multipath || ol.lane != 0) {
			s.advanceCloseWait()
		}
	}
	if ol.acked > 0 && !ol.inSendOrder() {
		ol.confirmed = true
		s.finishLaneOpen(p, ol)
	} else {
		s.wakeAllWriters()
	}
}

// lanesCovered reports whether the records CONNECTION_CLOSE must not
// overtake are acknowledged (up to the last ack-eliciting one: a record of
// PIPE_ACK or PADDING alone is never acknowledged): those on lanes other
// than 0 or, in a
// multipath session, whose peer closes on the first copy it reads, those
// on every lane of every pipe that has not failed, and what a failed or
// suspect pipe's loss queued to go again (it is covered once a live pipe's
// PIPE_ACK covers its new copy). Without a live outbound pipe nothing more
// can be covered, nor once every inbound lane has ended: a PIPE_ACK could
// only arrive on one.
func (s *Session) lanesCovered() bool {
	if s.inboundEnded() {
		return true
	}
	live := false
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed {
			continue
		}
		live = true
		lanes := p.out.lanes[1:]
		if s.feat.Multipath {
			if s.repeatedElsewhere(p) {
				continue
			}
			lanes = p.out.lanes
		}
		for _, l := range lanes {
			if !l.refused && l.acked < l.elicitPos {
				return false
			}
		}
	}
	return !live || !s.feat.Multipath || !s.resendPending()
}

// repeatedElsewhere reports that CONNECTION_CLOSE need not wait for p: ACKs on
// other pipes cover the stream data it carries. A late ACK for an earlier
// record can restore a suspect pipe that carries such data. While p is suspect
// beside a pipe that takes its repeats, records without stream data are not
// waited for either.
func (s *Session) repeatedElsewhere(p *Pipe) bool {
	replaced := p.mp != nil && p.mp.out == OutSuspect &&
		slices.ContainsFunc(s.pipes, func(q *Pipe) bool { return q != p && maySend(q, false) })
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			d := &l.log.at(i).d
			if d.kind != dStream && d.kind != dReset {
				continue
			}
			replaced = true
			st := s.sendOf(d)
			if st == nil || st.sendDone() {
				continue
			}
			m := st.snd.mps
			if m == nil || d.kind == dReset || d.fin && !m.finAcked || !m.acked.contains(d.off, d.off+d.n) {
				return false
			}
		}
	}
	return replaced
}

// The existing stall timer will queue the missing data on suspicion.
// Only pause inactivity while another pipe can carry that repair.
func (s *Session) closeRecoveryPending() bool {
	if !s.feat.Multipath || s.mp == nil || s.inboundEnded() {
		return false
	}
	for _, p := range s.pipes {
		if p.mp == nil || !unackedStream(p) || s.pathDeadlineAt(p, pathStall) == Never {
			continue
		}
		for _, other := range s.pipes {
			if other != p && maySend(other, false) {
				return true
			}
		}
	}
	return false
}

// inboundEnded reports whether every inbound pipe has ended (also when
// there is none).
func (s *Session) inboundEnded() bool {
	for _, p := range s.pipes {
		if p.in != nil && !p.in.ended {
			return false
		}
	}
	return true
}

// resendPending reports information a pipe's loss queued to go again and
// not yet sent: stream data or a FIN to re-send, or a queued stream
// control frame (RESET_STREAM, STOP_SENDING, ...).
func (s *Session) resendPending() bool {
	if s.ctlHead != nil {
		return true
	}
	for _, st := range s.streams {
		if m := st.snd.mps; st.hasS && m != nil && (m.resend.len() > 0 || m.finResend) {
			if _, ok := s.planResend(st); ok { // drops what is no longer to send
				return true
			}
		}
	}
	return false
}

// ---- inbound lanes ----

// expireLanes refuses lanes not confirmed within the join timeout.
func (s *Session) expireLanes(now Time) {
	for d := s.laneTimers.PopDue(now); d != nil; d = s.laneTimers.PopDue(now) {
		p := d.Value
		if p.out != nil && p.out.lo != nil && p.out.lo.pending != nil {
			s.laneRefused(p, p.out.lo.pending)
		}
	}
}

// LaneKey returns the session's own Lane Key (what PIPE_LANE toward it
// carries), and whether lanes are available toward it.
func (s *Session) LaneKey() ([16]byte, bool) {
	return s.cfg.Local.LaneKey, s.cfg.Local.Has&wire.HasLanes != 0
}

// LaneKeyMatches compares a key in constant time.
func (s *Session) LaneKeyMatches(key []byte) bool {
	k := s.cfg.Local.LaneKey
	return len(key) == 16 && subtle.ConstantTimeCompare(k[:], key) == 1
}

// SetCarrierConn records the carrier connection of a pipe's lane 0.
func (s *Session) SetCarrierConn(pipe uint64, conn any) {
	if p := s.pipe(pipe); p != nil {
		if p.conn != nil && p.conn != conn {
			s.pathChanged(p)
			p.path().kernel = kernelMinimum{} // of the former carrier
			s.unbindDatagramChannel(p)
			s.paceReleased()
		}
		p.conn = conn
	}
}

// AcceptLane attaches an inbound lane whose first record starts with a
// PIPE_LANE naming (pipe, lane) and carrying this session's key. It returns
// false when the stream must be aborted without any effect (a lane that names no
// usable pipe of this session); protocol violations close the session.
func (s *Session) AcceptLane(conn any, pipe, lane uint64, info CarrierInfo) bool {
	if s.state >= StateClosing || !s.Established() {
		return false
	}
	p := s.pipe(pipe)
	if p == nil || p.in == nil || p.in.ended || p.conn == nil || p.conn != conn {
		return false
	}
	if p.mp != nil && p.mp.mode == join.Sealed {
		return false // a lane would carry raw records past the protection
	}
	if !s.feat.LanesIn {
		s.failLocal(&wire.Error{Code: wire.FrameEncodingError, FrameType: wire.TypePipeLane,
			Reason: "PIPE_LANE without lanes in use"})
		return false
	}
	if lane == 0 || lane >= s.cfg.Local.MaxLanes || p.in.lane(lane) != nil {
		s.failLocal(wire.NewError(wire.ProtocolViolation, "invalid lane", "pipe", pipe, "value", lane))
		return false
	}
	p.in.lanes = append(p.in.lanes, &inLane{lane: lane, info: info.inbound(), expectLane: true})
	return true
}

// precedes compares data lanes in cyclic order after the last batch.
func (lo *laneOut) precedes(x, y *outLane) bool {
	if x.lane == 0 {
		return true
	}
	if (x.lane > lo.lastData) != (y.lane > lo.lastData) {
		return x.lane > lo.lastData
	}
	return x.lane < y.lane
}

func (ol *outLane) readyForTurn() bool {
	return !ol.stalled() && !ol.shut && !ol.closeSent && ol.frozen == nil
}

// turnLane returns the lane whose turn it is to send p's data: ol itself, or
// a ready predecessor that it finds in one pass over scheduled work.
// Unbound data directions all have the same placement before this batch.
func (s *Session) turnLane(p *Pipe, ol *outLane, d *decision) *outLane {
	out := p.out
	if ol.lane == 0 || out.isCopy(ol) {
		return ol
	}
	lo, zero := out.lo, out.lanes[0]
	if a := p.mp; a != nil {
		if a.copyQ.first != nil && zero.readyForTurn() {
			return zero
		}
		if c := lo.copies.lane; c != nil && c.readyForTurn() {
			return c
		}
	}
	if d != nil {
		d.probe = true
		defer func() { d.probe = false }()
	}
	var unbound *outLane
	var placed bool
	first := ol
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		l := out.boundLane(st)
		if l == nil {
			if s.onLane0(st) {
				l = zero
			} else {
				if !placed {
					placed = true
					if writes, candidate, _ := s.lanePlace(p, nil, st); writes {
						unbound = candidate
					}
				}
				l = unbound
			}
		} else if l == zero && !s.onLane0(st) {
			continue // Held until lane zero acknowledges the direction.
		}
		if l == nil || !lo.precedes(l, first) || !l.readyForTurn() || !s.canSendOn(st, d) || d != nil && !s.onPipe(d, st) {
			continue
		}
		first = l
		if first == zero {
			break
		}
	}
	return first
}

// Copies do not use up the turn of the lane that carries them.
func (s *Session) tookTurn(p *Pipe, ol *outLane, newData bool) {
	if ol.lane != 0 && newData {
		p.out.lo.lastData = ol.lane
	}
	if s.sched.mask != 0 {
		for _, l := range p.out.lanes[1:] {
			if l != ol && p.out.dataLane(l) && l.readyForTurn() {
				s.wakeLaneWriter(p, l)
			}
		}
	}
}

// copyLaneOf returns p's copy lane: the
// lowest-numbered confirmed lane above 0 with no bound stream direction,
// kept while it serves; when there is none a lane is requested and nil
// returned.
func (s *Session) copyLaneOf(p *Pipe) *outLane {
	lo := p.out.lo
	if lo == nil || s.laneLimit() <= 1 {
		return nil
	}
	if c := lo.copies.lane; c != nil && !c.refused && !c.shut && slices.Contains(p.out.lanes, c) {
		return c
	}
	lo.copies.lane = nil
	for _, x := range p.out.lanes[1:] {
		if x.confirmed && !x.refused && !x.shut && p.out.boundCount(x) == 0 {
			lo.copies.lane = x
			return x
		}
	}
	s.wantLane(p)
	return nil
}
