package core

import "github.com/zmuxio/zmux-go/internal/wire"

// Redundant urgent data: a chunk of a redundant stream
// direction is taken by either pipe of the pair of its eligible tier and
// copied to the other; the first spread_chunk of new data after an idle
// period of a pipe is copied likewise. Copies wait outside the carrier for
// their pipe's next write opportunity, go ahead of its other stream data,
// and are bounded by the copy bytes outstanding.

const idleCopyMin = Second

// A record stays on its stream until settled. Only the unwritten
// suffix is also linked into a destination FIFO.
type copyRec struct {
	st               *Stream
	prev, next       *copyRec
	queue            *copyQueue
	before, after    *copyRec
	off, end, cursor uint64
	charge           uint64
	fin              bool
}

type copyQueue struct {
	first, last *copyRec
	lane        *outLane // reserved only for same-pipe copies
}

func (s *Session) queueCopy(q *copyQueue, c *copyRec) {
	m := c.st.snd.mpState()
	c.cursor, c.queue = c.off, q
	c.prev = m.lastCopy
	if c.prev != nil {
		c.prev.next = c
	} else {
		m.firstCopy = c
	}
	m.lastCopy = c
	c.before = q.last
	if q.last != nil {
		q.last.after = c
	} else {
		q.first = c
	}
	q.last = c
	s.updateCopy(c)
}

func (c *copyRec) dequeue() {
	q := c.queue
	if q == nil {
		return
	}
	if c.before != nil {
		c.before.after = c.after
	} else {
		q.first = c.after
	}
	if c.after != nil {
		c.after.before = c.before
	} else {
		q.last = c.before
	}
	if q.first == nil {
		q.lane = nil
	}
	c.before, c.after, c.queue = nil, nil, nil
}

// redundant reports whether a stream direction's chunks are sent twice:
// its own setting, else the session's redundancy for urgency 0 to 2.
func (s *Session) redundant(st *Stream) bool {
	if !s.feat.Multipath {
		return false
	}
	if st.redund != 0 {
		return st.redund > 0
	}
	return s.cfg.Redundancy && st.urgency <= 2
}

// idleCopied reports whether the first chunk after an idle period is
// copied for a stream direction.
func (s *Session) idleCopied(st *Stream) bool {
	if st.redund != 0 {
		return st.redund > 0
	}
	return s.cfg.Redundancy
}

// pipeIdle: nothing ack-eliciting unacknowledged and no acknowledgement
// progress for max(1 s, T_suspect).
func (s *Session) pipeIdle(p *Pipe) bool {
	a := p.mp
	quiet := s.now.Sub(a.lastAdvance)
	return !a.unacked && quiet >= idleCopyMin && quiet >= s.tSuspect(p)
}

// copyBound is max(spread_chunk, retransmit budget / 64).
func (s *Session) copyBound() uint64 {
	return max64(uint64(s.cfg.SpreadChunk), s.retransmitTarget()/64)
}

// copyLeft counts unacknowledged bytes, including bytes already written.
func (c *copyRec) copyLeft(lo, hi uint64) uint64 {
	lo, hi = max(lo, c.off), min(hi, c.end)
	if hi <= lo {
		return 0
	}
	return hi - lo - c.st.snd.mps.acked.covered(lo, hi)
}

func (c *copyRec) pending() bool {
	return c.fin || c.cursor < c.end && c.st.snd.mps.acked.firstGap(c.cursor, c.end).lo < c.end
}

// A FIN without remaining payload occupies one unit until acknowledged.
func (s *Session) updateCopy(c *copyRec) {
	sp := &c.st.snd
	m := sp.mps
	if sp.reset {
		c.end = min(c.end, sp.resetRel)
	}
	c.fin = c.fin && !sp.reset && !m.finAcked
	left := c.copyLeft(c.off, c.end)
	if c.fin && left == 0 {
		left = 1
	}
	if c.st.discarded {
		left = 0
	}
	s.mp.copyBytes = s.mp.copyBytes - c.charge + left
	if left < c.charge {
		s.wakePrefix()
	}
	c.charge = left
	if left == 0 || c.queue != nil && !c.pending() {
		c.dequeue()
	}
	if left != 0 {
		return
	}
	if c.prev != nil {
		c.prev.next = c.next
	} else {
		m.firstCopy = c.next
	}
	if c.next != nil {
		c.next.prev = c.prev
	} else {
		m.lastCopy = c.prev
	}
}

// Chunks are linked in stream order. An ACK touches no other stream.
func (s *Session) refreshCopies(m *mpSend, lo, hi uint64, fin bool) {
	for c := m.firstCopy; c != nil; c = c.next {
		if c.off >= hi && !fin {
			break
		}
		if c.end > lo || fin && c.fin {
			s.updateCopy(c)
		}
	}
}

func (s *Session) replicated(st *Stream, lo, hi uint64) bool {
	if m := st.snd.mps; m != nil {
		for c := m.firstCopy; c != nil && c.off < hi; c = c.next {
			if c.copyLeft(lo, hi) != 0 {
				return true
			}
		}
	}
	return false
}

// copyQueued reports whether q still has to write a copy of bytes in
// [lo, hi). What was written counts where it went (mpSend.copies).
func (m *mpSend) copyQueued(q *Pipe, lo, hi uint64) bool {
	for c := m.firstCopy; c != nil && c.off < hi; c = c.next {
		if c.queue == &q.mp.copyQ && c.end > lo && c.pending() {
			return true
		}
	}
	return false
}

func (s *Session) copiesOutstanding() uint64 {
	if s.mp.prefixScheduler != nil {
		return s.mp.copyBytes + s.mp.prefixBytes
	}
	return s.mp.copyBytes
}

// copyChunk queues a copy after new data [off, off+n) of st went on the
// decision's pipe: of all of it for a redundant direction, of its part
// within the first spread_chunk after an idle period otherwise.
func (s *Session) copyChunk(d *decision, w *recWriter, st *Stream, off, n uint64, fin bool) {
	p := d.p
	a := p.mp
	if !w.newData {
		w.newData = true
		if s.pipeIdle(p) {
			a.idleArm = uint64(s.cfg.SpreadChunk)
		}
	}
	idle := min64(a.idleArm, n)
	a.idleArm -= idle
	end := off + n
	urgent := s.redundant(st)
	switch {
	case urgent:
	case idle > 0 && s.idleCopied(st):
		end = off + idle
		fin = fin && idle == n
	default:
		return
	}
	g := d.g
	if s.cfg.ReplicaPercent == 0 || d.tier < 0 || d.tier > g.last {
		return
	}
	if off == 0 && end < st.snd.preLen {
		return
	}
	var target *Pipe
	if s.policyOf(st) != PolicySessionAffinity {
		target = s.fastestIn(g, d.tier, end-off, p)
	}
	if target == nil && (!urgent || p.out.lo == nil || d.lane != nil && d.lane.lane != 0) {
		return
	}
	size := end - off
	if size == 0 && fin {
		size = 1
	}
	if size == 0 || s.copiesOutstanding()+size > max(uint64(s.cfg.SpreadChunk), d.budget/64) {
		return
	}
	record := func() *copyRec { return &copyRec{st: st, off: off, end: end, fin: fin} }
	if target == nil {
		if s.copyLaneOf(p) != nil {
			s.queueCopy(&p.out.lo.copies, record())
			s.wakePipe(p)
		}
		return
	}
	s.queueCopy(&target.mp.copyQ, record())
	s.wakePipe(target)
	if urgent || s.routeService(p).rate > 0 || s.policyOf(st) == PolicySessionAffinity {
		return
	}
	// Nothing tells the pipes apart yet. The same data on each of them
	// does within a round trip, and the fastest one leaves no hole.
	for _, r := range g.tierPipes(d.tier) {
		if r != p && r != target && s.routeService(r).rate == 0 && !r.mp.unacked {
			s.queueCopy(&r.mp.copyQ, record())
			s.wakePipe(r)
		}
	}
}

// cancelCopy drops only the part still waiting for its writer.
func (s *Session) cancelCopy(c *copyRec) {
	c.dequeue()
	c.end, c.fin = min(c.end, c.cursor), false
	s.updateCopy(c)
}

func (s *Session) writeCopies(d *decision, w *recWriter, q *copyQueue) {
	p := d.p
	if q.first == nil {
		return
	}
	if d.g == nil || !d.g.admits(s, p) {
		s.dropCopies(p)
		return
	}
	for q.first != nil && !w.dataHeld() {
		c := q.first
		st := c.st
		sp := &st.snd
		gap := sp.mps.acked.firstGap(max(c.cursor, sp.q.base), c.end)
		start, end := gap.lo, gap.hi
		fin := c.fin && end == c.end
		n, done, ok := s.writeCopy(p, w, st, start, end-start, fin, false)
		if !ok {
			return
		}
		if n == 0 && !done {
			s.cancelCopy(c)
			continue
		}
		fin = done
		c.cursor = start + n
		if fin || !c.pending() {
			c.dequeue()
		}
	}
}

// writeCopy reserves the ACK slot and pins the existing send buffer.
// A zero-length non-FIN success discards a copy that cannot be sent.
func (s *Session) writeCopy(p *Pipe, w *recWriter, st *Stream, start, n uint64, fin, trial bool) (uint64, bool, bool) {
	sp := &st.snd
	if s.paceShort(w, n) {
		return 0, false, false
	}
	room := w.dataFit(w.room() - wire.StreamHeaderLen(st.id, start, int(n), true))
	if room < 0 || room == 0 && n != 0 || start == 0 && uint64(room) < sp.preLen {
		return 0, false, false
	}
	if n > uint64(room) {
		n = uint64(room)
		fin = false
	}
	var data []byte
	var blk pin
	if n > 0 {
		data, blk = sp.q.peek(start, int(n))
		if uint64(len(data)) < n {
			fin = false // a buffer segment ends first: the FIN goes with the rest
		}
		n = uint64(len(data))
	}
	if n == 0 && !fin || start == 0 && n < sp.preLen {
		return 0, false, true
	}
	charged := streamApplicationBytes(st, start, n)
	if charged > s.replicaRoom() || s.cfg.ReplicaPercent == 0 {
		return 0, false, true
	}
	slot, ackOK := st.planAck(w, start, n)
	if !ackOK {
		return 0, false, false
	}
	if !w.stream(st.id, start, data, blk, fin, -1) {
		return 0, false, false
	}
	s.replicaBytes(charged, true)
	if !trial {
		sp.mps.noteCopy(p, start, n)
	}
	sp.q.markHandoffs(w.b, start, start+n)
	if slot {
		sp.mps.pending++
	}
	desc := frameDesc{trial: trial, kind: dStream, id: st.id, off: start, n: n, fin: fin, ackSlot: slot}
	if trial {
		desc.val = s.mp.trial.from
	}
	w.logFrame(desc)
	// Loss may have been queued while this copy waited for its writer.
	s.cancelRepair(&desc)
	w.spendData(n)
	w.copied += n
	st.countFrame(start, n)
	s.pathStats().BytesRedundant += n
	p.mp.redundantBytes += n
	return n, fin, true
}

func (s *Session) dropCopies(p *Pipe) {
	for p.mp.copyQ.first != nil {
		s.cancelCopy(p.mp.copyQ.first)
	}
	if p.out != nil && p.out.lo != nil {
		for p.out.lo.copies.first != nil {
			s.cancelCopy(p.out.lo.copies.first)
		}
	}
}

// unsettle runs when p becomes suspect, fails or starts draining: its
// queued copies are dropped, its idle copy and its revalidation end.
func (s *Session) unsettle(p *Pipe) {
	if p.mp == nil {
		return
	}
	s.resetTrialPipe(p)
	s.dropCopies(p)
	p.mp.idleArm = 0
	s.endRevalidation(p)
}

// New data is independent of the first round of reinjection.
func (s *Session) startReinjectHold(p *Pipe) {
	a := p.mp
	a.held1, a.holdSent = true, 0
	a.holdUntil = s.now.Add(a.rtt.smoothed)
	s.armPathDeadline(p, pathRepairHold)
}

// reinjectRoom is shared by all lanes of a new pipe.
func (s *Session) reinjectRoom(p *Pipe) uint64 {
	a := p.mp
	if !a.held1 || s.now >= a.holdUntil {
		return ^uint64(0)
	}
	chunk := uint64(s.cfg.SpreadChunk)
	return chunk - min(chunk, a.holdSent)
}
