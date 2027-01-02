package core

import (
	"math"
	"time"
)

// laneGate is the wait of a lane's data for the shaping gate of its pipe. The
// added delay is limited for each lane: only the time in which the lane could
// write but for shaping counts, until it has sent data that it held.
type laneGate struct {
	spent recordWait
	// since and until bound the wait being counted, until being when the gate
	// lets this lane write.
	since, until Time
	counting     bool
	waits        bool // the lane's last look found data that the gate holds
}

// lanes returns the lanes that shaping can hold.
func (ps *pipeShape) lanes() []*outLane {
	if ps.p.out == nil {
		return nil
	}
	return ps.p.out.lanes
}

// priorWait is the delay that shaping has added to the lane's data at now.
// A record that no lane writes has none.
func (ol *outLane) priorWait(ps *pipeShape, now Time) Duration {
	if ol == nil {
		return 0
	}
	h := ol.gate.spent
	for _, w := range ps.running(ol, now) {
		h.add(w.start, w.end)
	}
	return h.total - max(h.end.Sub(max(now, h.start)), 0)
}

type waitInterval struct{ start, end Time }

// running returns the waits of lane l that are being counted, as of now: for
// the gate and for the delay of a record. The earlier start comes first, as
// recordWait needs it. One that does not count is empty.
func (ps *pipeShape) running(l *outLane, now Time) (w [2]waitInterval) {
	if l.gate.counting {
		w[0] = waitInterval{l.gate.since, min(now, l.gate.until)}
	}
	if ps.delayCounting && ps.delayLane == l {
		w[1] = waitInterval{ps.delayStart, min(now, ps.recordDelayEnd())}
	}
	if w[1].start < w[0].start {
		w[0], w[1] = w[1], w[0]
	}
	return w
}

// gateOpens is when the gate opens for every lane; not after now: it is open.
func (ps *pipeShape) gateOpens(now Time) Time {
	at, b := ps.hold, &ps.bucket
	b.fill(usOf(now))
	if b.rate > 0 && b.held() {
		release := Never
		if us, ok := b.release(); ok && us <= math.MaxInt64/1000 {
			release = Time(us * 1000)
		}
		at = max(at, release)
	}
	return at
}

// laneOpens is when the gate lets lane l write: when it opens, or when the
// delay that shaping may add to the lane is used up.
func (ps *pipeShape) laneOpens(l *outLane, now Time) Time {
	return min(ps.gateOpens(now), now.Add(max(ps.s.delayLimit()-l.priorWait(ps, now), 0)))
}

// opens is when the gate lets a first lane write.
func (ps *pipeShape) opens(now Time) Time {
	at := ps.gateOpens(now)
	if at > now {
		for _, l := range ps.lanes() {
			at = min(at, ps.laneOpens(l, now))
		}
	}
	return at
}

// shapeHeld reports whether the gate holds the data of lane l of p; of every
// lane without l.
func (s *Session) shapeHeld(p *Pipe, l *outLane) bool {
	ps := p.sh
	if ps == nil || ps.sh == nil {
		return false
	}
	if l != nil {
		return ps.laneOpens(l, s.now) > s.now
	}
	return ps.opens(s.now) > s.now
}

// beginStall starts or joins a stall of the pipe. Lanes that wait together
// stall it once.
func (ps *pipeShape) beginStall() {
	if ps.delayCounting {
		return
	}
	for _, l := range ps.lanes() {
		if l.gate.counting {
			return
		}
	}
	ps.stalledTo = max(ps.stalledTo, ps.s.now)
}

// accountWaits adds what lane l has waited for shaping until now. What is
// being counted goes on from there.
func (ps *pipeShape) accountWaits(l *outLane) {
	now := ps.s.now
	for _, w := range ps.running(l, now) {
		l.gate.spent.add(w.start, w.end)
		ps.s.shp.noteDelay(time.Duration(l.gate.spent.total))
		if w.end > ps.stalledTo {
			ps.s.shp.addStall(time.Duration(w.end.Sub(ps.stalledTo)))
			ps.stalledTo = w.end
		}
	}
	if l.gate.counting {
		l.gate.since = now
	}
	if ps.delayCounting && ps.delayLane == l {
		ps.delayStart = now
	}
}

// waitLane counts the wait of lane l from now on if the gate holds its data.
func (ps *pipeShape) waitLane(l *outLane) {
	now := ps.s.now
	if l.gate.until < now {
		ps.settleLane(l) // what passed since then was not the gate's
	}
	at := ps.laneOpens(l, now)
	if at <= now || l.stalled() || ps.s.limHeld(ps.p) {
		ps.settleLane(l)
		return
	}
	if !l.gate.counting {
		ps.beginStall()
		l.gate.since, l.gate.counting = now, true
	}
	l.gate.until = at
}

// settleLane ends the wait being counted for lane l.
func (ps *pipeShape) settleLane(l *outLane) {
	if l.gate.counting {
		ps.accountWaits(l)
		l.gate.counting = false
	}
}

// settleGate ends the waits being counted; the gate changes.
func (ps *pipeShape) settleGate() {
	for _, l := range ps.lanes() {
		ps.settleLane(l)
	}
}

// clearGate forgets what the lanes have waited.
func (ps *pipeShape) clearGate() {
	for _, l := range ps.lanes() {
		l.gate = laneGate{}
	}
}

// laneBlocked stops counting shaping delay for a lane whose carrier holds it
// back. The gate's timer stays: it is what wakes the writers of held data.
func (ps *pipeShape) laneBlocked(l *outLane) {
	ps.pauseRecordWait(l)
	ps.settleLane(l)
}

// laneReady goes on counting the delay that laneBlocked stopped.
func (ps *pipeShape) laneReady(l *outLane) {
	ps.resumeRecordWait(l)
	if ps.sh != nil && l.gate.waits && ps.hasGateWork() {
		ps.waitLane(l)
		ps.armGateDeadline()
	} else if ps.delayed(ps.s.now) && ps.s.writeWorkOn(ps.p, l) {
		ps.s.wakeLaneWriter(ps.p, l) // the delay began while the carrier held it
	}
}

// waiting reports whether lane l has data that only the gate keeps back.
func (ps *pipeShape) waiting(l *outLane) bool {
	return l.gate.counting || l.gate.waits && !l.stalled() && !ps.s.limHeld(ps.p)
}

// uncounted reports whether the gate is closed for lane l and its wait, if it
// has data, does not count yet.
func (ps *pipeShape) uncounted(l *outLane) bool {
	return !l.gate.counting && !l.stalled() && ps.gateOpens(ps.s.now) > ps.s.now
}

// armGateDeadline sets the timer of the gate to the first lane that it lets
// write, at once for one that is already due: nothing else wakes that lane.
func (ps *pipeShape) armGateDeadline() {
	now := ps.s.now
	at := ps.gateOpens(now)
	if at <= now {
		at = Never
	}
	for _, l := range ps.lanes() {
		if l.gate.counting {
			at = min(at, max(l.gate.until, now))
		} else if ps.waiting(l) {
			at = min(at, max(ps.laneOpens(l, now), now))
		}
	}
	ps.armDeadline(shapeGateUntil, at)
}

// refreshGateDeadline follows a change of the gate or of the limits.
func (ps *pipeShape) refreshGateDeadline() {
	arm := ps.deadlines[shapeGateUntil].index != 0
	for _, l := range ps.lanes() {
		if ps.waiting(l) {
			ps.waitLane(l)
			arm = true
		}
	}
	if arm {
		ps.armGateDeadline()
	}
}

// gateDue wakes the lanes that the gate lets write now.
func (ps *pipeShape) gateDue() {
	s := ps.s
	open := ps.gateOpens(s.now) <= s.now
	for _, l := range ps.lanes() {
		if !ps.waiting(l) {
			continue
		}
		if ps.waitLane(l); l.gate.counting {
			continue
		}
		l.gate.waits = false // it looks again
		if !open && s.writeWorkOn(ps.p, l) {
			s.wakeLaneWriter(ps.p, l)
		}
	}
	if open {
		s.wakePipe(ps.p)
	}
	ps.armGateDeadline()
}

func (ps *pipeShape) hasGateWork() bool {
	if ps.s.sched.mask != 0 {
		return true
	}
	a := ps.p.mp
	return a != nil && (a.copyQ.first != nil || ps.p.out != nil && ps.p.out.lo != nil && ps.p.out.lo.copies.first != nil)
}

// followGate has w take the gate in force. One set in the middle of the batch
// takes effect for the data written from then on.
func (w *recWriter) followGate() {
	if ps := w.gate; !w.gateOn || w.gateGen != ps.gateGen {
		w.gateOn, w.gateGen, w.gateBase = true, ps.gateGen, w.dataSpent
		w.gateShut = ps.s.shapeHeld(ps.p, w.b.owner)
	}
}

// gateRoom returns the stream data that the gate lets w's lane write in the
// rest of the batch (-1: no limit). It is asked for data that the lane has.
func (w *recWriter) gateRoom() int64 {
	ps := w.gate
	if ps == nil || ps.sh == nil {
		return -1
	}
	w.followGate()
	if w.gateShut {
		w.gateWaiting = true
		return 0
	}
	now := ps.s.now
	if ps.gateOpens(now) > now && ps.laneOpens(w.b.owner, now) <= now {
		if ps.delayed(now) {
			ps.yieldRecordDelay()
		}
		return -1
	}
	if ps.bucket.rate == 0 {
		return -1
	}
	r := ps.bucket.tokens - int64(w.dataSpent-w.gateBase)
	if r <= 0 {
		w.gateWaiting = true
		return 0
	}
	return r
}

// passesTurn reports whether data that other lanes of the pipe hold can go
// now: neither the limiter nor the gate is closed for the pipe.
func (w *recWriter) passesTurn() bool {
	ps := w.gate
	if w.dataRoom == 0 || ps == nil || ps.sh == nil {
		return w.dataRoom != 0
	}
	spent := int64(0)
	if w.gateOn && w.gateGen == ps.gateGen {
		spent = int64(w.dataSpent - w.gateBase)
	}
	return ps.gateOpens(ps.s.now) <= ps.s.now && (ps.bucket.rate == 0 || ps.bucket.tokens > spent)
}

// chargeGate takes the batch's stream data written under the current gate
// from its bucket, and counts the wait of the data that stays.
func (w *recWriter) chargeGate() {
	ps := w.gate
	if ps == nil || ps.sh == nil {
		return
	}
	if ps.s.limHeld(ps.p) {
		ps.settleGate() // no lane could write; the limiter wakes them all
	}
	if w.delayed && !w.gateWaiting && ps.uncounted(w.b.owner) && !ps.s.limHeld(ps.p) && ps.s.Established() {
		// The batch ended at a record's delay, before its data met the gate.
		w.gateWaiting = ps.s.laneHasData(ps.p, w.b.owner)
	}
	if !w.gateOn && w.dataSpent == 0 && !w.gateWaiting {
		return
	}
	w.followGate()
	if ps.bucket.rate > 0 {
		ps.bucket.take(int64(w.dataSpent - w.gateBase))
	}
	l := w.b.owner
	if w.dataSpent > w.gateBase {
		ps.settleLane(l)
	}
	w.gateBase = w.dataSpent
	if !ps.hasGateWork() {
		return
	}
	if l.gate.waits = w.gateWaiting; w.gateWaiting {
		ps.waitLane(l)
	}
	if w.gateWaiting || ps.bucket.rate > 0 && ps.bucket.held() {
		ps.armGateDeadline()
	}
}
