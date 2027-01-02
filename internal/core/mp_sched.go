package core

import (
	"math"
	"slices"
)

// Multipath scheduling policies: which stream data a pipe takes when it
// can write (late binding), within the multipath sender rules.

const (
	ecfBeta = 0.25

	saturationEvery = Second
)

// decision is what every stream's choice at one write opportunity of a
// pipe shares; the gate is rebuilt per chunk only where it can change
// (several tiers).
type decision struct {
	p                *Pipe
	lane             *outLane // the lane being written; nil asks for the pipe as a whole
	g                *gate    // &gb, or nil when no pipe is usable
	budget, pipeRoom uint64
	blockedBy        *Pipe // the preferred open path, when a lower tier is held
	lv               *levelStats
	gb               gate
	tier             int
	multiTier        bool
	levelsValid      bool // valid only for this decision, even if no chunk was sent
	open             bool
	usable           bool
	probe            bool // a diagnostic decision never registers or moves work
}

// newDecision prepares the decision for pipe p now.
func (s *Session) newDecision(d *decision, p *Pipe, ol *outLane) {
	*d = decision{p: p, lane: ol, lv: d.lv, gb: d.gb}
	s.mp.aff.judged = false
	if ol == nil || s.mp.unpaced == p {
		d.open = s.open(p)
	} else {
		d.open = s.laneOpen(p, ol)
	}
	d.g = s.buildGate(&d.gb)
	if d.g == nil {
		return
	}
	d.multiTier = len(d.g.tiers) > 1
	d.usable = d.g.usable(s, p)
	d.tier = d.g.tierOf(p)
}

// resendRoom is zero while the destination cannot take this direction.
func (s *Session) resendRoom(p *Pipe, st *Stream) uint64 {
	if !s.streamOpen(p, st) || s.shp != nil && s.shapeHeld(p, nil) {
		return 0
	}
	return s.reinjectRoom(p)
}

func (s *Session) ackWait(p *Pipe, l *outLane) Duration {
	if !p.mp.unacked || !l.readyForTurn() {
		return 0
	}
	return max(0, s.progressBy(p).Sub(s.now))
}

func (s *Session) waitForAck(d *decision, st *Stream, p *Pipe) {
	if d.probe || p.mp.placementWait || !d.usable || d.tier > d.g.last || !s.streamOpen(d.p, st) {
		return
	}
	p.mp.placementWait = true
	s.armPathDeadline(p, pathPlacement)
}

// An ACK can free a paced pipe. Only defer for a full chunk on a ready lane.
func (s *Session) resendWait(p *Pipe, st *Stream, n uint64) Duration {
	if !s.limHeld(p) || backlogBound(p) || s.reinjectRoom(p) < n ||
		s.shp != nil && s.shapeHeld(p, nil) {
		return 0
	}
	writes, l, _ := s.lanePlace(p, nil, st)
	if !writes {
		return 0
	}
	wait := s.ackWait(p, l)
	if wait == 0 {
		return 0
	}
	// RTT predicts arrival, but a late ACK still has a cost.
	if eta := p.mp.oldestAt.Add(p.mp.currentRTT(s.now)).Sub(s.now); eta > 0 {
		return min(eta, wait)
	}
	// Past the prediction, the midpoint minimizes the worst-case error
	// over the remaining healthy interval. Round up to keep a positive cost.
	return wait - wait/2
}

// Prefer a whole chunk, but let a partially spent pipe use its balance
// when no writer can take the whole chunk.
func (s *Session) resendTarget(d *decision, st *Stream, plan chunkPlan) *Pipe {
	need := uint64(1)
	if plan.off == 0 {
		need = max(need, st.snd.preLen)
	}
	n := max(need, min(plan.n, uint64(s.cfg.SpreadChunk)))
	g := d.g
	if !s.tierReady(d, st, need) {
		return nil
	}
	t := g.tiers[d.tier]
	if t.hi-t.lo == 1 {
		if s.resendRoom(d.p, st) >= need {
			return d.p
		}
		return nil
	}
	var best, waiting *Pipe
	var earliest, deferred float64
	var whole bool
	for i := t.lo; i < t.hi; i++ {
		q := g.pipes[i]
		room := s.resendRoom(q, st)
		if room < need {
			if wait := s.resendWait(q, st, n); wait > 0 {
				s.gateQuality(g)
				eta := g.quality[i].eta(n) + float64(wait)/1e9
				if waiting == nil || eta < deferred {
					waiting, deferred = q, eta
				}
			}
			continue
		}
		full := room >= n
		if whole && !full {
			continue
		}
		s.gateQuality(g)
		eta := g.quality[i].eta(n)
		if best == nil || full != whole || eta < earliest || eta == earliest && q.id < best.id {
			best, earliest, whole = q, eta, full
		}
	}
	if whole && waiting != nil && deferred < earliest {
		if best == d.p || s.resendRoom(d.p, st) >= n {
			s.waitForAck(d, st, waiting)
		}
		return nil
	}
	return best
}

func (s *Session) tierReady(d *decision, st *Stream, need uint64) bool {
	if !d.multiTier {
		return d.usable
	}
	if !d.usable || d.tier < 0 || d.tier > d.g.last {
		return false
	}
	if d.tier > 0 {
		if blocker := s.tierBlocker(d.g, d.tier, st, need); blocker != nil {
			d.blockedBy = blocker
			return false
		}
	}
	return true
}

// renew updates the decision after a chunk: only a multi-tier gate
// depends on the data the chunk took.
func (s *Session) renewDecision(d *decision) {
	d.levelsValid = false
	if d.multiTier {
		s.cascade(d.g, nil, 0)
	}
}

// policyOf is the policy scheduling a stream direction.
func (s *Session) policyOf(st *Stream) Policy {
	if st.pol != 0 {
		return Policy(st.pol - 1)
	}
	return s.cfg.Policy
}

// Policy returns the session's scheduling policy.
func (s *Session) Policy() Policy { return s.cfg.Policy }

// StreamPolicy returns the policy a stream direction set for itself; own is
// false when it follows the session's.
func (s *Session) StreamPolicy(st *Stream) (p Policy, own bool) {
	if st.pol == 0 {
		return 0, false
	}
	return Policy(st.pol - 1), true
}

func (s *Session) freshBehindRepair(st *Stream) bool {
	p := s.planNewChunk(st, nil)
	return p.n != 0 || p.fin || p.open
}

// onPipe reports whether the next chunk of st may go on the decision's pipe.
func (s *Session) onPipe(d *decision, st *Stream) bool {
	if !d.open {
		return false
	}
	p := d.p
	sp := &st.snd
	if d.g == nil {
		// No pipe is usable: only a Hello's first batch, outside this path, goes.
		return false
	}
	if m := sp.mps; m != nil && (m.resend.len() > 0 || m.finResend) {
		// Reinjected information goes on the eligible pipe of the tier
		// with the earliest arrival, within the reinjection hold. Copies
		// made to leave slow pipes go where the direction does.
		bypass := false
		var native chunkPlan
		if m.resend.len() > 0 {
			r := m.resend.first()
			if m.repair.covers(r.lo) {
				target, eligible := s.repairTarget(d, st, min64(r.hi, m.repair.hi)-r.lo)
				switch {
				case target != nil:
					if target != p && waitsOnAck(target) && s.freshBehindRepair(st) {
						s.waitForAck(d, st, target)
					}
					return s.chosen(d, target)
				case eligible:
					var ok bool
					native, ok = s.planNativeResend(st)
					bypass = !ok
					if bypass && !s.freshBehindRepair(st) {
						return false
					}
				default:
					if !d.probe {
						s.retryPrefixTail(st)
					}
				}
			}
		}
		if !bypass && (m.resend.len() > 0 || m.finResend) {
			if !native.resend {
				var ok bool
				native, ok = s.planResend(st)
				if !ok {
					return false
				}
			}
			return s.placed(d, st, s.resendTarget(d, st, native))
		}
	}
	takes := s.tierReady(d, st, 0)
	if policy := s.policyOf(st); takes && policy != PolicyCustom && policy != PolicySessionAffinity && s.redundant(st) {
		l := min64(max64(min(st.unsent(), s.readyBytes(st)), 1), uint64(s.cfg.SpreadChunk))
		a, b := s.earliestTwo(d.g, d.tier, l, nil)
		if b != nil && (a == p || b == p) {
			return true
		}
	}
	switch s.policyOf(st) {
	case PolicyAffinity:
		return d.usable && s.placed(d, st, s.affinityTarget(d, st))
	case PolicyCustom:
		return s.customOK(d, st)
	case PolicySpreadETA:
		if !takes {
			return false
		}
		target := s.spreadETATarget(d, st)
		if target != nil && target != p && waitsOnAck(target) {
			s.waitForAck(d, st, target)
		}
		return s.placed(d, st, target)
	case PolicySpreadRoundRobin, PolicySpreadRateWeighted:
		if !takes {
			return false
		}
		q := s.rrPick(d.g, d.tier, st)
		if q != nil && s.policyOf(st) == PolicySpreadRateWeighted {
			// A weighted turn must fit the same ordered-delivery and
			// credit budgets as any other opportunistic placement.
			q = s.orderedTarget(d, st, q)
			if q != nil && q != p && waitsOnAck(q) {
				s.waitForAck(d, st, q)
			}
		}
		return s.placed(d, st, q)
	case PolicySessionAffinity:
		return takes && s.placed(d, st, s.activeFor(d.g, d.tier, st))
	}
	return false
}

// A rejected pipe needs a lane only if no pipe can take the direction.
// The selected writer requests its own lane during placement.
func (s *Session) placed(d *decision, st *Stream, q *Pipe) bool {
	if !d.probe && q == nil && d.usable && d.tier <= d.g.last && s.laneComing(d.p) {
		if writes, _, want := s.lanePlace(d.p, nil, st); !writes && want {
			s.wantLane(d.p)
		}
	}
	return s.chosen(d, q)
}

// chosen reports whether the policy chose p; when it chose another pipe,
// that pipe's writer is woken to take the chunk.
func (s *Session) chosen(d *decision, q *Pipe) bool {
	if q == d.p {
		return true
	}
	if q != nil && q.out != nil {
		d.p.mp.passed = true
		if !d.probe {
			s.wakeChosen(q)
		}
	}
	return false
}

// passOn has the writers that left data to other pipes look again once p
// takes no more.
func (s *Session) passOn(p *Pipe) {
	for _, q := range s.pipes {
		if q != p && q.mp != nil && q.out != nil && q.mp.passed {
			q.mp.passed = false
			if s.sched.mask != 0 && s.pipeUsable(q, false) && !s.limHeld(q) {
				s.wakeChosen(q)
			}
		}
	}
}

// wakeChosen wakes the writer of q for data that is to go on it, or has it
// look again after the write it is in. A lane that waits for the shaping gate
// is left to the gate's timer.
func (s *Session) wakeChosen(q *Pipe) {
	counting := func(l *outLane) bool { return l.gate.counting }
	ol := q.out.lanes[0]
	if !ol.writing && !slices.ContainsFunc(q.out.lanes, counting) {
		s.wakePipe(q)
		return
	}
	ol.placementWaiting = ol.placementWaiting || ol.writing
	for _, x := range q.out.lanes {
		if !x.stalled() && !counting(x) && s.writeWorkOn(q, x) {
			s.wakeLaneWriter(q, x)
		}
	}
}

// chunkSent runs after new stream data of st, [off, off+n), went on p.
func (s *Session) chunkSent(d *decision, w *recWriter, st *Stream, off, n uint64, fin bool) {
	p := d.p
	s.replicaBytes(streamApplicationBytes(st, off, n), false)
	switch s.policyOf(st) {
	case PolicyAffinity:
		s.bindOnSend(p, st, n)
	case PolicySpreadRoundRobin, PolicySpreadRateWeighted:
		if d.g != nil {
			s.rrSent(d.g, d.tier, p, st, off, n)
		}
	case PolicyCustom:
		s.customUsed(st, n)
	case PolicySessionAffinity, PolicySpreadETA:
		// No per-chunk state.
	}
	if d.g != nil {
		s.copyChunk(d, w, st, off, n, fin)
	}
}

func streamApplicationBytes(st *Stream, off, n uint64) uint64 {
	return n - min(n, st.snd.preLen-min(st.snd.preLen, off))
}

// ---- estimates ----

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// pathEstimate is a value snapshot taken under the session lock. All
// placement and repair costs at a decision use these same quality inputs.
type pathEstimate struct {
	deviation     Duration
	residual      float64 // X_p, after accounting for visible queueing
	delay         float64 // T_p, without visible queueing
	rate, arrival float64 // service in bytes/s and arrival overhead in seconds
	start         float64 // rate that orders pipes none of which is measured
}

// startRate is a first window per round trip.
func startRate(p *Pipe) float64 {
	return initialFlight * 1e9 / float64(max(p.mp.rtt.smoothed, limGranularity))
}

func (e pathEstimate) eta(n uint64) float64 {
	if e.rate == 0 {
		if e.start == 0 {
			return e.arrival
		}
		return e.arrival + float64(n)/e.start
	}
	return e.arrival + float64(n)/e.rate
}

// Each lane discards its descriptors on its own ACK, independently
// of the cumulative point across lanes or delivery of a redundant copy.
func (s *Session) outstandingDataAge(p *Pipe) Duration {
	var oldest Duration
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			e := l.log.at(i)
			if e.end <= l.acked || e.d.kind != dStream || e.d.n == 0 || !p.sampleOK(e.sent) {
				continue
			}
			oldest = max(oldest, s.now.Sub(e.sent))
			break
		}
	}
	return oldest
}

func (s *Session) estimate(p *Pipe, base delayBase, queued float64) pathEstimate {
	a := p.mp
	rate := s.routeService(p).rate
	measured := rate > 0
	m := a.rtt.smoothed
	if a.rtt.has {
		m = a.rtt.min
	}
	age := s.outstandingDataAge(p)
	if s.ack != nil {
		age -= s.ack.peerDelay
	}
	visible, start := 0.0, 0.0
	if measured {
		visible = queued / rate
	} else {
		start = startRate(p)
	}
	excess := float64(max(a.rtt.smoothed, age)-m) / 1e9
	residual := max(0, excess-visible)
	delay := float64(owdFrom(a, base))/1e9 + residual
	e := pathEstimate{residual: residual, deviation: a.rtt.rttvar, rate: rate, delay: delay, arrival: delay + visible, start: start}
	if start > 0 {
		// A carrier can hold back what is not on its way yet.
		e.arrival += max(float64(s.placementFlight(p)), queued) / start
	}
	return e
}

// gateQuality gives each usable pipe one estimate for this gate, shared
// by selection, reordering and repair. Each writer and timer
// owns its gate scratch space.
func (s *Session) gateQuality(g *gate) {
	if len(g.quality) == len(g.pipes) {
		return
	}
	for _, p := range g.pipes {
		g.quality = append(g.quality, s.estimate(p, g.base, s.queued(p)))
	}
}

func (g *gate) pipeQuality(p *Pipe, ti int) pathEstimate {
	t := g.tiers[ti]
	for i := t.lo; i < t.hi; i++ {
		if g.pipes[i] == p {
			return g.quality[i]
		}
	}
	return pathEstimate{}
}

// fastestIn returns the pipe of tier ti with the smallest ETA for l bytes,
// except one pipe.
func (s *Session) fastestIn(g *gate, ti int, l uint64, except *Pipe) *Pipe {
	a, _ := s.earliestTwo(g, ti, l, except)
	return a
}

// earliestTwo returns the two pipes of tier ti with the smallest ETA for l
// bytes, earliest first (ties to the lower ID).
func (s *Session) earliestTwo(g *gate, ti int, l uint64, except *Pipe) (*Pipe, *Pipe) {
	return s.earliestFor(g, ti, l, except, nil)
}

func (s *Session) earliestFor(g *gate, ti int, l uint64, except *Pipe, st *Stream) (*Pipe, *Pipe) {
	if ti < 0 || ti >= len(g.tiers) {
		return nil, nil
	}
	t := g.tiers[ti]
	if t.hi-t.lo == 1 {
		if p := g.pipes[t.lo]; p != except && (st == nil || s.streamOpen(p, st)) {
			return p, nil
		}
		return nil, nil
	}
	var a, b *Pipe
	var ea, eb float64
	s.gateQuality(g)
	for i := t.lo; i < t.hi; i++ {
		q := g.pipes[i]
		if q == except || st != nil && !s.streamOpen(q, st) {
			continue
		}
		e := g.quality[i].eta(l)
		switch {
		case a == nil || e < ea || e == ea && q.id < a.id:
			b, eb = a, ea
			a, ea = q, e
		case b == nil || e < eb || e == eb && q.id < b.id:
			b, eb = q, e
		}
	}
	return a, b
}

// ---- spread-eta ----

// levelStats are the ready amounts of the stream directions by urgency
// level, for ECF's backlog and BLEST's share.
type levelStats struct {
	incr    [8][]uint64 // ready data of its incremental directions, sorted
	prefix  [8][]uint64 // prefix sums of incr
	total   [8]uint64   // ready data of the level
	nonIncr [8]uint64   // ready data of its non-incremental directions
}

func (s *Session) levels(d *decision) *levelStats {
	if d.lv == nil {
		d.lv = &levelStats{}
	}
	lv := d.lv
	if d.levelsValid {
		return lv
	}
	for u := range lv.total {
		lv.total[u], lv.nonIncr[u] = 0, 0
		lv.incr[u] = lv.incr[u][:0]
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		r := s.readyBytes(st)
		if r == 0 {
			continue
		}
		u := st.urgency & 7
		lv.total[u] += r
		if st.incr {
			lv.incr[u] = append(lv.incr[u], r)
		} else {
			lv.nonIncr[u] += r
		}
	}
	for u := range lv.incr {
		x := lv.incr[u]
		slices.Sort(x)
		ps := lv.prefix[u][:0]
		var sum uint64
		for _, v := range x {
			sum += v
			ps = append(ps, sum)
		}
		lv.prefix[u] = ps
	}
	d.levelsValid = true
	return lv
}

// cappedSum is the sum over the level's incremental directions of
// min(ready_j, r).
func (lv *levelStats) cappedSum(u uint8, r uint64) uint64 {
	x, ps := lv.incr[u], lv.prefix[u]
	lo, hi := 0, len(x)
	for lo < hi {
		m := (lo + hi) / 2
		if x[m] <= r {
			lo = m + 1
		} else {
			hi = m
		}
	}
	sum := uint64(0)
	if lo > 0 {
		sum = ps[lo-1]
	}
	return sum + uint64(len(x)-lo)*r
}

// A token hold can become ACK-limited on refill.
func waitsOnAck(p *Pipe) bool {
	l := p.out.snd.lim
	return l != nil && l.held && (p.mp.unacked || l.release == Never)
}

func (s *Session) ackStalled(p *Pipe, st *Stream) bool {
	return waitsOnAck(p) && s.ackWait(p, s.laneFor(p, st)) == 0
}

// spreadETATarget chooses the current pipe if its chunk fits the ordered
// completion and receive-credit budgets.
// Otherwise it returns the fastest pipe for this chunk, which may be smaller
// than the nominal SpreadChunk.
func (s *Session) spreadETATarget(d *decision, st *Stream) *Pipe {
	return s.orderedTarget(d, st, d.p)
}

func (s *Session) orderedTarget(d *decision, st *Stream, p *Pipe) *Pipe {
	g := d.g
	ready := s.readyBytes(st)
	whole := uint64(s.cfg.SpreadChunk)
	chunk := min64(max64(min(st.unsent(), ready), 1), whole)
	f := s.fastestIn(g, d.tier, chunk, nil)
	if f != nil && (s.laneBlockedFor(f, st) || f != p && s.ackStalled(f, st)) {
		f, _ = s.earliestFor(g, d.tier, chunk, nil, st)
	}
	if f == nil || f == p || s.laneBlockedFor(p, st) {
		return f
	}
	qf := g.pipeQuality(f, d.tier)
	qp := g.pipeQuality(p, d.tier)
	etaP := qp.eta(chunk)
	if etaP <= qf.eta(chunk) {
		return p
	}
	// ECF with the backlog f carries before this direction's last ready byte.
	u := st.urgency & 7
	lv := s.levels(d)
	var more uint64
	for v := range u {
		more += lv.total[v]
	}
	room := s.conn.sendMax - min64(s.conn.sendMax, s.conn.sent)
	var backlog uint64
	if u <= 2 {
		backlog = min64(room, more)
	} else {
		level := lv.total[u]
		if st.incr {
			level = lv.nonIncr[u] + lv.cappedSum(u, ready)
		}
		backlog = min64(room, more+level)
		backlog -= min64(backlog, chunk)
	}
	beta := ecfBeta
	if u <= 2 {
		beta = 0
	}
	if w := s.workProbe; w != nil {
		w.etaFast, w.etaSlow = qf.eta(backlog+chunk), etaP
	}
	if etaP > (1+beta)*qf.eta(backlog+chunk) {
		if w := s.workProbe; w != nil {
			w.ecfRejected++
		}
		return f
	}
	// What f sends meanwhile waits at the peer and ties up credit.
	need := qf.rate * (etaP - float64(owdFrom(f.mp, g.base))/1e9)
	if probe := s.workProbe; probe != nil {
		probe.bleNeed, probe.bleRoom = need, room
	}
	n := 1
	if st.incr {
		n = max(1, len(lv.incr[u]))
	}
	sroom := st.snd.maxData - min64(st.snd.maxData, st.snd.sent)
	if need > float64(room) || need/float64(n) > float64(sroom) {
		if probe := s.workProbe; probe != nil {
			probe.blestRejected++
		}
		return f
	}
	return p
}

// ---- weighted round-robin ----

// rrWeights calls f with each candidate of tier ti and its weight.
func (s *Session) rrWeights(g *gate, ti int, st *Stream, byRate bool, f func(p *Pipe, w float64)) {
	allZero := true
	anyRate, weightedRate := false, false
	if byRate {
		s.gateQuality(g)
	}
	for i, q := range g.tierPipes(ti) {
		if byRate && g.quality[g.tiers[ti].lo+i].rate > 0 && s.streamOpen(q, st) {
			anyRate = true
			weightedRate = weightedRate || q.mp.weight > 0
		}
		if q.mp.weight > 0 && s.streamOpen(q, st) {
			allZero = false
		}
	}
	for i, q := range g.tierPipes(ti) {
		if !s.streamOpen(q, st) {
			continue
		}
		w := float64(q.mp.weight)
		if allZero {
			w = 1
		}
		if w == 0 {
			continue
		}
		if byRate && (weightedRate || allZero && anyRate) {
			w *= g.quality[g.tiers[ti].lo+i].rate
		} else if byRate && allZero {
			w = g.quality[g.tiers[ti].lo+i].start
		}
		f(q, w)
	}
}

// rrShares normalizes one snapshot of writable candidates in chunk units.
func (s *Session) rrShares(g *gate, ti int, st *Stream, byRate bool, f func(*Pipe, float64)) {
	var total float64
	s.rrWeights(g, ti, st, byRate, func(p *Pipe, w float64) {
		p.mp.rrWeight = w
		total += w
	})
	for _, p := range g.tierPipes(ti) {
		if w := p.mp.rrWeight; w > 0 {
			p.mp.rrWeight = 0
			f(p, w/total)
		}
	}
}

func (s *Session) rrCurrent(st *Stream, own bool, p *Pipe) float64 {
	if !own {
		return p.mp.rrCur
	}
	if m := st.snd.mps; m != nil {
		for _, e := range m.rr {
			if e.pipe == p.id {
				return e.v
			}
		}
	}
	return 0
}

func (s *Session) rrPick(g *gate, ti int, st *Stream) *Pipe {
	own := st.pol != 0
	byRate := s.policyOf(st) == PolicySpreadRateWeighted
	var best *Pipe
	var bv float64
	s.rrShares(g, ti, st, byRate, func(q *Pipe, w float64) {
		v := s.rrCurrent(st, own, q) + w
		if best == nil || v > bv || v == bv && q.id < best.id {
			best, bv = q, v
		}
	})
	return best
}

// rrFill is the round-robin chunk being filled: its pipe and the bytes so far.
type rrFill struct {
	pipe uint64
	n    uint64
}

// rrFillOf is the round-robin chunk being filled for st.
func (s *Session) rrFillOf(st *Stream) *rrFill {
	if st.pol != 0 {
		return &st.snd.mpState().rrFill
	}
	return &s.mp.rrFill
}

// chunkRoom is the most new data of st one write on the decision's pipe
// takes: a chunk, or under a round-robin policy what is left of the chunk
// the pipe is filling, so that a turn ends at its chunk's end.
func (s *Session) chunkRoom(d *decision, st *Stream) uint64 {
	c := max64(uint64(s.cfg.SpreadChunk), 1)
	if d == nil || d.g == nil {
		return c
	}
	switch s.policyOf(st) {
	case PolicySpreadRoundRobin, PolicySpreadRateWeighted:
		if f := s.rrFillOf(st); f.pipe == d.p.id && f.n < c {
			return c - f.n
		}
	case PolicyCustom:
		if m := st.snd.mps; m != nil && m.pick.left != 0 {
			return min(c, m.pick.left)
		}
	case PolicyAffinity, PolicySessionAffinity, PolicySpreadETA:
		// Every write is a whole decision.
	}
	return c
}

// rrSent accounts n bytes of new data of st, from off, written on p under a
// round-robin policy. A chunk is SpreadChunk bytes, or less when the write
// took all the data ready: a write that a limit cut short (stream or session
// credit, record room) while more data waits does not end the pipe's turn,
// so a pipe whose turns meet a trickle of credit does not give up the turn
// after a few bytes while another fills whole chunks. A write on another
// pipe (the turn's pipe stopped being a candidate) starts a chunk there.
func (s *Session) rrSent(g *gate, ti int, p *Pipe, st *Stream, off, n uint64) {
	if n == 0 {
		return // a FIN alone fills nothing
	}
	chunk := max64(uint64(s.cfg.SpreadChunk), 1)
	f := s.rrFillOf(st)
	b := n
	if f.pipe == p.id {
		b += f.n
	}
	for ; b >= chunk; b -= chunk {
		s.rrCommit(g, ti, p, st)
	}
	if b > 0 && off+n >= st.snd.sendEnd() {
		// The application, not a limit, made the write short.
		s.rrCommit(g, ti, p, st)
		b = 0
	}
	*f = rrFill{p.id, b}
}

// rrCommit bounds carried credit and debt to one chunk across changes
// of weight or membership. Only the winner spends a chunk.
func (s *Session) rrCommit(g *gate, ti int, p *Pipe, st *Stream) {
	own := st.pol != 0
	byRate := s.policyOf(st) == PolicySpreadRateWeighted
	s.rrShares(g, ti, st, byRate, func(q *Pipe, share float64) {
		if q == p {
			share--
		}
		if !own {
			q.mp.rrCur = min(1, max(-1, q.mp.rrCur+share))
			return
		}
		m := st.snd.mpState()
		for i := range m.rr {
			if m.rr[i].pipe == q.id {
				m.rr[i].v = min(1, max(-1, m.rr[i].v+share))
				return
			}
		}
		m.rr = append(m.rr, rrVal{q.id, share})
	})
	if !own {
		if g.rrPruned {
			return
		}
		g.rrPruned = true
		for _, q := range s.pipes {
			if q.mp != nil && !g.admits(s, q) {
				q.mp.rrCur = 0
			}
		}
		return
	}
	// A value of a pipe not eligible (or gone) is dropped: absent is 0, so
	// the list holds only the gate's pipes however many came and went.
	m := st.snd.mpState()
	kept := m.rr[:0]
	for _, e := range m.rr {
		if q := s.pipe(e.pipe); q != nil && q.mp != nil && g.admits(s, q) {
			kept = append(kept, e)
		}
	}
	clear(m.rr[len(kept):])
	m.rr = kept
}

type rrVal struct {
	pipe uint64
	v    float64
}

// ---- affinity ----

// binding is the pipe an affinity stream direction is bound to.
type binding struct {
	pipe uint64
	set  bool
}

// expectedBytes is E of a stream direction: what it holds, and what a
// waiting write still has to give or its writer is predicted to refill.
func (s *Session) expectedBytes(st *Stream) uint64 {
	sp := &st.snd
	var extra uint64
	if m := sp.mps; m != nil && m.demand != nil {
		d := m.demand
		if sp.wwait || s.now.Sub(d.last) <= Millisecond {
			extra = d.prediction
		}
	}
	if sp.wwait {
		extra = max(extra, sp.pending)
	}
	return st.unsent() + extra
}

// affinityLoad is A_p: the expected bytes of the other directions bound to p.
func (s *Session) affinityLoad(p *Pipe, except *Stream) uint64 {
	a := p.mp.judged.load
	if m := except.snd.mps; m != nil && m.bind.set && m.bind.pipe == p.id {
		a -= min64(a, s.expectedBytes(except))
	}
	return a
}

// boundPipe is the pipe st is bound to, nil without one.
func (s *Session) boundPipe(st *Stream) *Pipe {
	if m := st.snd.mps; m != nil && m.bind.set {
		if p := s.pipe(m.bind.pipe); p != nil && p.mp != nil && p.out != nil {
			return p
		}
	}
	return nil
}

// affinityTarget is the pipe an affinity direction sends on now.
func (s *Session) affinityTarget(d *decision, st *Stream) *Pipe {
	if p := s.boundPipe(st); p != nil && d.g.usable(s, p) && !s.laneBlockedFor(p, st) {
		return p
	}
	return s.bindingChoice(d.g, st, nil)
}

// passingTier ignores drain predictions for a tier with unknown capacity.
func (s *Session) passingTier(g *gate, st *Stream) int {
	if len(g.tiers) == 1 {
		return 0
	}
	d := float64(s.cfg.OverflowDelay) / 1e9
	for i := 0; i <= g.last; i++ {
		wait, rate := float64(s.expectedBytes(st)), 0.0
		unknown := false
		for _, q := range g.tierPipes(i) {
			if s.laneBlockedFor(q, st) {
				continue
			}
			j := &q.mp.judged
			unknown = unknown || !j.known
			wait += max(j.queue, j.flight-j.rate*j.base) + float64(s.affinityLoad(q, st))
			rate += j.rate
		}
		if unknown {
			if i == g.last || s.tierBlocker(g, i+1, st, 0) != nil {
				return i
			}
		} else if rate == 0 && i == g.last || rate > 0 && wait <= rate*d {
			return i
		}
	}
	return -1
}

// serviceCost excludes the direction's own outstanding bytes only on its
// current pipe. Old holes and new transmission progress concurrently.
func (s *Session) serviceCost(p *Pipe, st *Stream, v float64, own uint64) float64 {
	j := &p.mp.judged
	wait := max((j.queue-float64(own))/v, (j.flight-float64(own))/v-j.base, j.hold)
	return wait + (float64(s.affinityLoad(p, st))+float64(s.expectedBytes(st)))/v
}

func delayGain(p, q *Pipe) float64 {
	a, b := &p.mp.judged, &q.mp.judged
	d := float64(a.delay) - float64(b.delay)
	if d <= 0 {
		return d / 1e9
	}
	if !a.errorKnown || !b.errorKnown {
		return 0
	}
	e := float64(a.err) + float64(b.err)
	if a.timed && b.timed {
		// Allow 100 ppm relative drift between the two clocks.
		e += float64(max(a.atBase, b.atBase).Sub(min(a.atBase, b.atBase))) / 10000
	}
	return max(0, d-e) / 1e9
}

// moveCost is the time until st has as much on its way on q as it has on p
// within its tier: what it queues there it will queue on q as well, up to a
// round trip, after which q serves it at its full rate.
func (s *Session) moveCost(p, q *Pipe, st *Stream) float64 {
	j := &q.mp.judged
	if j.low <= 0 || betterTier(p, q) || betterTier(q, p) {
		return 0
	}
	return min(float64(st.retained())/j.low, j.base)
}

// breakEven is the rate of p at which serviceCost reaches u.
func (s *Session) breakEven(p *Pipe, st *Stream, own uint64, u float64) float64 {
	j := &p.mp.judged
	if u <= j.hold {
		return math.Inf(1)
	}
	load := float64(s.affinityLoad(p, st)) + float64(s.expectedBytes(st))
	return max((j.queue-float64(own)+load)/u, (j.flight-float64(own)+load)/(u+j.base), load/(u-j.hold))
}

func (s *Session) bindingChoice(g *gate, st *Stream, current *Pipe) *Pipe {
	if !s.mp.aff.judged {
		s.judgePipes(g)
	}
	within := g.pipes
	ti := s.passingTier(g, st)
	if ti >= 0 {
		within = g.tierPipes(ti)
	}
	if current != nil && (!g.usable(s, current) || s.laneBlockedFor(current, st)) {
		current = nil // nothing to defend
	}
	if current != nil {
		// What a pipe of a better tier delivered proves that it has room,
		// whatever the others of its tier have shown.
		for _, q := range g.pipes[:g.tiers[g.tierOf(current)].lo] {
			if low := q.mp.judged.low; g.admits(s, q) && s.streamOpen(q, st) && low > 0 && low >= s.breakEven(q, st, 0, float64(s.cfg.OverflowDelay)/1e9) {
				return q
			}
		}
	}
	if current != nil && ti >= 0 {
		bound := g.tierOf(current)
		// An overflowing tier cannot hold an available lower tier idle
		// when the bound lane cannot take the offered work.
		// An unknown tier cannot prove that it has room. Its age
		// rule governs new assignments, without displacing a binding.
		if ti < bound && !g.tiers[ti].unknown || ti > bound && !s.streamOpen(current, st) {
			current = nil
		}
	}
	open := false
	for _, q := range within {
		open = open || s.streamOpen(q, st) && !s.limHeld(q)
	}
	if current != nil && current.mp.judged.rate == 0 {
		if q := s.overtaker(within, current, st); q != nil {
			return q
		}
	}
	var best *Pipe
	var stay, score float64
	if current != nil {
		best = current
		stay = s.serviceCost(current, st, current.mp.judged.high, st.retained())
	}
	for _, q := range within {
		if s.laneBlockedFor(q, st) {
			continue
		}
		j := &q.mp.judged
		if current == nil && open && j.rate == 0 && (s.limHeld(q) || !s.streamOpen(q, st)) {
			// Nothing tells when it will take more.
			continue
		}
		var gain float64
		if current != nil {
			if q == current || j.low <= 0 {
				continue
			}
			cost := s.serviceCost(q, st, j.low, 0) + s.moveCost(current, q, st) - delayGain(current, q)
			gain = stay - cost
			if gain <= 0 {
				if cost > 0 {
					// Silence alone can prove the gain later.
					s.judgeExpiry(s.overdueAt(current, s.breakEven(current, st, st.retained(), cost)))
				}
				continue
			}
		} else {
			v := j.rate
			if v == 0 {
				v = startRate(q)
			}
			gain = -float64(j.delay)/1e9 - s.serviceCost(q, st, v, 0)
		}
		if best == nil || gain > score || gain == score && q.id < best.id {
			best, score = q, gain
		}
	}
	return best
}

// overtaker returns the pipe that proved the most among those with copies
// of st once one delivered first data that p, with no service known, still has
// outstanding. The copies were sent no earlier, so this needs no
// allowance for the error of a clock. It does not say by how much the
// pipe is faster, so it must not have more to carry than p.
func (s *Session) overtaker(pipes []*Pipe, p *Pipe, st *Stream) *Pipe {
	m := st.snd.mps
	if m == nil || len(m.copies) == 0 || !s.deliveredElsewhere(p, st) {
		return nil
	}
	var best *Pipe
	low, load := p.mp.judged.low, s.affinityLoad(p, st)
	for _, q := range pipes {
		if v := q.mp.judged.low; q != p && s.affinityLoad(q, st) <= load && (v > low || best != nil && v == low && q.id < best.id) && m.copiedOn(q) && !s.laneBlockedFor(q, st) {
			best, low = q, v
		}
	}
	return best
}

// deliveredElsewhere reports data of the first chunk of st that p has
// outstanding and the peer has acknowledged.
func (s *Session) deliveredElsewhere(p *Pipe, st *Stream) bool {
	for _, l := range p.out.lanes {
		for i := range l.log.n {
			d := &l.log.at(i).d
			if d.kind == dStream && d.id == st.id && d.n != 0 && !d.trial && d.off < uint64(s.cfg.SpreadChunk) &&
				(d.off+d.n <= st.snd.q.base || st.snd.mps.acked.contains(d.off, d.off+d.n)) {
				return true
			}
		}
	}
	return false
}

// Bytes delivered beyond a hole no longer queue ahead of new data.
func (s *Session) placementFlight(p *Pipe) uint64 {
	ps := &p.out.snd
	return ps.so - min64(ps.so, ps.cum) - s.heldBytes(p)
}

// bindOnSend records that an affinity direction sent n bytes of new data on p.
func (s *Session) bindOnSend(p *Pipe, st *Stream, n uint64) {
	if s.boundPipe(st) != p {
		s.bind(st, p)
	}
	p.mp.judged.load -= min64(p.mp.judged.load, n)
}

// bind binds st to p, and counts there what it has to send.
func (s *Session) bind(st *Stream, p *Pipe) {
	e := s.expectedBytes(st)
	if old := s.boundPipe(st); old != nil {
		old.mp.judged.load -= min64(old.mp.judged.load, e)
	}
	p.mp.judged.load += e
	st.snd.mpState().bind = binding{pipe: p.id, set: true}
	s.rebindCredit(st)
}

// affinityState is the re-evaluation state of affinity bindings.
type affinityState struct {
	judged  bool // they are those of the decision
	judgeAt Time // when bindings are next judged
}

// judgedPipe is a decision snapshot. Only load changes as directions move.
type judgedPipe struct {
	serviceReading
	load                      uint64
	queue, flight, base, hold float64
	delay, err                Duration
	atBase                    Time
	generation                uint64
	timed, errorKnown         bool
}

// judgeEvery is the longest wait for a pass over the active directions.
// It only delays a decision. The evidence carries its own times, so
// neither bounds nor durations depend on it.
const judgeEvery = 20 * Millisecond

// judgeInterval spends at most one judgement of a direction per packet
// that the pipes can send, so the passes cost less than the sending.
func judgeInterval(g *gate, n uint64) Duration {
	var rate float64
	for _, p := range g.pipes {
		rate += max(p.mp.judged.rate, startRate(p))
	}
	return min(judgeEvery, timeAt(max(n, 1)*packetBytes, rate))
}

func (s *Session) judgePipes(g *gate) {
	s.mp.aff.judged = true
	for _, p := range g.pipes {
		a := p.mp
		c := s.routeService(p)
		base, ev := a.baseReading(s.now)
		if !ev.known {
			base = a.rtt.min
		}
		j := &a.judged
		if a.generation != j.generation {
			s.resetTrialPipe(p)
		}
		u, known := s.uncertainty(p)
		*j = judgedPipe{serviceReading: c, queue: s.queued(p), flight: float64(s.placementFlight(p)), base: float64(base) / 1e9,
			delay: owdFrom(a, g.base), err: u, errorKnown: known, atBase: ev.at, timed: g.base.timed && ev.known && ev.timed, generation: a.generation}
		if ps := p.sh; ps != nil && ps.sh != nil {
			until := ps.opens(s.now)
			if ps.delayActive {
				until = max(until, ps.recordDelayEnd())
			}
			j.hold = float64(max(0, until.Sub(s.now))) / 1e9
		}
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		if p := s.boundPipe(st); p != nil {
			p.mp.judged.load += s.expectedBytes(st)
		}
	}
}

func (s *Session) judgeExpiry(at Time) {
	if at > s.now {
		s.checkPrefixAt(max(at, s.mp.aff.judgeAt))
	}
}

func (s *Session) scheduleJudgment() {
	if m := s.mp; m != nil && len(s.pipes) > 1 && m.prefixScheduler != nil && (s.sched.mask != 0 || m.retained != 0 || m.trial != nil) {
		s.checkPrefixAt(max(1, s.now, m.aff.judgeAt))
	}
}

func (s *Session) refreshBindings(g *gate) {
	m := s.mp
	if m.trial != nil && (!s.validTrial(g, m.trial) || s.cfg.ReplicaPercent == 0) {
		s.cancelTrial()
	}
	if g == nil || len(s.pipes) < 2 {
		return
	}
	if s.now < m.aff.judgeAt {
		s.scheduleJudgment() // the timer that led here may have been its
		return
	}
	s.judgePipes(g)
	s.reviewTrial()
	var offer trialOffer
	n := uint64(0)
	judge := func(st *Stream) {
		n++
		p := s.boundPipe(st)
		policy := s.policyOf(st)
		switch policy {
		case PolicyAffinity:
			if p == nil {
				return
			}
			if q := s.bindingChoice(g, st, p); q != nil && q != p {
				if t := m.trial; t != nil && t.stream == st.id {
					if q.id == t.to {
						s.acceptTrial(q, st)
					}
					offer = trialOffer{}
					s.cancelTrial()
				}
				s.bind(st, q)
				s.wakeChosen(q)
				if ms := st.snd.mps; ms.repair.source == nil && ms.repair.hi != 0 {
					s.cancelPrefixTail(ms)
				}
				s.checkLeaving()
				return
			}
		case PolicySpreadETA, PolicySpreadRateWeighted:
			p = nil
		default:
			return
		}
		if s.cfg.ReplicaPercent != 0 && !g.cls.standby && !g.cls.probOK {
			s.offerTrial(g, st, p, &offer)
		}
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		judge(st)
	}
	if m.prefixScheduler != nil {
		for st := m.prefixFirst; st != nil; {
			next := st.snd.mps.prefix.next
			if !st.sch.in {
				judge(st)
			}
			st = next
		}
	}
	m.aff.judgeAt = s.now.Add(judgeInterval(g, n))
	if m.prefixScheduler != nil {
		if s.sched.mask != 0 || m.retained != 0 {
			for _, p := range g.pipes {
				j := &p.mp.judged
				if j.low > 0 {
					s.judgeExpiry(j.expires)
				}
				if _, ev := p.mp.baseReading(s.now); ev.known {
					s.judgeExpiry(ev.expires)
				}
				if p.mp.tried != 0 {
					s.judgeExpiry(s.retryAt(p))
				}
			}
		}
	}
	s.applyTrial(offer)
}

// ---- custom policies ----

// customOK applies a custom answer. Without one, the decision is requested
// from the driver, which asks the policy outside every lock; the direction
// waits for it up to pickWait, then takes the affinity choice for the
// chunk (a miss, counted).
func (s *Session) customOK(d *decision, st *Stream) bool {
	if d.probe && st.snd.mps == nil {
		return false
	}
	m := st.snd.mpState()
	mp := s.mp
	a := m.pick
	switch a.state {
	case pickGranted:
		if q := s.pipe(a.pipe); a.gen == mp.pickGen && s.customEligible(q) {
			return s.chosen(d, q)
		}
	case pickPending:
		if a.gen == mp.pickGen && s.now.Sub(a.askedAt) < pickWait {
			if !d.probe {
				mp.armPick(a.askedAt)
			}
			return false
		}
	case pickFallback: // Already counted.
	case pickIdle, pickWaiting:
		if d.probe || a.state == pickWaiting && a.gen == mp.pickGen && a.epoch == mp.inputEpoch {
			return false
		}
		m.pick = pickAnswer{state: pickPending, gen: mp.pickGen, askedAt: s.now}
		mp.armPick(s.now)
		if !m.pickQueued {
			m.pickQueued = true
			mp.pickQ = append(mp.pickQ, st)
		}
		return false
	}
	if !d.probe && a.state != pickFallback {
		s.fallbackPick(m)
	}
	return d.usable && !d.p.mp.reval && s.placed(d, st, s.affinityTarget(d, st))
}

const pickWait = Millisecond

// An earlier request can consume the shared timer before this one is due.
func (m *multiPath) armPick(asked Time) {
	if at := asked.Add(pickWait); !m.pickTimer || at < m.pickDeadline {
		m.pickTimer, m.pickDeadline = true, at
	}
}

func (s *Session) customEligible(p *Pipe) bool {
	return p != nil && s.pipeUsable(p, false)
}

func (s *Session) fallbackPick(m *mpSend) {
	s.pathStats().SchedulerFallbacks++
	m.pick = pickAnswer{state: pickFallback, left: uint64(s.cfg.SpreadChunk)}
}

func (s *Session) customUsed(st *Stream, n uint64) {
	m := st.snd.mps
	if m == nil || m.pick.left == 0 {
		return
	}
	if n >= m.pick.left || m.pick.state == pickFallback && n >= st.unsent() {
		m.pick = pickAnswer{}
		return
	}
	m.pick.left -= n
}

type pickState uint8

const (
	pickIdle pickState = iota
	pickPending
	pickWaiting
	pickGranted
	pickFallback
)

type pickAnswer struct {
	pipe    uint64
	left    uint64 // 0: until invalidated
	gen     uint64
	epoch   uint64 // request serial while pending, input epoch while waiting
	askedAt Time
	state   pickState
}

// PickFrame is a stream direction waiting for a custom decision.
type PickFrame struct {
	Stream       uint64
	Len          uint64 // bytes ready to place
	EligibleTier uint64
	LastPipe     uint64
	HasLastPipe  bool
	HasTier      bool
	Urgency      uint8
}

// PickPipe is the value-only view of a pipe for a custom policy.
type PickPipe struct {
	Pipe      uint64
	SRTT      Duration
	RTTVar    Duration
	Rate      float64 // bytes per second
	Unsent    uint64
	InFlight  uint64
	Priority  uint64
	Weight    uint64
	State     OutState
	Writable  bool
	Standby   bool
	Saturated bool
	Probation bool
	Eligible  bool
	Shaping   bool   // a Shaper is active on the pipe
	ShapingW  uint32 // the Shaper's weight; 0: none
}

// PickAnswer is a policy's answer for one direction: a pipe index of the
// view and the bytes it covers (0: until invalidated), or Wait.
type PickAnswer struct {
	Index int
	Bytes uint64
	Wait  bool
}

// PickRequest is one call of the custom policy.
type PickRequest struct {
	Frames        []PickFrame
	Pipes         []PickPipe
	keys          []*Stream
	Gen           uint64
	serial, epoch uint64
}

// WantsPick reports whether directions wait for a custom decision.
func (s *Session) WantsPick() bool { return s.mp != nil && len(s.mp.pickQ) > 0 }

// TakePick fills req with the waiting directions and the pipes.
func (s *Session) TakePick(req *PickRequest) bool {
	mp := s.mp
	req.Frames, req.Pipes, req.keys = req.Frames[:0], req.Pipes[:0], req.keys[:0]
	if mp == nil {
		return false
	}
	mp.pickSerial++
	req.serial, req.epoch = mp.pickSerial, mp.inputEpoch
	req.Gen = mp.pickGen
	g := s.buildGate(&mp.gateBuf)
	for _, p := range s.pipes {
		if p.mp == nil || p.out == nil || p.mp.gated() || !p.mp.liveOut() {
			continue
		}
		pr, sb := p.mp.effPrio()
		pp := PickPipe{Pipe: p.id, State: p.mp.out, SRTT: p.mp.rtt.smoothed, RTTVar: p.mp.rtt.rttvar,
			Rate: s.serviceOf(p, s.now).rate, Unsent: s.queuedOn(p), Writable: s.open(p), Priority: pr, Standby: sb,
			Probation: p.mp.prob.on, Weight: p.mp.weight}
		pp.InFlight = s.placementFlight(p)
		if s.shp != nil && p.sh != nil && p.sh.sh != nil {
			pp.Shaping, pp.ShapingW = true, p.sh.weight
		}
		if g != nil {
			pp.Eligible = g.admits(s, p)
			if ti := g.tierOf(p); ti >= 0 && ti <= g.last {
				pp.Saturated = g.tiers[ti].sat
			}
		}
		req.Pipes = append(req.Pipes, pp)
	}
	for _, st := range mp.pickQ {
		st.snd.mps.pickQueued = false
		if st.discarded || st.snd.mps.pick.state != pickPending {
			continue
		}
		// A question nothing waits for any more (the fallback carried
		// the data) is withdrawn, as is one about a direction that cannot
		// be named yet: its next data asks the policy again instead of
		// staying a miss. The policy names a direction by its identifier,
		// so one not opened yet is pinned now (PinID), as its next chunk
		// would be.
		if !st.sendable() {
			st.snd.mps.pick = pickAnswer{}
			continue
		}
		if _, err := s.PinID(st); err != nil {
			st.snd.mps.pick = pickAnswer{}
			continue
		}
		f := PickFrame{Stream: st.id, Urgency: st.urgency, Len: s.readyBytes(st)}
		if b := st.snd.mps.bind; b.set {
			f.LastPipe, f.HasLastPipe = b.pipe, true
		}
		if g != nil {
			f.EligibleTier, f.HasTier = g.tiers[0].prio, true
		}
		req.Frames = append(req.Frames, f)
		st.snd.mps.pick.epoch = req.serial
		st.snd.mps.pick.gen = req.Gen
		req.keys = append(req.keys, st)
	}
	clear(mp.pickQ)
	mp.pickQ = mp.pickQ[:0]
	return len(req.Frames) > 0
}

// AnswerPick applies the answers of req when its generation is still
// current; an invalid answer is a miss (the affinity choice applies).
func (s *Session) AnswerPick(req *PickRequest, answers []PickAnswer, failed bool) {
	mp := s.mp
	if mp == nil {
		return
	}
	for _, st := range req.keys {
		var a PickAnswer
		if len(answers) == 0 {
			failed = true
		} else {
			a, answers = answers[0], answers[1:]
		}
		if st.discarded || st.snd.mps == nil {
			continue
		}
		m := st.snd.mps
		if m.pick.state != pickPending || m.pick.epoch != req.serial {
			continue
		}
		switch {
		case failed || req.Gen != mp.pickGen:
			s.fallbackPick(m)
		case a.Wait:
			mp.pickWaiting = true
			m.pick = pickAnswer{state: pickWaiting, gen: req.Gen, epoch: req.epoch}
		case a.Index < 0 || a.Index >= len(req.Pipes) || a.Bytes != 0 && st.snd.sent == 0 && a.Bytes < st.snd.preLen:
			s.fallbackPick(m)
		default:
			id := req.Pipes[a.Index].Pipe
			if !s.customEligible(s.pipe(id)) {
				s.fallbackPick(m)
				continue
			}
			s.pathStats().SchedulerAnswers++
			m.pick = pickAnswer{state: pickGranted, pipe: id, left: a.Bytes, gen: req.Gen}
		}
	}
	s.wakeAllWriters()
}

// pickInput marks an input to the session: "wait" answers end.
func (s *Session) pickInput() {
	if s.mp != nil {
		s.mp.inputEpoch++
		if s.mp.pickWaiting {
			s.mp.pickWaiting = false
			s.wakeAllWriters()
		}
	}
}

// pickChanged invalidates every answer (a pipe's state or eligibility
// changed).
func (s *Session) pickChanged() {
	if s.mp != nil {
		s.mp.pickGen++
	}
}

// ---- policy changes ----

// SetPolicy changes the session's policy; the previous policy's state is
// discarded and the new one starts from its initial state.
func (s *Session) SetPolicy(p Policy) {
	s.cancelTrial()
	s.cfg.Policy = p
	if s.mp != nil {
		for _, q := range s.pipes {
			if q.mp != nil {
				q.mp.rrCur = 0
			}
		}
		s.mp.rrFill = rrFill{}
		for _, st := range s.streams {
			if st.pol == 0 && st.snd.mps != nil {
				st.snd.mps.bind = binding{}
				s.rebindCredit(st)
				st.snd.mps.pick = pickAnswer{}
			}
		}
	}
	s.wakeAllWriters()
}

// SetStreamPolicy sets a stream direction's own policy; inherit returns
// it to the session's.
func (s *Session) SetStreamPolicy(st *Stream, p Policy, inherit bool) {
	s.clearStreamTrial(st)
	if inherit {
		st.pol = 0
	} else {
		st.pol = uint8(p) + 1
	}
	if m := st.snd.mps; m != nil {
		m.bind, m.rr, m.rrFill, m.pick = binding{}, nil, rrFill{}, pickAnswer{}
		s.rebindCredit(st)
	}
	s.wakeAllWriters()
}

// Redundant returns the stream's own redundancy setting; nil follows the
// session's.
func (s *Session) Redundant(st *Stream) *bool {
	switch {
	case st.redund > 0:
		on := true
		return &on
	case st.redund < 0:
		on := false
		return &on
	}
	return nil
}

// SetRedundant overrides the session's redundancy for a stream direction;
// nil returns it to the default.
func (s *Session) SetRedundant(st *Stream, on *bool) {
	s.clearStreamTrial(st)
	switch {
	case on == nil:
		st.redund = 0
	case *on:
		st.redund = 1
	default:
		st.redund = -1
	}
	s.wakeAllWriters()
}
