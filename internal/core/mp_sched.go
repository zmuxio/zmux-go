package core

import (
	"slices"
)

// Multipath scheduling policies: which stream data a pipe takes when it
// can write (late binding), within the multipath sender rules.

const (
	ecfBeta         = 0.25
	placementRounds = 4
	saturationEvery = Second
)

// decision is what every stream's choice at one write opportunity of a
// pipe shares; the gate is rebuilt per chunk only where it can change
// (several tiers).
type decision struct {
	p           *Pipe
	lane        *outLane // the lane being written; nil asks for the pipe as a whole
	g           *gate    // &gb, or nil when no pipe is usable
	fastest     *Pipe    // the eligible pipe of p's tier with the smallest ETA for a chunk
	blockedBy   *Pipe    // the preferred open path, when a lower tier is held
	lv          *levelStats
	gb          gate
	tier        int
	multiTier   bool
	levelsValid bool // valid only for this decision, even if no chunk was sent
	open        bool
	usable      bool
	takes       bool
	probe       bool // a diagnostic decision never registers or moves work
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
	d.takes, d.blockedBy = s.tierRequirement(d.g, p)
	d.tier = d.g.tierOf(p)
}

// Compute path estimates only when a placement or repair needs them.
// Round robin can usually decide from the open pipes and weights alone.
func (s *Session) fastestChunk(d *decision) *Pipe {
	if d.fastest == nil && d.tier >= 0 {
		d.fastest = s.fastestIn(d.g, d.tier, uint64(s.cfg.SpreadChunk), nil)
	}
	return d.fastest
}

// renew updates the decision after a chunk: only a multi-tier gate
// depends on the data the chunk took.
func (s *Session) renewDecision(d *decision) {
	d.levelsValid = false
	if d.multiTier {
		judged := s.mp.aff.judged
		s.newDecision(d, d.p, d.lane)
		s.mp.aff.judged = judged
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
		if m.resend.len() > 0 && m.repair.source == nil && m.repair.covers(m.resend.first().lo) {
			if target, ok := s.repairTarget(d, st, 1); ok {
				return d.usable && s.chosen(d, target)
			}
		}
		if !d.takes {
			return false
		}
		bypass := false
		if m.resend.len() > 0 {
			r := m.resend.first()
			if m.repair.covers(r.lo) {
				target, eligible := s.repairTarget(d, st, min64(r.hi, m.repair.hi)-r.lo)
				switch {
				case target != nil:
					return s.chosen(d, target)
				case eligible:
					_, native := s.planNativeResend(st)
					bypass = !native
				default:
					if !d.probe {
						s.retryPrefixTail(st)
					}
				}
			}
		}
		if !bypass && (m.resend.len() > 0 || m.finResend) {
			return s.fastestChunk(d) == p && s.reinjectRoom(p)
		}
	}
	if d.takes && s.redundant(st) {
		l := min64(max64(min(st.unsent(), s.readyBytes(st)), 1), uint64(s.cfg.SpreadChunk))
		a, b := s.earliestTwo(d.g, d.tier, l, nil)
		if b != nil && (a == p || b == p) {
			return true
		}
	}
	switch s.policyOf(st) {
	case PolicyAffinity:
		return d.usable && s.chosen(d, s.affinityTarget(d, st))
	case PolicyCustom:
		return s.customOK(d, st)
	case PolicySpreadETA:
		if !d.takes {
			return false
		}
		return s.chosen(d, s.spreadETATarget(d, st))
	case PolicySpreadRoundRobin, PolicySpreadRateWeighted:
		return d.takes && s.chosen(d, s.rrPick(d.g, d.tier, st))
	case PolicySessionAffinity:
		return d.takes && s.chosen(d, d.g.tiers[d.tier].active)
	}
	return false
}

// chosen reports whether the policy chose p; when it chose another pipe,
// that pipe's writer is woken to take the chunk.
func (s *Session) chosen(d *decision, q *Pipe) bool {
	if q == d.p {
		return true
	}
	if !d.probe && q != nil && q.out != nil {
		s.wakeChosen(q)
	}
	return false
}

// wakeChosen wakes the writer of q for data that is to go on it, or has it
// look again after the write it is in.
func (s *Session) wakeChosen(q *Pipe) {
	ol := q.out.lanes[0]
	if !ol.writing {
		s.wakePipe(q)
		return
	}
	ol.placementWaiting = true
	for _, x := range q.out.lanes[1:] {
		if !x.stalled() && s.writeWorkOn(q, x) {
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

// rateTops are the two largest measured rates of the usable pipes of one
// priority and standby class, with the pipe of the largest.
type rateTops struct {
	p1     *Pipe
	r1, r2 float64
}

// fastestOf works out the rateTops of priority pr, by standby flag, once
// for a caller that needs the placement rate of many pipes.
func (s *Session) fastestOf(pr uint64) (t [2]rateTops) {
	for _, q := range s.pipes {
		if q.mp == nil || q.out == nil || !s.pipeUsable(q, false) {
			continue
		}
		e := &q.out.snd.re
		if !e.measured || q.mp.rtt.inflated() {
			continue
		}
		qp, qs := q.mp.effPrio()
		if qp != pr {
			continue
		}
		c := &t[b2i(qs)]
		switch r := s.rateOf(q); {
		case c.p1 == nil || r > c.r1:
			if c.p1 != nil {
				c.r2 = c.r1
			}
			c.p1, c.r1 = q, r
		case r > c.r2:
			c.r2 = r
		}
	}
	return t
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// placementRate uses recent service. Until a usable pipe has a bottleneck
// sample it can borrow a fresh rate from its class for four round trips,
// bounded by the rate observation window.
func (s *Session) placementRate(p *Pipe, tops *[2]rateTops) float64 {
	e := &p.out.snd.re
	own := s.rateOf(p)
	a := p.mp
	q := a.quality
	if q == nil || e.measured || a.rtt.inflated() || a.penaltyEnd > 0 || q.placed && (e.round >= q.placedFrom+placementRounds || s.now.Sub(q.placedAt) >= rateWindow) ||
		!s.pipeUsable(p, false) {
		return own
	}
	_, sb := a.effPrio()
	t := &tops[b2i(sb)]
	fastest := t.r1 // the fastest other pipe of p's class
	if t.p1 == p {
		fastest = t.r2
	}
	if fastest <= own {
		return own
	}
	if !q.placed {
		q.placed, q.placedFrom, q.placedAt = true, e.round, s.now
	}
	return fastest
}

// recentRate is the delivery estimate for placement, not the peak used by
// the carrier limiter. The writer's queue already limits unmeasured paths.
func (s *Session) recentRate(p *Pipe) float64 {
	e := &p.out.snd.re
	if q := p.mp.quality; q != nil {
		return max(q.currentRate(e, s.now), 1)
	}
	return max(e.value(), 1)
}

// pathEstimate is a value snapshot taken under the session lock. All
// placement and repair costs at a decision use these same quality inputs.
type pathEstimate struct {
	deviation     Duration
	residual      float64 // X_p, after accounting for visible queueing
	delay         float64 // T_p, without visible queueing
	rate, arrival float64 // service in bytes/s and arrival overhead in seconds
}

func (e pathEstimate) eta(n uint64) float64 { return e.arrival + float64(n)/e.rate }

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

func (s *Session) estimate(p *Pipe, tops *[2]rateTops, queued float64) pathEstimate {
	a := p.mp
	rate := s.placementRate(p, tops)
	m := a.rtt.smoothed
	if a.rtt.has {
		m = a.rtt.min
	}
	age := s.outstandingDataAge(p)
	if s.ack != nil {
		age -= s.ack.peerDelay
	}
	visible := queued / rate
	excess := float64(max(a.rtt.smoothed, age)-m) / 1e9
	residual := max(0, excess-visible)
	delay := float64(s.owd(p))/1e9 + residual
	return pathEstimate{residual: residual, deviation: a.rtt.rttvar, rate: rate, delay: delay, arrival: delay + visible}
}

// gateQuality gives each usable pipe one estimate for this gate, shared
// by selection, tier backlog, reordering and repair. Each writer and timer
// owns its gate scratch space.
func (s *Session) gateQuality(g *gate) {
	if len(g.quality) == len(g.pipes) {
		return
	}
	for i, tier := range g.tiers {
		tops := s.fastestOf(tier.prio)
		for _, p := range g.tierPipes(i) {
			g.quality = append(g.quality, s.estimate(p, &tops, s.queued(p)))
		}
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
	if ti < 0 || ti >= len(g.tiers) {
		return nil, nil
	}
	t := g.tiers[ti]
	if t.hi-t.lo == 1 {
		if p := g.pipes[t.lo]; p != except {
			return p, nil
		}
		return nil, nil
	}
	var a, b *Pipe
	var ea, eb float64
	s.gateQuality(g)
	for i := t.lo; i < t.hi; i++ {
		q := g.pipes[i]
		if q == except {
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

// spreadETATarget chooses the current pipe if its chunk fits the ordered
// completion and receive-credit budgets.
// Otherwise it returns the fastest pipe for this chunk, which may be smaller
// than the nominal SpreadChunk.
func (s *Session) spreadETATarget(d *decision, st *Stream) *Pipe {
	g, p := d.g, d.p
	ready := s.readyBytes(st)
	whole := uint64(s.cfg.SpreadChunk)
	chunk := min64(max64(min(st.unsent(), ready), 1), whole)
	var f *Pipe
	if chunk == whole {
		f = s.fastestChunk(d)
	} else {
		f = s.fastestIn(g, d.tier, chunk, nil)
	}
	if f == nil || f == p {
		return f
	}
	qf := g.pipeQuality(f, d.tier)
	etaP := g.pipeQuality(p, d.tier).eta(chunk)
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
	// Common delay can tie up credit but cannot let f overtake p.
	transit := etaP - float64(s.owd(f))/1e9
	need := qf.rate * transit
	budget, common := s.reorderBudget(g, room)
	if probe := s.workProbe; probe != nil {
		probe.bleNeed, probe.bleRoom = need, room
	}
	if need > float64(room) || qf.rate*(transit-common) > budget {
		if probe := s.workProbe; probe != nil {
			probe.blestRejected++
		}
		return f
	}
	n := 1
	if st.incr {
		n = max(1, len(lv.incr[u]))
	}
	sroom := st.snd.maxData - min64(st.snd.maxData, st.snd.sent)
	if need/float64(n) > float64(sroom) {
		if probe := s.workProbe; probe != nil {
			probe.blestRejected++
		}
		return f
	}
	return p
}

// reorderBudget takes the spread of T and the minimum of X over the
// same usable pipes, including tiers that cannot yet send.
// Only the service sum includes all live outbound pipes.
func (s *Session) reorderBudget(g *gate, room uint64) (budget, common float64) {
	var sum, lo, hi float64
	for _, p := range s.pipes {
		if p.mp != nil && p.out != nil && p.mp.liveOut() {
			sum += s.rateOf(p)
		}
	}
	s.gateQuality(g)
	for i, q := range g.quality {
		if i == 0 {
			lo, hi, common = q.delay, q.delay, q.residual
			continue
		}
		lo = min(lo, q.delay)
		hi = max(hi, q.delay)
		common = min(common, q.residual)
	}
	return min(float64(room), 2*sum*(hi-lo)+float64(s.cfg.SpreadChunk)), common
}

// ---- weighted round-robin ----

// rrWeights calls f with each candidate of tier ti and its weight.
func (s *Session) rrWeights(g *gate, ti int, byRate bool, f func(p *Pipe, w float64)) {
	var tops [2]rateTops
	if byRate {
		tops = s.fastestOf(g.tiers[ti].prio)
	}
	allZero := true
	for _, q := range g.tierPipes(ti) {
		if s.open(q) && q.mp.weight > 0 {
			allZero = false
			break
		}
	}
	for _, q := range g.tierPipes(ti) {
		if !s.open(q) {
			continue
		}
		w := float64(q.mp.weight)
		if allZero {
			w = 1
		}
		if w == 0 {
			continue
		}
		if byRate {
			w *= max(s.placementRate(q, &tops), 1)
		}
		f(q, w)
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
	s.rrWeights(g, ti, byRate, func(q *Pipe, w float64) {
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
	case PolicyAffinity, PolicySessionAffinity, PolicySpreadETA, PolicyCustom:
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

// rrCommit applies a chunk given to p: every candidate gains its weight,
// the chosen one gives up the sum; pipes that are not eligible start from
// 0 when they are again.
func (s *Session) rrCommit(g *gate, ti int, p *Pipe, st *Stream) {
	own := st.pol != 0
	byRate := s.policyOf(st) == PolicySpreadRateWeighted
	var sum, chosen float64
	add := func(q *Pipe, dv float64) {
		if !own {
			q.mp.rrCur += dv
			return
		}
		m := st.snd.mpState()
		for i := range m.rr {
			if m.rr[i].pipe == q.id {
				m.rr[i].v += dv
				return
			}
		}
		m.rr = append(m.rr, rrVal{q.id, dv})
	}
	s.rrWeights(g, ti, byRate, func(q *Pipe, w float64) {
		sum += w
		if q == p {
			chosen = w
		} else {
			add(q, w)
		}
	})
	if chosen != 0 {
		add(p, chosen-sum)
	}
	if !own {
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
	if s.boundPipe(except) == p {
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
	if p := s.boundPipe(st); p != nil && d.g.usable(s, p) {
		return p
	}
	return s.bindingChoice(d.g, st)
}

// passingTier is the most-preferred tier that would send all it has to, st
// included, within D.
func (s *Session) passingTier(g *gate, st *Stream) int {
	d := float64(s.cfg.OverflowDelay) / 1e9
	for i := range g.tiers {
		wait, rate := float64(s.expectedBytes(st)), 0.0
		for _, q := range g.tierPipes(i) {
			wait += s.backlog(q) + float64(s.affinityLoad(q, st))
			rate += s.bindingRate(q)
		}
		if wait/rate <= d {
			return i
		}
	}
	return -1
}

// bindingChoice is the pipe an affinity direction binds to: of the first
// tier with room, or of all when none has any, the one that delivers what
// the direction has to send first.
func (s *Session) bindingChoice(g *gate, st *Stream) *Pipe {
	if af := &s.mp.aff; !af.judging {
		if !af.judged {
			s.judgePipes(g, false)
		}
		af.judging, af.judged = true, true
		defer func() { af.judging = false }()
	}
	within := g.pipes
	if ti := s.passingTier(g, st); ti >= 0 {
		within = g.tierPipes(ti)
	}
	base := s.owdBase()
	best := within[0] // a gate has a usable pipe, and so has each of its tiers
	least := s.bindingCost(best, st, base)
	for _, q := range within[1:] {
		cost := s.bindingCost(q, st, base)
		if cost < least || cost == least && q.id < best.id {
			best, least = q, cost
		}
	}
	return best
}

// bindingCost is when p would have delivered all that st has to send, in
// seconds.
func (s *Session) bindingCost(p *Pipe, st *Stream, base Duration) float64 {
	load := s.backlog(p) + float64(s.affinityLoad(p, st)) + float64(s.expectedBytes(st))
	return float64(owdFrom(p.mp, base))/1e9 + load/s.bindingRate(p)
}

// backlog is what lies ahead of the next byte handed to p: what p has not
// been given yet, or the bytes in flight beyond what fills a round trip.
func (s *Session) backlog(p *Pipe) float64 {
	if s.mp.aff.judging {
		return p.mp.judged.backlog
	}
	return s.backlogAt(p, s.bindingRate(p))
}

func (s *Session) backlogAt(p *Pipe, rate float64) float64 {
	ps := &p.out.snd
	return max(s.queued(p), float64(ps.so-ps.cum)-rate*float64(p.mp.rtt.min)/1e9)
}

// bindingRate is the rate a binding counts on: R_p, but no more than p can
// have delivered lately. R_p is a maximum: it hides a drop for ten round
// trips, and for good once p carries nothing. The pace p showed tells, and
// so does its oldest unacknowledged write: neither it nor all that was ahead
// of it has arrived.
func (s *Session) bindingRate(p *Pipe) float64 {
	if s.mp.aff.judging {
		return p.mp.judged.rate
	}
	return s.provenRate(p, s.rateOf(p))
}

// provenRate limits the rate r assumed for p to what p has shown.
func (s *Session) provenRate(p *Pipe, r float64) float64 {
	if g := p.mp.service.pace; g.time > 0 {
		r = min(r, float64(g.bytes)*1e9/float64(g.time))
	}
	if ps := &p.out.snd; ps.samples.n != 0 {
		x := ps.samples.at(0)
		if late := s.now.Sub(x.sent) - s.pto(p.mp); late > 0 {
			r = min(r, float64(x.backlog+x.lead)*1e9/float64(late))
		}
	}
	return max(r, 1)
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
	judging bool // the pipes' judged values count
	judged  bool // they are those of the decision
	judgeAt Time // when bindings are next judged
}

// judgedPipe is what choosing pipes for directions reads of a pipe, taken
// once: the affinity load, kept up to date as directions are bound and send,
// and the rate and the backlog, which do not change meanwhile.
type judgedPipe struct {
	load          uint64
	rate, backlog float64
	guess         bool // the rate is untriedGain times that of another pipe
}

// A pipe's rate is known once it has been measured for settleRounds round
// trips, for the first samples come from a window that still grows, and as
// long as it has a recent sample, for nothing measures an unused pipe again.
// While another rate is known, an unknown one counts as untriedGain times the
// highest known, or a pipe that never carried a load would never get any.
// The first try costs a few round trips if the pipe is slow, so only a
// direction with at least tryRounds round trips of data to send makes it.
const (
	judgeEvery   = 20 * Millisecond
	settleRounds = 4
	untriedGain  = 4
	tryRounds    = 10
)

func (s *Session) rateKnown(p *Pipe) bool {
	e := &p.out.snd.re
	return e.measured && e.freshPeak(s.now) > 0 && s.now.Sub(e.measuredAt) >= settleRounds*p.mp.rtt.smoothed
}

// judgePipes takes the judged values of all pipes, for as many directions as
// there are. With try, pipes whose rate is unknown count as worth a try.
func (s *Session) judgePipes(g *gate, try bool) {
	var known float64
	for _, p := range g.pipes {
		if try && s.rateKnown(p) {
			known = max(known, s.bindingRate(p))
		}
	}
	for _, p := range s.pipes {
		if p.mp == nil || p.out == nil {
			continue
		}
		r, guess := s.rateOf(p), false
		if r < untriedGain*known && !s.rateKnown(p) {
			r, guess = untriedGain*known, true
		}
		r = s.provenRate(p, r)
		p.mp.judged = judgedPipe{rate: r, backlog: s.backlogAt(p, r), guess: guess}
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		if p := s.boundPipe(st); p != nil {
			p.mp.judged.load += s.expectedBytes(st)
		}
	}
}

// refreshBindings judges every affinity binding again, at most once every
// judgeEvery: what pipes show, what waits for them and what directions have
// to send all change. The new data of a direction that moves goes to the
// other pipe at once, behind copies of what a much slower one still holds
// (leaveSlow).
func (s *Session) refreshBindings(g *gate) {
	af := &s.mp.aff
	if g == nil || len(s.pipes) < 2 || s.now < af.judgeAt {
		return
	}
	af.judgeAt = s.now.Add(judgeEvery)
	s.judgePipes(g, true)
	af.judging = true
	defer func() { af.judging, af.judged = false, false }()
	judge := func(st *Stream) {
		p := s.boundPipe(st)
		if p == nil || s.policyOf(st) != PolicyAffinity {
			return
		}
		if q := s.betterPipe(g, st, p); q != p {
			s.bind(st, q)
			s.wakeChosen(q)
			if m := st.snd.mps; m.repair.source == nil && m.repair.hi != 0 {
				s.cancelPrefixTail(m) // meant for p
			}
			s.checkLeaving()
		}
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		judge(st)
	}
	// Directions that wait for acknowledgements alone.
	if s.mp.prefixScheduler != nil {
		for st := s.mp.prefixFirst; st != nil; {
			next := st.snd.mps.prefix.next
			if !st.sch.in {
				judge(st)
			}
			st = next
		}
	}
}

// betterPipe is the pipe a direction bound to p should be bound to, p if it
// may stay. The receiver holds what arrives on the new pipe until p has
// delivered the rest, so the gain must exceed a round trip of p, unless p is
// not usable or the direction moves to a more-preferred tier.
func (s *Session) betterPipe(g *gate, st *Stream, p *Pipe) *Pipe {
	q := s.bindingChoice(g, st)
	if q == p || !g.usable(s, p) || g.tierOf(q) < g.tierOf(p) {
		return q
	}
	base := s.owdBase()
	stay := s.bindingCost(p, st, base)
	if s.bindingCost(q, st, base)+float64(p.mp.rtt.smoothed)/1e9 >= stay ||
		q.mp.judged.guess && stay < tryRounds*float64(p.mp.rtt.smoothed+q.mp.rtt.smoothed)/1e9 {
		return p
	}
	return q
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
	if a.set && a.gen == mp.pickGen {
		if !a.wait {
			q := s.pipe(a.pipe)
			return q != nil && s.pipeTakesAny(q) && s.chosen(d, q)
		}
		if a.epoch == mp.inputEpoch {
			return false
		}
	}
	if !a.asked || a.gen != mp.pickGen {
		if d.probe {
			return false
		}
		m.pick = pickAnswer{asked: true, gen: mp.pickGen, askedAt: s.now}
		if !mp.pickTimer || s.now.Add(pickWait) < mp.pickDeadline {
			mp.pickTimer, mp.pickDeadline = true, s.now.Add(pickWait)
		}
		if !m.pickQueued {
			m.pickQueued = true
			mp.pickQ = append(mp.pickQ, st)
		}
		mp.pickWanted = true
		return false
	}
	if s.now.Sub(a.askedAt) < pickWait {
		return false
	}
	if !d.probe {
		s.pathStats().SchedulerFallbacks++
	}
	return d.usable && s.chosen(d, s.affinityTarget(d, st))
}

// pickWait is how long a direction waits for the policy's answer.
const pickWait = Millisecond

// pipeTakesAny reports whether a pipe may carry new data at all (a custom
// policy may override the tiers, never the rule that only an
// active, unfailed outbound direction carries data).
func (s *Session) pipeTakesAny(p *Pipe) bool {
	return p.mp.out == OutActive && p.out != nil && !p.out.failed
}

func (s *Session) customUsed(st *Stream, n uint64) {
	m := st.snd.mps
	if m == nil || !m.pick.set || m.pick.wait {
		return
	}
	if m.pick.left == 0 {
		return // until invalidated
	}
	if n >= m.pick.left {
		m.pick = pickAnswer{}
		return
	}
	m.pick.left -= n
}

// pickAnswer is the custom answer a stream direction holds.
type pickAnswer struct {
	pipe    uint64
	left    uint64 // 0: until invalidated
	gen     uint64
	epoch   uint64
	askedAt Time
	set     bool
	wait    bool
	asked   bool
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
	Frames []PickFrame
	Pipes  []PickPipe
	keys   []*Stream
	Gen    uint64
}

// WantsPick reports whether directions wait for a custom decision.
func (s *Session) WantsPick() bool { return s.mp != nil && s.mp.pickWanted && len(s.mp.pickQ) > 0 }

// TakePick fills req with the waiting directions and the pipes.
func (s *Session) TakePick(req *PickRequest) bool {
	mp := s.mp
	req.Frames, req.Pipes, req.keys = req.Frames[:0], req.Pipes[:0], req.keys[:0]
	if mp == nil {
		return false
	}
	mp.pickWanted = false
	req.Gen = mp.pickGen
	g := s.buildGate(&mp.gateBuf)
	for _, p := range s.pipes {
		if p.mp == nil || p.out == nil || p.mp.gated() || !p.mp.liveOut() {
			continue
		}
		pr, sb := p.mp.effPrio()
		pp := PickPipe{Pipe: p.id, State: p.mp.out, SRTT: p.mp.rtt.smoothed, RTTVar: p.mp.rtt.rttvar,
			Rate: s.rateOf(p), Unsent: s.queuedOn(p), Writable: s.open(p), Priority: pr, Standby: sb,
			Probation: p.mp.prob.on, Weight: p.mp.weight}
		pp.InFlight = p.out.snd.so - min64(p.out.snd.so, p.out.snd.cum)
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
		if st.discarded {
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
	for i, st := range req.keys {
		if st.discarded || st.snd.mps == nil {
			continue
		}
		m := st.snd.mps
		if failed || req.Gen != mp.pickGen || i >= len(answers) {
			s.pathStats().SchedulerFallbacks++
			m.pick = pickAnswer{asked: true, gen: mp.pickGen} // asked long ago: a miss
			continue
		}
		a := answers[i]
		switch {
		case a.Wait: // not counted: only answers that name a pipe are
			m.pick = pickAnswer{set: true, wait: true, gen: req.Gen, epoch: mp.inputEpoch, asked: true}
		case a.Index < 0 || a.Index >= len(req.Pipes):
			s.pathStats().SchedulerFallbacks++
			m.pick = pickAnswer{asked: true, gen: mp.pickGen}
		default:
			s.pathStats().SchedulerAnswers++
			m.pick = pickAnswer{set: true, pipe: req.Pipes[a.Index].Pipe, left: a.Bytes, gen: req.Gen, asked: true}
		}
	}
	s.wakeAllWriters()
}

// pickInput marks an input to the session: "wait" answers end.
func (s *Session) pickInput() {
	if s.mp != nil {
		s.mp.inputEpoch++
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
