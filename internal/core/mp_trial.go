package core

import "math"

// pathTrial copies outstanding data to learn the service of one peer pipe.
type pathTrial struct {
	from, to, stream uint64
	cursor, used     uint64
	limit            uint64 // byte ceiling for this decision
	trains           int    // of copies written
	left             uint64 // of the present train
	began, first     Time   // first: of the copies
	fund             Time   // when the allowance must cover the next train
}

type trialOffer struct {
	p, q    *Pipe
	st      *Stream
	pending uint64
}

func (s *Session) cancelTrial() {
	if s.mp == nil || s.mp.trial == nil {
		return
	}
	t := s.mp.trial
	if q := s.pipe(t.to); q != nil && q.mp != nil {
		q.mp.tried, q.mp.occupied = max(1, s.now), 0
		if p := s.pipe(t.from); p != nil && p.mp != nil && t.first != 0 && !betterTier(q, p) {
			q.mp.occupied = s.now.Sub(t.first)
		}
	}
	s.mp.trial = nil
}

// trialPair names the last trial, with the service of its source before it.
type trialPair struct {
	from, to  uint64
	began     Time
	low, high float64
}

// sharedLink names a pipe that lost service to a trial, with its service
// before that.
type sharedLink struct {
	pipe      uint64
	low, high float64
}

// concludeTrial ends a trial that showed what it could. The longer
// trials keep finding no gain, the rarer they get (retryAt).
func (s *Session) concludeTrial() {
	t := s.mp.trial
	p, q := s.pipe(t.from), s.pipe(t.to)
	//goland:noinspection GoMaybeNil // a trial ends before either of its pipes leaves
	from, to := p.mp, q.mp
	fell := fellBehind(p, q)
	if betterTier(q, p) {
		fell = from.judged.lowered > to.unproven
	}
	if to.unproven == 0 || fell {
		to.unproven = t.began
	}
	to.against = from.judged.low
	s.cancelTrial()
}

// fellBehind reports that p serves less than the last trial of q compared
// with, by more than tells two services apart. That q had no gain to offer
// then says nothing any more.
func fellBehind(p, q *Pipe) bool {
	return p.mp.judged.high*fullGrowth < q.mp.against
}

// sharesLink reports that p and q were seen to share a bottleneck while p
// serves as it did before that. Neither can gain on the other. Service
// that does not return once the trial is over was not lost to it.
func sharesLink(p, q *Pipe) bool {
	l, j := q.mp.sharing, &p.mp.judged
	return l.high != 0 && l.pipe == p.id && (!j.known || j.low <= l.high && j.high >= l.low)
}

func (s *Session) clearStreamTrial(st *Stream) {
	if s.mp != nil && s.mp.trial != nil && st.idSet && s.mp.trial.stream == st.id {
		s.cancelTrial()
	}
}

func (s *Session) dropPipeTrial(p *Pipe) {
	if t := s.mp.trial; t != nil && (t.from == p.id || t.to == p.id) {
		s.cancelTrial()
	}
}

func (s *Session) resetTrialPipe(p *Pipe) {
	s.dropPipeTrial(p)
	p.mp.tried, p.mp.unproven, p.mp.sharing = 0, 0, sharedLink{}
	s.scheduleJudgment()
}

func (s *Session) validTrial(g *gate, t *pathTrial) bool {
	if g == nil || g.cls.probOK || g.cls.standby {
		return false
	}
	p, q := s.pipe(t.from), s.pipe(t.to)
	if p == nil || q == nil || !g.admits(s, q) || !s.trialSource(g, p, q) {
		return false
	}
	st := s.streams[t.stream]
	if st == nil || st.discarded || st.snd.reset || s.redundant(st) {
		return false
	}
	switch s.policyOf(st) {
	case PolicyAffinity:
		b := s.boundPipe(st)
		return (b == p || b == q && s.leftBehind(st, q) == p) && !s.laneBlockedFor(p, st)
	case PolicySpreadETA, PolicySpreadRateWeighted:
		return true
	case PolicySessionAffinity, PolicySpreadRoundRobin, PolicyCustom:
		return false
	}
	return false
}

// trialSource reports that copies of what p carries may measure q. A better tier
// without a service reading can withdraw the one of p, which then goes on
// with the directions bound to it.
func (s *Session) trialSource(g *gate, p, q *Pipe) bool {
	if betterTier(q, p) {
		return g.usable(s, p)
	}
	return g.admits(s, p) && !betterTier(p, q)
}

func (s *Session) trialData(st *Stream) bool {
	sp := &st.snd
	return st.opened && !sp.reset && !st.discarded && !s.redundant(st) && sp.mps != nil && sp.mps.resend.len() == 0 && !sp.mps.finResend && st.retained() > st.preFlight()
}

// leftBehind is the pipe that still holds the first data of a direction bound
// for q, where that stops new data. Then nothing but copies can show the
// service of q, and without it the data would wait for the other pipe.
func (s *Session) leftBehind(st *Stream, q *Pipe) *Pipe {
	if q.mp.judged.known || st.snd.mps == nil || s.sendsNew(st) {
		return nil
	}
	p, r := s.prefixHead(st, st.snd.mps.acked.prefix(), nil)
	if r == nil || p == q {
		return nil
	}
	return p
}

// Choose the target by triedBefore, then the largest ready direction.
func (s *Session) offerTrial(g *gate, st *Stream, p *Pipe, best *trialOffer) {
	t := s.mp.trial
	if !s.trialData(st) {
		return
	}
	if p == nil {
		for _, y := range g.tierPipes(0) {
			j := &y.mp.judged
			if j.known && !s.laneBlockedFor(y, st) && (p == nil || j.rate > p.mp.judged.rate || j.rate == p.mp.judged.rate && y.id < p.id) {
				p = y
			}
		}
	}
	var bound *Pipe // the only target when it is not the source
	if p != nil && s.policyOf(st) == PolicyAffinity {
		if x := s.leftBehind(st, p); x != nil {
			p, bound = x, p
		}
	}
	if p == nil || !g.usable(s, p) || s.laneBlockedFor(p, st) {
		return
	}
	n := s.expectedBytes(st)
	if t != nil {
		if p.id != t.from || best.st != nil && (best.st.id == t.stream || st.id != t.stream && n <= best.pending) {
			return
		}
		*best = trialOffer{p, s.pipe(t.to), st, n}
		return
	}
	high := p.mp.judged.high
	own := st.retained()
	stay := s.serviceCost(p, st, high, own)
	// A direction bound to a lower tier keeps the better ones idle, where
	// nothing else shows that they have room again.
	for _, q := range g.pipes[:g.tiers[g.tierOf(p)].hi] {
		if q == p || bound != nil && q != bound || !g.admits(s, q) || !s.trialSource(g, p, q) {
			continue
		}
		a := q.mp
		better := betterTier(q, p)
		if sharesLink(p, q) {
			continue
		}
		if better && (a.judged.known && a.tried == 0 || a.tried != 0 && s.now < s.retryAt(q)) {
			continue
		}
		if !better && (a.judged.known || a.tried != 0 && s.now < s.retryAt(q) && !fellBehind(p, q)) {
			continue
		}
		gain := delayGain(p, q)
		if s.trialTime(p, q, stay) <= a.judged.hold || !better && gain <= 0 && (float64(own)+float64(n))/high <= float64(a.rtt.smoothed)/1e9 {
			if !p.mp.judged.known {
				s.judgeExpiry(s.overdueAt(p, (float64(own)+float64(n))*1e9/float64(a.rtt.smoothed)))
			}
			continue
		}
		if b := best.q; b != nil && (q == b && n <= best.pending || q != b && !triedBefore(q, b)) {
			continue
		}
		*best = trialOffer{p, q, st, n}
	}
}

// triedBefore orders trial targets: the least recently tried, then the
// one that answers soonest.
func triedBefore(p, q *Pipe) bool {
	if p.mp.tried != q.mp.tried {
		return p.mp.tried < q.mp.tried
	}
	if p.mp.rtt.smoothed != q.mp.rtt.smoothed {
		return p.mp.rtt.smoothed < q.mp.rtt.smoothed
	}
	return p.id < q.id
}

// trialTime is the time in which q has to serve a direction to take it from
// p, which needs stay. A better tier takes back what it can send within the
// overflow delay, whatever the delays of the two.
func (s *Session) trialTime(p, q *Pipe, stay float64) float64 {
	if betterTier(q, p) {
		return float64(s.cfg.OverflowDelay) / 1e9
	}
	return stay + delayGain(p, q)
}

// Invert each arm of max(Q/v, F/v-P, H) + (A+E)/v.
func (s *Session) trialBudget(p, q *Pipe, st *Stream) uint64 {
	j := &q.mp.judged
	u := s.trialTime(p, q, s.serviceCost(p, st, p.mp.judged.high, st.retained()))
	if u <= j.hold {
		return 0
	}
	v := s.breakEven(q, st, 0, u)
	// Two endpoint chunks plus the geometric sum through the first
	// doubling round big enough to prove v.
	size := 2*float64(s.cfg.SpreadChunk) + 4*v*(float64(q.mp.rtt.smoothed)+float64(j.err))/1e9
	if size >= math.MaxUint64 {
		return math.MaxUint64
	}
	return uint64(math.Ceil(size))
}

// noteSharing looks for service the source lost since the last trial
// began. Its reports come in after the copies.
func (s *Session) noteSharing() {
	l := s.mp.trialed
	if l.began == 0 {
		return
	}
	p, q := s.pipe(l.from), s.pipe(l.to)
	if p == nil || q == nil || p.mp == nil || q.mp == nil {
		return
	}
	if j := &p.mp.judged; j.known && j.changed > l.began && j.high < l.low {
		q.mp.sharing = sharedLink{pipe: p.id, low: l.low, high: l.high}
		if t := s.mp.trial; t != nil && t.to == q.id {
			s.concludeTrial()
		}
		s.mp.trialed = trialPair{}
	}
}

func (s *Session) reviewTrial() {
	s.noteSharing()
	t := s.mp.trial
	if t == nil {
		return
	}
	q := s.pipe(t.to)
	//goland:noinspection GoMaybeNil // a trial ends before either of its pipes leaves
	if q.mp.unacked && s.now >= s.progressBy(q) {
		s.cancelTrial()
		return
	}
	if betterTier(q, s.pipe(t.from)) {
		s.reviewReturn(t, q)
		return
	}
	if q.mp.judged.known {
		// Both bounds are proven. More bytes teach nothing.
		s.concludeTrial()
		return
	}
	p, st := s.pipe(t.from), s.streams[t.stream]
	//goland:noinspection GoMaybeNil // a trial ends before either of its pipes leaves
	if st == nil || p.mp.judged.high == 0 {
		return
	}
	// So is that q cannot gain on p.
	own := st.retained()
	u := s.trialTime(p, q, s.serviceCost(p, st, p.mp.judged.high, own))
	s.endTooSlow(t, q, min(s.breakEven(q, st, trialFlight(q), u)+float64(own)/u, s.breakEven(q, st, trialFlight(q), u-q.mp.judged.base)))
}

// endTooSlow ends a trial whose own copies prove that q serves less than need.
func (s *Session) endTooSlow(t *pathTrial, q *Pipe, need float64) {
	u, ok := s.allowance(q)
	if b := &q.mp.busy; !ok || b.from < t.began {
		return
	}
	if high := q.mp.busy.reading(q.path(), u).high; high > 0 && high < need {
		s.concludeTrial()
	}
}

// reviewReturn ends a trial of a better tier once its pipe has proved too slow
// for the direction. A delivery proves that it is fast enough, and bindingChoice
// then moves the direction. What the copies show in between is no more than what
// the limiter let out.
func (s *Session) reviewReturn(t *pathTrial, q *Pipe) {
	if s.now >= max(t.began, q.mp.arrivedAt).Add(replicaSpan) {
		s.cancelTrial()
		return
	}
	if st := s.streams[t.stream]; st != nil {
		s.endTooSlow(t, q, s.breakEven(q, st, trialFlight(q), float64(s.cfg.OverflowDelay)/1e9))
	}
}

// betterTier reports that q is of a more-preferred tier than p.
func betterTier(q, p *Pipe) bool {
	a, _ := q.mp.effPrio()
	b, _ := p.mp.effPrio()
	return a < b
}

func (s *Session) applyTrial(o trialOffer) {
	t := s.mp.trial
	if o.st == nil {
		if t != nil {
			s.cancelTrial()
		}
		return
	}
	p, q, st := o.p, o.q, o.st
	if t == nil {
		t = &pathTrial{from: p.id, to: q.id, began: max(1, s.now)}
		s.mp.trial = t
		s.mp.trialed = trialPair{from: p.id, to: q.id, began: t.began, low: p.mp.judged.low, high: p.mp.judged.high}
	}
	if t.stream != st.id {
		t.stream, t.cursor = st.id, 0
	}
	// The measurement itself cannot earn a larger budget.
	if t.limit == 0 {
		t.limit = s.trialBudget(p, q, st)
	}
	if t.used >= t.limit {
		switch {
		case trialFlight(q) != 0:
		case betterTier(q, p):
			s.cancelTrial() // nothing decided
		default:
			s.concludeTrial()
		}
		return
	}
	if q.mp.unacked && s.mp.prefixScheduler != nil {
		s.checkPrefixAt(max(s.mp.aff.judgeAt, s.progressBy(q)))
	}
	if betterTier(q, p) {
		s.judgeExpiry(max(t.began, q.mp.arrivedAt).Add(replicaSpan))
	}
	if s.trialReady(q) {
		s.wakeChosen(q)
		return
	}
	// A direction that needs more than p earns the train at the pace of p,
	// sending once per feedback. One that earns it at less than half of
	// that pace leaves the trial to others.
	if need := s.trialNeed(t); s.replicaRoom() < need {
		if t.fund == 0 {
			earn := p.mp.judged.high * float64(s.cfg.ReplicaPercent) / 100
			turn, _ := p.path().confirmation(s.now, 0)
			t.fund = s.now.Add(min(replicaSpan, 2*turn+timeAt(2*(need-s.replicaRoom()), earn)))
		}
		if s.now >= t.fund {
			s.concludeTrial()
			return
		}
		s.judgeExpiry(t.fund)
	}
}

// trialFlight is the unacknowledged bytes of measurement copies on q.
func trialFlight(q *Pipe) uint64 {
	var n uint64
	for _, l := range q.out.lanes {
		n += l.log.trial
	}
	return n
}

// Only the last still outstanding piece can replace a leave-slow copy.
func (s *Session) acceptTrial(q *Pipe, st *Stream) {
	t := s.mp.trial
	if t.used == 0 || t.cursor == 0 {
		return
	}
	for _, l := range q.out.lanes {
		for i := l.log.n - 1; i >= 0; i-- {
			d := l.log.at(i).d
			if d.trial && d.id == st.id && d.off+d.n == t.cursor {
				m := st.snd.mps
				m.acked.gaps(d.off, t.cursor, func(lo, hi uint64) { m.noteCopy(q, lo, hi-lo) })
				return
			}
		}
	}
}

// trialTrain is the size of the next train. Spread out, copies show only
// how fast the budget grows. To prove twice the service of the source, a
// train has to last longer there than the timing error hides. One that
// proved nothing leaves half the gain in doubt.
func (s *Session) trialTrain(t *pathTrial) uint64 {
	n := float64(initialFlight)
	//goland:noinspection GoMaybeNil // a trial ends before either of its pipes leaves
	if p, q := s.pipe(t.from), s.pipe(t.to); p.mp.judged.high < math.Inf(1) {
		n = max(packetBytes, 2*p.mp.judged.high*float64(q.mp.judged.err)/1e9)
	}
	return uint64(min(math.Ldexp(n, t.trains), float64(t.limit-t.used)))
}

// trialNeed is the allowance the trial waits for: a whole train to start one.
func (s *Session) trialNeed(t *pathTrial) uint64 {
	if t.left == 0 {
		return s.trialTrain(t)
	}
	return 1
}

func (s *Session) trialReady(q *Pipe) bool {
	t := s.mp.trial
	if t == nil || t.to != q.id || t.used >= t.limit || s.cfg.ReplicaPercent == 0 {
		return false
	}
	st := s.streams[t.stream]
	return st != nil && s.trialData(st) && s.pipeUsable(q, false) && s.replicaRoom() >= s.trialNeed(t)
}

func (s *Session) writeTrial(d *decision, w *recWriter) {
	q := d.p
	if !s.trialReady(q) || !s.validTrial(d.g, s.mp.trial) || !d.open || !d.usable || d.tier > d.g.last || d.lane.lane != 0 && !q.out.dataLane(d.lane) || w.dataHeld() {
		return
	}
	t := s.mp.trial
	st := s.streams[t.stream]
	sp := &st.snd
	if t.left == 0 {
		t.left = s.trialTrain(t)
		t.trains++
		if t.first == 0 {
			t.first = max(1, s.now)
		}
	}
	t.fund = 0
	n := min(t.left, t.limit-t.used, s.replicaRoom())
	for n > 0 && !w.dataHeld() {
		base := max(sp.preLen, sp.q.base)
		start := max(base, sp.sent-min(sp.sent, t.limit-t.used))
		if t.cursor > 0 {
			start = max(base, t.cursor)
		}
		gap := sp.mps.acked.firstGap(min(start, sp.sent), sp.sent)
		if gap.lo >= sp.sent {
			return // the train goes on with what is sent next
		}
		sent, _, ok := s.writeCopy(q, w, st, gap.lo, min(n, gap.hi-gap.lo), false, true)
		if !ok || sent == 0 {
			return
		}
		t.cursor, t.used = gap.lo+sent, t.used+sent
		t.left -= min(t.left, sent)
		n -= sent
	}
}
