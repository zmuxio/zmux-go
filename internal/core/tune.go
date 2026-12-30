package core

// Receive-window auto-tuning: each window is the arrival rate times
// max(K x RTT_min, B). It does not follow a falling rate. A blocked sender
// also gets trials of twice the window; one without a gain is undone. One
// tuner per scope (a stream's receiving part, the session), allocated with
// the scope's first data.

const (
	tuneK     = 4
	rateFloor = Millisecond
)

// tuner is the auto-tuning state of one scope.
type tuner struct {
	path, pressure uint64
	rates          [4]float64  // arrival-rate samples, bytes/s
	rttSeen        [4]Duration // multipath: largest pipe_min_rtt per rate interval
	idx            int
	t0, last       Time
	off0           uint64
	delivery       deliveryEvidence
	rttSeenMask    uint8 // one presence bit per slot; zero is a valid sample
	started        bool
}

// minFilter is a 300 s windowed minimum that keeps its value while no
// sample arrives.
type minFilter struct {
	v   Duration
	at  Time
	has bool
}

func (m *minFilter) update(d Duration, now Time) {
	if !m.has || d <= m.v || now.Sub(m.at) > 300*Second {
		m.v, m.at, m.has = d, now, true
	}
}

// tuneState is the session's RTT input.
type tuneState struct {
	path          uint64
	carrierMin    Duration // the carrier's own minimum RTT, valid when hasCarrierMin
	independent   minFilter
	proposal      uint64 // session window growth awaiting the predicate
	owner         *tuner // whose trial the pending session window growth serves, if any
	obsolete      bool
	hasCarrierMin bool
	paused        bool // growth paused from the buffer cap until below half
	asking        bool
}

// SetCarrierMinRTT reports the bootstrap carrier's minimum RTT (TCP_INFO
// tcpi_min_rtt and equivalents). Zero is a sample; a carrier that reports
// none does not call it.
func (s *Session) SetCarrierMinRTT(d Duration) {
	if s.mp == nil && s.tn.hasCarrierMin && s.tn.carrierMin != d {
		s.pathChange()
	}
	s.tn.carrierMin, s.tn.hasCarrierMin = d, true
}

func (s *Session) tunePingSample(d Duration) {
	prev := s.tn.independent
	s.tn.independent.update(d, s.now)
	if s.mp == nil && !s.tn.hasCarrierMin && prev.has && prev.v != s.tn.independent.v {
		s.pathChange()
	}
}
func (s *Session) tuneAckSample(d Duration) { s.tunePingSample(d) }

// SetPipeCarrierMinRTT records local measurements, including measured
// zero. An absent minimum is never filled in from the sender's clock.
func (s *Session) SetPipeCarrierMinRTT(id uint64, d Duration) {
	if id == 0 {
		s.SetCarrierMinRTT(d)
		return
	}
	if p := s.pipe(id); p != nil && p.in != nil {
		p.in.carrierMin, p.in.hasCarrierMin = d, true
	}
}

// A standby contributes its own evidence on takeover. It does not
// activate a tier, and cannot be activated by a different pipe.
func (s *Session) receiveTierRTT(p *Pipe) (Duration, bool) {
	if !mayReceive(p) || p.mp == nil {
		return 0, false
	}
	best, ok := s.pipeMinRTT(p)
	if p.mp.recvStandby || p.mp.keepaliveOnly() {
		return best, ok
	}
	for _, q := range s.pipes {
		a := q.mp
		if q == p || a == nil || !mayReceive(q) || a.keepaliveOnly() || a.recvStandby || a.recvPrio != p.mp.recvPrio {
			continue
		}
		if v, has := s.pipeMinRTT(q); has {
			best, ok = max(best, v), true
		}
	}
	return best, ok
}

func (s *Session) localMinimum(p *Pipe) (Duration, bool) {
	if p.id == 0 && s.tn.hasCarrierMin {
		return s.tn.carrierMin, true
	}
	if p.in != nil && p.in.hasCarrierMin {
		return p.in.carrierMin, true
	}
	if p.out != nil && p.mp.rtt.has {
		return p.mp.rtt.min, true
	}
	return 0, false
}

func (s *Session) pipeMinRTT(p *Pipe) (Duration, bool) {
	if v, ok := s.localMinimum(p); ok || p.out != nil || p.mp.fate == 0 {
		return v, ok
	}
	var best Duration
	var ok bool
	for _, q := range s.pipes {
		if q == p || q.mp == nil || q.out == nil || q.mp.retired || !q.mp.liveOut() || q.mp.fate != p.mp.fate || q.mp.joinerLocal != p.mp.joinerLocal {
			continue
		}
		if v, has := s.localMinimum(q); has {
			best, ok = max(best, v), true
		}
	}
	return best, ok
}

func (s *Session) tuneBaseRTT(t *tuner) (Duration, bool) {
	if s.mp != nil {
		var m Duration
		ok := false
		for i, v := range t.rttSeen {
			if t.rttSeenMask&(1<<i) != 0 {
				m, ok = max(m, v), true
			}
		}
		return m, ok
	}
	if s.tn.hasCarrierMin {
		return s.tn.carrierMin, true
	}
	return s.tn.independent.v, s.tn.independent.has
}

// Only new positions supply path evidence. A gap fill cannot advance
// a rate interval or complete a credit sample.
func (s *Session) tuneScopeData(t *tuner, off, n, w uint64, advance bool) {
	now := s.now
	if now < t.last {
		return
	}
	s.refreshEvidence(t)
	iv := rateFloor
	if r, ok := s.tuneBaseRTT(t); ok {
		iv = max(iv, r)
	}
	if (t.started || t.rttSeenMask != 0) && now.Sub(t.last) >= MulD(iv, 4) {
		t.started = false
		t.rttSeenMask = 0
		t.rates = [4]float64{}
	}
	t.last = now
	if s.mp != nil {
		if d, ok := s.receiveTierRTT(s.rxPipe); ok {
			mask := uint8(1) << t.idx
			if t.rttSeenMask&mask == 0 || d > t.rttSeen[t.idx] {
				t.rttSeen[t.idx] = d
				t.rttSeenMask |= mask
			}
		}
	}
	if !advance {
		return
	}
	if d, ok := s.tuneBaseRTT(t); ok {
		iv = max(rateFloor, d)
	}
	t.delivery.data(now, off, n, w)
	if !t.started {
		t.started, t.t0, t.off0 = true, now, off
		return
	}
	if el := now.Sub(t.t0); el >= iv {
		t.idx = (t.idx + 1) % len(t.rates)
		t.rates[t.idx] = float64(off-t.off0) * 1e9 / float64(el)
		t.rttSeenMask &^= 1 << t.idx
		t.t0, t.off0 = now, off
	}
}

// tuneHorizon is the time of arrivals that the scope's window should hold.
func (s *Session) tuneHorizon(t *tuner) Duration {
	base, _ := s.tuneBaseRTT(t)
	return max(s.cfg.LatencyBudget, MulD(base, tuneK))
}

// tuneGrow is on_update's window rule: the new window, and whether it is a
// trial.
func (s *Session) tuneGrow(t *tuner, window, maxWindow uint64) (uint64, bool) {
	if s.tn.paused || s.underPressure() || s.conn.buffered >= s.bufferCap() {
		return window, false
	}
	ceiling := 2 * window
	if maxWindow != 0 {
		ceiling = min(ceiling, maxWindow)
	}
	if ceiling <= window {
		return window, false
	}
	horizon := s.tuneHorizon(t)
	target := max(t.rates[0], t.rates[1], t.rates[2], t.rates[3]) * float64(horizon) / 1e9
	switch {
	case target >= float64(ceiling):
		return ceiling, false
	case t.delivery.ready(horizon):
		return ceiling, true
	}
	return max(window, uint64(target)), false
}

// outOfCredit records that the sender used all of limit in the scope.
func (t *tuner) outOfCredit(limit uint64) {
	if t != nil {
		t.delivery.outOfCredit(limit)
	}
}

// sent records an advertised limit that raised old.
func (t *tuner) sent(old, limit uint64, exhausted bool) {
	if exhausted {
		t.outOfCredit(old)
	}
	if t.delivery.settling {
		t.delivery.cut, t.delivery.settling = limit, false
	}
}

// connAllowance settles turnover first and quotes the remaining growth.
func (s *Session) connAllowance() uint64 {
	c := &s.conn
	if s.cfg.receiveHold != 0 {
		s.settleHeld()
		n, _ := s.receiveGrowth(^uint64(0), false)
		return c.funded + n
	}
	if sb := s.cfg.Budget; sb != nil {
		limit := sb.Limit()
		if limit == UnlimitedBudget {
			return ^uint64(0)
		}
		if u := sb.Used(); u < limit {
			return c.win + (limit - u)
		}
		return c.win
	}
	return ^uint64(0)
}

// tuneData feeds a stream's highest received offset to its and the
// session's tuner: with multipath a frame may end below it, and a lower
// offset would make a rate sample of the wrapped difference.
func (s *Session) tuneData(st *Stream, n uint64, streamHigh, connHigh bool) {
	if n == 0 {
		return
	}
	r := &st.rcv
	end := r.highest
	if r.tune == nil && end >= r.window/4 {
		// A stream gets its tuner once it carried a quarter of its window:
		// one that exchanges small messages never needs a larger window.
		r.tune = &tuner{}
	}
	if r.tune != nil {
		s.tuneScopeData(r.tune, end, n, r.window, streamHigh)
	}
	c := &s.conn
	if c.tune == nil && c.recv >= c.win/4 {
		c.tune = &tuner{} // likewise for the session
	}
	if c.tune != nil {
		s.tuneScopeData(c.tune, c.recv, n, c.win, connHigh)
	}
	if s.growthStale() {
		s.cancelGrowth()
	}
	cp := s.bufferCap()
	switch {
	case c.buffered >= cp:
		s.tn.paused = true
	case s.tn.paused && c.buffered < cp/2:
		s.tn.paused = false
	}
}

// tuneConsume lifts the pause once the buffer fell below half its cap.
func (s *Session) tuneConsume() {
	if s.tn.paused && s.conn.buffered < s.bufferCap()/2 {
		s.tn.paused = false
	}
}

// tuneStreamUpdate grows a stream window before an update and records it.
func (s *Session) tuneStreamUpdate(st *Stream) {
	r := &st.rcv
	if r.tune == nil {
		return
	}
	maxW := s.cfg.StreamWindowCap
	if x := st.ext; x != nil && x.initWin != 0 {
		maxW = x.maxWin
	}
	s.refreshEvidence(r.tune)
	if w := r.tune.delivery.revert(r.readOff, r.window); w != r.window {
		s.localWindowChanged(st, r.window, w)
		r.window = w
	}
	w, trial := s.tuneGrow(r.tune, r.window, maxW)
	if w == r.window {
		return
	}
	// The session window goes first, to at least 1.5 x the stream window:
	// it backs what the stream may take.
	cw := min(2*s.conn.win, w+w/2)
	if s.cfg.ConnWindowCap > 0 {
		cw = min64(cw, s.cfg.ConnWindowCap)
	}
	var owner *tuner
	if trial {
		owner = r.tune
	}
	// While the session tries a larger window itself, that one has to do.
	if t := s.conn.tune; !trial || t == nil || !t.delivery.validating {
		s.growConnWindow(cw, owner)
	}
	s.settleHeld()
	if s.cfg.receiveHold == 0 {
		w = min(w, s.conn.win)
	} else {
		w = min(w, s.conn.funded)
	}
	if w > r.window {
		r.tune.delivery.grew(r.window, w, trial)
		s.localWindowChanged(st, r.window, w)
		r.window = w
	}
}

// tuneConnUpdate grows the session window before an update.
func (s *Session) tuneConnUpdate() {
	c := &s.conn
	if c.tune == nil {
		return
	}
	s.refreshEvidence(c.tune)
	if w := c.tune.delivery.revert(c.rel, c.win); w != c.win {
		// What the application or the budget was asked for counted from the
		// larger window.
		s.cancelGrowth()
		c.win = w
	}
	w, trial := s.tuneGrow(c.tune, c.win, s.cfg.ConnWindowCap)
	var owner *tuner
	if trial {
		owner = c.tune
	}
	s.growConnWindow(w, owner)
}

// growConnWindow raises the session window to w, or proposes it to the
// application's predicate (allow_connection_window_increase), which runs
// outside every lock; its answer applies if the proposal is still current.
func (s *Session) growConnWindow(w uint64, owner *tuner) {
	c := &s.conn
	// Take complete automatic steps only. Truncating each target to
	// the last free position would leave no slack for a second record
	// in the same read batch. Revalidate approved steps at commit.
	if w <= c.win || w > s.connAllowance() {
		return
	}
	if s.cfg.WindowPredicate {
		if w > s.tn.proposal {
			if s.tn.asking {
				s.tn.obsolete = true
			}
			s.tn.proposal, s.tn.owner = w, owner
		}
		return
	}
	s.tn.owner = owner
	s.applyConnWindow(w)
}

// WindowProposal returns a pending session window growth for the
// predicate: the proposed window and the increase.
func (s *Session) WindowProposal() (uint64, uint64, bool) {
	p := s.tn.proposal
	if p <= s.conn.win || s.tn.asking {
		return 0, 0, false
	}
	if p > s.connAllowance() {
		s.cancelProposal()
		return 0, 0, false
	}
	s.tn.obsolete = false
	s.tn.asking = true
	return p, p - s.conn.win, true
}

// ApplyWindowProposal applies the predicate's answer for proposal w.
func (s *Session) ApplyWindowProposal(w uint64, ok bool) {
	s.tn.asking = false
	if t := s.conn.tune; t != nil {
		s.refreshEvidence(t)
	}
	if s.tn.obsolete || s.tn.proposal != w {
		return // superseded: asked again with the newer proposal
	}
	s.cancelProposal()
	if ok {
		s.applyConnWindow(w)
	}
}

func (s *Session) applyConnWindow(w uint64) {
	c := &s.conn
	if w <= c.win || s.state >= StateClosing {
		return
	}
	if s.growthStale() {
		s.cancelGrowth()
		return
	}
	s.settleHeld()
	if s.underPressure() {
		s.reclaimReceiveWindow()
		return
	}
	if s.cfg.receiveHold != 0 {
		// Growth is optional; opening a local stream is not: growth leaves
		// the funding of the next local open in the budget.
		if w > c.funded {
			w = max(w, c.growTo)
			c.growWait.Cancel()
			n, wait := s.receiveGrowth(w-c.funded, true)
			c.funded += n
			c.growTo, c.growWait = 0, wait
			if wait != nil {
				c.growTo = w
			}
		}
		w = min(w, c.funded)
	}
	if w > c.win {
		if t := c.tune; t != nil {
			t.delivery.grew(c.win, w, s.tn.owner != nil)
		}
		c.win = w
	}
	s.connCreditChanged()
}

// Reclaim backing under pressure only as old, already advertised credit
// settles. A limit update by itself leaves existing grants live.
func (s *Session) reclaimReceiveWindow() {
	b := s.cfg.Budget
	if b == nil || s.cfg.receiveHold == 0 || s.state >= StateClosing {
		return
	}
	c := &s.conn
	if b.Pressure() {
		if c.tune != nil {
			c.tune.delivery.reset()
		}
		// Reclaim the shortfall to the hysteresis exit, once against the
		// funded amount. Outstanding grants remain backed until consumed.
		limit := b.Limit()
		threshold := limit - limit/4
		used := b.Used()
		if used >= threshold {
			excess := used - threshold + 1
			retire := (excess + receiveCreditCost - 1) / receiveCreditCost
			c.win = min(c.win, max(s.initConnWin, c.funded-min(c.funded, retire)))
		}
		s.cancelGrowth()
	}
	if c.funded > c.win {
		// Buffered bytes that released their credit carry their own backing.
		keep := max(c.win, c.adv-min(c.adv, c.settled+(c.buffered-c.held)))
		if keep < c.funded {
			s.shrinkReceive(c.funded - keep)
			c.funded = keep
		}
	}
}

// HasWindowProposal reports a session window growth awaiting the predicate.
func (s *Session) HasWindowProposal() bool { return s.tn.proposal > s.conn.win && !s.tn.asking }
