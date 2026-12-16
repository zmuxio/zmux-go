package core

// Receive-window auto-tuning:
// each window is the arrival rate times max(K x RTT_min, B) and never
// shrinks. One tuner per scope (a stream's receiving part, the session),
// allocated with the scope's first data.

const (
	tuneK     = 4
	rateFloor = Millisecond
)

// tuner is the auto-tuning state of one scope.
type tuner struct {
	path, pressure uint64
	rates          [4]float64  // arrival-rate samples, bytes/s
	rttSeen        [4]Duration // multipath: largest pipe_min_rtt per rate interval
	// loopSeen is the smallest blocked credit-loop sample per rate
	// interval: a round trip with none of this scope's data queued at
	// the sender, so a queue cannot raise it.
	loopSeen                                                     [4]Duration
	idx                                                          int
	n                                                            int // samples taken (up to 4 counted)
	t0                                                           Time
	off0                                                         uint64
	pend                                                         []tunePending
	last                                                         Time
	high, advertised, delivered, firstBytes, generation, barrier uint64
	crossed, firstInterval, exhaustions                          int
	duration                                                     Duration
	delivery                                                     deliveryEvidence
	started                                                      bool
	// The masks have one presence bit per slot; zero is a valid sample.
	rttSeenMask, loopSeenMask uint8
	fresh, trial              bool
}

type tunePending struct {
	oldLimit              uint64
	sentAt                Time
	blocked, exhausted    bool
	generation, delivered uint64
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
	path                 uint64
	carrierMin           Duration // the carrier's own minimum RTT, valid when hasCarrierMin
	loopMin, independent minFilter
	proposal             uint64 // session window growth awaiting the predicate
	obsolete             bool
	hasCarrierMin        bool
	paused               bool // growth paused from the buffer cap until below half
	asking               bool
}

func (s *Session) tuneOn() bool { return !s.cfg.NoAutotune }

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
	s.tn.loopMin.update(d, s.now)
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
	if t.started && len(t.pend) == 0 && now.Sub(t.last) >= MulD(iv, 4) {
		t.invalidate()
		t.started = false
		t.rttSeenMask = 0
		t.rates = [4]float64{}
		t.delivery.bytes, t.delivery.window, t.delivery.reference = 0, 0, 0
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
	t.delivered += n
	t.delivery.data(now, off, n, w)
	t.high = off
	crossed := 0
	var eligible *tunePending
	for i := range t.pend {
		p := &t.pend[i]
		if off <= p.oldLimit {
			break
		}
		crossed++
		if p.generation <= t.barrier || now < p.sentAt || !p.blocked {
			continue
		}
		eligible = p
	}
	if crossed != 0 {
		if t == s.conn.tune && t.trial {
			s.cancelProposal()
		}
		t.fresh = eligible != nil
		if eligible != nil {
			if eligible.exhausted {
				if t.exhaustions == 0 || t.n-t.firstInterval >= len(t.rates) {
					t.firstInterval, t.firstBytes, t.exhaustions = t.n, eligible.delivered, 0
				}
				t.exhaustions++
			}
			d := now.Sub(eligible.sentAt)
			t.duration, t.crossed = d, t.n
			if s.mp == nil {
				s.tn.loopMin.update(d, now)
			}
			mask := uint8(1) << t.idx
			if t.loopSeenMask&mask == 0 || d < t.loopSeen[t.idx] {
				t.loopSeen[t.idx] = d
				t.loopSeenMask |= mask
			}
		}
		t.pend = t.pend[:copy(t.pend, t.pend[crossed:])]
		if len(t.pend) == 0 {
			releaseObservations(s, &t.pend)
		}
	}
	if !t.started {
		t.started, t.t0, t.off0 = true, now, off
		return
	}
	if el := now.Sub(t.t0); el >= iv {
		t.idx = (t.idx + 1) % len(t.rates)
		t.rates[t.idx] = float64(off-t.off0) * 1e9 / float64(el)
		t.rttSeenMask &^= 1 << t.idx
		t.loopSeenMask &^= 1 << t.idx
		t.n++
		t.t0, t.off0 = now, off
	}
}

// grow is on_send_update's window rule; it returns the new window.
func (s *Session) tuneGrow(t *tuner, window, maxWindow, allowance uint64) uint64 {
	if t == nil {
		return window
	}
	s.refreshEvidence(t)
	fresh := t.fresh
	t.fresh = false
	if t.n == 0 || s.tn.paused || s.underPressure() || s.conn.buffered >= s.bufferCap() {
		return window
	}
	var r float64
	for _, x := range t.rates {
		r = max(r, x)
	}
	base, _ := s.tuneBaseRTT(t)
	target := r * float64(max(s.cfg.LatencyBudget, MulD(base, tuneK))) / 1e9
	t.fresh = fresh
	proposal := t.proposal(base, r, window)
	t.fresh = false
	ceiling := min(2*window, allowance)
	if maxWindow != 0 {
		ceiling = min(ceiling, maxWindow)
	}
	goal := max(target, proposal)
	if goal <= float64(window) || ceiling <= window {
		return window
	}
	if goal < float64(ceiling) {
		ceiling = uint64(goal)
	}
	if ceiling > window {
		t.trial = target < float64(ceiling)
		if t != s.conn.tune {
			t.grew(ceiling, t.trial, s.now)
		}
	}
	return max(window, ceiling)
}

// Freeze eligibility and exhaustion independently at the credit write.
func (t *tuner) sent(s *Session, oldLimit, limit uint64, now Time, exhausted, blocked bool) {
	if limit <= oldLimit || limit <= t.advertised {
		return
	}
	t.generation++
	t.advertised = limit
	if n := len(t.pend); n == cap(t.pend) && !observationRoom(s, &t.pend, max(1, 2*n)) {
		// The credit is already on the wire. Do not infer a fresh
		// blocked interval by crossing a missing generation.
		t.invalidate()
		releaseObservations(s, &t.pend)
		if t == s.conn.tune {
			s.cancelProposal()
		}
		t.trial = false
		return
	}
	t.pend = append(t.pend, tunePending{oldLimit: oldLimit, sentAt: now, blocked: blocked || exhausted, exhausted: exhausted, generation: t.generation, delivered: t.delivered})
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
		if s.tn.proposal > c.win && c.tune.trial && (!c.tune.started || c.tune.n-c.tune.crossed >= len(c.tune.rates) || c.tune.fresh) {
			s.cancelProposal()
		}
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
	if !s.tuneOn() || r.tune == nil {
		return
	}
	maxW := s.cfg.StreamWindowCap
	if x := st.ext; x != nil && x.initWin != 0 {
		maxW = x.maxWin
	}
	s.settleHeld()
	allowance := s.conn.funded
	if s.cfg.receiveHold == 0 {
		allowance = s.connAllowance()
	}
	w := s.tuneGrow(r.tune, r.window, maxW, allowance)
	if w > r.window {
		s.localWindowChanged(st, r.window, w)
		r.window = w
		// The session window follows: at least 1.5 x the stream window.
		cw := min(2*s.conn.win, w+w/2)
		if s.cfg.ConnWindowCap > 0 {
			cw = min64(cw, s.cfg.ConnWindowCap)
		}
		s.growConnWindow(cw)
	}
}

// tuneConnUpdate grows the session window before an update.
func (s *Session) tuneConnUpdate() {
	c := &s.conn
	if !s.tuneOn() || c.tune == nil {
		return
	}
	s.growConnWindow(s.tuneGrow(c.tune, c.win, s.cfg.ConnWindowCap, ^uint64(0)))
}

// growConnWindow raises the session window to w, or proposes it to the
// application's predicate (allow_connection_window_increase), which runs
// outside every lock; its answer applies if the proposal is still current.
func (s *Session) growConnWindow(w uint64) {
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
			s.tn.proposal = w
		}
		return
	}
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
		c.win = w
		if t := c.tune; t != nil {
			t.grew(w, t.trial, s.now)
		}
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
			c.tune.invalidate()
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
		c.growWait.Cancel()
		c.growTo, c.growWait = 0, nil
		s.cancelProposal()
	}
	if c.funded > c.win && c.buffered == 0 && c.rx.queued == 0 {
		keep := max(c.win, c.adv-min(c.adv, c.settled))
		if keep < c.funded {
			s.shrinkReceive(c.funded - keep)
			c.funded = keep
		}
	}
}

// HasWindowProposal reports a session window growth awaiting the predicate.
func (s *Session) HasWindowProposal() bool { return s.tn.proposal > s.conn.win && !s.tn.asking }
