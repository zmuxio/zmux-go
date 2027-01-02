package core

// Receive-window auto-tuning. A window bounds the memory unread data can
// take. An application that reads everything that arrived leaves none, so
// its windows double until they exceed what the sender can use, or the
// budget or a configured cap ends the growth. A reader that falls behind
// keeps its window.

const (
	// A window doubles once a quarter of it was read, the share at which
	// credit goes out. What a sender may have sent then at least triples
	// per round trip, ahead of any startup growth.
	growthShare = 4
	// A quarter read within this many round trips lets the window grow. It
	// ends at eight to sixteen round trips of the reader's rate, so that a
	// path whose round trip rises has the credit already.
	growthTrips = 2
)

// windowUse is the progress of one window towards its next growth: the
// bytes read when the period began, and when it ends. The end is Never
// once the peer reported that it used up the window.
type windowUse struct {
	from  uint64
	until Time
}

// startUse begins a period. Before the first round trip sample it covers
// one instant.
func (s *Session) startUse(u *windowUse, read uint64) {
	u.from, u.until = read, s.now.Add(growthTrips*s.roundTrip())
}

// advanceUse precedes a read. A period that is over, as after a pause,
// tells nothing about the present pace.
func (s *Session) advanceUse(u *windowUse, read uint64) {
	if s.now > u.until {
		s.startUse(u, read)
	}
}

// The most recent bootstrap observation is a fallback until PIPE_ACK.
type rttSeed struct {
	v    Duration
	has  bool
	ping bool
	validity
}

// due reports that the window should grow.
func (u *windowUse) due(read, w uint64) bool {
	return read-u.from >= (w+growthShare-1)/growthShare
}

// roundTrip is the longest of the pipes' minimum round trips, zero while
// none is known. A minimum leaves out the queue, which a larger window
// lengthens; one left behind by a longer path only delays growth until the
// peer runs out of credit.
func (s *Session) roundTrip() Duration {
	if s.mp == nil {
		// Even an old reading of the carrier, as after a pause, will do.
		if c := s.bootstrapPath().carrier; c.has {
			return c.v
		}
	}
	var d Duration
	for _, p := range s.pipes {
		if p.retired() || p.mp == nil && p.out == nil {
			continue
		}
		if r := p.rtt(); r.has {
			d = max(d, r.min)
		}
	}
	if d == 0 {
		d = s.ping.lastRTT
	}
	return d
}

// kernelMinimum is the last minimum the carrier's kernel gave. The kernel
// keeps it for the connection, whatever network that runs over: after a change
// of path the same value (old) says nothing until the kernel replaces it.
type kernelMinimum struct {
	v          Duration
	known, old bool
}

// tuneState is the session's window growth.
type tuneState struct {
	before *pathState // carrier reading before bootstrap

	proposal uint64 // session window growth awaiting the predicate
	obsolete bool
	paused   bool // growth paused from the buffer cap until below half
	asking   bool
}

func (s *Session) bootstrapPath() *pathState {
	if p := s.pipe(0); p != nil {
		return p.path()
	}
	if s.tn.before == nil {
		s.tn.before = new(pathState)
	}
	return s.tn.before
}

// SetCarrierMinRTT reports the bootstrap carrier's minimum RTT (TCP_INFO
// tcpi_min_rtt and equivalents). Zero is a sample; a carrier that reports
// none does not call it.
func (s *Session) SetCarrierMinRTT(d Duration) {
	s.bootstrapPath().seed(s.now, d, true)
}

func (s *Session) tunePingSample(d Duration) {
	if s.mp == nil {
		s.bootstrapPath().seedPing(d, s.now)
	}
}

func (x *pathState) seedPing(d Duration, now Time) {
	if !x.carrier.has && (!x.carrier.ping || d <= x.carrier.v) || !x.carrier.holds(now) {
		x.seed(now, d, false)
	}
}

// seed takes a round trip of the carrier, or else of a PING.
func (x *pathState) seed(now Time, d Duration, kernel bool) {
	if kernel {
		if k := &x.kernel; k.old && d == k.v {
			return
		}
		x.kernel = kernelMinimum{v: d, known: true}
	}
	since := now
	if c := &x.carrier; (c.has || c.ping) && c.has == kernel && absolute(d-c.v) <= x.u {
		since = c.changed
	}
	x.carrier.v, x.carrier.has, x.carrier.ping = d, kernel, !kernel
	x.carrier.adopt(now, since, x.reportTerm(d))
}

// SetPipeCarrierMinRTT records local measurements, including measured
// zero. An absent minimum is never filled in from the sender's clock.
func (s *Session) SetPipeCarrierMinRTT(id uint64, d Duration) {
	if id == 0 {
		s.SetCarrierMinRTT(d)
		return
	}
	if p := s.pipe(id); p != nil && p.in != nil {
		p.path().seed(s.now, d, true)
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

// tuneRead follows a read of n bytes from st. Windows only grow when it
// leaves no data waiting, whatever other streams leave unread. Short
// streams count for the session only while the peer reports that the
// session holds it back: they fit their own windows, and their sum says
// nothing about how many are under way at once.
func (s *Session) tuneRead(st *Stream, n uint64) {
	r, c := &st.rcv, &s.conn
	initial, limit := s.ReceiveWindow(st)
	s.advanceUse(&r.use, r.readOff-n)
	if c.use.until == Never || r.readOff >= initial/growthShare {
		s.advanceUse(&c.use, c.taken)
		c.taken += n
	}
	if r.readOff < r.arrived.prefix() {
		return
	}
	stream := !r.finKnown && r.use.due(r.readOff, r.window)
	// Session credit returns on receipt, so a session seldom runs out of
	// it, even if its window is all that holds back the stream's.
	conn := c.use.due(c.taken, c.win) || stream && doubled(r.window, limit) > c.win
	if !conn && !stream || !s.mayGrow() {
		return
	}
	// The session window goes first: it backs what the stream may take.
	if conn {
		s.startUse(&c.use, c.taken)
		s.growConnWindow(doubled(c.win, s.cfg.ConnWindowCap))
	}
	if stream {
		s.startUse(&r.use, r.readOff)
		s.growStreamWindow(st, doubled(r.window, limit))
	}
}

func doubled(w, limit uint64) uint64 {
	if limit != 0 {
		return max(w, min(2*w, limit))
	}
	return 2 * w
}

// mayGrow reports that neither memory pressure nor the buffer cap holds
// back window growth. Having reached the cap, it waits for half of it.
func (s *Session) mayGrow() bool {
	c := s.conn.buffered
	s.tn.paused = s.tn.paused && c >= s.bufferCap()/2
	return !s.tn.paused && !s.underPressure()
}

func (s *Session) growStreamWindow(st *Stream, w uint64) {
	r := &st.rcv
	s.settleHeld()
	if s.cfg.receiveHold == 0 {
		w = min(w, s.conn.win)
	} else {
		w = min(w, s.conn.funded)
	}
	if w > r.window {
		s.localWindowChanged(st, r.window, w)
		r.window = w
	}
}

// growConnWindow raises the session window to w, or proposes it to the
// application's predicate (allow_connection_window_increase), which runs
// outside every lock; its answer applies if the proposal is still current.
func (s *Session) growConnWindow(w uint64) {
	c := &s.conn
	// Take complete automatic steps only. Truncating each target to
	// the last free position would leave no slack for a second record
	// in the same read batch. Revalidate approved steps at commit.
	if w <= c.win || w > s.connAllowance() || !s.leavesRoom(w) {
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

// leavesRoom keeps a quarter of a listener's budget, the part that must be
// free again for pressure to end, out of window growth. Credit cannot be
// taken back, so growth up to the limit would lock out later sessions.
func (s *Session) leavesRoom(w uint64) bool {
	b := s.cfg.Budget
	if s.cfg.receiveHold == 0 || b.receiveAdmission == 0 || b.Limit() == UnlimitedBudget {
		return true
	}
	more := (w - min(w, s.conn.funded)) * receiveCreditCost
	return satAdd(b.Used(), more) <= b.Limit()-b.Limit()/4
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

func (s *Session) cancelProposal() {
	s.tn.proposal = 0
	if s.tn.asking {
		s.tn.obsolete = true
	}
}

// cancelGrowth drops a session window growth that waits for the application
// or for memory. What still calls for it asks again.
func (s *Session) cancelGrowth() {
	s.cancelProposal()
	c := &s.conn
	c.growWait.Cancel()
	c.growTo, c.growWait = 0, nil
}
