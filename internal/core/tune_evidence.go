package core

// A trial that gained nothing is undone and pauses the next. A trial lasts a
// few windows, so pauses count windows as well as time. The short pause is
// for a recent best that has changed by a quarter since: a sender that a longer path
// limits slows down once its trial is undone. The long one covers a change
// that leaves the rate alone.
const (
	changedPause   = Second
	changedWindows = 16
	steadyPause    = 10 * Second
	steadyWindows  = 64
)

// deliveryEvidence decides from present facts alone whether a larger window
// helps: the sender ran out of credit in two full windows in a row, and the
// delivery rate rises once the window is doubled. It covers what the RTT
// minimum misses, a path that became longer after the minimum was taken.
//
// A measurement opens with an arrival, whose bytes took no measured time,
// and ends with the arrival that completes a full window after it. The next
// one starts there. A trial has to beat the best of the last eight: fewer
// let a path of varying speed pass for a gain, and older ones may stem from
// another path.
type deliveryEvidence struct {
	at, tried     Time
	bytes, window uint64
	cut           uint64     // the first limit of the present window
	from          uint64     // the window before the last trial
	floor         uint64     // while undoing: the credit offered when the undo began
	rates         [8]float64 // the latest delivery rates, bytes/s
	next          uint8
	plain         float64 // the recent best when a trial gained nothing
	idle          uint8   // full windows of the present pause
	limited       uint8   // full windows in a row that ran out of credit, up to 2
	settling      bool    // grown, and the larger limit is not sent yet
	open          bool
	blocked       bool // out of credit in the open measurement
	validating    bool
	paused        bool
	undo          bool
}

func (d *deliveryEvidence) data(now Time, off, n, w uint64) {
	if w == 0 || d.settling || off <= d.cut {
		return
	}
	if d.window != w {
		d.window, d.open, d.limited = w, false, 0
	}
	if !d.open {
		d.at, d.bytes, d.open, d.blocked = now, 0, true, false
		return
	}
	d.bytes += min(n, off-d.cut)
	el := now.Sub(d.at)
	if d.bytes < w || el <= 0 {
		return
	}
	rate := float64(d.bytes) * 1e9 / float64(el)
	if d.blocked {
		d.limited = min(d.limited+1, 2)
	} else {
		d.limited = 0
	}
	d.at, d.bytes, d.blocked = now, 0, false
	before := d.best()
	d.rates[d.next%8] = rate
	d.next++
	switch {
	case d.validating:
		d.validating = false
		// Doubling a window that limits the sender doubles its rate. An
		// eighth of the added share tells a gain from ordinary variation.
		if gain := min(float64(w-d.from)/float64(d.from), 1) / 8; rate < before*(1+gain) {
			d.paused, d.undo = true, true
			d.idle, d.tried, d.plain = 0, now, d.best()
		} else {
			d.limited *= 2 // still blocked: the next trial is due at once
		}
	case d.paused:
		d.idle = min(d.idle+1, steadyWindows)
		since, best := now.Sub(d.tried), d.best()
		changed := best < d.plain*3/4 || best > d.plain*5/4
		if changed && d.idle >= changedWindows && since >= changedPause ||
			d.idle >= steadyWindows && since >= steadyPause {
			d.paused = false
		}
	}
}

func (d *deliveryEvidence) best() float64 {
	return max(d.rates[0], d.rates[1], d.rates[2], d.rates[3], d.rates[4], d.rates[5], d.rates[6], d.rates[7])
}

func (d *deliveryEvidence) last() float64 { return d.rates[(d.next-1)%8] }

// outOfCredit records that the sender used all of limit.
func (d *deliveryEvidence) outOfCredit(limit uint64) {
	if !d.settling && limit >= d.cut {
		d.blocked = true
	}
}

// ready reports that a trial of a larger window is due. A window that takes
// about the target's own horizon to deliver works as intended: there a
// blocked sender means a queue that the window bounds. A rate below half the
// recent best cannot win a trial yet.
func (d *deliveryEvidence) ready(horizon Duration) bool {
	last := d.last()
	return d.limited == 2 && !d.validating && !d.paused && !d.undo &&
		float64(d.window)*1e9 > last*float64(horizon)*17/16 && 2*last > d.best()
}

// revert undoes an unsuccessful trial of window w: it returns the window for
// the credit released so far. The window falls back as the reader releases
// data, so the credit offered already stands.
func (d *deliveryEvidence) revert(released, w uint64) uint64 {
	if !d.undo {
		return w
	}
	if d.floor == 0 {
		d.floor = released + w
	}
	w = min(w, max(d.from, d.floor-min(d.floor, released)))
	if w <= d.from {
		d.undo, d.floor = false, 0
	}
	return w
}

// grew starts over at window w. The burst that fills the larger window says
// nothing about the rate it sustains, so measuring waits for data beyond the
// first limit that carries it. A trial on top of an open one extends it.
func (d *deliveryEvidence) grew(from, w uint64, trial bool) {
	if trial && !d.validating && !d.undo {
		d.from = from
	}
	d.validating = trial
	d.window, d.settling, d.open, d.limited, d.undo, d.floor = w, true, false, 0, false, 0
}

// reset forgets every observation. A trial it interrupts is undone.
func (d *deliveryEvidence) reset() {
	*d = deliveryEvidence{cut: d.cut, settling: d.settling, from: d.from, floor: d.floor, undo: d.undo || d.validating}
}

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
	s.tn.owner = nil
}

// growthStale reports that the trial a session window growth was asked for
// is no longer due.
func (s *Session) growthStale() bool {
	t := s.tn.owner
	return t != nil && !t.delivery.ready(s.tuneHorizon(t))
}

// dropTuner ends the tuning of a stream that needs no more credit.
func (s *Session) dropTuner(r *recvPart) {
	if r.tune != nil && s.tn.owner == r.tune {
		s.cancelGrowth()
	}
	r.tune = nil
}

func (s *Session) pathChange() {
	s.tn.path++
	s.cancelGrowth()
}

// Invalidate idle scopes lazily. Even a pressure transition that ended
// between two owner turns invalidates the old credit generation.
func (s *Session) refreshEvidence(t *tuner) {
	var seq uint64
	if b := s.cfg.Budget; b != nil {
		seq = b.sequence.Load()
	}
	if t.path == s.tn.path && t.pressure == seq {
		return
	}
	if t == s.conn.tune {
		s.cancelGrowth()
	}
	t.delivery.reset()
	t.pressure = seq
	if t.path != s.tn.path {
		t.path = s.tn.path
		t.rates = [4]float64{}
		t.started = false
		t.rttSeenMask = 0
	}
}
