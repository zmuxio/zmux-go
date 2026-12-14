package core

func (s *Session) peerStreamCreditPending(t int) bool {
	return s.pend.maxStreams[t] || s.rem[t].resend || s.peerStreamGrowthReady(t)
}

// peerStreamNeedsGrowth uses the remaining advertised credit, so a peer
// using a small fraction of its grant leaves the rest of the budget free.
func (s *Session) peerStreamNeedsGrowth(t int) bool {
	r := &s.rem[t]
	return s.state < StateClosing && !s.ga.sent && !r.staged && !s.pend.maxStreams[t] &&
		r.initial < r.target && r.limit < maxStreamCount &&
		(r.activating || r.limit-r.opened <= r.initial/2)
}

func (s *Session) peerStreamGrowthReady(t int) bool {
	if !s.peerStreamNeedsGrowth(t) {
		return false
	}
	r := &s.rem[t]
	return r.wait == nil || budgetReleased(r.wait.Done())
}

// granted includes prepaid staged uni slots.
func (r *remoteCount) granted() uint64 { return max(r.initial, r.floor) }

func (s *Session) growPeerStreams(t int) {
	r := &s.rem[t]
	target := max(r.initial, min(r.target, maxStreamCount-r.discarded))
	want := target - r.initial
	if s.cfg.Budget != nil {
		window := s.cfg.Local.MaxStreamDataBidiRem
		if t == 1 {
			window = s.cfg.Local.MaxStreamDataUni
		}
		want = min(want, slotBatch(window, t))
	}
	n, paid, wait := s.grantSlots(0, want)
	r.wait = wait
	if paid {
		r.slots += n
	}
	r.initial += n
	s.receiveCapacityChanged()
	if r.activating && r.initial == r.target {
		r.activating = false
		r.floor = r.target
	}
	s.queuePeerStreamCredit(t)
}

func (s *Session) queuePeerStreamCredit(t int) bool {
	r := &s.rem[t]
	if !s.ga.sent && min(r.initial+r.discarded, maxStreamCount) > r.limit {
		s.pend.maxStreams[t] = true
		return true
	}
	return false
}

func (s *Session) discardPeerStream(t int) {
	r := &s.rem[t]
	r.discarded++
	if !s.ga.sent && !r.staged {
		if !r.activating && r.initial > r.floor && r.opened-r.discarded < (r.initial+1)/2 {
			r.initial--
			s.receiveCapacityChanged()
		}
		s.queuePeerStreamCredit(t)
	}
	// Issued credit must stay backed until the corresponding stream is
	// discarded, even when the desired concurrency has shrunk.
	keep := r.limit - r.discarded
	if !s.ga.sent && r.limit < maxStreamCount {
		keep = max(keep, r.granted())
	}
	if r.slots > keep {
		s.releaseSlots(r.slots - keep)
		r.slots = keep
	}
	if s.pend.maxStreams[t] || s.peerStreamGrowthReady(t) {
		s.wakeAllWriters()
	}
}

// MemoryWait contains independent release generations. Watching only
// one could strand a smaller grant when the other still cannot fit.
type MemoryWait struct {
	Slots                      [2]<-chan struct{}
	Window, Pressure, Turnover <-chan struct{}
}

func (s *Session) cancelReceiveWaits() {
	s.conn.turnWait.Cancel()
	s.conn.turnWait = nil
	s.conn.growWait.Cancel()
	s.conn.growTo, s.conn.growWait = 0, nil
	for i := range s.rem {
		s.rem[i].wait.Cancel()
		s.rem[i].wait = nil
	}
}

func (s *Session) MemoryWait() (wait MemoryWait) {
	if s.state >= StateClosing {
		return wait
	}
	if s.cfg.Budget != nil && (s.conn.funded > s.initConnWin || s.conn.growWait != nil) {
		changed := s.cfg.Budget.Changed()
		s.reclaimReceiveWindow()
		if s.conn.funded > s.initConnWin || s.conn.growWait != nil {
			wait.Pressure = changed
		}
	}
	if b := s.cfg.Budget; b != nil && s.conn.held != 0 && s.conn.buffered-s.conn.held < s.bufferCap() {
		changed := b.Changed()
		if s.conn.turnWait == nil && !b.Pressure() {
			s.releaseOnReceipt()
			s.connCreditChanged()
		}
		if s.conn.held != 0 {
			wait.Turnover = s.conn.turnWait.Done()
			if wait.Turnover == nil {
				wait.Pressure = changed
			}
		}
	}
	wait.Window = s.conn.growWait.Done()
	for t := range s.rem {
		r := &s.rem[t]
		if r.wait != nil && !s.peerStreamNeedsGrowth(t) {
			r.wait.Cancel()
			r.wait = nil
		}
		wait.Slots[t] = r.wait.Done()
	}
	return wait
}

func budgetReleased(wait <-chan struct{}) bool {
	select {
	case <-wait:
		return true
	default:
		return false
	}
}

// WakeReceiveCredit rechecks grants after a budget notification.
func (s *Session) WakeReceiveCredit() {
	s.releaseOnReceipt()
	s.connCreditChanged()
	s.wakeAllWriters()
}
