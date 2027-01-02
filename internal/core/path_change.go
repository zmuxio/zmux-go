package core

// pathChanged starts p on a path about which nothing is known: another
// carrier, another network under the same one, or a migrated QUIC connection.
// Everything measured on the old path goes, and what is under way on it
// measures nothing. Streams, positions, credit and the time since which the
// pipe has been silent stay. The caller then calls paceReleased: whatever held
// the writers back on the old path, they decide again.
func (s *Session) pathChanged(p *Pipe) {
	s.settleStall(p, s.now)
	p.changes++
	p.changedAt = s.now
	p.least, p.lossKnown = leastRTT{}, false
	s.dropNoticed(p)
	// The versions first: they end the evidence that refers to them.
	s.WithdrawMeasurement(p.id, CurrentRTTEvidence)
	s.WithdrawMeasurement(p.id, MinimumRTTEvidence)
	s.WithdrawMeasurement(p.id, DeliveryEvidence)
	x := p.path()
	x.restart(s.now)
	if p.mp != nil {
		p.mp.rtt, p.mp.ackLags, p.mp.left = s.initialRTT(p.id), ackLags{}, leftFlight{}
		p.mp.arrivedAt, p.mp.busy = 0, busySpan{}
		s.resetTrialPipe(p)
	}
	if p.out != nil {
		p.out.delivered, p.out.deliveredUntil = MeasuredDelivery{}, 0
		p.out.ratedAt, p.out.ratedUntil, p.out.carriedAt = 0, 0, 0
		ps := &p.out.snd
		ps.deliveredAt, ps.firstSentAt, ps.pathStart, ps.prevOK = s.now, s.now, ps.so, false
		ps.delivery.discard()
		ps.qualityPending, ps.qualityReady = nil, nil
		for i := range ps.samples.n {
			// Its receipt still releases the bytes.
			ps.samples.at(i).coarse = true
		}
		for _, ol := range p.out.lanes {
			ol.offset, ol.offsetV = 0, validity{}
		}
		// What is in flight proves nothing about the new path.
		if l := ps.lim; l != nil {
			*l = *x.newLimiter(s.now)
			l.unpaced = !s.blind(p)
			// It still counts against what the new path may hold, and its
			// receipt ends that hold.
			s.paceRefresh(p, l)
		}
		if ps.gated {
			s.openGate(p) // until the writer has read the count again
		}
	}
	if p.in != nil {
		p.in.arrival = arrivalWindow{}
		if q := p.in.quality; q != nil {
			q.known, q.loss = false, PeerPhysicalLoss{}
		}
		for _, il := range p.in.lanes {
			if il.timing != nil {
				s.restartTiming(il.timing)
			}
		}
	}
	if s.ping.outstanding != 0 && p.id == s.ping.pipe {
		s.pingExpired() // its answer would time the path p left
	}
	if p.mp != nil {
		s.restartPing(p)
	}
	s.expireDatagramPath(p)
	s.pathRTTChanged(p, true)
	s.NotifyCapacity()
}

// PathMigrated records that the carrier of pipe id moved to another network
// path by itself. It still reaches the peer: nothing is validated again.
func (s *Session) PathMigrated(id uint64, now Time) {
	if p := s.pipe(id); p != nil && !s.isClosing() && !p.retired() {
		s.SetNow(now)
		s.pathChanged(p)
		s.paceReleased()
	}
}

// NetworkChanged drops every path measurement and checks the pipes again. What
// is under way can be lost with the former network: whether it is overdue goes by
// what that one had shown.
func (s *Session) NetworkChanged(now Time) { s.networkChanged(s.pipes, now) }

// PipeNetworkChanged is NetworkChanged of one pipe.
func (s *Session) PipeNetworkChanged(id uint64, now Time) {
	if p := s.pipe(id); p != nil {
		s.networkChanged([]*Pipe{p}, now)
	}
}

func (s *Session) networkChanged(pipes []*Pipe, now Time) {
	if s.isClosing() {
		return
	}
	s.SetNow(now)
	for _, p := range pipes {
		if !p.retired() {
			left := s.leaving(p)
			s.pathChanged(p)
			if p.mp != nil {
				p.mp.left = left
				s.relativeStallChanged()
				s.armPathDeadline(p, pathStall)
			}
		}
	}
	s.paceReleased()
	if !s.multipathActive() {
		if s.Established() {
			_, _ = s.Ping(nil)
		}
		s.wakeAllWriters()
		return
	}
	for _, p := range pipes {
		if a := p.mp; a != nil && p.out != nil {
			a.reval = false // a check under way went out on the old network
			if a.out == OutSuspect && !a.retired {
				// Its next probe can be far off: try the new network now.
				a.needPing, a.suspPing, a.pingSince = true, true, s.now
				s.armPathDeadline(p, pathProbe)
			}
		}
		s.revalidateOut(p)
	}
	s.revalidationAsked()
}

// arrivalWindow measures how fast records arrive on a pipe. The first record
// opens a window; the first one at least deliveryWindowTarget later closes it
// and opens the next. A longer pause than that starts over: it is no transfer.
type arrivalWindow struct {
	start, last, at Time // at: the end of the last closed window
	bytes, closed   uint64
	interval        Duration
	open            bool
}

// advance reports whether it closed a window.
func (w *arrivalWindow) advance(n uint64, now Time) bool {
	if !w.open || now.Sub(w.last) > deliveryWindowTarget {
		w.open, w.start, w.last, w.bytes = true, now, now, 0
		return false
	}
	w.last = now
	w.bytes += n
	if now.Sub(w.start) < deliveryWindowTarget {
		return false
	}
	w.at, w.interval, w.closed = now, now.Sub(w.start), w.bytes
	w.start, w.bytes = now, 0
	return true
}

func (s *Session) recordArrived(p *Pipe, n uint64) {
	if p.in.arrival.advance(n, s.now) {
		s.measured(p)
	}
}

// PathChanges is the number of path changes of pipe id.
func (s *Session) PathChanges(id uint64) uint64 {
	if p := s.pipe(id); p != nil {
		return p.changes
	}
	return 0
}
