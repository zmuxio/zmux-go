package core

// pipePing is the round trip of the PIPE_PING under way on one pipe, whoever
// asked for it: the application's Ping joins it, and asks for one if there is
// none. It asks nothing of the pipe's health. Its acknowledgement gives the
// ordinary sample.
type pipePing struct {
	waiters   []*Signal
	want      bool   // the application waits for an answer
	end       uint64 // the position after the PIPE_PING on lane 0, 0: none
	sentAt    Time
	completed uint64 // answers received (tickets)
	rtt       Duration
}

// PingPipe joins the PIPE_PING under way on pipe id or asks for one, like
// Ping. It is done once PipePingDone(id, ticket) is true.
func (s *Session) PingPipe(id uint64, sig *Signal) (uint64, error) {
	p := s.pipe(id)
	switch {
	case s.err != nil:
		return 0, s.err
	case p == nil || p.mp == nil || p.retired() || p.out != nil && p.mp.out == OutFailed:
		return 0, ErrPipeGone
	case p.out == nil:
		return 0, ErrPipeDirection
	}
	a := p.mp
	if !a.ping.want {
		a.ping.want = true
		if a.ping.end == 0 {
			s.owePing(p)
		}
	}
	if sig != nil {
		a.ping.waiters = append(a.ping.waiters, sig)
	}
	return a.ping.completed + 1, nil
}

// PipePingDone reports whether the ticket completed, with its round trip.
func (s *Session) PipePingDone(id, ticket uint64) (bool, Duration) {
	p := s.pipe(id)
	if p == nil || p.mp == nil || p.mp.ping.completed < ticket {
		return false, 0
	}
	return true, p.mp.ping.rtt
}

// PingsAlone reports that pipe id is the session's only one for good and has
// no PIPE_PING: Ping measures it.
func (s *Session) PingsAlone(id uint64) bool {
	p := s.pipe(id)
	return p != nil && p.mp == nil
}

// CancelPipePingWait removes sig.
func (s *Session) CancelPipePingWait(id uint64, sig *Signal) {
	if p := s.pipe(id); p != nil && p.mp != nil {
		p.mp.ping.waiters = removeSig(p.mp.ping.waiters, sig)
	}
}

// owePing lets p send a PIPE_PING when its turn comes.
func (s *Session) owePing(p *Pipe) {
	if a := p.mp; !a.needPing {
		a.needPing, a.pingSince = true, s.now
		s.armPathDeadline(p, pathProbe)
	}
	s.wakeAllWriters()
}

// sent takes a PIPE_PING that ends at end as the one to join, unless an
// earlier one is still to be answered.
func (x *pipePing) sent(end uint64, now Time) {
	if x.end == 0 {
		x.end, x.sentAt = end, now
	}
}

func (x *pipePing) acked(s *Session, position uint64) {
	if x.end == 0 || position < x.end {
		return
	}
	x.end, x.want, x.rtt = 0, false, s.now.Sub(x.sentAt)
	x.completed++
	x.wakeAll(s)
}

func (x *pipePing) wakeAll(s *Session) {
	for _, w := range x.waiters {
		s.wake(w)
	}
	x.waiters = nil
}

// restartPing measures again on a path that changed under a PIPE_PING that
// the application waits for.
func (s *Session) restartPing(p *Pipe) {
	x := &p.mp.ping
	again := x.want && x.end != 0
	x.end = 0
	if again {
		s.owePing(p)
	}
}
