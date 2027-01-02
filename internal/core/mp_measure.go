package core

import "github.com/zmuxio/zmux-go/internal/carrierio"

const unobservedRTT = Duration(carrierio.UnknownRTT)

// Advice and placement controls are optional. They share the pipe's observations.
type pathQuality struct {
	*pathSignals
	path       *pathState
	generation uint64
	measured   MeasuredQuality
	unsentAt   map[uint64]Time
	refreshAt  Time
	pathAdvice
}

type pathSignals struct {
	rtt    Duration // asymmetric smoothing for placement
	rttAt  Time
	rttEnd Time
	hasRTT bool
	own    uint64 // bytes of this end ahead of the latest sample, and in it
}

type pathAdvice struct {
	since, recoverAt Time
	pendingAt        Time
	advice, pending  PathQualityReason
}

func (s *Session) enablePathQuality(p *Pipe) {
	if p.mp.quality == nil {
		p.mp.quality = &pathQuality{pathSignals: &p.path().signals, path: p.path()}
	}
}

// Joining a second attachment enables placement measurement for the existing
// direction as well. A prepared join that never creates a pipe needs no samples.
func (s *Session) enableJoinedPathQuality(p *Pipe) {
	if len(s.pipes) == 0 && !s.cfg.PathAdvice {
		return
	}
	for _, existing := range s.pipes {
		s.enablePathQuality(existing)
	}
	s.enablePathQuality(p)
}

// EnablePathAdvice starts collecting samples when the host registers an event
// callback. It can run before the transport parameters enable multipath.
func (s *Session) EnablePathAdvice() {
	s.cfg.PathAdvice = true
	if s.mp != nil {
		for _, p := range s.pipes {
			s.enablePathQuality(p)
		}
	}
}

func (q *pathSignals) sampleRTT(observed Duration, now, end Time) {
	if !q.freshRTT(now) {
		q.rtt = observed
	} else {
		divisor := Duration(4)
		if observed > q.rtt {
			divisor = 2
		}
		q.rtt += (observed - q.rtt) / divisor
	}
	q.rttAt, q.rttEnd, q.hasRTT = now, end, true
}

func (q *pathQuality) floor(now Time) (Duration, bool) {
	if !q.freshRTT(now) {
		return 0, false
	}
	if v, ok := q.path.base(now); ok {
		return v, true
	}
	return q.path.recentMin(now)
}

func (q *pathSignals) freshRTT(now Time) bool {
	return q.hasRTT && now < q.rttEnd
}

func (q *pathSignals) currentRTT(now Time, fallback Duration) Duration {
	if !q.hasRTT {
		return fallback
	}
	if !q.freshRTT(now) {
		return unobservedRTT
	}
	return q.rtt
}

func (p *Pipe) pathQuality() *pathQuality {
	if p.mp != nil {
		return p.mp.quality
	}
	return nil
}

func (a *attach) currentRTT(now Time) Duration {
	if q := a.quality; q != nil {
		return q.currentRTT(now, a.rtt.smoothed)
	}
	return a.rtt.smoothed
}
