package carrierstats

import (
	"time"
	"weak"
)

// Clock views share the native cache and the single flight. Pipes in one
// domain also share a pointer so a session reports each interval once.
type clockView struct {
	native    *Sampler
	domain    any
	now       func() time.Time
	at, local time.Time
}

func (s *Sampler) Native() *Sampler {
	if s.view != nil {
		return s.view.native
	}
	return s
}

// InClock takes a comparable clock domain identity.
func (s *Sampler) InClock(domain any, now func() time.Time) *Sampler {
	n := s.Native()
	n.mu.Lock()
	defer n.mu.Unlock()
	live := n.views[:0]
	var found *Sampler
	for _, w := range n.views {
		if v := w.Value(); v != nil {
			live = append(live, w)
			if v.view.domain == domain {
				found = v
			}
		}
	}
	if found == nil {
		found = &Sampler{view: &clockView{native: n, domain: domain, now: now}}
		live = append(live, weak.Make(found))
	}
	n.views = live
	return found
}

// Project maps a native sample once. Reading again must not move expiry.
func (s *Sampler) Project(o Observation) Observation {
	v := s.view
	if v == nil || o.At.IsZero() {
		return o
	}
	s.mu.Lock()
	if !v.at.Equal(o.At) {
		s.mu.Unlock()
		now := v.now()
		local := now.Add(time.Until(o.At))
		s.mu.Lock()
		if v.at.IsZero() || o.At.After(v.at) {
			v.at, v.local = o.At, local
		}
	}
	o.At = v.local.Add(o.At.Sub(v.at))
	s.mu.Unlock()
	return o
}
