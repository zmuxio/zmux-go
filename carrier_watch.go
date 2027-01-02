package zmux

import (
	"io"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// carrierWatch follows one carrier's sampler for a pipe. Pipes and sessions
// that share the connection each follow it themselves. The counts are under the
// session lock.
type carrierWatch struct {
	sampler          atomic.Pointer[carrierstats.Sampler]
	paths, published uint64
}

func (w *carrierWatch) start(s *carrierstats.Sampler) {
	if s != nil {
		w.sampler.Store(s)
		w.paths, w.published = s.PathVersion(), s.Published()
	}
}

// checkPath asks the carriers of the pipe whether they moved. It runs without
// the session lock, before input is applied and before output is chosen: a
// flight after a pause is then sized for the path it takes.
func (pd *pipeDrv) checkPath() {
	for _, w := range [...]*carrierWatch{&pd.sendWatch, &pd.receiveWatch} {
		if s := w.sampler.Load(); s != nil {
			s.CheckPath()
		}
	}
}

// look reports whether the carrier moved to another network path and whether
// it has a new sample.
func (w *carrierWatch) look(s *carrierstats.Sampler) (moved, sampled bool) {
	if s == nil {
		return false, false
	}
	paths, published := s.PathVersion(), s.Published()
	moved, sampled = paths != w.paths, published != w.published
	w.paths, w.published = paths, published
	return moved, sampled
}

// sampleTurn is when the session timer samples a pipe's carrier next. Pipes
// that carry nothing have none.
type sampleTurn struct {
	timer core.Deadline[*pipeDrv]
	ran   core.Time // the last turn
	armed bool
	open  bool // something was unfinished at the last turn
	// When to look again whether there is something to sample, and for the
	// sampler of a carrier that had none.
	ask, find core.Time
}

// carriedLocked reports whether streams or datagrams passed on the pipe since
// the last turn. Keep-alives, probes and acknowledgements do not count: they
// would wake an idle pipe.
func (pd *pipeDrv) carriedLocked() bool {
	last := pd.c.s.LastTraffic(pd.id)
	return last != 0 && last >= pd.turn.ran
}

// trafficLocked starts the sampling of a pipe that has traffic and reports
// whether it did. A writer then samples the carrier before it writes, so that
// the first interval begins with the traffic.
func (pd *pipeDrv) trafficLocked(now core.Time) bool {
	t := &pd.turn
	if t.armed || now < t.ask || !pd.carriedLocked() {
		return false
	}
	t.ask = now.Add(core.Second)
	if !carrierstats.Live(pd.sampler) && !carrierstats.Live(pd.receiveSampler) {
		return false
	}
	t.armed, t.timer.Value = true, pd
	pd.c.sampling.Set(&t.timer, t.ask)
	return true
}

// findSamplerLocked reports whether the writer is to look for the sampler the
// carrier lacks, outside the lock.
func (pd *pipeDrv) findSamplerLocked(now core.Time) bool {
	if pd.sampler != nil || now < pd.turn.find {
		return false
	}
	pd.turn.find = now.Add(core.Second)
	return true
}

// sampleCarriersLocked samples the carriers of the pipes with traffic once a
// second, whether or not their writes return, and once more after the traffic
// has stopped. It reports whether it ran.
func (c *Conn) sampleCarriersLocked(now core.Time) (ran bool) {
	for d := c.sampling.PopDue(now); d != nil; d = c.sampling.PopDue(now) {
		pd, t := d.Value, &d.Value.turn
		t.armed = false
		if pd.dead || pd.end.terminal {
			continue
		}
		ran = true
		pd.watchCarrierLocked(now)
		carried, was := pd.carriedLocked(), t.open
		t.ran, t.open = now, c.s.Unfinished(pd.id)
		if !carried && !t.open && !was {
			continue
		}
		t.armed = true
		next := time.Second
		for _, s := range [...]*carrierstats.Sampler{pd.sampler, pd.receiveSampler} {
			if s != nil {
				next = min(next, carrierstats.Refresh(s))
			}
		}
		c.sampling.Set(d, now.Add(core.Duration(next)))
	}
	return ran
}

// watchCarrierLocked applies what the samplers of the pipe's carrier found. All
// lanes of the pipe share it, so a move counts once.
func (pd *pipeDrv) watchCarrierLocked(now core.Time) {
	moved, sampled := pd.sendWatch.look(pd.sampler)
	received, _ := pd.receiveWatch.look(pd.receiveSampler)
	if moved || received {
		pd.c.s.PathMigrated(pd.id, now)
	}
	if sampled && carrierstats.Cached(pd.sampler).Interval > 0 {
		pd.c.s.LossMeasured(pd.id)
	}
}

// sendCarrierLocked is the connection the pipe sends on, if it is known.
func (pd *pipeDrv) sendCarrierLocked() CarrierID {
	if pd.sendCarrier == (CarrierID{}) && pd.sampler != nil {
		return CarrierID(carrierstats.Cached(pd.sampler).ID)
	}
	return pd.sendCarrier
}

// sendCarrierOf is the same from what the sampler showed.
func (pd *pipeDrv) sendCarrierOf(o carrierstats.Observation) CarrierID {
	if pd.sendCarrier == (CarrierID{}) {
		return CarrierID(o.ID)
	}
	return pd.sendCarrier
}

// skipMoves takes the present path of the carrier as known.
func (pd *pipeDrv) skipMoves() {
	pd.sendWatch.look(pd.sampler)
	pd.receiveWatch.look(pd.receiveSampler)
}

// adoptSamplerLocked installs the sampler of a carrier that had none when it
// was attached: HTTP finds its connection with the first write.
func (pd *pipeDrv) adoptSamplerLocked(s *carrierstats.Sampler) {
	if s == nil || pd.sampler != nil {
		return
	}
	pd.sampler = s
	pd.sendWatch.start(s)
	if pd.recvCarrier == (CarrierID{}) && carrierio.SameHalf(pd.hc.io.R, pd.hc.io.W) {
		pd.recvCarrier = pd.sendCarrierLocked()
	}
	if pd.c.directionLog != nil {
		pd.c.seedCarrierLossLocked(pd)
	}
}

func (c *Conn) sessionSampler(w io.WriteCloser) *carrierstats.Sampler {
	s := samplerOf(w)
	if s != nil && c.clk.ext != nil {
		s = s.InClock(c.clk.domain, c.clk.ext.Now)
	}
	runtime.KeepAlive(w)
	return s
}
