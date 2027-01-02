package zmux

import (
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// ConnSnapshot is a session with all its pipes at one moment. Its parts agree
// with each other.
type ConnSnapshot struct {
	// When the snapshot was taken.
	At time.Time
	// The session, as Conn.Stats returns it.
	Session SessionStats
	// What the members cover and how much room is left.
	Capacity CapacitySnapshot
	// Every pipe, as Pipe.Stats returns it.
	Pipes []PipeStats
	// The counters of the connections under the pipes, each connection once.
	// PipeSend.CarrierID and PipeReceive.CarrierID refer to them. Connections
	// that offer no counters are missing.
	Carriers []CarrierSample
}

// Snapshot fills dst with the present state of the session, its pipes and their
// connections. It only reads: it sends nothing and wakes nothing. Once the
// session has ended it gives the last state.
//
// dst belongs to the caller, and zmux does not touch it after the return. A
// zero ConnSnapshot works. Using the same one again avoids allocation, and
// overwrites everything that was read through it before, the slices inside
// Capacity included. To keep a snapshot, use another dst or copy the slices.
//
//	var now zmux.ConnSnapshot
//	conn.Snapshot(&now)
//	for _, pipe := range now.Pipes {
//		fmt.Println(pipe)
//	}
//
// Membership.Changed tells when Capacity changes. A snapshot takes time in
// proportion to the pipes, and the session waits for it: with hundreds of them
// take one when it is needed, not for every packet or write. Pipe.Stats reads
// a single pipe.
func (c *Conn) Snapshot(dst *ConnSnapshot) {
	if !c.ok() {
		*dst = ConnSnapshot{}
		return
	}
	c.peek(func() {
		v := c.pipeViewLocked()
		dst.At = c.clk.wall(v.now)
		c.statsLocked(&dst.Session, v.now)
		c.readCapacityLocked(&dst.Capacity, v.now)
		w := c.snapshotWorkLocked()
		v.seen = w.seen
		pipes, carriers := slices.Grow(dst.Pipes[:0], v.core.Len()), dst.Carriers[:0]
		for i := range v.core.Len() {
			if !v.core.At(i, &v.x) {
				continue
			}
			pipes = pipes[:len(pipes)+1]
			pipe := &pipes[len(pipes)-1]
			v.project(pipe)
			carriers = w.addCarrier(carriers, v.sent, pipe.Send.CarrierID, durationReading(c.clk, v.now, v.x.CarrierRTT))
			carriers = w.addCarrier(carriers, v.received, pipe.Receive.CarrierID, Reading[time.Duration]{})
		}
		clear(w.carriers)
		clear(w.seen)
		dst.Pipes, dst.Carriers = forgetRest(pipes), forgetRest(carriers)
	})
}

// forgetRest drops what elements beyond the length of s refer to.
func forgetRest[T any](s []T) []T {
	clear(s[len(s):cap(s)])
	return s
}

// snapshotWork is what taking a snapshot needs on the way, kept for the next.
type snapshotWork struct {
	members  []core.MemberSnapshot
	carriers map[CarrierID]int // where each connection is in the list
	seen     map[*carrierstats.Sampler]carrierstats.Observation
}

func (c *Conn) snapshotWorkLocked() *snapshotWork {
	if c.snapshotWork == nil {
		c.snapshotWork = &snapshotWork{
			carriers: make(map[CarrierID]int),
			seen:     make(map[*carrierstats.Sampler]carrierstats.Observation),
		}
	}
	return c.snapshotWork
}

// addCarrier adds what a connection showed. Of its pipes, each
// keeps the smallest round trip it was told: the first with one counts.
func (w *snapshotWork) addCarrier(dst []CarrierSample, o carrierstats.Observation, id CarrierID, least Reading[time.Duration]) []CarrierSample {
	x, ok := carrierSampleOf(id, o)
	if !ok {
		return dst
	}
	if i, known := w.carriers[x.CarrierID]; known {
		if !dst[i].MinRTT.has {
			dst[i].MinRTT = least
		}
		return dst
	}
	w.carriers[x.CarrierID] = len(dst)
	x.MinRTT = least
	return append(dst, x)
}

func carrierSampleOf(id CarrierID, o carrierstats.Observation) (CarrierSample, bool) {
	if o.At.IsZero() {
		return CarrierSample{}, false // no counters, or not read yet
	}
	if id == (CarrierID{}) {
		id = CarrierID(o.ID)
	}
	x := CarrierSample{At: o.At, CarrierID: id, Source: CarrierSource(o.Source), Restarts: o.Generation}
	if o.Known {
		x.Counters = Reading[CarrierCounters]{value: CarrierCounters{Unit: lossUnitOf(o.Source), Sent: o.Sent, Lost: o.Lost},
			at: o.At, until: o.At, has: true, current: true}
	}
	return x, true
}
