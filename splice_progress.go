package zmux

import (
	"sync"
	"sync/atomic"
)

// SpliceRoute names a direction of a splice.
type SpliceRoute uint8

// The two directions of a splice.
const (
	SpliceAtoB SpliceRoute = iota // from a to b
	SpliceBtoA                    // from b to a
)

// String returns "a->b" or "b->a".
func (r SpliceRoute) String() string {
	if r == SpliceBtoA {
		return "b->a"
	}
	return "a->b"
}

// SpliceProgress is a cumulative completion snapshot of one direction of
// a splice (SpliceOptions.OnProgress). Bytes and DatagramBytes have the
// units of the direction result's fields of the same names and only grow;
// the one notification with Final set carries the result's values.
type SpliceProgress struct {
	Bytes, DatagramBytes uint64
	Direction            SpliceRoute
	Final                bool
}

// spliceProgressStrict makes a count after the final notification panic
// (set by the package's tests); otherwise it is discarded and counted in
// spliceProgressLate.
var (
	spliceProgressStrict bool
	spliceProgressLate   atomic.Uint64
)

// spliceProgress is a direction's single completion accumulator: the only
// source of its result's Bytes and DatagramBytes. Whether an observer is
// installed is fixed at start (enabled); without one a count is a plain
// field update. The reliable and datagram workers of a direction each
// write only their own field; snapshots and observer calls are under mu,
// a lock of this direction alone.
type spliceProgress struct {
	fn                        func(SpliceProgress)
	bytes, dg                 uint64
	mu                        sync.Mutex
	route                     SpliceRoute
	enabled, detached, sealed bool
}

func newSpliceProgress(route SpliceRoute, fn func(SpliceProgress)) spliceProgress {
	return spliceProgress{fn: fn, route: route, enabled: fn != nil}
}

// addBytes counts n completed reliable bytes.
func (p *spliceProgress) addBytes(n uint64) {
	if n == 0 {
		return
	}
	if !p.enabled {
		p.bytes += n
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.late() {
		return
	}
	p.bytes += n
	p.notifyLocked(false)
}

// addDatagram counts n payload bytes of a completed datagram.
func (p *spliceProgress) addDatagram(n uint64) {
	if !p.enabled {
		p.dg += n
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.late() {
		return
	}
	p.dg += n
	if n != 0 {
		p.notifyLocked(false)
	}
}

func (p *spliceProgress) late() bool {
	if !p.sealed {
		return false
	}
	if spliceProgressStrict {
		panic("zmux: splice progress counted after its final notification")
	}
	spliceProgressLate.Add(1)
	return true
}

// load returns the counts (a snapshot of the direction owner).
func (p *spliceProgress) load() (bytes, datagramBytes uint64) {
	if !p.enabled {
		return p.bytes, p.dg
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bytes, p.dg
}

// finish issues the final notification once and seals the accumulator;
// it returns the result values.
func (p *spliceProgress) finish() (bytes, datagramBytes uint64) {
	if !p.enabled {
		return p.bytes, p.dg
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.sealed {
		p.notifyLocked(true)
		p.sealed = true
	}
	return p.bytes, p.dg
}

// notifyLocked calls the observer; a panic detaches it for good.
func (p *spliceProgress) notifyLocked(final bool) {
	if p.detached {
		return
	}
	defer func() {
		if recover() != nil {
			p.detached = true
		}
	}()
	p.fn(SpliceProgress{Direction: p.route, Bytes: p.bytes, DatagramBytes: p.dg, Final: final})
}

// capsuleValueBytes is how many of took bytes written at offset off of a
// capsule lie past its hdr-byte header.
func capsuleValueBytes(off, took, hdr int) uint64 {
	return uint64(max(0, off+took-max(off, hdr)))
}
