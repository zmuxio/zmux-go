package carrierio

import (
	"sync"
	"sync/atomic"
	"time"
)

// UnknownDatagramLimit marks a configured channel without a known hard limit.
const UnknownDatagramLimit = -2

// DatagramSizeRefresh limits on-demand probes of the current room.
const DatagramSizeRefresh = 250 * time.Millisecond

var sizeEpoch = time.Now()

// DatagramSize caches a channel's current room across concurrent writers.
type DatagramSize struct {
	changed  chan struct{}
	room     atomic.Int64
	probedAt atomic.Int64 // last observation in monotonic nanoseconds, zero if absent
	mu       sync.Mutex
}

// Get refreshes room on demand. A refusal during a probe takes precedence.
func (d *DatagramSize) Get(probe func() (n int64, ok bool)) int {
	now := int64(time.Since(sizeEpoch)) + 1
	last := d.probedAt.Load()
	if last != 0 && now-last < int64(DatagramSizeRefresh) {
		return int(d.room.Load())
	}
	n, ok := probe()
	if !ok {
		n = 0
	}
	d.mu.Lock()
	if d.probedAt.Load() == last {
		d.store(n, now)
	}
	d.mu.Unlock()
	return int(d.room.Load())
}

// Set records the room reported by a refused send.
func (d *DatagramSize) Set(n int64) {
	d.mu.Lock()
	d.store(n, int64(time.Since(sizeEpoch))+1)
	d.mu.Unlock()
}

func (d *DatagramSize) store(n, now int64) {
	n = max(n, 0)
	if d.room.Swap(n) != n && d.changed != nil {
		close(d.changed)
		d.changed = nil
	}
	d.probedAt.Store(now)
}

// Changed signals the next observed change to room.
func (d *DatagramSize) Changed() <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.changed == nil {
		d.changed = make(chan struct{})
	}
	return d.changed
}
