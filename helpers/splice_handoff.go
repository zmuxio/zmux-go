package helpers

import (
	"sync"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// SpliceHandoffStats counts charged bytes after transfer to the target session.
type SpliceHandoffStats streamref.Counts

// SpliceHandoffs tracks the asynchronous disposition of admitted bytes.
type SpliceHandoffs streamref.Tally

// Stats returns a consistent snapshot of the current counts.
func (h *SpliceHandoffs) Stats() SpliceHandoffStats {
	return SpliceHandoffStats((*streamref.Tally)(h).Stats())
}

// splicePrefixWatch tracks actual first handoffs for a peer that can
// receive only an ordinary reset. Writes never cross a capsule boundary.
type splicePrefixWatch struct {
	pending map[*splicePrefixPart]struct{}
	wake    func()
	mu      sync.Mutex
}

type splicePrefixPart struct {
	offset    uint64
	remaining int
}

func (w *splicePrefixWatch) accept(p *splicePrefixPart, n int) {
	if n == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	p.remaining = n
	if w.pending == nil {
		w.pending = make(map[*splicePrefixPart]struct{})
	}
	w.pending[p] = struct{}{}
}

func (w *splicePrefixWatch) complete(p *splicePrefixPart, n int) {
	w.mu.Lock()
	p.remaining -= n
	done := p.remaining == 0
	if done {
		delete(w.pending, p)
	}
	w.mu.Unlock()
	if done {
		w.wake()
	}
}

func (w *splicePrefixWatch) finishedBefore(off uint64) bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for p := range w.pending {
		if p.offset < off {
			return false
		}
	}
	return true
}

// A direction's limiter accounts for every refund before transfer, including
// invalid positive grants rejected by guardedLimiter.
type spliceReservationLimiter struct {
	zmux.Limiter
	tally *SpliceHandoffs
}

func (l spliceReservationLimiter) Refund(n int64) {
	if n > 0 {
		l.Limiter.Refund(n)
		(*streamref.Tally)(l.tally).Refunded(n)
	}
}
