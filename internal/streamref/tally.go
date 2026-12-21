package streamref

import "sync"

// Counts counts charged bytes after transfer to the target session.
type Counts struct {
	Accepted, FirstSent, Unsent, Pending uint64
	PreAdmissionRefunded, UnsentRefunded uint64
	NativeDatagrams, RecordDatagrams     uint64
}

// Tally tracks the asynchronous disposition of admitted bytes.
// FirstSent counts logical bytes once, including successful retries.
type Tally struct {
	mu     sync.Mutex
	totals Counts
}

// Stats returns a consistent snapshot. Pending bytes can settle after
// the splice returns, as the target session drains or drops its queues.
func (h *Tally) Stats() Counts {
	if h == nil {
		return Counts{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.totals
}

func (h *Tally) Accept(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.totals.Accepted += uint64(n)
	h.totals.Pending += uint64(n)
}

func (h *Tally) Complete(sent, unsent int, limited bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if limited {
		h.totals.UnsentRefunded += uint64(unsent)
	}
	h.totals.FirstSent += uint64(sent)
	h.totals.Unsent += uint64(unsent)
	h.totals.Pending -= uint64(sent + unsent)
}

func (h *Tally) Refunded(n int64) {
	if n == 0 {
		return
	}
	h.mu.Lock()
	h.totals.PreAdmissionRefunded += uint64(n)
	h.mu.Unlock()
}

func (h *Tally) Datagram(native bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if native {
		h.totals.NativeDatagrams++
	} else {
		h.totals.RecordDatagrams++
	}
}
