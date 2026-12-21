package zmux

import "net"

// AdvanceEpoch starts a session epoch exchange at
// once when the session is Stable, or right after the one in progress. The
// exchange is reported by EventEpochCommitted and EventEpochDeleted. It fails
// with ErrNotNegotiated when multipath is not in use and with ErrJoinPending
// before the session has its join keys.
func (view Security) AdvanceEpoch() error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	return lockedError(c, func() error {
		c.s.SetNow(c.clk.now())
		return apiErr(c.s.AdvanceEpoch())
	})
}

// Epoch is the epoch new local joins use.
func (view Security) Epoch() uint64 {
	c := view.c
	if !c.ok() {
		return 0
	}
	return lockedValue(c, func() uint64 {
		return c.s.Epoch()
	})
}
