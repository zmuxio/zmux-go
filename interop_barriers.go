//go:build zmux_interop

package zmux

import "sync/atomic"

// testHookInputAnnounced, when set, runs in a reader between announcing
// its input and taking the session lock (tests).
var testHookInputAnnounced atomic.Pointer[func(*Conn, uint64, int)]

func interopInputAnnounced(c *Conn, id uint64, size int) {
	if h := testHookInputAnnounced.Load(); h != nil {
		(*h)(c, id, size)
	}
}

// testHookOpenerEntry, when set, runs as a controller attempt reaches
// opener entry, before its gates are checked.
var testHookOpenerEntry atomic.Pointer[func(*Conn)]

func interopOpenerEntry(c *Conn) {
	if h := testHookOpenerEntry.Load(); h != nil {
		(*h)(c)
	}
}

// testHookOpenerHandedOver, when set, runs after an attempt handed over
// its opener's result.
var testHookOpenerHandedOver atomic.Pointer[func(*Conn)]

func interopOpenerHandedOver(c *Conn) {
	if h := testHookOpenerHandedOver.Load(); h != nil {
		(*h)(c)
	}
}

// testHookBootstrapStarted, when set, runs after Start returns a
// bootstrap session and before the controller takes it (tests).
var testHookBootstrapStarted atomic.Pointer[func(CandidateID)]

func interopBootstrapStarted(id CandidateID) {
	if h := testHookBootstrapStarted.Load(); h != nil {
		(*h)(id)
	}
}

// testHookJoinSucceeded, when set, runs under the session lock when a
// join is settled by its success event, before the verdict (tests).
var testHookJoinSucceeded atomic.Pointer[func(*joinOutcome)]

func interopJoinSucceeded(o *joinOutcome, err error) {
	if h := testHookJoinSucceeded.Load(); h != nil && err == nil {
		(*h)(o)
	}
}
