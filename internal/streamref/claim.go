package streamref

import (
	"net"
	"sync"
)

// Claim is part of the underlying handle so copies of a stream cannot
// independently enter relays.
type Claim struct{ held bool }

var claims sync.Mutex

// Bind publishes the two claims together. The caller checks each
// endpoint independently, without ever holding both session locks.
func Bind(a, b *Claim, owned error, available func() bool) error {
	claims.Lock()
	defer claims.Unlock()
	if a.held || b.held {
		return owned
	}
	if !available() {
		return net.ErrClosed
	}
	a.held, b.held = true, true
	return nil
}

// Release retires both claims after the final worker stops.
func Release(a, b *Claim) {
	claims.Lock()
	a.held, b.held = false, false
	claims.Unlock()
}
