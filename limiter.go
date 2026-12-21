package zmux

import "github.com/zmuxio/zmux-go/internal/limit"

// Limiter lets an external limiter, budget or meter act on bytes that zmux
// forwards itself (helpers.Splice, helpers.SplicePackets, datagrams). The model is reserve,
// then refund. A splice charges logical bytes at their first successful
// local carrier handoff. Session-level datagram limits are independent,
// so attach a budget at one layer if it should be applied only once.
//
// Arguments: maxBytes <= 0 takes nothing and returns 0 at once; minBytes
// < 1 is taken as 1; minBytes > maxBytes as minBytes = maxBytes. (n, n) is
// therefore an exact atomic reservation and (1, max) can grant a prefix.
// A positive grant is always within the normalized inclusive range. A
// request beyond the limiter's atomic capacity returns an error immediately.
//
// Methods are concurrent and run outside session locks. helpers.Splice may hold
// one bounded output while acquiring. Do not wait for the splice to
// complete a command from inside a limiter method.
type Limiter limit.Limiter
