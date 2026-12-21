//go:build !zmux_interop

package zmux

func controllerOpenerBarrier(_ *Conn)                {}
func interopInputAnnounced(_ *Conn, _ uint64, _ int) {}
func interopOpenerEntry(_ *Conn)                     {}
func interopOpenerHandedOver(_ *Conn)                {}
func interopBootstrapStarted(_ CandidateID)          {}
func interopJoinSucceeded(_ *joinOutcome, _ error)   {}
