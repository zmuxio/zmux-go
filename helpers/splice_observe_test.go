package helpers

import (
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go"
)

// Every send-side datagram drop reason maps to its splice drop name.
func TestSpliceDropForDatagramReasons(t *testing.T) {
	for reason, want := range map[zmux.DatagramDropReason]SpliceDropReason{
		zmux.DatagramDropDeadline:          SpliceDropExpired,
		zmux.DatagramDropNoNativePath:      SpliceDropNoPath,
		zmux.DatagramDropNoEligiblePath:    SpliceDropNoPath,
		zmux.DatagramDropLimiter:           SpliceDropLimiter,
		zmux.DatagramDropQueueOverflow:     SpliceDropQueueFull,
		zmux.DatagramDropSequenceExhausted: SpliceDropSequenceExhausted,
		zmux.DatagramDropFlowClosed:        SpliceDropFlowClosed,
		zmux.DatagramDropCoDel:             SpliceDropCoDel,
		zmux.DatagramDropTooLarge:          SpliceDropTooLarge,
		zmux.DatagramDropMemory:            SpliceDropBlocked,
		zmux.DatagramDropCarrier:           SpliceDropBlocked,
		zmux.DatagramDropNotNegotiated:     SpliceDropNoPath,
	} {
		err := fmt.Errorf("send: %w", zmux.DatagramDroppedError{Reason: reason})
		if got := spliceDropFor(err); got != want {
			t.Errorf("%s: %s, want %s", reason, got, want)
		}
	}
}
