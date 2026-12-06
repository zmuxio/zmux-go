package zmux

import (
	"fmt"
	"testing"
)

// Every send-side datagram drop reason maps to its splice drop name.
func TestSpliceDropForDatagramReasons(t *testing.T) {
	for reason, want := range map[DatagramDropReason]SpliceDropReason{
		DatagramDropDeadline:          SpliceDropExpired,
		DatagramDropNoNativePath:      SpliceDropNoPath,
		DatagramDropNoEligiblePath:    SpliceDropNoPath,
		DatagramDropLimiter:           SpliceDropLimiter,
		DatagramDropQueueOverflow:     SpliceDropQueueFull,
		DatagramDropSequenceExhausted: SpliceDropSequenceExhausted,
		DatagramDropFlowClosed:        SpliceDropFlowClosed,
		DatagramDropCoDel:             SpliceDropCoDel,
	} {
		err := fmt.Errorf("send: %w", DatagramDroppedError{Reason: reason})
		if got := spliceDropFor(err); got != want {
			t.Errorf("%s: %s, want %s", reason, got, want)
		}
	}
}
