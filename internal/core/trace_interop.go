//go:build zmux_interop

package core

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

type traceSettings struct{ Test TestHooks }

// TestHooks are the trace runner's deterministic values.
type TestHooks struct {
	DatagramHoldCount *int
	GreaseTLV         *wire.TLV
	PipeRTT           map[uint64]Duration
	// SampleCarrier refreshes a carrier's counter sample in place of
	// carrierstats.Refresh. Honoured without Enabled.
	SampleCarrier func(*carrierstats.Sampler) time.Duration
	// EpochLocatorPrefix, when set, makes the Locator of epoch e this prefix and
	// e in decimal ASCII, for traces.
	EpochLocatorPrefix []byte
	DatagramSequence   uint64
	DatagramHoldTime   Duration
	PingSeqStart       uint64
	RTT                Duration
	PipeCap            int
	NoPrefixRepair     bool
	Enabled            bool
}

func (t *traceSettings) traceEnabled() bool        { return t.Test.Enabled }
func (t *traceSettings) traceNoPrefixRepair() bool { return t.Test.NoPrefixRepair }
func (t *traceSettings) traceRTT() Duration        { return t.Test.RTT }
func (t *traceSettings) tracePipeCap() int         { return t.Test.PipeCap }
func (t *traceSettings) tracePipeRTT(pipe uint64) (Duration, bool) {
	d, ok := t.Test.PipeRTT[pipe]
	return d, ok
}
func (t *traceSettings) traceGreaseTLV() *wire.TLV       { return t.Test.GreaseTLV }
func (t *traceSettings) traceEpochLocatorPrefix() []byte { return t.Test.EpochLocatorPrefix }
func (t *traceSettings) traceSampleCarrier() func(*carrierstats.Sampler) time.Duration {
	return t.Test.SampleCarrier
}
func (t *traceSettings) traceDatagramSequence() uint64   { return t.Test.DatagramSequence }
func (t *traceSettings) traceDatagramHoldTime() Duration { return t.Test.DatagramHoldTime }
func (t *traceSettings) traceDatagramHoldCount() *int    { return t.Test.DatagramHoldCount }
func (t *traceSettings) tracePingSeqStart() uint64       { return t.Test.PingSeqStart }
