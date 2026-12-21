//go:build !zmux_interop

package core

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// Defaults inline away outside the trace runner.
type traceSettings struct{}

func (t *traceSettings) traceEnabled() bool                                            { return false }
func (t *traceSettings) traceNoPrefixRepair() bool                                     { return false }
func (t *traceSettings) traceRTT() Duration                                            { return 0 }
func (t *traceSettings) tracePipeCap() int                                             { return 0 }
func (t *traceSettings) tracePipeRTT(uint64) (Duration, bool)                          { return 0, false }
func (t *traceSettings) traceGreaseTLV() *wire.TLV                                     { return nil }
func (t *traceSettings) traceEpochLocatorPrefix() []byte                               { return nil }
func (t *traceSettings) traceSampleCarrier() func(*carrierstats.Sampler) time.Duration { return nil }
func (t *traceSettings) traceDatagramSequence() uint64                                 { return 0 }
func (t *traceSettings) traceDatagramHoldTime() Duration                               { return 0 }
func (t *traceSettings) traceDatagramHoldCount() *int                                  { return nil }
func (t *traceSettings) tracePingSeqStart() uint64                                     { return 0 }
