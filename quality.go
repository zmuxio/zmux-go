package zmux

import (
	"fmt"
	"math"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// QualityBand narrows EventPipeQualityChanged. The zero QualityBand is the
// default: every new measurement counts, at most one event per pipe per
// second. With RTT or RateRatio set, an event needs a change beyond it. A
// negative RTT, or a RateRatio other than 0 or a finite number of at least 1,
// is ErrInvalidConfig.
type QualityBand struct {
	// RTT asks for an event when PipeRTT.Smoothed has moved by more than this
	// since the last event. 0 does not look at it.
	RTT time.Duration
	// RateRatio asks for an event when PipeSend.Capacity has changed by more
	// than this factor since the last event, at least 1. 0 does not look at it.
	RateRatio float64
	// MinInterval is the least time between two events of a pipe. 0 is
	// DefaultMinInterval (1 s), a negative value sets no minimum.
	MinInterval time.Duration
}

// CapacityFloor asks for EventCapacityBelow once the summed delivery rate
// of the usable, non-standby outbound pipes falls below Rate (bytes per
// second, as every delivery rate of the API) while data is sent, and
// EventCapacityRestored once it is back at Rate*RecoveryRatio. A little data
// does not prove that: the shortage stays until enough is sent to show the
// higher rate, or until the floor is set again. A zero Rate
// turns it off, so the zero CapacityFloor reports nothing. A zero
// RecoveryRatio means DefaultRecoveryRatio, 1.25 (1 is no hysteresis); any other must be a
// finite number of at least 1 (a smaller one would restore below the
// floor, an infinite one never), else SetCapacityFloor returns
// ErrInvalidConfig.
type CapacityFloor struct {
	Rate          uint64
	RecoveryRatio float64
}

// rateBytes is a rate estimate of the core in whole bytes per second.
func rateBytes(f float64) uint64 {
	if f > 0 {
		return uint64(f)
	}
	return 0
}

// core resolves b for the core, whose MinInterval is 0 for the default
// and negative for none.
func (b QualityBand) core() (core.QualityBand, error) {
	if b.RTT < 0 || !validRatio(b.RateRatio) {
		return core.QualityBand{}, fmt.Errorf("%w: QualityBand RTT %v, RateRatio %v", ErrInvalidConfig, b.RTT, b.RateRatio)
	}
	mi := core.Duration(max(b.MinInterval, -1))
	return core.QualityBand{RTT: core.Duration(b.RTT), RateRatio: b.RateRatio, MinInterval: mi}, nil
}

// SetQualityBand sets the band of the session's pipes without one of their
// own.
func (view Observation) SetQualityBand(b QualityBand) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	cb, err := b.core()
	if err != nil {
		return err
	}
	return lockedError(c, func() error {
		c.s.SetDefaultQualityBand(cb)
		return nil
	})
}

// QualityBand returns the band of the session's pipes without one of their
// own. It does not fail or wait.
func (view Observation) QualityBand() QualityBand {
	c := view.c
	if !c.ok() {
		return QualityBand{}
	}
	return lockedValue(c, func() QualityBand {
		b := c.s.DefaultQualityBand()
		return QualityBand{RTT: time.Duration(b.RTT), RateRatio: b.RateRatio, MinInterval: time.Duration(b.MinInterval)}
	})
}

// CapacityFloor returns the capacity floor of the outbound direction, the
// zero CapacityFloor when none is set. It does not fail or wait.
func (view Observation) CapacityFloor() CapacityFloor {
	c := view.c
	if !c.ok() {
		return CapacityFloor{}
	}
	return lockedValue(c, func() CapacityFloor {
		f := c.s.CapacityFloor()
		if f == nil {
			return CapacityFloor{}
		}
		return CapacityFloor{Rate: rateBytes(f.Rate), RecoveryRatio: f.RateRatio}
	})
}

// validRatio reports whether r is a valid ratio of a QualityBand or a
// CapacityFloor: 0 (the default) or a
// finite factor of at least 1. NaN, +Inf and factors below 1 are not.
func validRatio(r float64) bool {
	return r == 0 || r >= 1 && r <= math.MaxFloat64
}

// SetCapacityFloor sets the capacity floor of the outbound direction; a
// RecoveryRatio that is not valid (see CapacityFloor) is ErrInvalidConfig, as
// in a QualityBand.
func (view Observation) SetCapacityFloor(f CapacityFloor) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	if !validRatio(f.RecoveryRatio) {
		return fmt.Errorf("%w: CapacityFloor.RecoveryRatio %v", ErrInvalidConfig, f.RecoveryRatio)
	}
	return lockedError(c, func() error {
		c.s.SetCapacityFloor(core.CapacityFloor{Rate: float64(f.Rate), RateRatio: f.RecoveryRatio})
		return nil
	})
}
