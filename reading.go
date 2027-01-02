package zmux

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// Reading is one measurement together with when it was made and how long it
// stays valid. A Reading without a current value is normal: nothing was
// measured yet, the last measurement expired, or the network changed since.
// Zero is a real measurement, never a stand-in for a missing one. A speed or a
// loss is current only while data moves: shortly after the data stops it has no
// value.
//
//	if rtt, ok := stats.RTT.Smoothed.Get(); ok {
//		fmt.Println("round trip:", rtt)
//	}
//
// The zero Reading has never had a value. NewReading makes others, for tests.
type Reading[T any] struct {
	value           T
	at, until       time.Time
	proof           time.Time // until when it is evidence, unlike until not only for show
	interval        time.Duration
	binding         *evidenceBinding // nil: the value is no evidence
	version, detail uint64
	field           core.MeasurementField
	unit            readingUnit
	has, current    bool
}

// NewReading returns a reading as a snapshot taken at now has it, to test code
// that uses readings: the measurement ended at the given time, covers interval
// and is current until the given time, which is excluded. Once expired it still
// has its Last value. It is no evidence of any pipe, so it has no Reference,
// and String writes a number without a unit.
func NewReading[T any](value T, at, until time.Time, interval time.Duration, now time.Time) Reading[T] {
	return Reading[T]{value: value, at: at, until: until, proof: until, interval: interval, has: true, current: now.Before(until)}
}

// readingUnit is what String writes after a number.
type readingUnit uint8

const (
	unitNone readingUnit = iota
	unitBytes
	unitRate
)

// Get returns the value that was current when the snapshot was taken, and
// false if there was none.
func (r Reading[T]) Get() (T, bool) {
	if !r.current {
		var zero T
		return zero, false
	}
	return r.value, true
}

// Last returns the latest value even if it has expired, and false if nothing
// was ever measured or the network changed since. At tells how old it is.
func (r Reading[T]) Last() (T, bool) { return r.value, r.has }

// At returns when the measurement ended, the zero Time if nothing was measured.
func (r Reading[T]) At() time.Time { return r.at }

// Until returns when the measurement stops counting as current, the zero Time
// if nothing was measured.
func (r Reading[T]) Until() time.Time { return r.until }

// Interval returns the time the measurement covers, 0 for one taken at a
// single moment.
func (r Reading[T]) Interval() time.Duration { return r.interval }

// Reference returns the evidence behind the value, for the calls that ask for
// it (ReplaceIntent, CandidateQualification). It is false for values that
// cannot serve as evidence. Evidence of speed and loss stays valid for a while
// after Until, so that a decision can still name what led to it.
func (r Reading[T]) Reference() (QualityReference, bool) {
	if !r.has || r.binding == nil {
		return QualityReference{}, false
	}
	return QualityReference{binding: r.binding, version: r.version, detail: r.detail, until: r.proof,
		field: r.field}, true
}

// MarshalJSON writes the current value, or null without one. Durations are in
// nanoseconds, as encoding/json writes them elsewhere, and rates in bytes per
// second.
func (r Reading[T]) MarshalJSON() ([]byte, error) {
	if !r.current {
		return []byte("null"), nil
	}
	return json.Marshal(r.value)
}

// String formats the current value with its unit, "-" without one.
func (r Reading[T]) String() string {
	if !r.current {
		return "-"
	}
	switch v := any(r.value).(type) {
	case time.Duration:
		return formatDuration(v)
	case Loss:
		return v.String()
	case SendLimit:
		return v.String()
	case CarrierCounters:
		return v.String()
	case uint64:
		switch r.unit {
		case unitBytes:
			return formatBytes(v)
		case unitRate:
			return formatBytes(v) + "/s"
		case unitNone:
		}
		return strconv.FormatUint(v, 10)
	}
	return "?"
}

// evidenceOf returns r as evidence of binding.
func (r Reading[T]) evidenceOf(binding *evidenceBinding, field core.MeasurementField, version, detail uint64) Reading[T] {
	if r.has {
		r.binding, r.field, r.version, r.detail = binding, field, version, detail
	}
	return r
}

// readingOf is r with its value converted to v.
func readingOf[U, T any](clk clock, now core.Time, r core.Reading[T], v U) Reading[U] {
	if !r.Has {
		return Reading[U]{}
	}
	out := NewReading(v, clk.wall(r.At), clk.wall(r.Until), time.Duration(r.Interval), clk.wall(now))
	if r.Proof != 0 {
		out.proof = clk.wall(r.Proof)
	}
	return out
}

func durationReading(clk clock, now core.Time, r core.Reading[core.Duration]) Reading[time.Duration] {
	return readingOf(clk, now, r, time.Duration(r.Value))
}

func rateReading(clk clock, now core.Time, r core.Reading[float64]) Reading[uint64] {
	out := readingOf(clk, now, r, rateBytes(r.Value))
	out.unit = unitRate
	return out
}

func bytesReading(clk clock, now core.Time, r core.Reading[uint64]) Reading[uint64] {
	out := readingOf(clk, now, r, r.Value)
	out.unit = unitBytes
	return out
}

func countReading(clk clock, now core.Time, r core.Reading[uint64]) Reading[uint64] {
	return readingOf(clk, now, r, r.Value)
}

// formatBytes writes n in decimal units: 380KB, 1.2MB.
func formatBytes(n uint64) string {
	const units = "KMGTPE"
	switch {
	case n < 1000:
		return strconv.FormatUint(n, 10) + "B"
	case n < 999_500:
		return strconv.FormatUint((n+500)/1000, 10) + "KB"
	}
	v, i := float64(n)/1e6, 1
	for v >= 999.95 {
		v /= 1000
		i++
	}
	return strconv.FormatFloat(v, 'f', 1, 64) + units[i:i+1] + "B"
}

// formatDuration writes d in milliseconds, with one decimal below 10 ms.
func formatDuration(d time.Duration) string {
	ms := float64(d) / float64(time.Millisecond)
	if d >= 10*time.Millisecond || d <= -10*time.Millisecond {
		return strconv.FormatFloat(ms, 'f', 0, 64) + "ms"
	}
	return strings.TrimSuffix(strconv.FormatFloat(ms, 'f', 1, 64), ".0") + "ms"
}
