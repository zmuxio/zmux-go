// Package segment compiles deployment shaping tables before installation.
package segment

import (
	"errors"
	"slices"
	"sort"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// Errors rejected before a segment profile is installed.
var (
	ErrRange      = errors.New("range")
	ErrCapability = errors.New("unsupported_capability")
)

// Range describes a half-open interval of unshaped encoded lengths.
type Range struct {
	Kind   shaping.UnitKind
	Lo, Hi int
	Plan   shaping.UnitPlan
}

// Profile is an immutable budget and segment table installation.
type Profile struct {
	budget shaping.Budget
	native []Range
}

// Compile validates the budget and the entire table before either can
// replace a live profile.
func Compile(budget shaping.Budget, ranges []Range) (*Profile, error) {
	if budget.Validate() != nil {
		return nil, ErrRange
	}
	var previous int
	maxUnit := wire.MaxRecordSize + varint.SizeVarint(varint.MaxVarint)
	for _, r := range ranges {
		if r.Kind != shaping.NativeDatagram {
			return nil, ErrCapability
		}
		if r.Lo < previous || r.Hi <= r.Lo || r.Lo < 0 || r.Hi > maxUnit+1 || r.Plan.Pad < 0 || r.Plan.Pad > maxUnit ||
			r.Plan.PadTo < 0 || r.Plan.PadTo > maxUnit || r.Plan.PadMultiple < 0 || r.Plan.PadMultiple > maxUnit ||
			r.Plan.Delay < 0 {
			return nil, ErrRange
		}
		previous = r.Hi
	}
	return &Profile{budget: budget.Clone(), native: slices.Clone(ranges)}, nil
}

// Budget returns a copy of the compiled budget.
func (p *Profile) Budget() shaping.Budget { return p.budget.Clone() }

// Plan returns the compiled native plan for a reachable encoded length.
func (p *Profile) Plan(length int) shaping.UnitPlan {
	i := sort.Search(len(p.native), func(i int) bool { return p.native[i].Hi > length })
	if i < len(p.native) && p.native[i].Lo <= length {
		return p.native[i].Plan
	}
	return shaping.UnitPlan{}
}

// Shaper makes a pipe-local planner backed by the immutable profile.
func (p *Profile) Shaper() shaping.Shaper { return nativeShaper{p} }

type nativeShaper struct{ profile *Profile }

func (nativeShaper) Capabilities() shaping.Caps                   { return shaping.CapDatagramPlan }
func (nativeShaper) BeginRecords() shaping.RecordCursor           { return nil }
func (nativeShaper) OnEvent(_ *shaping.Event, _ *shaping.Effects) {}
func (s nativeShaper) PlanDatagram(v *shaping.DatagramView, out *shaping.DatagramPlan) {
	out.UnitPlan = s.profile.Plan(v.Len)
}
