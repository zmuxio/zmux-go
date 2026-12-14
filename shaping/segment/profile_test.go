package segment

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/shaping"
)

func TestCompileSegmentTable(t *testing.T) {
	limits := shaping.Lightweight()
	ranges := []Range{{Kind: shaping.NativeDatagram, Lo: 64, Hi: 100, Plan: shaping.UnitPlan{Pad: 12}}}
	p, err := Compile(limits, ranges)
	if err != nil || p.Plan(64).Pad != 12 || p.Plan(100).Pad != 0 {
		t.Fatalf("profile %v, %v", p, err)
	}
	ranges[0].Hi = 64
	if _, err := Compile(limits, ranges); !errors.Is(err, ErrRange) {
		t.Fatalf("empty range: %v", err)
	}
	ranges[0].Hi = 100
	limits.Accounts["ongoing"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: 10, ExtraBytesPPM: 1_000_001}
	if _, err := Compile(limits, ranges); !errors.Is(err, ErrRange) {
		t.Fatalf("invalid budget: %v", err)
	}
}
