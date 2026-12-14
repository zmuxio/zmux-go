package core

import (
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

func TestShapeWindow(t *testing.T) {
	s := New(DefaultConfig(), 0)

	for i := range 16 {
		if !s.noEffect.available(Time(i)) {
			t.Fatalf("record %d refused", i)
		}
		s.SetNow(Time(i))
		s.recordNoEffect()
	}
	if s.noEffect.available(Time(Second - 1)) {
		t.Fatal("17th record within one second")
	}
	if !s.noEffect.available(Time(Second)) {
		t.Fatal("record after one second refused")
	}
}

// SetShapeBudget replaces the configuration's budget alone; the accounts
// carry over and the instances stay.
func (s *Session) SetShapeBudget(b shaping.Budget) bool {
	return s.setShapeLimits(s.cfg.ShapeLimits, &b)
}

// windowBudget is a budget of a window account "ongoing" of seconds, ppm
// and floor for records and native datagrams, an open account "handshake"
// for handshake messages, and delay of added delay.
func windowBudget(seconds, ppm uint32, floor uint64, delay time.Duration) shaping.Budget {
	b := shaping.Lightweight()
	b.MaxAddedDelay = delay
	b.Accounts["ongoing"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: seconds, ExtraBytesPPM: ppm, FloorBytes: floor}
	return b
}

// withCover adds to b a balance account "cover" of a, and the charge of
// cover: that balance and, when b has one, the window "ongoing".
func withCover(b shaping.Budget, a shaping.Account) shaping.Budget {
	b = b.Clone()
	a.Kind = shaping.KindBalance
	b.Accounts["cover"] = a
	b.Charges["cover"] = [][]string{{"cover"}}
	if _, ok := b.Accounts["ongoing"]; ok {
		b.Charges["cover"] = append(b.Charges["cover"], []string{"ongoing"})
	}
	b.Defaults[shaping.ClassCover] = "cover"
	return b
}

// account is the session's reading of the account name.
func account(s *Session, name string) shaping.AccountMeters {
	return s.ShapeReadings().Accounts[name]
}

// SetPipeShaper installs a test machine directly on an outbound pipe.
func (s *Session) SetPipeShaper(pipe uint64, x shaping.Shaper) bool {
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return false
	}
	if s.cfg.ShapeBudget == nil || s.cfg.ShapeBudget.Unset() {
		b := openBudget()
		s.setShapeLimits(s.cfg.ShapeLimits, &b)
	}
	s.shapeSess()
	s.shapeInstall(p, x)
	s.wakePipe(p)
	s.wake(p.chSig)
	return true
}

// SetShaper installs f under the budget the session has, or else under
// openBudget: raw machine fixtures exercise the protocol limits without a
// host's bounds.
func (s *Session) SetShaper(f Factory) {
	if s.cfg.ShapeBudget == nil || s.cfg.ShapeBudget.Unset() {
		b := openBudget()
		s.setShapeLimits(s.cfg.ShapeLimits, &b)
	}
	s.installFactory(f, nil)
}

// openBudget pays every record, native datagram and handshake increment
// from an open account, has no charge for cover and bounds no delay.
func openBudget() shaping.Budget {
	return shaping.Budget{
		MaxAddedDelay: shaping.MaxDelay,
		Accounts:      map[string]shaping.Account{"open": {Kind: shaping.KindOpen}},
		Charges:       map[string][][]string{"open": {{"open"}}},
		Defaults: map[shaping.UnitClass]string{shaping.ClassRecord: "open", shaping.ClassDatagram: "open",
			shaping.ClassHandshake: "open"},
	}
}
