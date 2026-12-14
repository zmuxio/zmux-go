package shaping

import (
	"testing"
	"time"
)

// A requirement may name an account again only for other classes: a
// charge holds an account at most once.
func TestRequirementTwiceForOneClass(t *testing.T) {
	accounts := map[string]Account{"cap": {Kind: KindBalance, Ceiling: 10}}
	for _, c := range []struct {
		require []Requirement
		ok      bool
	}{
		{[]Requirement{{Account: "cap"}, {Account: "cap", Classes: []UnitClass{ClassCover}}}, false},
		{[]Requirement{{Account: "cap", Classes: []UnitClass{ClassRecord, ClassCover}}, {Account: "cap", Classes: []UnitClass{ClassCover}}}, false},
		{[]Requirement{{Account: "cap", Classes: []UnitClass{ClassRecord}}, {Account: "cap", Classes: []UnitClass{ClassCover}}}, true},
	} {
		if err := (Limits{Accounts: accounts, Require: c.require}).Validate(); (err == nil) != c.ok {
			t.Errorf("%+v: %v", c.require, err)
		}
	}
}

// A Budget without accounts takes them from Lightweight and keeps its own
// added delay.
func TestUnsetBudgetKeepsItsDelay(t *testing.T) {
	if d := (Budget{MaxAddedDelay: 10 * time.Millisecond}).Resolved().MaxAddedDelay; d != 10*time.Millisecond {
		t.Fatalf("delay %v", d)
	}
	if d := (Budget{}).Resolved().MaxAddedDelay; d != Lightweight().MaxAddedDelay {
		t.Fatalf("default delay %v", d)
	}
}

// A field of another kind is refused, as the configuration refuses it.
func TestAccountFieldOfAnotherKind(t *testing.T) {
	for _, a := range []Account{
		{Kind: KindOpen, Ceiling: 1},
		{Kind: KindBalance, Ceiling: 1, WindowSeconds: 1},
		{Kind: KindWindow, WindowSeconds: 1, PerSec: 1},
		{Kind: KindWindow, WindowSeconds: 1, Gated: true},
	} {
		b := Budget{Accounts: map[string]Account{"a": a}}
		if b.Validate() == nil {
			t.Errorf("%+v accepted", a)
		}
	}
}

// An added delay above MaxDelay is refused, as the configuration refuses
// it; Limits keep a negative delay for none added.
func TestDelayAboveMaxDelay(t *testing.T) {
	if err := (Budget{MaxAddedDelay: MaxDelay}).Validate(); err != nil {
		t.Fatal(err)
	}
	if (Budget{MaxAddedDelay: MaxDelay + 1}).Validate() == nil {
		t.Error("budget accepted")
	}
	if err := (Limits{MaxAddedDelay: -1}).Validate(); err != nil {
		t.Fatal(err)
	}
	if (Limits{MaxAddedDelay: MaxDelay + 1}).Validate() == nil {
		t.Error("limits accepted")
	}
}

// The names of an installation stay its own.
func TestInstalledNamesAreCopies(t *testing.T) {
	in := NewInstalled(Lightweight())
	in.Charges()[0] = "x"
	in.Accounts()[0] = "x"
	if h, ok := in.Charge(in.Charges()[0]); !ok || h != 1 {
		t.Fatal("charge names changed")
	}
	if r, _, ok := in.Account(in.Accounts()[0]); !ok || r != 1 {
		t.Fatal("account names changed")
	}
}
