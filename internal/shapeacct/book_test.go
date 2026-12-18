package shapeacct

import (
	"fmt"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

func headBudget() shaping.Budget {
	b := shaping.Lightweight()
	b.Accounts["head"] = shaping.Account{Scope: shaping.ScopePipe, Kind: shaping.KindBalance, Ceiling: 100, Initial: 100}
	b.Charges["head"] = [][]string{{"head"}}
	b.Defaults[shaping.ClassHandshake] = "head"
	return b
}

// An ended attachment leaves the book: its parts in flight still settle,
// into void, and the session sums keep its readings.
func TestEndedAttachmentLeavesTheBook(t *testing.T) {
	var b Book
	budget, l := headBudget(), shaping.Limits{}
	sc := NewScope()
	b.Attach(sc)
	b.Install(&budget, &l)
	var pm Payment
	if paid := b.Pay(&pm, sc, b.Charge(shaping.ClassHandshake, 0), 30); paid != 30 {
		t.Fatalf("paid %d", paid)
	}
	b.Commit(&pm)
	b.End(sc)
	if len(b.scopes) != 0 {
		t.Fatalf("%d scopes after the end", len(b.scopes))
	}
	b.Prove(&pm, 10)
	b.Settle(&pm)
	head := b.Readings(nil).Accounts["head"]
	if head.ConsumedBytes != 10 || head.VoidBytes != 90 || head.ReservedBytes != 0 {
		t.Fatalf("head %+v", head)
	}
	// A replacement no longer installs on it.
	b.Install(&budget, &l)
	if got := b.Readings(sc).Accounts["head"]; got.Left != 0 || got.Balance != 0 {
		t.Fatalf("ended instance %+v", got)
	}
}

func receipt(b shaping.Budget, extra uint64) shaping.HandshakeCharge {
	var h Handshake
	h.Allowance(b, shaping.Limits{}, nil, 0)
	return paid(&h, 0, extra)
}

// paid is a receipt the payer must be able to give.
func paid(h *Handshake, c shaping.Charge, extra uint64) shaping.HandshakeCharge {
	r, ok := h.Receipt(c, extra)
	if !ok {
		panic("unpaid test handshake")
	}
	return r
}

// What an Establish message may add is what its charge admits after the
// messages before it, on the instances of a new attachment.
func TestHandshakeAllowance(t *testing.T) {
	budget := headBudget()
	var h Handshake
	if n := h.Allowance(budget, shaping.Limits{}, nil, 0); n != 100 {
		t.Fatalf("first message: %d", n)
	}
	prior := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Baseline: 500, Extra: 60, Charge: receipt(budget, 60)}}
	if n := h.Allowance(budget, shaping.Limits{}, prior, 0); n != 40 {
		t.Fatalf("after 60: %d", n)
	}
	// Asking again keeps the same reservation.
	if n := h.Allowance(budget, shaping.Limits{}, prior, 0); n != 40 {
		t.Fatalf("asked again: %d", n)
	}
	prior[0].Charge = receipt(shaping.Lightweight(), 60)
	var light Handshake
	if n := light.Allowance(shaping.Budget{}, shaping.Limits{}, prior, 0); n == 0 {
		t.Fatal("Lightweight pays handshakes from an open account")
	}
	var over Handshake
	larger := headBudget()
	larger.Accounts["head"] = shaping.Account{Scope: shaping.ScopePipe, Initial: 101, Ceiling: 101}
	prior[0].Extra, prior[0].Charge = 101, receipt(larger, 101)
	if n := over.Allowance(budget, shaping.Limits{}, prior, 0); n != 0 {
		t.Fatalf("after a message its charge refuses: %d", n)
	}
	window := shaping.Lightweight()
	window.Defaults[shaping.ClassHandshake] = "ongoing"
	var pending Handshake
	// The first message's baseline cannot enlarge the allowance before
	// the attachment transfers both messages.
	funded := []shaping.HandshakeWrite{{At: prior[0].At, Baseline: 20_000, Extra: 60, Charge: receipt(window, 60)}}
	if n := pending.Allowance(window, shaping.Limits{}, funded, 0); n != window.Accounts["ongoing"].FloorBytes-60 {
		t.Fatalf("before the attachment: %d", n)
	}
}

func balanceBudget(name string, a shaping.Account) shaping.Budget {
	a.Kind = shaping.KindBalance
	return shaping.Budget{
		Accounts: map[string]shaping.Account{name: a},
		Charges:  map[string][][]string{name: {{name}}},
		Defaults: map[shaping.UnitClass]string{shaping.ClassRecord: name, shaping.ClassHandshake: name},
	}
}

// Disabling shaping freezes the local accounts too: they accrue nothing
// and pay nothing until it is enabled again, without a second initial.
func TestDisableFreezesLocalAccounts(t *testing.T) {
	var b Book
	budget := shaping.Lightweight()
	l := shaping.Limits{Accounts: map[string]shaping.Account{"cap": {Kind: shaping.KindBalance, Ceiling: 1000, PerSec: 100}},
		Require: []shaping.Requirement{{Account: "cap"}}}
	b.Install(&budget, &l)
	b.At(2_000_000, 2)
	if got := b.Readings(nil).Local["cap"]; got.Left != 200 || got.CreditedBytes != 200 {
		t.Fatalf("enabled %+v", got)
	}
	b.Install(nil, &l)
	b.At(7_000_000, 7)
	if got := b.Readings(nil).Local["cap"]; got.Balance != 200 || got.Left != 0 || got.CreditedBytes != 200 {
		t.Fatalf("disabled %+v", got)
	}
	b.Install(&budget, &l)
	b.At(8_000_000, 8)
	if got := b.Readings(nil).Local["cap"]; got.Balance != 300 || got.Left != 300 || got.CreditedBytes != 300 {
		t.Fatalf("enabled again %+v", got)
	}
}

// An account with a zero ceiling exists: raising the ceiling later does
// not grant initial.
func TestZeroCeilingGetsNoLaterInitial(t *testing.T) {
	var b Book
	zero := balanceBudget("head", shaping.Account{})
	l := shaping.Limits{}
	b.Install(&zero, &l)
	raised := balanceBudget("head", shaping.Account{Ceiling: 32768, Initial: 32768})
	b.Install(&raised, &l)
	if got := b.Readings(nil).Accounts["head"]; got.Balance != 0 || got.CreditedBytes != 0 {
		t.Fatalf("head %+v", got)
	}
}

// release releases n bytes of the gated balance "burst" on scope sc.
func release(t *testing.T, b *Book, sc *Scope, n uint64) {
	t.Helper()
	ref, _, ok := b.Names().Account("burst")
	if !ok {
		t.Fatal("no account burst")
	}
	b.Transfer(sc, &shaping.Transfer{Op: shaping.Release, Account: ref, Len: n, For: time.Hour})
}

// A settlement while frozen voids the unproved part; the unused part of
// its tranche keeps its original expiry.
func TestFrozenTrancheVoidsUnproved(t *testing.T) {
	var b Book
	budget, l := balanceBudget("burst", shaping.Account{Ceiling: 100, Initial: 100, Gated: true}), shaping.Limits{}
	b.Install(&budget, &l)
	release(t, &b, nil, 100)
	var pm Payment
	if paid := b.Pay(&pm, nil, b.Charge(shaping.ClassRecord, 0), 30); paid != 30 {
		t.Fatalf("paid %d", paid)
	}
	b.Commit(&pm)
	other := balanceBudget("other", shaping.Account{Ceiling: 1})
	b.Install(&other, &l)
	b.Settle(&pm)
	if got := b.Readings(nil).Accounts["burst"]; got.Left != 0 || got.VoidBytes != 30 || got.ExpiredBytes != 0 || got.ReservedBytes != 0 {
		t.Fatalf("frozen burst %+v", got)
	}
	b.Install(&budget, &l)
	if got := b.Readings(nil).Accounts["burst"]; got.Left != 70 || got.VoidBytes != 30 || got.ExpiredBytes != 0 || got.ReservedBytes != 0 {
		t.Fatalf("burst %+v", got)
	}
}

// A settlement after thaw returns unproved bytes to the original tranche.
func TestTrancheSettledAfterThaw(t *testing.T) {
	var b Book
	budget, l := balanceBudget("burst", shaping.Account{Ceiling: 100, Initial: 100, Gated: true}), shaping.Limits{}
	b.Install(&budget, &l)
	release(t, &b, nil, 100)
	var pm Payment
	b.Pay(&pm, nil, b.Charge(shaping.ClassRecord, 0), 30)
	b.Commit(&pm)
	other := balanceBudget("other", shaping.Account{Ceiling: 1})
	b.Install(&other, &l)
	b.Install(&budget, &l)
	b.Settle(&pm)
	if got := b.Readings(nil).Accounts["burst"]; got.Left != 100 || got.VoidBytes != 0 || got.ExpiredBytes != 0 || got.ReservedBytes != 0 {
		t.Fatalf("burst %+v", got)
	}
}

func TestWidenedWindowUsesOnlyKeptBaseline(t *testing.T) {
	var b Book
	budget, limits := shaping.Lightweight(), shaping.Limits{}
	budget.Accounts["ongoing"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: 2, ExtraBytesPPM: 1_000_000}
	b.Install(&budget, &limits)
	b.Ordinary(nil, 0, 1000, false)
	b.At(5_000_000, 5)
	budget.Accounts["ongoing"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: 10, ExtraBytesPPM: 1_000_000}
	b.Install(&budget, &limits)
	b.Ordinary(nil, 0, 50, false) // a late completion of a discarded bin
	b.Ordinary(nil, 4, 100, false)
	if got := b.Readings(nil).Accounts["ongoing"]; got.BaselineBytes != 100 || got.Left != 100 {
		t.Fatalf("widened window: %+v", got)
	}
}

// A tranche counts against the bound until it expires, also when units
// have reserved all of it.
func TestUsedTranchesCountUntilExpiry(t *testing.T) {
	var b Book
	budget, l := balanceBudget("burst", shaping.Account{Ceiling: 1000, Initial: 1000, Gated: true}), shaping.Limits{}
	b.Install(&budget, &l)
	pms := make([]Payment, shaping.MaxTranches)
	for i := range pms {
		release(t, &b, nil, 10)
		if paid := b.Pay(&pms[i], nil, b.Charge(shaping.ClassRecord, 0), 10); paid != 10 {
			t.Fatalf("paid %d", paid)
		}
	}
	release(t, &b, nil, 10)
	if got := b.Readings(nil).Accounts["burst"]; got.ReleasedBytes != 10*shaping.MaxTranches || got.Balance != 1000-10*shaping.MaxTranches {
		t.Fatalf("burst %+v", got)
	}
	for i := range pms {
		b.Settle(&pms[i])
	}
}

// Ending an attachment voids its balance and later unproved returns. An
// unused release is dropped and cannot later expire in the retired scope.
func TestEndVoidsBalanceAndUnprovedReturns(t *testing.T) {
	var b Book
	budget, l := balanceBudget("burst", shaping.Account{Scope: shaping.ScopePipe, Ceiling: 100, Initial: 100, Gated: true}), shaping.Limits{}
	sc := NewScope()
	b.Attach(sc)
	b.Install(&budget, &l)
	release(t, &b, sc, 50)
	var pm Payment
	if paid := b.Pay(&pm, sc, b.Charge(shaping.ClassRecord, 0), 30); paid != 30 {
		t.Fatalf("paid %d", paid)
	}
	b.Commit(&pm)
	b.End(sc)
	if got := b.Readings(nil).Accounts["burst"]; got.VoidBytes != 50 || got.ExpiredBytes != 0 || got.ReservedBytes != 30 {
		t.Fatalf("ended burst %+v", got)
	}
	b.At(uint64(time.Hour/time.Microsecond), int64(time.Hour/time.Second))
	b.Settle(&pm)
	if got := b.Readings(nil).Accounts["burst"]; got.VoidBytes != 80 || got.ExpiredBytes != 0 || got.ReservedBytes != 0 {
		t.Fatalf("burst %+v", got)
	}
}

// A direction account discarded among the frozen ones ends with what each
// attachment paid from it: defined again, it is a new account.
func TestEvictedAccountEndsAttachmentShares(t *testing.T) {
	var b Book
	l := shaping.Limits{}
	sc := NewScope()
	b.Attach(sc)
	x := balanceBudget("x", shaping.Account{Ceiling: 100, Initial: 100})
	x.Accounts["pipe"] = shaping.Account{Scope: shaping.ScopePipe, Kind: shaping.KindBalance, Ceiling: 100, Initial: 100}
	x.Charges["x"] = append(x.Charges["x"], []string{"pipe"})
	b.Install(&x, &l)
	var pm Payment
	b.Pay(&pm, sc, b.Charge(shaping.ClassRecord, 0), 10)
	b.Commit(&pm)
	b.Prove(&pm, 10)
	b.Settle(&pm)
	for round := range 2 {
		many := shaping.Budget{Accounts: map[string]shaping.Account{}, Charges: map[string][][]string{}}
		for i := range shaping.MaxAccounts {
			name := fmt.Sprintf("a%d-%d", round, i)
			many.Accounts[name] = shaping.Account{Kind: shaping.KindOpen}
			many.Charges[name] = [][]string{{name}}
		}
		b.Install(&many, &l)
	}
	pipe := shaping.Budget{Accounts: map[string]shaping.Account{}}
	for i := range shaping.MaxAccounts {
		pipe.Accounts[fmt.Sprintf("p%d", i)] = shaping.Account{Scope: shaping.ScopePipe, Kind: shaping.KindOpen}
	}
	b.Install(&pipe, &l)
	b.Install(nil, &l)
	if _, ok := b.Readings(nil).Accounts["pipe"]; ok {
		t.Error("evicted pipe account still has a session reading")
	}
	b.Install(&x, &l)
	if got := b.Readings(sc).Accounts["x"]; got.ConsumedBytes != 0 {
		t.Fatalf("x of the attachment %+v", got)
	}
	if got := b.Readings(nil).Accounts["x"]; got.ConsumedBytes != 0 || got.Balance != 100 {
		t.Fatalf("x %+v", got)
	}
}

// Moving a prefix of a payment moves the shortfall those bytes passed
// down the chain: it is counted when they are committed, not before.
func TestTakeMovesShortfall(t *testing.T) {
	var b Book
	budget := shaping.Budget{
		Accounts: map[string]shaping.Account{"a": {Kind: shaping.KindBalance, Ceiling: 10, Initial: 10},
			"z": {Kind: shaping.KindBalance, Ceiling: 100, Initial: 100}},
		Charges:  map[string][][]string{"az": {{"a", "z"}}},
		Defaults: map[shaping.UnitClass]string{shaping.ClassRecord: "az"},
	}
	l := shaping.Limits{}
	b.Install(&budget, &l)
	var pm Payment
	if paid := b.Pay(&pm, nil, b.Charge(shaping.ClassRecord, 0), 30); paid != 30 {
		t.Fatalf("paid %d", paid)
	}
	part := b.Take(&pm, 15)
	b.Commit(&part)
	if got := b.Readings(nil).Accounts["a"]; got.ShortBytes != 5 {
		t.Fatalf("a after the first part %+v", got)
	}
	b.Settle(&pm) // the rest is withdrawn before it is handed off
	b.Prove(&part, 15)
	b.Settle(&part)
	if got := b.Readings(nil).Accounts["a"]; got.ShortBytes != 5 || got.ConsumedBytes != 10 {
		t.Fatalf("a %+v", got)
	}
	if got := b.Readings(nil).Accounts["z"]; got.ConsumedBytes != 5 || got.Balance != 95 {
		t.Fatalf("z %+v", got)
	}
}

// The receipts of an Establish transfer together or not at all; the
// attachment they would have started leaves nothing in the readings.
func TestTransferHandshakeIsAtomic(t *testing.T) {
	var b Book
	budget := shaping.Lightweight()
	budget.Accounts["entry"] = shaping.Account{Kind: shaping.KindBalance, Ceiling: 500, Initial: 500}
	budget.Accounts["head"] = shaping.Account{Scope: shaping.ScopePipe, Kind: shaping.KindBalance, Ceiling: 50, Initial: 50}
	budget.Charges["entry"] = [][]string{{"entry"}}
	budget.Defaults[shaping.ClassHandshake] = "entry"
	l := shaping.Limits{}
	failed := NewScope()
	b.Attach(failed)
	b.Install(&budget, &l)
	at := func(*shaping.HandshakeWrite) int64 { return 0 }
	refused := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Baseline: 200, Extra: 300, Charge: receipt(budget, 300)}, {At: time.Unix(1, 0), Baseline: 200, Extra: 300, Charge: receipt(budget, 300)}}
	if b.TransferHandshake(failed, refused, at, nil) {
		t.Fatal("600 optional bytes transferred from 500")
	}
	// A shared record admitted after the Establish competes for the same
	// account. Its failure must also withdraw the first reservation.
	offer := NewScope()
	b.Attach(offer)
	record := RecordPayment{Extra: 300, Charge: receipt(budget, 300)}
	if b.TransferHandshake(offer, refused[:1], at, &record) {
		t.Fatal("the offer overran the remaining balance")
	}
	if got := b.Readings(offer); got.Accounts != nil || got.Local != nil {
		t.Fatalf("the failed offer left readings %+v", got)
	}
	r := b.Readings(nil)
	if got := r.Accounts["entry"]; got.Balance != 500 || got.ReservedBytes != 0 || got.ConsumedBytes != 0 || got.VoidBytes != 0 {
		t.Fatalf("entry after the refusal %+v", got)
	}
	if got := r.Accounts["ongoing"]; got.BaselineBytes != 0 {
		t.Fatalf("ongoing after the refusal %+v", got)
	}
	if got := r.Accounts["head"]; got.CreditedBytes != 0 || got.VoidBytes != 0 {
		t.Fatalf("head after the refusal %+v", got)
	}
	if got := b.Readings(failed); got.Accounts != nil || got.Local != nil {
		t.Fatalf("the failed attachment reads %+v", got.Accounts)
	}
	b.End(failed)
	if got := b.Readings(nil).Accounts["head"]; got.CreditedBytes != 0 || got.VoidBytes != 0 {
		t.Fatalf("head after the end %+v", got)
	}
	sc := NewScope()
	b.Attach(sc)
	accepted := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Baseline: 200, Extra: 300, Charge: receipt(budget, 300)}, {At: time.Unix(1, 0), Baseline: 200, Extra: 200, Charge: receipt(budget, 200)}}
	if !b.TransferHandshake(sc, accepted, at, nil) {
		t.Fatal("500 optional bytes refused")
	}
	r = b.Readings(nil)
	if got := r.Accounts["entry"]; got.Balance != 0 || got.ConsumedBytes != 500 {
		t.Fatalf("entry %+v", got)
	}
	if got := r.Accounts["ongoing"]; got.BaselineBytes != 400 {
		t.Fatalf("ongoing %+v", got)
	}
}

// A replacement that leaves a charge's accounts as they were keeps the
// charge: what was paid under it is not admitted again.
func TestReplacementKeepsUnchangedCharge(t *testing.T) {
	var b Book
	budget, l := balanceBudget("head", shaping.Account{Ceiling: 100, Initial: 100}), shaping.Limits{}
	b.Install(&budget, &l)
	c := b.Charge(shaping.ClassRecord, 0)
	more := balanceBudget("head", shaping.Account{Ceiling: 200})
	more.Accounts["another"] = shaping.Account{Kind: shaping.KindOpen}
	more.Charges["another"] = [][]string{{"another"}}
	b.Install(&more, &l)
	if b.Charge(shaping.ClassRecord, 0) != c {
		t.Fatal("an unchanged charge became another one")
	}
	h, _ := b.Names().Charge("another")
	if b.Charge(shaping.ClassRecord, h) == c {
		t.Fatal("another charge took its place")
	}
	moved := balanceBudget("head", shaping.Account{Ceiling: 100})
	moved.Accounts["head"] = shaping.Account{Kind: shaping.KindWindow, WindowSeconds: 1}
	b.Install(&moved, &l)
	if b.Charge(shaping.ClassRecord, 0) == c {
		t.Fatal("a charge of another account kept its identity")
	}
}

func TestEstablishChargeAcrossBudgets(t *testing.T) {
	from := headBudget()
	var h Handshake
	writes := shaping.HandshakeWrites{}
	c, _ := shaping.NewInstalled(from).Charge("head")
	h.Allowance(from, shaping.Limits{}, nil, c)
	writes[0].At, writes[0].Charge, writes[0].Extra = time.Unix(1, 0), paid(&h, c, 40), 40
	to := from.Clone()
	to.Accounts["aaa"] = shaping.Account{Kind: shaping.KindOpen}
	to.Charges["aaa"] = [][]string{{"aaa"}}
	var b Book
	b.Install(&to, &shaping.Limits{})
	sc := NewScope()
	b.Attach(sc)
	if !b.TransferHandshake(sc, writes[:], func(*shaping.HandshakeWrite) int64 { return 0 }, nil) {
		t.Fatal("charge with a different handle should transfer")
	}
	if a := b.Readings(nil).Accounts; a["head"].ConsumedBytes != 40 || a["handshake"].ConsumedBytes != 0 {
		t.Fatalf("paid by handle instead of charge: %+v", a)
	}
}

func TestFrozenReadingsAcrossReplacements(t *testing.T) {
	var b Book
	l := shaping.Limits{}
	sc := NewScope()
	b.Attach(sc)
	b.StartLightweight()
	at := func(*shaping.HandshakeWrite) int64 { return 0 }
	writes := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Extra: 248, Charge: receipt(shaping.Lightweight(), 248)}}
	if !b.TransferHandshake(sc, writes, at, nil) {
		t.Fatal("handshake refused")
	}
	balance := balanceBudget("handshake", shaping.Account{Initial: 100000, Ceiling: 100000})
	b.Install(&balance, &l)
	for _, scope := range []*Scope{nil, sc} {
		r := b.Readings(scope).Accounts
		if r["handshake"].ConsumedBytes != 0 || r["handshake.direction.open"].ConsumedBytes != 248 {
			t.Errorf("after replacement: %+v", r)
		}
	}
	pipe := balanceBudget("handshake", shaping.Account{Scope: shaping.ScopePipe, Initial: 100, Ceiling: 100})
	b.Install(&pipe, &l)
	writes[0].Extra, writes[0].Charge = 40, receipt(pipe, 40)
	if !b.TransferHandshake(sc, writes, at, nil) {
		t.Fatal("pipe handshake refused")
	}
	b.Install(nil, &l)
	r := b.Readings(nil).Accounts
	if r["handshake"].ConsumedBytes != 40 || r["handshake.direction.open"].ConsumedBytes != 248 ||
		r["handshake.direction.balance"].Balance != 100000 || r["handshake.direction.balance"].Left != 0 {
		t.Errorf("disabled: %+v", r)
	}
	light := shaping.Lightweight()
	b.Install(&light, &l)
	for _, scope := range []*Scope{nil, sc} {
		r := b.Readings(scope).Accounts
		if _, duplicate := r["handshake.direction.open"]; duplicate || r["handshake"].ConsumedBytes != 248 ||
			r["handshake.pipe.balance"].ConsumedBytes != 40 {
			t.Errorf("after thaw: %+v", r)
		}
	}
}

// A default is a selection too. A different session default must not
// redirect it, and a missing or changed second charge rolls back both.
func TestEstablishDefaultAndRedirect(t *testing.T) {
	from := headBudget()
	var h Handshake
	var writes shaping.HandshakeWrites
	explicit, _ := shaping.NewInstalled(from).Charge("handshake")
	for i, c := range []shaping.Charge{0, explicit} {
		w := &writes[i]
		w.Allowance = h.Allowance(from, shaping.Limits{}, writes[:i], c)
		w.At, w.Charge, w.Extra = time.Unix(1, 0), paid(&h, c, 20), 20
	}
	to := from.Clone()
	to.Defaults[shaping.ClassHandshake] = "ongoing"
	l := shaping.Limits{Accounts: map[string]shaping.Account{"cap": {Initial: 50, Ceiling: 50}},
		Require: []shaping.Requirement{{Account: "cap"}}}
	var b Book
	b.Install(&to, &l)
	sc := NewScope()
	b.Attach(sc)
	at := func(*shaping.HandshakeWrite) int64 { return 0 }
	if !b.TransferHandshake(sc, writes[:], at, nil) {
		t.Fatal("compatible charges refused")
	}
	r := b.Readings(nil)
	if r.Accounts["head"].ConsumedBytes != 20 || r.Accounts["handshake"].ConsumedBytes != 20 ||
		r.Accounts["ongoing"].ConsumedBytes != 0 || r.Local["cap"].ConsumedBytes != 40 {
		t.Fatalf("changed default: %+v", r)
	}
	for _, chains := range [][][]string{{{"ongoing"}}, nil} {
		if chains == nil {
			delete(to.Charges, "handshake")
		} else {
			to.Charges["handshake"] = chains
		}
		var receiver Book
		receiver.Install(&to, &l)
		sc := NewScope()
		receiver.Attach(sc)
		if receiver.TransferHandshake(sc, writes[:], at, nil) {
			t.Fatalf("accepted changed charge %v", chains)
		}
		r := receiver.Readings(nil)
		if r.Accounts["head"].CreditedBytes != 0 || r.Accounts["ongoing"].ConsumedBytes != 0 ||
			r.Local["cap"].Left != 50 || receiver.Readings(sc).Accounts != nil {
			t.Fatalf("partial transfer: %+v", r)
		}
	}
}

func TestHandshakeNeedsCharge(t *testing.T) {
	for _, from := range []shaping.Budget{{}, shaping.Lightweight()} {
		paid := receipt(from, 40)
		if paid == (shaping.HandshakeCharge{}) {
			t.Fatal("missing Lightweight receipt")
		}
		for _, tc := range []struct {
			charge         shaping.HandshakeCharge
			redirect, want bool
		}{
			{paid, false, true}, {paid, true, false}, {shaping.HandshakeCharge{}, false, false},
		} {
			to := headBudget()
			if tc.redirect {
				delete(to.Charges, "handshake")
			}
			var b Book
			b.Install(&to, &shaping.Limits{})
			sc := NewScope()
			b.Attach(sc)
			writes := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Extra: 40, Charge: tc.charge}}
			ok := b.TransferHandshake(sc, writes, func(*shaping.HandshakeWrite) int64 { return 0 }, nil)
			a := b.Readings(nil).Accounts
			if ok != tc.want || a["head"].ConsumedBytes != 0 || ok && a["handshake"].ConsumedBytes != 40 {
				t.Fatalf("unset %v, transfer %v, want %v, accounts %+v", from.Unset(), ok, tc.want, a)
			}
		}
	}
}

func TestHandshakeKeepsPaymentSplit(t *testing.T) {
	from := balanceBudget("a", shaping.Account{Initial: 20, Ceiling: 100})
	from.Accounts["b"] = shaping.Account{Scope: shaping.ScopePipe, Initial: 100, Ceiling: 100}
	from.Charges["a"] = [][]string{{"a", "b"}}
	var h Handshake
	h.Allowance(from, shaping.Limits{}, nil, 0)
	writes := []shaping.HandshakeWrite{{At: time.Unix(1, 0), Extra: 100, Charge: paid(&h, 0, 100)}}
	for _, enough := range []bool{true, false} {
		to := from.Clone()
		to.Accounts["a"] = shaping.Account{Initial: 100, Ceiling: 100}
		if !enough {
			to.Accounts["b"] = shaping.Account{Scope: shaping.ScopePipe, Initial: 79, Ceiling: 100}
		}
		var b Book
		b.Install(&to, &shaping.Limits{})
		sc := NewScope()
		b.Attach(sc)
		ok := b.TransferHandshake(sc, writes, func(*shaping.HandshakeWrite) int64 { return 0 }, nil)
		r := b.Readings(nil).Accounts
		if ok != enough || ok && (r["a"].ConsumedBytes != 20 || r["a"].ShortBytes != 80 || r["b"].ConsumedBytes != 80) ||
			!ok && (r["a"].Left != 100 || r["a"].ShortBytes != 0 || b.Readings(sc).Accounts != nil) {
			t.Errorf("funded %v, transfer %v: %+v", enough, ok, r)
		}
	}
}

func TestFrozenNameAfterCrossScopeEviction(t *testing.T) {
	for _, scope := range []shaping.AccountScope{shaping.ScopeDirection, shaping.ScopePipe} {
		var b Book
		sc := NewScope()
		b.Attach(sc)
		install := func(name string, s shaping.AccountScope) {
			def := balanceBudget(name, shaping.Account{Scope: s, Initial: 100, Ceiling: 100})
			b.Install(&def, &shaping.Limits{})
		}
		install("head", scope)
		var pm Payment
		b.Pay(&pm, sc, b.Charge(shaping.ClassHandshake, 0), 40)
		b.Commit(&pm)
		b.Prove(&pm, 40)
		b.Settle(&pm)
		other := shaping.ScopePipe
		if scope == other {
			other = shaping.ScopeDirection
		}
		install("head", other)
		for i := range shaping.MaxFrozenAccounts + 1 {
			install(fmt.Sprintf("other%d", i), other)
		}
		for range 2 {
			for _, target := range []*Scope{nil, sc} {
				r := b.Readings(target).Accounts
				if got := r["head"]; got.Scope != scope || got.ConsumedBytes != 40 {
					t.Errorf("retained %v read as %+v", scope, got)
				}
			}
			install("head", scope)
		}
	}
}
