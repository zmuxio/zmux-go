package core

import (
	"math/rand/v2"
	"net/netip"
	"slices"
	"testing"
)

// key is a test source prefix named by one letter.
func key(s string) netip.Prefix {
	return netip.PrefixFrom(netip.AddrFrom4([4]byte{10, 0, 0, s[0]}), 32)
}

// A carrier that gives up withdraws only itself; one a partner already
// took stays the session's.
func TestSplitPairingWithdraw(t *testing.T) {
	var sp SplitPairing
	a, b, c := [16]byte{1}, [16]byte{2}, "x"
	if r, _ := sp.Offer(a, true, "A-up"); r != PairWait {
		t.Fatal(r)
	}
	if r, _ := sp.Offer(b, true, "B-up"); r != PairWait {
		t.Fatal(r)
	}
	if !sp.Withdraw(a, "A-up") {
		t.Fatal("own carrier not withdrawn")
	}
	if r, got := sp.Offer(b, false, "B-down"); r != PairDone || got != "B-up" {
		t.Fatalf("the other pairing was disturbed: %v %v", r, got)
	}
	if sp.Withdraw(b, "B-up") {
		t.Fatal("a paired carrier was withdrawn")
	}
	if r, _ := sp.Offer(b, true, c); r != PairReject {
		t.Fatal("a used token paired again")
	}
	sp.Forget(b)
	if len(sp.used) != 0 || len(sp.wait) != 0 {
		t.Fatalf("state %v %v", sp.used, sp.wait)
	}
}

// One source may take every slot while no other asks. Once all are taken, a
// new source displaces the newest carriers of the one that holds the most,
// down to equal shares; a source cannot displace itself.
func TestPendingCarriersShares(t *testing.T) {
	p := PendingCarriers{MaxTotal: 6}
	var closed []int
	n := 0
	enter := func(src string) *PendingSlot {
		n++
		id := n
		var s *PendingSlot
		s, evicted := p.Enter(key(src), func() { closed = append(closed, id); p.Leave(s) })
		if evicted != nil {
			evicted()
		}
		return s
	}
	for range 6 {
		if enter("x") == nil {
			t.Fatal("a free slot was refused")
		}
	}
	if enter("x") != nil {
		t.Fatal("a source displaced itself")
	}
	for range 3 {
		if enter("y") == nil {
			t.Fatal("refused below an equal share")
		}
	}
	if !slices.Equal(closed, []int{6, 5, 4}) || p.Held(key("x")) != 3 || p.Held(key("y")) != 3 {
		t.Fatalf("displaced %v, x holds %d, y holds %d", closed, p.Held(key("x")), p.Held(key("y")))
	}
	if enter("x") != nil || enter("y") != nil {
		t.Fatal("a source displaced another beyond its equal share")
	}
	z := enter("z") // 3+3+0: takes one
	if z == nil || p.Held(key("x"))+p.Held(key("y")) != 5 || p.Total() != 6 {
		t.Fatalf("a third source: x %d, y %d, total %d", p.Held(key("x")), p.Held(key("y")), p.Total())
	}
	z2 := enter("z") // 2+3+1: y's newest gives way
	if z2 == nil || p.Held(key("x")) != 2 || p.Held(key("y")) != 2 {
		t.Fatalf("x %d, y %d", p.Held(key("x")), p.Held(key("y")))
	}
	if enter("z") != nil {
		t.Fatal("a source took more than its share")
	}
	// 2+2+2+0: the newest of one source, then the oldest of those one ahead.
	w := enter("w")
	if w == nil || enter("w") == nil || !slices.Equal(closed[len(closed)-2:], []int{2, 8}) {
		t.Fatalf("displaced %v", closed)
	}
	p.Leave(w)
	p.Leave(w) // twice: no effect
	if p.Total() != 5 || p.Peak() != 6 {
		t.Fatalf("after Leave: total %d, peak %d", p.Total(), p.Peak())
	}
	if enter("x") == nil {
		t.Fatal("the slot given back is not free")
	}
	p.Leave(z)
	p.Leave(z2)
	if p.Held(key("z")) != 0 || len(p.sources) != 3 {
		t.Fatalf("a source without slots is still counted: %d sources", len(p.sources))
	}
	unlimited := PendingCarriers{MaxTotal: -1}
	for i := range 5000 {
		if s, _ := unlimited.Enter(key("x"), nil); s == nil {
			t.Fatalf("unlimited total refused carrier %d", i)
		}
	}
}

// Sources with one carrier each share the slots equally: the oldest carrier
// gives way to a new source, and a source that holds one cannot take two.
func TestPendingCarriersManySources(t *testing.T) {
	p := PendingCarriers{MaxTotal: 4}
	var closed []int
	for i := range 8 {
		s, evicted := p.Enter(key(string([]byte{'a' + byte(i)})), func() { closed = append(closed, i) })
		if s == nil {
			t.Fatalf("source %d was refused", i)
		}
		if evicted != nil {
			evicted()
		}
	}
	if !slices.Equal(closed, []int{0, 1, 2, 3}) {
		t.Fatalf("displaced %v", closed)
	}
	// Those four have not ended their work: no fifth one is displaced.
	if s, _ := p.Enter(key("z"), nil); s != nil || p.leaving != 4 {
		t.Fatalf("admitted beyond the carriers that leave: %d leaving", p.leaving)
	}
}

// Stalled carriers keep their slots; a new carrier of any source displaces
// the oldest before any other carrier.
func TestPendingCarriersStall(t *testing.T) {
	p := PendingCarriers{MaxTotal: 6}
	var evicted []int
	enter := func(src string, n int) *PendingSlot {
		var sl *PendingSlot
		sl, f := p.Enter(key(src), func() { evicted = append(evicted, n); p.Leave(sl) })
		if f != nil {
			f()
		}
		return sl
	}
	x1, x2, x3 := enter("x", 1), enter("x", 2), enter("x", 3)
	if !p.Stall(x1) || p.Stall(x1) || !p.Stall(x2) || !p.Stall(x3) || !p.Stall(enter("y", 4)) {
		t.Fatal("not stalled once each")
	}
	enter("y", 5)
	enter("y", 6)
	p.Unstall(x1)
	if sl := enter("y", 7); sl == nil || !slices.Equal(evicted, []int{2}) || p.Total() != 6 {
		t.Fatalf("displaced %v, total %d", evicted, p.Total())
	}
	p.Leave(x2) // displaced already: no effect
	if p.Total() != 6 || p.leaving != 0 || p.Held(key("x")) != 2 || p.Stall(x2) {
		t.Fatalf("after displacement: total %d, x holds %d", p.Total(), p.Held(key("x")))
	}
}

// The source that holds the most is found as shares grow and shrink.
func TestPendingCarriersHeaviest(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	p := PendingCarriers{MaxTotal: 64}
	var held []*PendingSlot
	for range 20000 {
		src := key(string(rune('a' + r.IntN(1+r.IntN(12)))))
		most, own := 0, p.Held(src)
		for _, s := range p.sources {
			most = max(most, s.slots.Len())
		}
		full := p.Total() == 64
		s, _ := p.Enter(src, nil)
		p.leaving = 0
		if (s == nil) != (full && most <= own) || p.Total() > 64 || len(p.levels) > 0 && p.levels[len(p.levels)-1].Len() == 0 {
			t.Fatalf("full %v, most %d, own %d: admitted %v, total %d", full, most, own, s != nil, p.Total())
		}
		if s != nil {
			held = append(held, s)
		}
		for r.IntN(3) == 0 && len(held) > 0 {
			i := r.IntN(len(held))
			p.Leave(held[i])
			held = slices.Delete(held, i, i+1)
		}
	}
	for _, s := range held {
		p.Leave(s)
	}
	if p.Total() != 0 || len(p.sources) != 0 || len(p.levels) != 0 {
		t.Fatalf("left over: total %d, %d sources, %d levels", p.Total(), len(p.sources), len(p.levels))
	}
}
