package shapeacct

import (
	"cmp"
	"math"
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
)

// baseBin holds the ordinary bytes one scope proved in a dispatch second.
type baseBin struct {
	second                int64
	baseline, provisional uint64
}

// useBin holds what one window account consumed, and of it what it keeps as
// an unresolved estimate, in a dispatch second.
type useBin struct {
	second           int64
	used, unresolved uint64
}

// tranche is released bytes of a gated balance: units pay from it until it
// expires.
type tranche struct {
	until, seq         uint64
	amount, used, held uint64 // held: of used, in parts still in flight
	expired            bool
}

func (t *tranche) live() bool { return !t.expired && t.used < t.amount }

// balance is the arithmetic of a balance account: accrual from the clock
// and from the own bytes of its scope, with one remainder.
type balance struct {
	p                           shaping.Account
	initialized                 bool
	level, rem, lastUS, lastOwn uint64
}

func (a *balance) accrue(us, own uint64) {
	elapsed, earned := max(us, a.lastUS)-a.lastUS, own-min(own, a.lastOwn)
	a.lastUS, a.lastOwn = max(us, a.lastUS), max(own, a.lastOwn)
	if a.level >= a.p.Ceiling {
		return
	}
	room := a.p.Ceiling - a.level
	add := Refill(earned, a.p.PerMB, &a.rem)
	if add >= room {
		a.level, a.rem = a.p.Ceiling, 0
		return
	}
	more := Refill(elapsed, a.p.PerSec, &a.rem)
	if more >= room-add {
		a.level, a.rem = a.p.Ceiling, 0
		return
	}
	a.level += add + more
}

// set puts p in force; nil freezes the balance, which keeps its level and
// loses its remainder.
func (a *balance) set(p *shaping.Account) {
	if p == nil {
		a.p, a.rem = shaping.Account{}, 0
		return
	}
	a.p = *p
	if !a.initialized {
		a.initialized, a.level = true, p.Initial
	}
	if a.level >= p.Ceiling {
		a.level, a.rem = p.Ceiling, 0
	}
}

type scopeIndex struct {
	live [tables][]*inst // nil when the account lives in the other scope
	use  [tables][]*use  // an attachment's share of direction accounts
}

// Scope is what every account of the direction, or of one outbound
// attachment, sees: its proved own bytes and its history of proved ordinary
// bytes. It holds the instances of the accounts that live there.
type Scope struct {
	all map[key]*inst // frozen accounts included
	*scopeIndex
	uses    map[key]*use // the same by account, across budgets
	bins    []baseBin    // ascending
	span    int64        // longest window of this scope, including frozen ones
	first   int64        // oldest second that can still hold baseline
	own     uint64       // proved own bytes
	rev     uint64       // bumped when the history changes
	clipped uint64       // padding the charges of its units could not pay
	frozen  [tables]int
	pipe    bool // an attachment's
	ended   bool // the attachment ended: nothing is installed any more
	gone    bool // the attachment never came to be: it has no readings
}

// NewScope returns the scope of a new outbound attachment; Book.Attach
// starts its accounts.
func NewScope() *Scope { return newScope(true) }

func newScope(pipe bool) *Scope {
	return &Scope{pipe: pipe, first: math.MinInt64}
}

// inst is one account of one scope instance.
type inst struct {
	sc     *Scope
	sum    *pipeSum // a pipe account: the session's sum over attachments
	key    key
	def    shaping.Account // the parameters in force, or those it was frozen with
	m      counts
	bal    balance
	gen    uint64 // the installation that last defined it
	frozen uint64 // its place in freezing order; 0: not frozen
	// A gated balance.
	tranches []tranche
	seq      uint64
	// A window: its charges by dispatch second, their sum, and one past the
	// latest second whose charges it discarded.
	bins    []useBin
	used    uint64
	unres   uint64 // of used, the unresolved estimates
	lost    int64
	bSec    int64 // B is the baseline cached at this second and scope revision
	bRev    uint64
	b       uint64
	queued  bool // in Book.unres
	hasLost bool
	bOK     bool
	live    bool // a budget defines it
	ended   bool
}

func (a *inst) add(i int, n uint64) {
	a.m[i] = satAdd(a.m[i], n)
	if a.sum != nil {
		a.sum.counts[i] = satAdd(a.sum.counts[i], n)
	}
}

func (a *inst) sub(i int, n uint64) {
	a.m[i] -= min(n, a.m[i])
	if a.sum != nil {
		a.sum.counts[i] -= min(n, a.sum.counts[i])
	}
}

// dropSum takes what the instance counted out of the session's sum over
// attachments: its readings end.
func (a *inst) dropSum(b *Book) {
	if a.sum != nil {
		for i, n := range a.m {
			a.sum.counts[i] -= min(n, a.sum.counts[i])
		}
		a.sum.instances--
		if a.sum.instances == 0 {
			delete(b.sums, a.key)
		}
		a.sum = nil
	}
}

func (m *counts) into(r *shaping.AccountMeters) {
	r.CreditedBytes, r.ReleasedBytes, r.ExpiredBytes, r.VoidBytes = m[cCredited], m[cReleased], m[cExpired], m[cVoid]
	r.ReservedBytes, r.ConsumedBytes, r.UnresolvedBytes, r.ShortBytes = m[cReserved], m[cConsumed], m[cUnresolved], m[cShort]
}

// settle brings the instance to the clock before it is read or changed.
func (a *inst) settle(b *Book) {
	switch a.key.kind {
	case shaping.KindBalance:
		before := a.bal.level
		a.bal.accrue(b.us, a.sc.own)
		if n := a.bal.level - before; n != 0 {
			a.add(cCredited, n)
		}
		drop := false
		for i := range a.tranches {
			t := &a.tranches[i]
			if !t.expired && b.us >= t.until {
				t.expired = true
				a.add(cExpired, t.amount-t.used)
			}
			drop = drop || t.held == 0 && !t.live()
		}
		if drop {
			a.tranches = slices.DeleteFunc(a.tranches, func(t tranche) bool { return t.held == 0 && !t.live() })
		}
	case shaping.KindWindow:
		first := b.sec - int64(a.def.WindowSeconds)
		n := 0
		for n < len(a.bins) && a.bins[n].second < first {
			if a.bins[n].used != 0 {
				a.used -= a.bins[n].used
				a.unres -= a.bins[n].unresolved
				a.lost, a.hasLost = max(a.lost, a.bins[n].second+1), true
			}
			n++
		}
		if n != 0 {
			a.bins = slices.Delete(a.bins, 0, n)
		}
	case shaping.KindOpen: // nothing changes with time
	}
}

func (a *inst) usable() bool { return a.live && !a.ended }

// set puts p in force (nil: the account is frozen), after settling under
// the parameters it had.
func (a *inst) set(b *Book, p *shaping.Account) {
	a.settle(b)
	if a.key.kind == shaping.KindBalance {
		fresh := !a.bal.initialized && p != nil
		before := a.bal.level
		a.bal.set(p)
		if fresh {
			before = p.Initial
			a.add(cCredited, before)
		}
		// A lower ceiling discards the balance above it.
		a.add(cVoid, before-a.bal.level)
	}
	a.live = p != nil
	if p != nil {
		a.def = *p
		a.bOK = false
	}
}

func (a *inst) end(b *Book) {
	if a.ended {
		return
	}
	a.settle(b)
	if a.key.kind == shaping.KindBalance {
		a.add(cVoid, a.bal.level)
		a.bal.level = 0
		a.bal.set(nil)
		// An ended instance no longer has tranches to spend or expire.
		a.tranches = nil
	}
	a.live, a.ended = false, true
}

// baseline is B: the ordinary bytes the scope proved in bins that start
// strictly after now less the window.
func (a *inst) baseline(b *Book) uint64 {
	sc := a.sc
	sc.keep(b.sec)
	if a.bOK && a.bSec == b.sec && a.bRev == sc.rev {
		return a.b
	}
	first := b.sec - int64(a.def.WindowSeconds)
	var sum uint64
	for i := len(sc.bins) - 1; i >= 0 && sc.bins[i].second > first; i-- {
		sum = satAdd(sum, sc.bins[i].baseline)
	}
	a.b, a.bSec, a.bRev, a.bOK = sum, b.sec, sc.rev, true
	return sum
}

// allowance is max(floor(B×ppm/10^6), floor) without overflow.
func (a *inst) allowance(b *Book) uint64 {
	base, ppm := a.baseline(b), uint64(a.def.ExtraBytesPPM)
	return max(base/1_000_000*ppm+base%1_000_000*ppm/1_000_000, a.def.FloorBytes)
}

// lostHistory reports a window reaching back into charges it discarded
// under a shorter window: it admits nothing until they leave the window.
func (a *inst) lostHistory(b *Book) bool {
	return a.hasLost && b.sec-int64(a.def.WindowSeconds) < a.lost
}

// available is what the account can pay now.
func (a *inst) available(b *Book) uint64 {
	a.settle(b)
	if !a.usable() {
		return 0
	}
	switch a.key.kind {
	case shaping.KindBalance:
		if !a.def.Gated {
			return a.bal.level
		}
		var n uint64
		for i := range a.tranches {
			if t := &a.tranches[i]; t.live() {
				n += t.amount - t.used
			}
		}
		return n
	case shaping.KindWindow:
		if a.lostHistory(b) {
			return 0
		}
		allowance := a.allowance(b)
		return allowance - min(allowance, satAdd(a.used, a.m[cReserved]))
	case shaping.KindOpen:
	}
	return math.MaxUint64
}

// reserve takes n available bytes and appends the parts they are.
func (a *inst) reserve(n uint64, parts []part, tmpl part) []part {
	if n == 0 {
		return parts
	}
	a.add(cReserved, n)
	tmpl.inst = a
	if a.key.kind != shaping.KindBalance || !a.def.Gated {
		if a.key.kind == shaping.KindBalance {
			a.bal.level -= n
		}
		tmpl.n = n
		return append(parts, tmpl)
	}
	for i := range a.tranches {
		t := &a.tranches[i]
		if n == 0 {
			break
		}
		if !t.live() {
			continue
		}
		k := min(n, t.amount-t.used)
		t.used += k
		t.held += k
		tmpl.n, tmpl.seq = k, t.seq
		parts = append(parts, tmpl)
		n -= k
	}
	return parts
}

func (a *inst) tranche(seq uint64) *tranche {
	for i := range a.tranches {
		if a.tranches[i].seq == seq {
			return &a.tranches[i]
		}
	}
	return nil
}

// charge counts n bytes in the dispatch bin second of a window.
func (a *inst) charge(b *Book, second int64, n uint64, unresolved bool) {
	if a.key.kind != shaping.KindWindow || n == 0 {
		return
	}
	if second < b.sec-int64(a.def.WindowSeconds) {
		return // the bin already left the window
	}
	i, ok := slices.BinarySearchFunc(a.bins, second, func(x useBin, v int64) int { return cmp.Compare(x.second, v) })
	if !ok {
		a.bins = slices.Insert(a.bins, i, useBin{second: second})
	}
	a.bins[i].used = satAdd(a.bins[i].used, n)
	a.used = satAdd(a.used, n)
	if unresolved {
		if !a.queued {
			a.queued = true
			b.unres = append(b.unres, a)
		}
		a.bins[i].unresolved = satAdd(a.bins[i].unresolved, n)
		a.unres = satAdd(a.unres, n)
	}
}

// reading is every reading of one instance.
func (a *inst) reading(b *Book) shaping.AccountMeters {
	r := shaping.AccountMeters{Scope: shaping.ScopeDirection, Kind: a.key.kind}
	if a.sc.pipe {
		r.Scope = shaping.ScopePipe
	}
	left := a.available(b)
	a.m.into(&r)
	switch a.key.kind {
	case shaping.KindBalance:
		r.Balance, r.Left = a.bal.level, left
	case shaping.KindWindow:
		if a.usable() {
			r.Balance, r.Left, r.BaselineBytes, r.WindowBytes = a.allowance(b), left, a.baseline(b), a.used
		}
	case shaping.KindOpen: // it reports neither
	}
	return r
}

// keep retires baseline outside the history of the scope. The cutoff only
// advances: even a late completion cannot refill discarded history.
func (sc *Scope) keep(now int64) {
	first := now - sc.span
	if first <= sc.first {
		return
	}
	sc.first = first
	k := 0
	for k < len(sc.bins) && sc.bins[k].second < sc.first {
		k++
	}
	if k != 0 {
		sc.bins = slices.Delete(sc.bins, 0, k)
		sc.rev++
	}
}

// proved counts n ordinary bytes the scope proved in a dispatch second;
// provisional bytes wait for the carrier's verdict on early data.
func (sc *Scope) proved(now, second int64, n uint64, provisional bool) {
	sc.keep(now)
	if n == 0 || second < sc.first {
		return
	}
	i, ok := slices.BinarySearchFunc(sc.bins, second, func(x baseBin, v int64) int { return cmp.Compare(x.second, v) })
	if !ok {
		sc.bins = slices.Insert(sc.bins, i, baseBin{second: second})
	}
	if provisional {
		sc.bins[i].provisional = satAdd(sc.bins[i].provisional, n)
		return
	}
	sc.bins[i].baseline = satAdd(sc.bins[i].baseline, n)
	sc.rev++
}

// early applies the carrier's verdict on early data to the provisional
// bytes of the scope.
func (sc *Scope) early(accepted bool) {
	for i := range sc.bins {
		x := &sc.bins[i]
		if accepted {
			x.baseline = satAdd(x.baseline, x.provisional)
		}
		x.provisional = 0
	}
	sc.rev++
}

// part is what one account pays of an increment: the bytes still reserved
// and, for a gated balance, the tranche they came from.
type part struct {
	inst  *inst
	use   *use
	n     uint64
	short uint64 // what reached the account and it passed down its chain
	seq   uint64
	chain uint8
}

// Payment is the reservation of one increment: per chain of its charge, the
// parts in account order. A proved prefix uses them in that order; what a
// terminal result leaves goes back newest first or stays unresolved.
type Payment struct {
	parts  []part
	left   uint64 // bytes neither proved nor ended
	second int64  // the dispatch bin
}

// Left is the bytes of the payment neither proved nor ended.
func (pm *Payment) Left() uint64 { return pm.left }

// prove settles n proved bytes of p as consumed in its dispatch bin.
func (p *part) prove(b *Book, second int64, n uint64) {
	a := p.inst
	a.settle(b)
	p.n -= n
	a.sub(cReserved, n)
	a.add(cConsumed, n)
	a.charge(b, second, n, false)
	if t := a.tranche(p.seq); p.seq != 0 && t != nil {
		t.held -= min(n, t.held)
	}
	if u := p.use; u != nil {
		u.reserved -= min(n, u.reserved)
		u.consumed = satAdd(u.consumed, n)
	}
}

// unknown keeps n bytes of p as an unresolved upper estimate: they never
// return, and a window keeps counting them in their dispatch bin.
func (p *part) unknown(b *Book, second int64, n uint64) {
	a := p.inst
	a.settle(b)
	p.n -= n
	a.sub(cReserved, n)
	a.add(cUnresolved, n)
	a.charge(b, second, n, true)
	if t := a.tranche(p.seq); p.seq != 0 && t != nil {
		t.held -= min(n, t.held)
	}
	if u := p.use; u != nil {
		u.reserved -= min(n, u.reserved)
		u.unresolved = satAdd(u.unresolved, n)
	}
}

// back returns the unproved bytes of p after a known result: to the tranche
// they came from, expired with it; to a balance up to its ceiling, the rest
// being void. A frozen or ended account takes nothing back.
func (p *part) back(b *Book) {
	a, n := p.inst, p.n
	if n == 0 {
		return
	}
	a.settle(b)
	p.n = 0
	a.sub(cReserved, n)
	if u := p.use; u != nil {
		u.reserved -= min(n, u.reserved)
	}
	switch {
	case p.seq != 0:
		t := a.tranche(p.seq)
		if t != nil {
			t.held -= min(n, t.held)
		}
		switch {
		case !a.usable() || t == nil:
			a.add(cVoid, n) // they stay used: the tranche never gets them back
		default:
			t.used -= min(n, t.used)
			if t.expired {
				a.add(cExpired, n)
			}
		}
	case a.key.kind == shaping.KindBalance:
		var kept uint64
		if a.usable() {
			kept = min(n, a.bal.p.Ceiling-min(a.bal.p.Ceiling, a.bal.level))
			a.bal.level += kept
			if kept != 0 && a.bal.level >= a.bal.p.Ceiling {
				a.bal.rem = 0
			}
		}
		a.add(cVoid, n-kept)
	}
}
