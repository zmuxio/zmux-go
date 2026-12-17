// Package shapeacct keeps the accounts every shaping increment pays from. A
// direction budget names accounts and charges; the names are resolved to
// indexes when the budget is installed, and the increment of a unit is
// reserved, committed and settled as a Payment: per chain of its charge, the
// bytes each account pays. No unit kind has accounting of its own, and
// nothing here knows what an account is used for.
//
// A Book belongs to the single owner of a session's send direction, which
// sets its clock (At) before each use; nothing here locks.
package shapeacct

import (
	"cmp"
	"maps"
	"math"
	"math/bits"
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
)

// The cumulative readings of an account instance.
const (
	cCredited = iota
	cReleased
	cExpired
	cVoid
	cReserved
	cConsumed
	cUnresolved
	cShort
	countN
)

type counts [countN]uint64

// pipeSum stays readable while any attachment, retired ones included,
// contributes an instance. Discard and frozen eviction remove instances.
type pipeSum struct {
	counts
	instances int
}

// use is what the units of one attachment paid from a direction account.
type use struct {
	reserved, consumed, unresolved, short uint64
	paid                                  bool // a unit of the attachment paid from it
}

// The tables of accounts: the budget's and the local limits'.
const (
	policyTable = iota
	localTable
	tables
)

// key identifies an account of one scope instance: an account is its name,
// scope and kind together.
type key struct {
	name  string
	kind  shaping.AccountKind
	local bool
}

type def struct {
	name string
	a    shaping.Account
}

func (d *def) identity() shaping.AccountIdentity {
	return shaping.AccountIdentity{Name: d.name, Scope: d.a.Scope, Kind: d.a.Kind}
}

// ident is the account a name reads when no budget defines it.
type ident struct {
	scope shaping.AccountScope
	kind  shaping.AccountKind
}

// ref is an account of an installed budget or limits, by index.
type ref struct {
	table uint8
	idx   uint8
	pipe  bool // an account of the paying attachment
}

// chain is an ordered list of accounts that together pay an increment.
type chain struct {
	accounts []ref
	window   bool // the last account is a window: what a refusal is reported as
}

// Charge is the chains every one of which pays the whole increment: the
// budget's, then one for each local account the unit's class must pay from.
// A nil Charge is none: the unit has no optional bytes.
type Charge struct{ chains []chain }

type accountTables struct {
	names   *shaping.Installed
	sums    map[key]*pipeSum
	last    [tables]map[string]ident
	defs    [tables][]def
	charges [shaping.UnitClasses][]*Charge // 0: the class default; then by shaping.Charge
	free    [][]part
	width   int
}

// Book is the accounts of one send direction.
type Book struct {
	*accountTables
	dir      Scope
	scopes   []*Scope // the attachments whose instances have not ended
	unres    []*inst  // the windows that may hold an unresolved estimate
	us       uint64   // the session clock, microseconds
	sec      int64    // the current dispatch second
	gen      uint64
	freezes  uint64
	clipped  uint64
	enabled  bool
	lazy     bool
	attached bool // the direction scope exists
}

// At sets the clock: us microseconds of the session clock, in dispatch
// second sec.
func (b *Book) At(us uint64, sec int64) { b.us, b.sec = us, sec }

// Enabled reports whether a budget is installed.
func (b *Book) Enabled() bool { return b.enabled }

// Names returns the names of the installed budget; nil while none is.
func (b *Book) Names() *shaping.Installed {
	if b.accountTables == nil {
		return nil
	}
	if b.names == lightweight.names && b.names != nil {
		// A Binder can replace the value behind the pointer it receives.
		names := *b.names
		return &names
	}
	return b.names
}

func (b *Book) init() {
	if !b.attached {
		b.dir = *newScope(false)
		b.attached = true
	}
}

// Direction returns the scope of the direction.
func (b *Book) Direction() *Scope {
	b.init()
	return &b.dir
}

// The default has direction accounts only, no accruing balances and no
// charges until a policy requests an increment. Keep exact history in
// Scope, including the original window cutoff and provisional bins.
var lightweight Book
var lightweightBudget = shaping.Lightweight()

// LightweightBudget is the immutable built-in policy shared by drivers.
func LightweightBudget() *shaping.Budget { return &lightweightBudget }

func init() {
	lightweight.Install(LightweightBudget(), &shaping.Limits{})
}

func (b *Book) StartLightweight() {
	b.init()
	b.enabled, b.lazy, b.gen = true, true, 1
	b.accountTables = lightweight.accountTables
	b.dir.span = lightweight.dir.span
}

// Charge identity belongs to the installation. Replacement updates a
// surviving charge in place, so only immutable chain definitions are shared.
func (b *Book) materialize() {
	if !b.lazy {
		if b.accountTables == nil {
			b.accountTables = new(accountTables)
		}
		return
	}
	b.lazy = false
	b.accountTables = &accountTables{names: lightweight.names, defs: lightweight.defs, width: lightweight.width}
	for i, src := range lightweight.charges {
		dst := make([]*Charge, len(src))
		for j, c := range src {
			if j == 0 {
				continue
			}
			dst[j] = &Charge{chains: c.chains}
			if c == src[0] {
				dst[0] = dst[j]
			}
		}
		b.charges[i] = dst
	}
	b.installScope(&b.dir)
	for _, sc := range b.scopes {
		b.installScope(sc)
	}
}

// Install publishes a budget (nil: shaping is disabled, which freezes every
// account, the local ones included) and the local limits on the direction
// and on every attachment. Both are valid.
func (b *Book) Install(budget *shaping.Budget, l *shaping.Limits) {
	b.init()
	b.materialize()
	// Age the history using the old windows before an installation can extend
	// them. Without a write since the last install, old bins may still exist.
	if b.gen != 0 {
		b.dir.keep(b.sec)
		for _, sc := range b.scopes {
			sc.keep(b.sec)
		}
	}
	var defs [tables][]def
	var charges map[string][][]string
	var defaults map[shaping.UnitClass]string
	b.names, b.enabled = nil, budget != nil
	if budget != nil {
		resolved := budget.Resolved()
		b.names = shaping.NewInstalled(resolved)
		for _, name := range b.names.Accounts() {
			defs[policyTable] = append(defs[policyTable], def{name, resolved.Accounts[name]})
		}
		charges, defaults = resolved.Charges, resolved.Defaults
		for _, name := range slices.Sorted(maps.Keys(l.Accounts)) {
			defs[localTable] = append(defs[localTable], def{name, l.Accounts[name]})
		}
	}
	// A name that leaves reads the account it had.
	for t := range b.defs {
		for _, old := range b.defs[t] {
			if i := defIndex(defs[t], old.name); i < 0 || defs[t][i].a.Kind != old.a.Kind || defs[t][i].a.Scope != old.a.Scope {
				if b.last[t] == nil {
					b.last[t] = make(map[string]ident)
				}
				b.last[t][old.name] = ident{old.a.Scope, old.a.Kind}
			}
		}
	}
	oldDefs := b.defs
	b.defs = defs
	b.width = 0
	var names []string
	if budget != nil {
		names = b.names.Charges()
	}
	for class := range b.charges {
		old := b.charges[class]
		b.charges[class] = nil
		if budget == nil {
			continue
		}
		list := make([]*Charge, 1+len(names))
		kept := make([]bool, len(old))
		for i, name := range names {
			c := &Charge{}
			for _, names := range charges[name] {
				c.chains = append(c.chains, b.chain(policyTable, names))
			}
			for _, local := range l.Required(shaping.UnitClass(class)) {
				c.chains = append(c.chains, b.chain(localTable, []string{local}))
			}
			// A charge of the same accounts stays the charge it was: what
			// was paid under it is not admitted again.
			for k, o := range old {
				if k > 0 && !kept[k] && b.same(&oldDefs, o, c) {
					kept[k] = true
					o.chains, c = c.chains, o
					break
				}
			}
			list[i+1] = c
			if defaults[shaping.UnitClass(class)] == name {
				list[0] = c
			}
			b.width = max(b.width, b.partsOf(c))
		}
		b.charges[class] = list
	}
	b.gen++
	b.installScope(&b.dir)
	for _, sc := range b.scopes {
		b.installScope(sc)
	}
}

// same reports whether the charge o, resolved under the definitions old,
// and c, resolved under those installed now, have the same accounts in the
// same chains.
func (b *Book) same(old *[tables][]def, o, c *Charge) bool {
	if len(o.chains) != len(c.chains) {
		return false
	}
	for i := range o.chains {
		x, y := o.chains[i].accounts, c.chains[i].accounts
		if len(x) != len(y) {
			return false
		}
		for j := range x {
			if x[j].table != y[j].table {
				return false
			}
			dx, dy := &old[x[j].table][x[j].idx], &b.defs[y[j].table][y[j].idx]
			if dx.identity() != dy.identity() {
				return false
			}
		}
	}
	return true
}

func defIndex(defs []def, name string) int {
	i, ok := slices.BinarySearchFunc(defs, name, func(d def, name string) int { return cmp.Compare(d.name, name) })
	if !ok {
		return -1
	}
	return i
}

func (b *Book) chain(table int, names []string) chain {
	var c chain
	for _, name := range names {
		i := defIndex(b.defs[table], name)
		a := b.defs[table][i].a
		c.accounts = append(c.accounts, ref{table: uint8(table), idx: uint8(i), pipe: a.Scope == shaping.ScopePipe})
		c.window = a.Kind == shaping.KindWindow
	}
	return c
}

// partsOf is the most parts a payment under c has: one for each account,
// and one for each tranche a gated balance can pay from.
func (b *Book) partsOf(c *Charge) int {
	n := 0
	for _, ch := range c.chains {
		for _, r := range ch.accounts {
			if b.defs[r.table][r.idx].a.Gated {
				n += shaping.MaxTranches
			} else {
				n++
			}
		}
	}
	return n
}

// Attach starts the instances of a new attachment's scope under the
// installed budget and limits.
func (b *Book) Attach(sc *Scope) {
	b.init()
	b.scopes = append(b.scopes, sc)
	if !b.lazy && b.accountTables != nil {
		b.installScope(sc)
	}
}

// installScope brings one scope to the definitions that live there: an
// account that stays defined continues, a new one starts, one that left is
// frozen, and the account frozen longest goes once too many are.
func (b *Book) installScope(sc *Scope) {
	if sc == nil || sc.ended {
		return
	}
	if sc.scopeIndex == nil {
		sc.scopeIndex = new(scopeIndex)
	}
	for t := range b.defs {
		live := make([]*inst, len(b.defs[t]))
		var uses []*use
		if sc.pipe {
			uses = make([]*use, len(b.defs[t]))
		}
		var fresh []use
		for i := range b.defs[t] {
			d := &b.defs[t][i]
			k := key{d.name, d.a.Kind, t == localTable}
			if (d.a.Scope == shaping.ScopePipe) != sc.pipe {
				if sc.pipe {
					// A direction account: the attachment's share of it.
					u := sc.uses[k]
					if u == nil {
						if fresh == nil {
							fresh = make([]use, len(b.defs[t]))
						}
						u = &fresh[i]
						if sc.uses == nil {
							sc.uses = make(map[key]*use)
						}
						sc.uses[k] = u
					}
					uses[i] = u
				}
				continue
			}
			a := sc.all[k]
			if a == nil {
				a = &inst{sc: sc, key: k}
				a.bal.lastUS, a.bal.lastOwn = b.us, sc.own
				if sc.pipe {
					a.sum = b.sums[k]
					if a.sum == nil {
						a.sum = new(pipeSum)
						if b.sums == nil {
							b.sums = make(map[key]*pipeSum)
						}
						b.sums[k] = a.sum
					}
					a.sum.instances++
				}
				if sc.all == nil {
					sc.all = make(map[key]*inst)
				}
				sc.all[k] = a
			}
			a.set(b, &d.a)
			a.gen = b.gen
			if a.frozen != 0 {
				a.frozen = 0
				sc.frozen[t]--
			}
			live[i] = a
		}
		sc.live[t], sc.use[t] = live, uses
		var gone []*inst
		for k, a := range sc.all {
			if k.local == (t == localTable) && a.frozen == 0 && a.gen != b.gen {
				gone = append(gone, a)
			}
		}
		// Accounts one replacement freezes go in byte order of their names.
		slices.SortFunc(gone, func(x, y *inst) int {
			return cmp.Or(cmp.Compare(x.key.name, y.key.name), cmp.Compare(x.key.kind, y.key.kind))
		})
		for _, a := range gone {
			a.set(b, nil)
			b.freezes++
			a.frozen = b.freezes
			sc.frozen[t]++
		}
		for sc.frozen[t] > shaping.MaxFrozenAccounts {
			var oldest *inst
			for k, a := range sc.all {
				if k.local == (t == localTable) && a.frozen != 0 && (oldest == nil || a.frozen < oldest.frozen) {
					oldest = a
				}
			}
			if oldest == nil {
				panic("shapeacct: frozen account count does not match the table")
			}
			// Its balance is void and its readings end.
			delete(sc.all, oldest.key)
			sc.frozen[t]--
			oldest.end(b)
			scope := shaping.ScopeDirection
			if sc.pipe {
				oldest.dropSum(b)
				if b.sums[oldest.key] != nil {
					continue
				}
				scope = shaping.ScopePipe
			} else {
				// What the attachments paid from it ends with it too.
				for _, x := range b.scopes {
					delete(x.uses, oldest.key)
				}
			}
			if b.last[t][oldest.key.name] == (ident{scope, oldest.key.kind}) {
				delete(b.last[t], oldest.key.name)
			}
		}
	}
	sc.span = 0
	for _, a := range sc.all {
		if a.key.kind == shaping.KindWindow {
			sc.span = max(sc.span, int64(a.def.WindowSeconds))
		}
	}
}

// End ends the instances of an attachment that failed or was retired:
// balances are void, and parts in flight settle into its readings.
func (b *Book) End(sc *Scope) {
	if sc == nil || sc.ended {
		return
	}
	sc.ended = true
	b.scopes = slices.DeleteFunc(b.scopes, func(x *Scope) bool { return x == sc })
	for _, a := range sc.all {
		a.end(b)
	}
	if sc.scopeIndex != nil {
		sc.live = [tables][]*inst{}
	}
}

// Discard removes the instances of an attachment that never came to be:
// nothing of them stays in the readings, not even a void initial.
func (b *Book) Discard(sc *Scope) {
	if sc == nil || sc.ended {
		return
	}
	sc.ended, sc.gone = true, true
	b.scopes = slices.DeleteFunc(b.scopes, func(x *Scope) bool { return x == sc })
	for _, a := range sc.all {
		a.live, a.ended = false, true
		a.dropSum(b)
	}
	clear(sc.all)
	clear(sc.uses)
	sc.scopeIndex = nil
}

// inst is the instance r names for a unit of attachment sc.
func (b *Book) inst(sc *Scope, r ref) *inst {
	if !r.pipe {
		sc = &b.dir
	}
	if sc == nil || sc.scopeIndex == nil || int(r.idx) >= len(sc.live[r.table]) {
		return nil
	}
	return sc.live[r.table][r.idx]
}

// useOf is the share of attachment sc in the direction account r.
func (b *Book) useOf(sc *Scope, r ref) *use {
	if r.pipe || sc == nil || !sc.pipe || sc.scopeIndex == nil || int(r.idx) >= len(sc.use[r.table]) {
		return nil
	}
	return sc.use[r.table][r.idx]
}

// Charge returns the charge a unit of class pays under: the one its plan
// names, or with h zero the class default. Nil is none: the unit has no
// optional bytes.
func (b *Book) Charge(class shaping.UnitClass, h shaping.Charge) *Charge {
	b.materialize()
	if list := b.charges[class]; int(h) < len(list) {
		return list[h]
	}
	return nil
}

func (b *Book) chainRoom(sc *Scope, ch *chain) uint64 {
	var room uint64
	for _, r := range ch.accounts {
		if a := b.inst(sc, r); a != nil {
			room = satAdd(room, a.available(b))
		}
	}
	return room
}

// Room is the bytes c admits for a unit of attachment sc: every chain pays
// the whole increment, each account as much as it has.
func (b *Book) Room(sc *Scope, c *Charge) uint64 {
	if c == nil {
		return 0
	}
	room := uint64(math.MaxUint64)
	for i := range c.chains {
		room = min(room, b.chainRoom(sc, &c.chains[i]))
	}
	return room
}

// Refusal names why c cannot pay n bytes for a unit of attachment sc: the
// first chain that cannot, by the kind of its last account. A class without
// a charge has no credit.
func (b *Book) Refusal(sc *Scope, c *Charge, n uint64) shaping.RuntimeReason {
	if c == nil {
		return shaping.ReasonInsufficientCredit
	}
	for i := range c.chains {
		if ch := &c.chains[i]; b.chainRoom(sc, ch) < n {
			return ch.reason()
		}
	}
	return shaping.ReasonNone
}

func (ch *chain) reason() shaping.RuntimeReason {
	if ch.window {
		return shaping.ReasonOverheadLimit
	}
	return shaping.ReasonInsufficientCredit
}

// Pay reserves up to n bytes under c for a unit of attachment sc and
// reports what it reserved: n, or what c admits when that is less. pm is
// empty.
func (b *Book) Pay(pm *Payment, sc *Scope, c *Charge, n uint64) uint64 {
	n = min(n, b.Room(sc, c))
	if n == 0 {
		return 0
	}
	parts := b.parts()
	for i := range c.chains {
		need := n
		for _, r := range c.chains[i].accounts {
			a := b.inst(sc, r)
			if a == nil {
				continue
			}
			take, first := min(need, a.available(b)), len(parts)
			u := b.useOf(sc, r)
			parts = a.reserve(take, parts, part{use: u, chain: uint8(i)})
			if u != nil {
				u.reserved, u.paid = satAdd(u.reserved, take), true
			}
			need -= take
			if need == 0 {
				break
			}
			// What reached the account and it did not pay goes down the chain.
			if len(parts) == first {
				parts = append(parts, part{inst: a, use: u, chain: uint8(i)})
			}
			parts[len(parts)-1].short = need
		}
	}
	*pm = Payment{parts: parts, left: n, second: b.sec}
	return n
}

func (b *Book) parts() []part {
	for n := len(b.free); n > 0; n = len(b.free) {
		parts := b.free[n-1]
		b.free = b.free[:n-1]
		if cap(parts) >= b.width {
			return parts
		}
	}
	return make([]part, 0, b.width)
}

// Commit binds the payment to the current dispatch bin at its irreversible
// submission, where the shortfall of its accounts is counted.
func (b *Book) Commit(pm *Payment) { b.CommitAt(pm, b.sec) }

// CommitAt is Commit into the dispatch bin second.
func (b *Book) CommitAt(pm *Payment, second int64) {
	pm.second = second
	for i := range pm.parts {
		p := &pm.parts[i]
		if p.short != 0 {
			p.inst.add(cShort, p.short)
			if p.use != nil {
				p.use.short = satAdd(p.use.short, p.short)
			}
			p.short = 0
		}
	}
}

// Prove settles the next n bytes of the increment as proved: in each chain
// they use the accounts in order.
func (b *Book) Prove(pm *Payment, n uint64) { b.advance(pm, n, false) }

// Unknown leaves the next n bytes of the increment unresolved.
func (b *Book) Unknown(pm *Payment, n uint64) { b.advance(pm, n, true) }

func (b *Book) advance(pm *Payment, n uint64, unknown bool) {
	n = min(n, pm.left)
	if n == 0 {
		return
	}
	pm.left -= n
	ch, need := -1, uint64(0)
	for i := range pm.parts {
		p := &pm.parts[i]
		if int(p.chain) != ch {
			ch, need = int(p.chain), n
		}
		k := min(need, p.n)
		if k == 0 {
			continue
		}
		need -= k
		if unknown {
			p.unknown(b, pm.second, k)
		} else {
			p.prove(b, pm.second, k)
		}
	}
}

// Settle ends the payment on a known result or an uncommitted withdrawal:
// what it still holds goes back, newest part first.
func (b *Book) Settle(pm *Payment) {
	if pm.parts == nil {
		*pm = Payment{}
		return
	}
	for i := len(pm.parts) - 1; i >= 0; i-- {
		pm.parts[i].back(b)
	}
	clear(pm.parts)
	b.free = append(b.free, pm.parts[:0])
	*pm = Payment{}
}

// Take moves the first n unsettled bytes of pm to a payment of their own:
// in each chain the accounts that pay first, with the shortfall not yet
// committed that those bytes passed down the chain.
func (b *Book) Take(pm *Payment, n uint64) Payment {
	n = min(n, pm.left)
	if n == 0 {
		return Payment{}
	}
	out := Payment{parts: b.parts(), left: n, second: pm.second}
	pm.left -= n
	ch, need := -1, uint64(0)
	for i := range pm.parts {
		p := &pm.parts[i]
		if int(p.chain) != ch {
			ch, need = int(p.chain), n
		}
		k := min(need, p.n)
		if k == 0 && p.short == 0 {
			continue
		}
		need -= k
		p.n -= k
		moved := *p
		moved.n, moved.short = k, 0
		if p.short != 0 {
			// Of what the account passed down, the moved bytes take what
			// reached it and it did not pay.
			moved.short = min(p.short, need)
			p.short -= moved.short
		}
		if moved.n != 0 || moved.short != 0 {
			out.parts = append(out.parts, moved)
		}
	}
	return out
}

// Holds reports whether every account behind a held payment is still
// defined; otherwise it names the refusal as c, the charge it was paid
// under, gives it.
func (b *Book) Holds(pm *Payment, c *Charge) shaping.RuntimeReason {
	for i := range pm.parts {
		p := &pm.parts[i]
		if !p.inst.usable() {
			if c != nil && int(p.chain) < len(c.chains) {
				return c.chains[p.chain].reason()
			}
			return shaping.ReasonInsufficientCredit
		}
	}
	return shaping.ReasonNone
}

// Ordinary counts n ordinary bytes proved in a dispatch second on the
// direction and on attachment sc; provisional bytes wait for the carrier's
// verdict on early data (Early).
func (b *Book) Ordinary(sc *Scope, second int64, n uint64, provisional bool) {
	b.init()
	b.dir.proved(b.sec, second, n, provisional)
	if sc != nil && sc.pipe {
		sc.proved(b.sec, second, n, provisional)
	}
}

// Early applies the carrier's verdict on early data to the provisional
// bytes of the direction and of attachment sc.
func (b *Book) Early(sc *Scope, accepted bool) {
	b.init()
	b.dir.early(accepted)
	if sc != nil && sc.pipe {
		sc.early(accepted)
	}
}

// Earn counts n own bytes proved on the direction and on attachment sc.
func (b *Book) Earn(sc *Scope, n uint64) {
	b.init()
	b.dir.own = satAdd(b.dir.own, n)
	if sc != nil && sc.pipe {
		sc.own = satAdd(sc.own, n)
	}
}

// Earned is the own bytes proved on the direction.
func (b *Book) Earned() uint64 { return b.dir.own }

// Clip counts n bytes of accompanying padding a unit of attachment sc
// requested and its charge could not pay.
func (b *Book) Clip(sc *Scope, n uint64) {
	b.clipped = satAdd(b.clipped, n)
	if sc != nil && sc.pipe {
		sc.clipped = satAdd(sc.clipped, n)
	}
}

// Unresolved reports a window account of the direction or of an
// attachment that holds an unresolved estimate inside its window.
func (b *Book) Unresolved() bool {
	found, kept := false, b.unres[:0]
	for _, a := range b.unres {
		a.settle(b)
		if a.unres == 0 || a.ended {
			a.queued = false
			continue
		}
		kept = append(kept, a)
		found = found || a.live
	}
	clear(b.unres[len(kept):])
	b.unres = kept
	return found
}

// Transfer executes a release or credit action for the machine instance of
// attachment sc.
func (b *Book) Transfer(sc *Scope, t *shaping.Transfer) {
	b.materialize()
	if t.Account == 0 || int(t.Account) > len(b.defs[policyTable]) {
		return
	}
	i := int(t.Account) - 1
	a := b.inst(sc, ref{idx: uint8(i), pipe: b.defs[policyTable][i].a.Scope == shaping.ScopePipe})
	if a == nil || a.key.kind != shaping.KindBalance || !a.usable() {
		return
	}
	a.settle(b)
	switch t.Op {
	case shaping.Release:
		take := min(t.Len, a.bal.level)
		if !a.def.Gated || take == 0 {
			return
		}
		// A tranche counts until it expires, also while used up: bytes in
		// flight can still return to it.
		live := 0
		for i := range a.tranches {
			if !a.tranches[i].expired {
				live++
			}
		}
		if live >= shaping.MaxTranches {
			return // not executed: the bytes stay in the balance
		}
		a.bal.level -= take
		a.add(cReleased, take)
		a.seq++
		a.tranches = append(a.tranches, tranche{until: satAdd(b.us, uint64(max(t.For, 0))/1000), seq: a.seq, amount: take})
	case shaping.Credit:
		level, ceiling := a.bal.level, a.bal.p.Ceiling
		target := max(level, min(t.To, ceiling))
		if t.To == 0 {
			target = min(ceiling, satAdd(level, t.Len))
		}
		a.add(cCredited, target-level)
		a.bal.level = target
		if target >= ceiling {
			a.bal.rem = 0
		}
	}
}

// Fill gives a machine instance of attachment sc what it reads of each
// account of the budget, by AccountRef.
func (b *Book) Fill(dst []shaping.AccountReading, sc *Scope) []shaping.AccountReading {
	b.materialize()
	dst = dst[:0]
	for i := range b.defs[policyTable] {
		var r shaping.AccountReading
		if a := b.inst(sc, ref{idx: uint8(i), pipe: b.defs[policyTable][i].a.Scope == shaping.ScopePipe}); a != nil {
			r = shaping.AccountReading{Left: a.available(b), Consumed: a.m[cConsumed], Earned: a.sc.own}
		}
		dst = append(dst, r)
	}
	return dst
}

// Readings are the readings by account name: of the session (sc nil), or
// of the attachment sc.
func (b *Book) Readings(sc *Scope) shaping.Readings {
	b.init()
	if sc == nil || b.accountTables == nil {
		b.materialize()
	}
	var out shaping.Readings
	if sc != nil && sc.gone {
		return out
	}
	out.ClippedBytes = b.clipped
	if sc != nil {
		out.ClippedBytes = sc.clipped
	} else {
		// The sums over the attachments follow the clock as well.
		for _, x := range b.scopes {
			for _, a := range x.all {
				a.settle(b)
			}
		}
	}
	for t := range b.defs {
		m := make(map[string]shaping.AccountMeters)
		read := func(name string, k key, scope shaping.AccountScope, defined bool) {
			switch {
			case scope == shaping.ScopeDirection && sc == nil:
				if a := b.dir.all[k]; a != nil {
					m[name] = a.reading(b)
				}
			case scope == shaping.ScopeDirection:
				// A pipe reports what its own units paid.
				r := shaping.AccountMeters{Scope: scope, Kind: k.kind}
				if u := sc.uses[k]; u != nil && (defined || u.paid) {
					r.ReservedBytes, r.ConsumedBytes, r.UnresolvedBytes, r.ShortBytes = u.reserved, u.consumed, u.unresolved, u.short
				} else if !defined {
					return
				}
				m[name] = r
			case sc == nil:
				// The sum over the attachments, retired ones included.
				r := shaping.AccountMeters{Scope: scope, Kind: k.kind}
				if sum := b.sums[k]; sum != nil {
					sum.into(&r)
				} else if !defined {
					return
				}
				m[name] = r
			default:
				if a := sc.all[k]; a != nil {
					m[name] = a.reading(b)
				}
			}
		}
		for _, d := range b.defs[t] {
			read(d.name, key{d.name, d.a.Kind, t == localTable}, d.a.Scope, true)
		}
		// A replacement can hide more than one retained instance. Read
		// them from their owners so later settlement and eviction apply.
		if len(b.last[t]) != 0 {
			frozen := func(k key, scope shaping.AccountScope) {
				if k.local != (t == localTable) {
					return
				}
				current, defined := m[k.name]
				if defined && current.Scope == scope && current.Kind == k.kind {
					return
				}
				name := k.name
				if defined || b.last[t][name] != (ident{scope, k.kind}) {
					name += "." + scope.String() + "." + k.kind.String()
				}
				read(name, k, scope, false)
			}
			for k := range b.dir.all {
				frozen(k, shaping.ScopeDirection)
			}
			keys := maps.Keys(b.sums)
			if sc != nil {
				keys = maps.Keys(sc.all)
			}
			for k := range keys {
				frozen(k, shaping.ScopePipe)
			}
		}
		if t == policyTable {
			out.Accounts = m
		} else {
			out.Local = m
		}
	}
	return out
}

func satAdd(a, b uint64) uint64 { return a + min(b, math.MaxUint64-a) }

// Refill adds what d units earn when 10^6 units earn per; rem keeps the
// remainder. per is at most 2^43, so r*per stays below 2^63.
func Refill(d, per uint64, rem *uint64) uint64 {
	q, r := d/1_000_000, d%1_000_000
	x := r*per + *rem
	*rem = x % 1_000_000
	hi, lo := bits.Mul64(q, per)
	if hi != 0 {
		return math.MaxUint64
	}
	add, c := bits.Add64(lo, x/1_000_000, 0)
	if c != 0 {
		return math.MaxUint64
	}
	return add
}
