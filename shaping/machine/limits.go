package machine

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// SessionBudget holds a direction's validated budget and gate certificate.
type SessionBudget struct {
	// base is the budget without its session draws: of a direction that
	// gives none, the certificate alone.
	base shaping.Budget
	// The balances with a value drawn for each session, in byte order of
	// their names.
	drawn []drawnAccount
}

type drawnAccount struct {
	name   string
	fields [len(balanceFields)]value
}

// balanceFields are the values of a balance in the order a session draws
// them.
var balanceFields = [...]struct {
	key string
	fam family
	to  func(*shaping.Account) *uint64
}{
	{"ceiling", famCounter, func(a *shaping.Account) *uint64 { return &a.Ceiling }},
	{"initial", famCounter, func(a *shaping.Account) *uint64 { return &a.Initial }},
	{"per_mb", famRate, func(a *shaping.Account) *uint64 { return &a.PerMB }},
	{"per_sec", famRate, func(a *shaping.Account) *uint64 { return &a.PerSec }},
}

var (
	accountScopes = map[string]shaping.AccountScope{}
	accountKinds  = map[string]shaping.AccountKind{}
	unitClasses   = map[string]shaping.UnitClass{}
)

func init() {
	for s := shaping.ScopeDirection; s <= shaping.ScopePipe; s++ {
		accountScopes[s.String()] = s
	}
	for k := shaping.KindBalance; k <= shaping.KindOpen; k++ {
		accountKinds[k.String()] = k
	}
	for c := range shaping.UnitClass(shaping.UnitClasses) {
		unitClasses[c.String()] = c
	}
}

// named reads an object keyed by account or charge names, in byte order of
// the names; a null entry is absent.
func named(x any, what string) (*jobject, []string, error) {
	o, ok := x.(*jobject)
	if !ok {
		return nil, nil, fail("type", "%s: not an object", what)
	}
	var keys []string
	for _, k := range o.keys {
		if o.vals[k] == nil {
			continue
		}
		if !shaping.ValidName(k) {
			return nil, nil, fail("type", "%s: name %q", what, k)
		}
		keys = append(keys, k)
	}
	if len(keys) > shaping.MaxAccounts {
		return nil, nil, fail("limit", "%d %s", len(keys), what)
	}
	slices.Sort(keys)
	return o, keys, nil
}

func ranged(x any, lo, hi uint64, what string) (uint64, error) {
	if x == nil {
		return 0, fail("type", "%s: missing", what)
	}
	n, err := integer(x, what)
	if err != nil {
		return 0, err
	}
	if n < 0 || uint64(n) < lo || uint64(n) > hi {
		return 0, fail("range", "%s: %d", what, n)
	}
	return uint64(n), nil
}

// parseAccount reads one account. A nil t is a local account: a balance or
// a window of constants, never gated. The values of a balance are returned
// apart, and their constants are in the account as well.
func parseAccount(x any, t *tables) (a shaping.Account, fields [len(balanceFields)]value, err error) {
	o, ok := x.(*jobject)
	if !ok {
		return a, fields, fail("type", "account: not an object")
	}
	scope, _ := o.get("scope").(string)
	kind, _ := o.get("kind").(string)
	var known, kinded bool
	a.Scope, known = accountScopes[scope]
	if a.Kind, kinded = accountKinds[kind]; !known || !kinded || t == nil && a.Kind == shaping.KindOpen {
		return a, fields, fail("type", "account: scope %q, kind %q", scope, kind)
	}
	allowed := []string{"scope", "kind"}
	switch a.Kind {
	case shaping.KindBalance:
		allowed = append(allowed, "ceiling", "initial", "per_mb", "per_sec")
		if t != nil {
			allowed = append(allowed, "gated")
		}
	case shaping.KindWindow:
		allowed = append(allowed, "window_seconds", "extra_bytes_ppm", "floor_bytes")
	case shaping.KindOpen:
	}
	if _, err = members(x, "account", allowed...); err != nil {
		return a, fields, err
	}
	switch a.Kind {
	case shaping.KindWindow:
		var n uint64
		if n, err = ranged(o.get("window_seconds"), 1, math.MaxUint32, "window_seconds"); err != nil {
			return a, fields, err
		}
		a.WindowSeconds = uint32(n)
		if n, err = ranged(o.get("extra_bytes_ppm"), 0, famPPM.hi, "extra_bytes_ppm"); err != nil {
			return a, fields, err
		}
		a.ExtraBytesPPM = uint32(n)
		a.FloorBytes, err = ranged(o.get("floor_bytes"), 0, maxCount, "floor_bytes")
		return a, fields, err
	case shaping.KindOpen:
		return a, fields, nil
	case shaping.KindBalance:
	}
	if _, err = required(o, "ceiling", "account"); err != nil {
		return a, fields, err
	}
	for i, f := range balanceFields {
		y := o.get(f.key)
		switch {
		case y == nil:
			fields[i] = value{set: true}
		case t == nil:
			if fields[i].c, err = ranged(y, 0, f.fam.hi, f.key); err != nil {
				return a, fields, err
			}
		default:
			if fields[i], err = parseValue(y, f.fam, t, false, f.key); err != nil {
				return a, fields, err
			}
		}
		*f.to(&a) = fields[i].c
	}
	ceiling := uint64(math.MaxUint64)
	for lo := range fields[0].reachable {
		ceiling = min(ceiling, lo)
	}
	var initial uint64
	for _, hi := range fields[1].reachable {
		initial = max(initial, hi)
	}
	if initial > ceiling {
		return a, fields, fail("range", "initial exceeds ceiling")
	}
	if v := o.get("gated"); v != nil {
		a.Gated, err = boolean(v, "gated")
	}
	return a, fields, err
}

func parseCharges(x any, accounts map[string]shaping.Account) (map[string][][]string, error) {
	o, keys, err := named(x, "charges")
	if err != nil {
		return nil, err
	}
	charges := make(map[string][][]string, len(keys))
	for _, k := range keys {
		chains, ok := o.vals[k].([]any)
		if !ok || len(chains) == 0 {
			return nil, fail("type", "charge %s", k)
		}
		var seen []string
		for _, c := range chains {
			members, ok := c.([]any)
			if !ok || len(members) == 0 {
				return nil, fail("type", "charge %s: chain", k)
			}
			chain := make([]string, len(members))
			for i, m := range members {
				if chain[i], err = nameOf(m, "account"); err != nil {
					return nil, err
				}
				a, ok := accounts[chain[i]]
				if !ok {
					return nil, fail("reference", "charge %s: account %s", k, chain[i])
				}
				// An open account admits everything: nothing can follow it.
				if a.Kind == shaping.KindOpen && len(members) != 1 {
					return nil, fail("conflict", "charge %s: open account %s shares a chain", k, chain[i])
				}
			}
			seen = append(seen, chain...)
			charges[k] = append(charges[k], chain)
		}
		slices.Sort(seen)
		if len(slices.Compact(seen)) != len(seen) {
			return nil, fail("conflict", "charge %s: an account twice", k)
		}
	}
	return charges, nil
}

// CompileSessionBudgets validates both sending directions against every
// selected candidate: their rate certificate against the direction's delay
// bound, and the names they use against its accounts and charges. A
// direction without a budget is checked against shaping.Lightweight and has
// an entry only when it carries a rate certificate.
func CompileSessionBudgets(raw json.RawMessage, refs map[string]json.RawMessage, limits SizeLimits, selected []*Candidate) (map[string]*SessionBudget, error) {
	t := &tables{raw: refs, l: limits, budget: true}
	directions := [...]string{"up", "down"}
	var dirs *jobject
	if len(raw) != 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		if err := t.useBytes(len(raw)); err != nil {
			return nil, err
		}
		x, err := decode(raw)
		if err != nil {
			return nil, err
		}
		dirs, err = members(x, "session_budget", directions[:]...)
		if err != nil {
			return nil, err
		}
	}
	var gate shaping.Budget
	for _, c := range selected {
		gate.RequiredGateWait = max(gate.RequiredGateWait, c.gate.RequiredGateWait)
		if rate := c.gate.MinGateRate; rate != 0 && (gate.MinGateRate == 0 || rate < gate.MinGateRate) {
			gate.MinGateRate = rate
		}
	}
	// Both directions may send on every chosen carrier.
	gate = gate.WithPreamble(wire.MaxPreambleSize)
	budgets := make(map[string]*SessionBudget, len(directions))
	for _, dir := range directions {
		b := &SessionBudget{base: gate}
		given := dirs != nil && dirs.get(dir) != nil
		if given {
			if err := b.parse(dirs.get(dir), t); err != nil {
				return nil, err
			}
		}
		if !b.base.Fits(shaping.Limits{}) {
			return nil, fail("conflict", "%s: rate and burst require %v of added delay, limit %v", dir, gate.RequiredGateWait, b.base.Resolved().MaxAddedDelay)
		}
		in := shaping.NewInstalled(b.base)
		for _, c := range selected {
			if !c.resolves(in) {
				return nil, fail("reference", "%s: a name a candidate uses", dir)
			}
		}
		if given || gate.MinGateRate != 0 {
			budgets[dir] = b
		}
	}
	return budgets, nil
}

// resolves reports whether every name the machines and handshake plans of c
// use is in the installed budget as its use needs.
func (c *Candidate) resolves(in *shaping.Installed) bool {
	for i := range c.hs {
		if name := c.hs[i].charge; name != "" {
			if _, ok := in.Charge(name); !ok {
				return false
			}
		}
	}
	return c.names.resolve(in, nil, nil)
}

// parse reads a direction budget, which is complete: it carries every
// member but the switch.
func (b *SessionBudget) parse(x any, t *tables) error {
	o, err := members(x, "budget", "accounts", "charges", "defaults", "max_added_delay", "no_injection")
	if err != nil {
		return err
	}
	for _, k := range [...]string{"accounts", "charges", "defaults", "max_added_delay"} {
		if _, err := required(o, k, "budget"); err != nil {
			return err
		}
	}
	delay, err := ranged(o.get("max_added_delay"), 0, famTime.hi, "max_added_delay")
	if err != nil {
		return err
	}
	b.base.MaxAddedDelay = micros(delay)
	if v := o.get("no_injection"); v != nil {
		if b.base.NoInjection, err = boolean(v, "no_injection"); err != nil {
			return err
		}
	}
	accounts, keys, err := named(o.get("accounts"), "accounts")
	if err != nil {
		return err
	}
	b.base.Accounts = make(map[string]shaping.Account, len(keys))
	for _, k := range keys {
		a, fields, err := parseAccount(accounts.vals[k], t)
		if err != nil {
			return err
		}
		b.base.Accounts[k] = a
		if slices.ContainsFunc(fields[:], func(v value) bool { return v.segs != nil }) {
			b.drawn = append(b.drawn, drawnAccount{name: k, fields: fields})
		}
	}
	if b.base.Charges, err = parseCharges(o.get("charges"), b.base.Accounts); err != nil {
		return err
	}
	defaults, err := members(o.get("defaults"), "defaults", "record", "datagram", "cover", "handshake")
	if err != nil {
		return err
	}
	b.base.Defaults = make(map[shaping.UnitClass]string, len(defaults.keys))
	for _, k := range defaults.keys {
		if defaults.vals[k] == nil {
			continue
		}
		charge, err := nameOf(defaults.vals[k], "defaults."+k)
		if err != nil {
			return err
		}
		if _, ok := b.base.Charges[charge]; !ok {
			return fail("reference", "defaults.%s: charge %s", k, charge)
		}
		b.base.Defaults[unitClasses[k]] = charge
	}
	return nil
}

// budget returns a copy of the base budget the caller owns.
func (b *SessionBudget) budget() shaping.Budget {
	out := b.base
	out.Accounts, out.Defaults = maps.Clone(out.Accounts), maps.Clone(out.Defaults)
	if out.Charges != nil {
		out.Charges = make(map[string][][]string, len(b.base.Charges))
		for name, chains := range b.base.Charges {
			for _, chain := range chains {
				out.Charges[name] = append(out.Charges[name], slices.Clone(chain))
			}
		}
	}
	return out
}

// Compile returns a concurrent-safe function that returns the budget of one
// session at each call, with the session values of its balances drawn from
// its own source: the accounts in byte order of their names, of each its
// ceiling, initial, per_mb and per_sec. A direction that gives no budget
// yields an Unset one with its gate certificate. A nil receiver yields a
// nil function.
func (b *SessionBudget) Compile(o Options) func() shaping.Budget {
	if b == nil {
		return nil
	}
	if len(b.drawn) == 0 {
		return b.budget
	}
	var mu sync.Mutex
	src := o.source()
	return func() shaping.Budget {
		out := b.budget()
		mu.Lock()
		defer mu.Unlock()
		for i := range b.drawn {
			d := &b.drawn[i]
			a := out.Accounts[d.name]
			for j, f := range balanceFields {
				*f.to(&a) = d.fields[j].drawTable(src)
			}
			out.Accounts[d.name] = a
		}
		return out
	}
}

func boolean(v any, key string) (bool, error) {
	b, ok := v.(bool)
	if !ok {
		return false, fail("type", "%s", key)
	}
	return b, nil
}

// Limits are the local limits of a session limits file, read with
// json.Unmarshal: the switches, max_added_delay in microseconds, the local
// accounts and what must pay from them. A max_added_delay of 0 allows no
// added delay (a negative MaxAddedDelay); without the member there is no
// local bound. Errors are *FormatError, except that json.Unmarshal reports
// malformed JSON itself.
type Limits struct{ shaping.Limits }

// UnmarshalJSON implements json.Unmarshaler. On error l is unchanged.
func (l *Limits) UnmarshalJSON(b []byte) error {
	v, err := parseLimits(b)
	if err == nil {
		l.Limits = v
	}
	return err
}

func parseLimits(b []byte) (shaping.Limits, error) {
	var l shaping.Limits
	x, err := decode(b)
	if err != nil {
		return l, err
	}
	o, err := members(x, "limits", "no_padding", "no_pause", "no_injection", "max_added_delay", "accounts", "require")
	if err != nil {
		return l, err
	}
	for _, s := range [...]struct {
		to *bool
		k  string
	}{{&l.NoPadding, "no_padding"}, {&l.NoPause, "no_pause"}, {&l.NoInjection, "no_injection"}} {
		if v := o.get(s.k); v != nil {
			if *s.to, err = boolean(v, s.k); err != nil {
				return shaping.Limits{}, err
			}
		}
	}
	if v := o.get("max_added_delay"); v != nil {
		delay, err := ranged(v, 0, famTime.hi, "max_added_delay")
		if err != nil {
			return shaping.Limits{}, err
		}
		if l.MaxAddedDelay = micros(delay); delay == 0 {
			l.MaxAddedDelay = -1
		}
	}
	if v := o.get("accounts"); v != nil {
		accounts, keys, err := named(v, "accounts")
		if err != nil {
			return shaping.Limits{}, err
		}
		for _, k := range keys {
			a, _, err := parseAccount(accounts.vals[k], nil)
			if err != nil {
				return shaping.Limits{}, err
			}
			if l.Accounts == nil {
				l.Accounts = make(map[string]shaping.Account, len(keys))
			}
			l.Accounts[k] = a
		}
	}
	if v := o.get("require"); v != nil {
		entries, ok := v.([]any)
		if !ok {
			return shaping.Limits{}, fail("type", "require")
		}
		for _, e := range entries {
			r, err := parseRequirement(e, l.Accounts)
			if err != nil {
				return shaping.Limits{}, err
			}
			if err := shaping.RequirementConflict(l.Require, r); err != nil {
				return shaping.Limits{}, fail("conflict", "require: account %s", r.Account)
			}
			l.Require = append(l.Require, r)
		}
	}
	return l, nil
}

func parseRequirement(x any, accounts map[string]shaping.Account) (r shaping.Requirement, err error) {
	o, err := members(x, "require", "account", "classes")
	if err != nil {
		return r, err
	}
	v, err := required(o, "account", "require")
	if err != nil {
		return r, err
	}
	if r.Account, err = nameOf(v, "require.account"); err != nil {
		return r, err
	}
	if _, ok := accounts[r.Account]; !ok {
		return r, fail("reference", "require: account %s", r.Account)
	}
	if v := o.get("classes"); v != nil {
		classes, ok := v.([]any)
		if !ok || len(classes) == 0 {
			return r, fail("type", "require.classes")
		}
		for _, c := range classes {
			name, _ := c.(string)
			class, ok := unitClasses[name]
			if !ok {
				return r, fail("type", "require.classes: %q", name)
			}
			r.Classes = append(r.Classes, class)
		}
	}
	return r, nil
}

// gateCertificate covers all reachable rates without enumerating individual draws.
func (c *Candidate) gateCertificate() shaping.Budget {
	var gate shaping.Budget
	for _, m := range c.machines {
		for _, st := range m.states {
			for i := range st.enter {
				a := &st.enter[i]
				if a.op == opRate {
					a.certifyRate(&gate)
				}
			}
		}
	}
	return gate
}

func (a *action) certifyRate(gate *shaping.Budget) {
	var burst uint64
	for lo, hi := range a.b.reachable {
		burst = max(burst, hi)
		if lo == 0 {
			burst = max(burst, wire.MaxRecordSize)
		}
	}
	for lo, hi := range a.a.reachable {
		if hi == 0 {
			continue
		}
		lo = max(lo, 1)
		if gate.MinGateRate == 0 || lo < gate.MinGateRate {
			gate.MinGateRate = lo
		}
		// At fixed burst the quantum wait decreases until the next multiple
		// of 1000, where it can reach one millisecond.
		gate.RequiredGateWait = max(gate.RequiredGateWait, shaping.GateWait(lo, burst, 0))
		if next := (lo + 999) / 1000 * 1000; next <= hi {
			gate.RequiredGateWait = max(gate.RequiredGateWait, shaping.GateWait(next, burst, 0))
		}
	}
}
