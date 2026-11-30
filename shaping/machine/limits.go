package machine

import (
	"bytes"
	"encoding/json"
	"math"
	"math/rand/v2"
	"sync"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// SessionBudget holds a direction's validated settings and gate certificate.
type SessionBudget struct {
	base     shaping.Budget
	wire     [4]value
	grant    [4]value
	hasWire  bool
	hasGrant bool
}

var budgetFields = [4]struct {
	key string
	fam family
}{{"ceiling", famCounter}, {"initial", famCounter}, {"per_mb", famRate}, {"per_sec", famRate}}

func parseAccount(x any, t *tables) ([4]value, error) {
	var fields [4]value
	o, err := members(x, "wire", "ceiling", "initial", "per_mb", "per_sec")
	if err != nil {
		return fields, err
	}
	if _, err := required(o, "ceiling", "wire"); err != nil {
		return fields, err
	}
	for i, f := range budgetFields {
		y := o.get(f.key)
		if y == nil {
			continue
		}
		if t == nil {
			n, err := integer(y, f.key)
			if err != nil {
				return fields, err
			}
			if n < 0 || uint64(n) > f.fam.hi {
				return fields, fail("range", "%s: %d", f.key, n)
			}
			fields[i].c = uint64(n)
		} else if fields[i], err = parseValue(y, f.fam, t, false, f.key); err != nil {
			return fields, err
		}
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
		return fields, fail("range", "initial exceeds ceiling")
	}
	return fields, nil
}

func parseProfile(x any) (*shaping.ProfileLimits, error) {
	o, err := members(x, "profile", "extra_bytes_ppm", "max_added_delay", "floor_bytes", "window_seconds")
	if err != nil {
		return nil, err
	}
	ppm, err := profileNumber(o, "extra_bytes_ppm", 1_000_000)
	if err != nil {
		return nil, err
	}
	delay, err := profileNumber(o, "max_added_delay", famTime.hi)
	if err != nil {
		return nil, err
	}
	window, err := profileNumber(o, "window_seconds", math.MaxUint32)
	if err != nil {
		return nil, err
	}
	if window == 0 {
		return nil, fail("range", "window_seconds must be positive")
	}
	floor, err := profileNumber(o, "floor_bytes", shaping.MaxAccountInitial)
	if err != nil {
		return nil, err
	}
	return &shaping.ProfileLimits{WindowSeconds: uint32(window), ExtraBytesPPM: uint32(ppm), FloorBytes: floor, MaxAddedDelay: micros(delay)}, nil
}

func profileNumber(o *jobject, key string, limit uint64) (uint64, error) {
	v, err := required(o, key, "profile")
	if err != nil {
		return 0, err
	}
	n, err := integer(v, key)
	if err != nil {
		return 0, err
	}
	if n < 0 || uint64(n) > limit {
		return 0, fail("range", "%s: %d", key, n)
	}
	return uint64(n), nil
}

// CompileSessionBudgets validates both sending directions against every selected
// candidate. A missing direction still carries any required rate certificate.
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
		if dirs != nil && dirs.get(dir) != nil {
			if err := b.parse(dirs.get(dir), t); err != nil {
				return nil, err
			}
		} else if gate.MinGateRate == 0 {
			continue
		}
		if !b.base.Fits(shaping.Limits{}) {
			limit := shaping.Lightweight().MaxAddedDelay
			if p := b.base.Profile; p != nil {
				limit = p.MaxAddedDelay
			}
			return nil, fail("conflict", "%s: rate and burst require %v of added delay, limit %v", dir, gate.RequiredGateWait, limit)
		}
		budgets[dir] = b
	}
	return budgets, nil
}

func (b *SessionBudget) parse(x any, t *tables) error {
	o, err := members(x, "budget", "wire", "grant", "profile", "no_injection")
	if err != nil {
		return err
	}
	if v := o.get("wire"); v != nil {
		b.hasWire = true
		if b.wire, err = parseAccount(v, t); err != nil {
			return err
		}
	}
	if v := o.get("grant"); v != nil {
		b.hasGrant = true
		if b.grant, err = parseAccount(v, t); err != nil {
			return err
		}
	}
	if v := o.get("profile"); v != nil {
		if b.base.Profile, err = parseProfile(v); err != nil {
			return err
		}
	}
	if v := o.get("no_injection"); v != nil {
		if b.base.NoInjection, err = boolean(v, "no_injection"); err != nil {
			return err
		}
	}
	return nil
}

// Compile returns a concurrent-safe function that draws one budget per session
// from its own source. A nil receiver yields a nil function.
func (b *SessionBudget) Compile(o Options) func() shaping.Budget {
	if b == nil {
		return nil
	}
	if !b.hasWire && !b.hasGrant {
		return b.base.Clone
	}
	var mu sync.Mutex
	src := o.source()
	return func() shaping.Budget {
		out := b.base.Clone()
		mu.Lock()
		defer mu.Unlock()
		if b.hasWire {
			out.Wire = drawAccount(&b.wire, src)
		}
		if b.hasGrant {
			out.Grant = drawAccount(&b.grant, src)
		}
		return out
	}
}

func drawAccount(a *[4]value, src rand.Source) *shaping.Account {
	return &shaping.Account{Ceiling: a[0].drawTable(src), Initial: a[1].drawTable(src),
		PerMB: a[2].drawTable(src), PerSec: a[3].drawTable(src)}
}

func boolean(v any, key string) (bool, error) {
	b, ok := v.(bool)
	if !ok {
		return false, fail("type", "%s", key)
	}
	return b, nil
}

// ParseLimits reads the local account and profile. Durations are in microseconds.
func ParseLimits(b []byte) (shaping.Limits, error) {
	var l shaping.Limits
	x, err := decode(b)
	if err != nil {
		return l, err
	}
	o, err := members(x, "limits", "wire", "profile", "no_padding", "no_pause", "no_injection")
	if err != nil {
		return l, err
	}
	for k, to := range map[string]*bool{"no_padding": &l.NoPadding, "no_pause": &l.NoPause, "no_injection": &l.NoInjection} {
		if v := o.get(k); v != nil {
			if *to, err = boolean(v, k); err != nil {
				return shaping.Limits{}, err
			}
		}
	}
	if v := o.get("wire"); v != nil {
		fields, err := parseAccount(v, nil)
		if err != nil {
			return shaping.Limits{}, err
		}
		l.Wire = drawAccount(&fields, nil)
	}
	if v := o.get("profile"); v != nil {
		if l.Profile, err = parseProfile(v); err != nil {
			return shaping.Limits{}, err
		}
	}
	return l, nil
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
