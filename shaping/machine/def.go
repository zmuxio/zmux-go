// Package machine runs shaping candidates: handshake plans by name, records by
// state machines, and a pool policy, all on one integer value form.
package machine

import "github.com/zmuxio/zmux-go/shaping"

type trigger uint8

const (
	onRecordPlan trigger = iota
	onDatagramPlan
	onOutbound
	onInjectionAccepted
	onInjectionRejected
	onEnter
	onStreamOpen
	onStreamEnd
	onTimer
	onZero
)

var plainTriggers = map[string]trigger{
	"record_plan": onRecordPlan, "datagram_plan": onDatagramPlan, "outbound": onOutbound,
	"injection_accepted": onInjectionAccepted, "injection_rejected": onInjectionRejected,
	"enter": onEnter, "stream_open": onStreamOpen, "stream_end": onStreamEnd,
}

type opcode uint8

const (
	opInject opcode = iota
	opPause
	opRate
	opTimer
	opSet
	opAdd
	opSub
	opWeight
	opStop
	opRestart
	opReset
	opRelease
	opCredit
)

type action struct {
	// inject after,len|to; pause after; rate rate,burst; timer after;
	// counter value; weight value; release len,for; credit len|to
	a, b   value
	slot   int32 // into the machine's counters or timers
	name   int32 // inject: its charge in names, 0: none; release, credit: its account
	op     opcode
	cancel bool
	to     bool              // inject: b is the target volume, not PADDING bytes; credit: a is the level to reach
	place  shaping.Placement // inject
}

var placements = map[string]shaping.Placement{
	"merge_opportunistic": shaping.PlaceMergeOpportunistic, "standalone": shaping.PlaceStandalone,
	"merge_next": shaping.PlaceMergeNext, "merge_stream_first_frame": shaping.PlaceMergeStreamFirstFrame,
}

type quantity uint8

const (
	whatCounter quantity = iota
	whatLen
	whatSeq
	whatStallLeft // from here on: CapBudget
	whatEarnedBytes
	whatWireOut
	whatWindowOut
	whatLeft // of the account the condition names
	whatConsumed
	whatPPM
)

var quantities = map[string]quantity{
	"counter": whatCounter, "len": whatLen, "seq": whatSeq, "stall_left": whatStallLeft,
	"earned_bytes": whatEarnedBytes, "wire_out": whatWireOut, "window_out": whatWindowOut,
	"left": whatLeft, "consumed": whatConsumed, "ppm": whatPPM,
}

type comparison uint8

const (
	cmpLT comparison = iota
	cmpLE
	cmpEQ
	cmpNE
	cmpGE
	cmpGT
)

var comparisons = map[string]comparison{"lt": cmpLT, "le": cmpLE, "eq": cmpEQ, "ne": cmpNE, "ge": cmpGE, "gt": cmpGT}

type transition struct {
	val     value
	prob    value
	slot    int32
	to      int32
	cslot   int32
	account int32 // whatLeft, whatConsumed, whatPPM: the account in names
	on      trigger
	cond    bool
	what    quantity
	cmp     comparison
}

type record struct {
	target, maxLen, padTo, padMul, pad, delay value
	charge                                    int32 // in names; 0: none
	flush                                     bool
}

type stateDef struct {
	rec, datagram *record
	enter         []action
	next          []transition
}

type machineDef struct {
	states                  []stateDef
	start, counters, timers int
}

func parseMachines(x any, t *tables, layout []trigger) ([]machineDef, error) {
	a, ok := x.([]any)
	if !ok || len(a) == 0 {
		return nil, fail("type", "machines")
	}
	if m := t.l.MaxMachines; m > 0 && len(a) > m {
		return nil, fail("limit", "%d machines", len(a))
	}
	out := make([]machineDef, len(a))
	for i := range a {
		if err := parseMachine(&out[i], a[i], t); err != nil {
			return nil, err
		}
	}
	if err := checkFeedback(out, layout); err != nil {
		return nil, err
	}
	return out, nil
}

func smallInt(x any, what string) (int, error) {
	n, err := integer(x, what)
	if err != nil {
		return 0, err
	}
	if n < 0 || n > 1<<31-1 {
		return 0, fail("type", "%s: %d", what, n)
	}
	return int(n), nil
}

func parseMachine(m *machineDef, x any, t *tables) error {
	o, err := members(x, "machine", "start", "counters", "timers", "states")
	if err != nil {
		return err
	}
	v, err := required(o, "start", "machine")
	if err != nil {
		return err
	}
	if m.start, err = smallInt(v, "start"); err != nil {
		return err
	}
	if v := o.get("counters"); v != nil {
		if m.counters, err = smallInt(v, "counters"); err != nil {
			return err
		}
	}
	if v := o.get("timers"); v != nil {
		if m.timers, err = smallInt(v, "timers"); err != nil {
			return err
		}
	}
	if err := t.useSlots(m.counters); err != nil {
		return err
	}
	if err := t.useSlots(m.timers); err != nil {
		return err
	}
	if v, err = required(o, "states", "machine"); err != nil {
		return err
	}
	a, ok := v.([]any)
	if !ok || len(a) == 0 {
		return fail("type", "states")
	}
	if l := t.l.MaxStates; l > 0 && len(a) > l {
		return fail("limit", "%d states", len(a))
	}
	if m.start >= len(a) {
		return fail("reference", "start %d", m.start)
	}
	m.states = make([]stateDef, len(a))
	for i := range a {
		if err := m.parseState(&m.states[i], a[i], t, len(a)); err != nil {
			return err
		}
	}
	return m.reachability()
}

func (m *machineDef) parseState(st *stateDef, x any, t *tables, n int) error {
	o, err := members(x, "state", "record", "datagram", "enter", "next")
	if err != nil {
		return err
	}
	if v := o.get("record"); v != nil {
		if st.rec, err = parseUnit(v, t, true); err != nil {
			return err
		}
	}
	if v := o.get("datagram"); v != nil {
		if st.datagram, err = parseUnit(v, t, false); err != nil {
			return err
		}
	}
	if v := o.get("enter"); v != nil {
		a, ok := v.([]any)
		if !ok {
			return fail("type", "enter")
		}
		if l := t.l.MaxActions; l > 0 && len(a) > l {
			return fail("limit", "%d actions", len(a))
		}
		st.enter = make([]action, len(a))
		for i := range a {
			if err := m.parseAction(&st.enter[i], a[i], t); err != nil {
				return err
			}
		}
	}
	if v := o.get("next"); v != nil {
		a, ok := v.([]any)
		if !ok {
			return fail("type", "next")
		}
		if l := t.l.MaxTransitions; l > 0 && len(a) > l {
			return fail("limit", "%d transitions", len(a))
		}
		st.next = make([]transition, len(a))
		for i := range a {
			if err := m.parseTransition(&st.next[i], a[i], t, n); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseUnit(x any, t *tables, reliable bool) (*record, error) {
	fields := []string{"target", "pad_to", "pad_multiple", "pad", "delay", "charge"}
	kind := "datagram"
	if reliable {
		kind = "record"
		fields = append(fields, "max_len", "flush")
	}
	o, err := members(x, kind, fields...)
	if err != nil {
		return nil, err
	}
	if o.get("target") != nil && (o.get("max_len") != nil || o.get("pad_to") != nil) {
		return nil, fail("conflict", "target with max_len or pad_to")
	}
	r := &record{}
	for _, f := range []struct {
		to  *value
		k   string
		fam family
	}{{k: "target", to: &r.target, fam: famLength}, {k: "max_len", to: &r.maxLen, fam: famLength}, {k: "pad_to", to: &r.padTo, fam: famLength},
		{k: "pad_multiple", to: &r.padMul, fam: famLength}, {k: "pad", to: &r.pad, fam: famLength}, {k: "delay", to: &r.delay, fam: famTime}} {
		if v := o.get(f.k); v != nil {
			if *f.to, err = parseValue(v, f.fam, t, true, f.k); err != nil {
				return nil, err
			}
		}
	}
	if v := o.get("flush"); v != nil {
		if r.flush, err = boolean(v, "flush"); err != nil {
			return nil, err
		}
	}
	if v := o.get("charge"); v != nil {
		if r.charge, err = t.names.charge(v); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func slotOf(o *jobject, limit int, what string) (int32, error) {
	v := o.get("slot")
	if v == nil {
		return 0, fail("type", "%s.slot", what)
	}
	n, err := integer(v, what+".slot")
	if err != nil {
		return 0, err
	}
	if n < 0 || n >= int64(limit) {
		return 0, fail("reference", "%s.slot %d", what, n)
	}
	return int32(n), nil
}

// cancelOf reads a cancel member, which may only be true.
func cancelOf(o *jobject) (bool, error) {
	v := o.get("cancel")
	if v == nil {
		return false, nil
	}
	if b, ok := v.(bool); !ok || !b {
		return false, fail("type", "cancel")
	}
	return true, nil
}

func (m *machineDef) parseAction(a *action, x any, t *tables) error {
	raw, ok := x.(*jobject)
	if !ok {
		return fail("type", "action")
	}
	name, _ := raw.get("op").(string)
	var o *jobject
	var err error
	req := func(k string, fam family) (value, error) {
		v, err := required(o, k, name)
		if err != nil {
			return value{}, err
		}
		return parseValue(v, fam, t, true, k)
	}
	switch name {
	case "inject":
		a.op = opInject
		if o, err = members(x, name, "op", "cancel", "after", "len", "to", "place", "charge"); err != nil {
			return err
		}
		if a.cancel, err = cancelOf(o); err != nil {
			return err
		}
		if a.cancel {
			if o.get("after") != nil || o.get("len") != nil || o.get("to") != nil || o.get("place") != nil || o.get("charge") != nil {
				return fail("unknown_member", "inject cancel")
			}
			return nil
		}
		a.to = o.get("to") != nil
		if a.to == (o.get("len") != nil) {
			return fail("conflict", "inject needs exactly one of len and to")
		}
		if v := o.get("place"); v != nil {
			name, _ := v.(string)
			var known bool
			if a.place, known = placements[name]; !known {
				return fail("type", "inject.place")
			}
		}
		if v := o.get("charge"); v != nil {
			if a.name, err = t.names.charge(v); err != nil {
				return err
			}
		}
		a.a = value{set: true} // after defaults to 0
		if o.get("after") != nil {
			if a.a, err = req("after", famTime); err != nil {
				return err
			}
		}
		if a.to {
			a.b, err = req("to", famCounter)
		} else {
			a.b, err = req("len", famLength)
		}
		return err
	case "reset":
		a.op = opReset
		_, err = members(x, name, "op")
		return err
	case "pause":
		a.op = opPause
		if o, err = members(x, name, "op", "after"); err != nil {
			return err
		}
		a.a, err = req("after", famTime)
		return err
	case "rate":
		a.op = opRate
		if o, err = members(x, name, "op", "rate", "burst"); err != nil {
			return err
		}
		if a.a, err = req("rate", famRate); err != nil {
			return err
		}
		if o.get("burst") != nil {
			a.b, err = req("burst", famLength)
		}
		return err
	case "timer":
		a.op = opTimer
		if o, err = members(x, name, "op", "slot", "cancel", "after"); err != nil {
			return err
		}
		if a.slot, err = slotOf(o, m.timers, name); err != nil {
			return err
		}
		if a.cancel, err = cancelOf(o); err != nil {
			return err
		}
		if a.cancel {
			if o.get("after") != nil {
				return fail("unknown_member", "timer cancel")
			}
			return nil
		}
		a.a, err = req("after", famTime)
		return err
	case "set", "add", "sub":
		a.op = map[string]opcode{"set": opSet, "add": opAdd, "sub": opSub}[name]
		if o, err = members(x, name, "op", "slot", "value"); err != nil {
			return err
		}
		if a.slot, err = slotOf(o, m.counters, name); err != nil {
			return err
		}
		a.a, err = req("value", famCounter)
		return err
	case "weight":
		a.op = opWeight
		if o, err = members(x, name, "op", "value"); err != nil {
			return err
		}
		a.a, err = req("value", famWeight)
		return err
	case "release":
		a.op = opRelease
		if o, err = members(x, name, "op", "account", "len", "for"); err != nil {
			return err
		}
		for _, k := range [...]string{"account", "len", "for"} {
			if _, err = required(o, k, name); err != nil {
				return err
			}
		}
		if a.name, err = t.names.account(o.get("account"), useRelease); err != nil {
			return err
		}
		if a.a, err = req("len", famCounter); err != nil {
			return err
		}
		a.b, err = req("for", famTime)
		return err
	case "credit":
		a.op = opCredit
		if o, err = members(x, name, "op", "account", "len", "to"); err != nil {
			return err
		}
		if _, err = required(o, "account", name); err != nil {
			return err
		}
		if a.name, err = t.names.account(o.get("account"), useCredit); err != nil {
			return err
		}
		a.to = o.get("to") != nil
		if a.to == (o.get("len") != nil) {
			return fail("conflict", "credit needs exactly one of len and to")
		}
		if a.to {
			a.a, err = req("to", famCounter)
		} else {
			a.a, err = req("len", famCounter)
		}
		return err
	case "stop", "restart":
		a.op = opStop
		if name == "restart" {
			a.op = opRestart
		}
		_, err = members(x, name, "op")
		return err
	}
	return fail("type", "op %q", name)
}

func (m *machineDef) parseTransition(tr *transition, x any, t *tables, n int) error {
	o, err := members(x, "transition", "on", "slot", "to", "if", "prob")
	if err != nil {
		return err
	}
	on, err := required(o, "on", "transition")
	if err != nil {
		return err
	}
	to, err := required(o, "to", "transition")
	if err != nil {
		return err
	}
	k, err := integer(to, "to")
	if err != nil {
		return err
	}
	if k < 0 || k >= int64(n) {
		return fail("reference", "to %d", k)
	}
	tr.to = int32(k)
	name, ok := on.(string)
	if !ok {
		return fail("type", "on")
	}
	switch name {
	case "timer":
		tr.on = onTimer
		tr.slot, err = slotOf(o, m.timers, name)
	case "zero":
		tr.on = onZero
		tr.slot, err = slotOf(o, m.counters, name)
	default:
		var known bool
		if tr.on, known = plainTriggers[name]; !known {
			return fail("type", "on %q", name)
		}
		if o.get("slot") != nil {
			return fail("unknown_member", "slot")
		}
	}
	if err != nil {
		return err
	}
	if v := o.get("if"); v != nil {
		c, err := members(v, "if", "what", "slot", "cmp", "value", "account")
		if err != nil {
			return err
		}
		for _, k := range [...]string{"what", "cmp", "value"} {
			if _, err := required(c, k, "if"); err != nil {
				return err
			}
		}
		tr.cond = true
		w, _ := c.get("what").(string)
		s, _ := c.get("cmp").(string)
		var known, compares bool
		tr.what, known = quantities[w]
		if tr.cmp, compares = comparisons[s]; !known || !compares {
			return fail("type", "if")
		}
		if tr.what >= whatLeft {
			if _, err := required(c, "account", "if"); err != nil {
				return err
			}
			if tr.account, err = t.names.account(c.get("account"), useRead); err != nil {
				return err
			}
		} else if c.get("account") != nil {
			return fail("unknown_member", "if.account")
		}
		if tr.what == whatCounter {
			if tr.cslot, err = slotOf(c, m.counters, "if"); err != nil {
				return err
			}
		} else if c.get("slot") != nil {
			return fail("unknown_member", "if.slot")
		}
		v, err := required(c, "value", "if")
		if err != nil {
			return err
		}
		if tr.val, err = parseValue(v, famCounter, t, true, "if.value"); err != nil {
			return err
		}
	}
	if v := o.get("prob"); v != nil {
		if tr.prob, err = parseValue(v, famPPM, t, true, "prob"); err != nil {
			return err
		}
	}
	return nil
}

// reachability checks that every state is reachable and that enter, zero and
// restart edges have no cycle. The zero-delay feedback rule needs every
// machine and is checked by checkFeedback.
func (m *machineDef) reachability() error {
	n := len(m.states)
	graph := func(on func(trigger) bool) [][]int32 {
		adj := make([][]int32, n)
		for i := range m.states {
			st := &m.states[i]
			for j := range st.next {
				if on(st.next[j].on) {
					adj[i] = append(adj[i], st.next[j].to)
				}
			}
			for j := range st.enter {
				if st.enter[j].op == opRestart {
					adj[i] = append(adj[i], int32(m.start))
					break
				}
			}
		}
		return adj
	}
	seen := make([]bool, n)
	all := graph(func(trigger) bool { return true })
	stack := []int32{int32(m.start)}
	for len(stack) > 0 {
		i := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if !seen[i] {
			seen[i] = true
			stack = append(stack, all[i]...)
		}
	}
	for i, ok := range seen {
		if !ok {
			return fail("unreachable", "state %d", i)
		}
	}
	for i, c := range onCycle(graph(func(t trigger) bool { return t == onEnter || t == onZero })) {
		if c {
			return fail("cycle", "state %d", i)
		}
	}
	return nil
}

// onCycle reports for each vertex whether it lies on a cycle: Tarjan's strongly
// connected components without recursion, in time linear in the graph.
func onCycle(adj [][]int32) []bool {
	n := len(adj)
	out := make([]bool, n)
	index := make([]int32, n) // 0: not visited
	low := make([]int32, n)
	open := make([]bool, n)
	var comp []int32
	type frame struct {
		v    int32
		next int
	}
	var calls []frame
	var clock int32
	visit := func(v int32) {
		clock++
		index[v], low[v] = clock, clock
		open[v] = true
		comp = append(comp, v)
		calls = append(calls, frame{v: v})
	}
	for s := range adj {
		if index[s] != 0 {
			continue
		}
		visit(int32(s))
		for len(calls) > 0 {
			f := &calls[len(calls)-1]
			v := f.v
			if f.next < len(adj[v]) {
				w := adj[v][f.next]
				f.next++
				switch {
				case w == v:
					out[v] = true
				case index[w] == 0:
					visit(w)
				case open[w]:
					low[v] = min(low[v], index[w])
				}
				continue
			}
			calls = calls[:len(calls)-1]
			if len(calls) > 0 {
				p := calls[len(calls)-1].v
				low[p] = min(low[p], low[v])
			}
			if low[v] != index[v] {
				continue
			}
			first := len(comp) - 1
			for comp[first] != v {
				first--
			}
			for _, w := range comp[first:] {
				open[w] = false
				out[w] = out[w] || len(comp)-first > 1
			}
			comp = comp[:first]
		}
	}
	return out
}
