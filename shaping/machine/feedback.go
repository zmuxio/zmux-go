package machine

import "github.com/zmuxio/zmux-go/shaping"

// The zero-delay feedback rule (zero_delay_cycle): no causal path may enter a
// state again without an independent ordinary record or a positive delay
// bound. Ordinary planning and Outbound come from independent output; an
// active cover layout never produces them. layout names, for a host topology
// that wrongly feeds cover layouts back, the ordinary entries it would
// trigger; the core has none.

// nodes is a set of states.
type nodes []bool

func (s nodes) list() []int32 {
	var out []int32
	for i, ok := range s {
		if ok {
			out = append(out, int32(i))
		}
	}
	return out
}

func (s nodes) empty() bool {
	for _, ok := range s {
		if ok {
			return false
		}
	}
	return true
}

func (s nodes) equal(t nodes) bool {
	for i := range s {
		if s[i] != t[i] {
			return false
		}
	}
	return true
}

// digraph is an adjacency set over the states of one machine.
type digraph []map[int32]struct{}

func newDigraph(n int) digraph {
	g := make(digraph, n)
	for i := range g {
		g[i] = map[int32]struct{}{}
	}
	return g
}

func (g digraph) add(from, to int32) { g[from][to] = struct{}{} }

// cycles returns the strongly connected components of g restricted to in that
// have more than one state or a self edge.
func (g digraph) cycles(in nodes) [][]int32 {
	n := len(g)
	index := make([]int32, n)
	low := make([]int32, n)
	open := make([]bool, n)
	var comp []int32
	var out [][]int32
	type frame struct {
		v    int32
		next []int32
		i    int
	}
	var calls []frame
	var clock int32
	succ := func(v int32) []int32 {
		var s []int32
		for w := range g[v] {
			if in[w] {
				s = append(s, w)
			}
		}
		return s
	}
	visit := func(v int32) {
		clock++
		index[v], low[v] = clock, clock
		open[v] = true
		comp = append(comp, v)
		calls = append(calls, frame{v: v, next: succ(v)})
	}
	for s := range g {
		if !in[s] || index[s] != 0 {
			continue
		}
		visit(int32(s))
		for len(calls) > 0 {
			f := &calls[len(calls)-1]
			v := f.v
			if f.i < len(f.next) {
				w := f.next[f.i]
				f.i++
				switch {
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
			group := append([]int32(nil), comp[first:]...)
			for _, w := range group {
				open[w] = false
			}
			comp = comp[:first]
			if _, self := g[v][v]; len(group) > 1 || self {
				out = append(out, group)
			}
		}
	}
	return out
}

func reachableFrom(g digraph, start []int32) nodes {
	seen := make(nodes, len(g))
	todo := append([]int32(nil), start...)
	for len(todo) > 0 {
		v := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if seen[v] {
			continue
		}
		seen[v] = true
		for w := range g[v] {
			if !seen[w] {
				todo = append(todo, w)
			}
		}
	}
	return seen
}

// played is the part of a state's enter list that runs: up to its restart.
func (st *stateDef) played() []action {
	for i := range st.enter {
		if st.enter[i].op == opRestart {
			return st.enter[:i+1]
		}
	}
	return st.enter
}

// possible lists the transitions on t (and slot, for timers and counters)
// that can fire, ending at an unconditional one.
func (st *stateDef) possible(t trigger, slot int32) []*transition {
	var out []*transition
	for i := range st.next {
		tr := &st.next[i]
		if tr.on != t || (t == onTimer || t == onZero) && tr.slot != slot {
			continue
		}
		out = append(out, tr)
		if !tr.cond && !tr.prob.set {
			break
		}
	}
	return out
}

func (st *stateDef) targets(t trigger, slot int32, add func(int32)) {
	for _, tr := range st.possible(t, slot) {
		add(tr.to)
	}
}

func conditional(tr *transition) bool { return tr.cond || tr.prob.set }

func enqueuesZero(a *action) bool {
	return a.op == opSub || (a.op == opSet || a.op == opAdd) && a.a.lower() == 0
}

func isCounter(op opcode) bool { return op == opSet || op == opAdd || op == opSub }

// checkFeedback applies the zero-delay feedback rule to every machine.
func checkFeedback(ms []machineDef, layout []trigger) error {
	publishing, external := 0, false
	zeroPublishers := 0
	for i := range ms {
		pub, zero := false, false
		for j := range ms[i].states {
			st := &ms[i].states[j]
			for _, a := range st.played() {
				if a.op == opInject && !a.cancel {
					pub = true
					if (a.place == shaping.PlaceMergeOpportunistic || a.place == shaping.PlaceStandalone) && a.a.lower() == 0 {
						zero = true
					}
				}
			}
			for k := range st.next {
				switch st.next[k].on {
				case onInjectionAccepted, onInjectionRejected, onEnter, onZero:
				default:
					external = true
				}
			}
		}
		if pub {
			publishing++
		}
		if zero {
			zeroPublishers++
		}
	}
	for i := range ms {
		if err := ms[i].feedback(publishing > 1 && external, zeroPublishers > 1, layout); err != nil {
			return err
		}
	}
	return nil
}

type publisher struct {
	a            *action
	destinations nodes
}

func (m *machineDef) feedback(sharedSlot, sharedAccept bool, layout []trigger) error {
	n := len(m.states)
	start := int32(m.start)
	summaries := make([][]action, n)
	for i := range m.states {
		summaries[i] = m.states[i].played()
	}
	// The synchronous chain of an entry and the states where it can end.
	chain := newDigraph(n)
	terminal := make(nodes, n)
	for i := range n {
		played := summaries[i]
		stop := false
		for k := range played {
			stop = stop || played[k].op == opStop
		}
		if stop {
			continue
		}
		if len(played) > 0 && played[len(played)-1].op == opRestart {
			chain.add(int32(i), start)
			continue
		}
		st := &m.states[i]
		entries := st.possible(onEnter, 0)
		if len(entries) == 0 || conditional(entries[len(entries)-1]) {
			terminal[i] = true
		}
		for _, tr := range entries {
			chain.add(int32(i), tr.to)
		}
		for k := range played {
			if enqueuesZero(&played[k]) {
				st.targets(onZero, played[k].slot, func(to int32) { chain.add(int32(i), to) })
			}
		}
	}
	publication := func(origin int32, overwrites nodes) nodes {
		dest := make(nodes, n)
		seen := make(nodes, n)
		todo := []int32{origin}
		for len(todo) > 0 {
			v := todo[len(todo)-1]
			todo = todo[:len(todo)-1]
			if seen[v] || v != origin && overwrites[v] {
				continue
			}
			seen[v] = true
			if terminal[v] {
				dest[v] = true
			}
			for w := range chain[v] {
				if !seen[w] {
					todo = append(todo, w)
				}
			}
		}
		return dest
	}
	// The last timer action per slot of each entry, and its last inject.
	timers := make([]map[int32]*action, n)
	intents := make([]*action, n)
	resets := make(nodes, n)
	for i := range n {
		timers[i] = map[int32]*action{}
		for k := range summaries[i] {
			a := &summaries[i][k]
			switch a.op {
			case opTimer:
				timers[i][a.slot] = a
			case opInject:
				intents[i] = a
			case opReset:
				resets[i] = true
			case opPause, opRate, opSet, opAdd, opSub, opWeight, opRelease, opCredit, opStop, opRestart:
			}
		}
	}
	timerArms := make([]map[int32]bool, n)
	publishers := map[int32]publisher{}
	for i := range n {
		timerArms[i] = map[int32]bool{}
		for slot, a := range timers[i] {
			if a.cancel || a.a.lower() != 0 {
				continue
			}
			over := make(nodes, n)
			for j := range n {
				_, over[j] = timers[j][slot]
			}
			if !publication(int32(i), over).empty() {
				timerArms[i][slot] = true
			}
		}
		last := intents[i]
		if last == nil || last.cancel {
			continue
		}
		if last.to {
			tail, after := false, false
			for k := range summaries[i] {
				if &summaries[i][k] == last {
					after = true
				} else if after && summaries[i][k].op == opReset {
					tail = true
				}
			}
			if tail {
				continue
			}
		}
		over := make(nodes, n)
		for j, a := range intents {
			over[j] = a != nil && a.place != shaping.PlaceMergeStreamFirstFrame || last.to && resets[j]
		}
		if dest := publication(int32(i), over); !dest.empty() {
			publishers[int32(i)] = publisher{last, dest}
		}
	}

	graph := newDigraph(n)
	for i := range chain {
		for w := range chain[i] {
			graph.add(int32(i), w)
		}
	}
	zeroAccept := make(nodes, n)
	for i, p := range publishers {
		var triggers []trigger
		zero := p.a.a.lower() == 0
		if zero && (p.a.place == shaping.PlaceMergeOpportunistic || p.a.place == shaping.PlaceStandalone) {
			triggers = append(triggers, onInjectionAccepted, onInjectionRejected)
			zeroAccept[i] = true
		} else if zero && p.a.to || p.a.place == shaping.PlaceMergeStreamFirstFrame {
			triggers = append(triggers, onInjectionRejected)
		}
		for _, j := range p.destinations.list() {
			for _, t := range triggers {
				m.states[j].targets(t, 0, func(to int32) { graph.add(i, to) })
			}
		}
	}
	type edge struct{ from, to int32 }
	var layoutEdges []edge
	for i, p := range publishers {
		if p.a.place == shaping.PlaceMergeStreamFirstFrame {
			continue
		}
		for _, j := range p.destinations.list() {
			for _, t := range layout {
				m.states[j].targets(t, 0, func(to int32) {
					graph.add(i, to)
					layoutEdges = append(layoutEdges, edge{i, to})
				})
			}
		}
	}

	// A supersession can seed a rejection with a replacement still in the
	// slot; a lone publisher reachable only from feedback cannot.
	isExternal := func(t trigger) bool {
		switch t {
		case onRecordPlan, onDatagramPlan, onOutbound, onStreamOpen, onStreamEnd, onTimer:
			return true
		case onInjectionAccepted, onInjectionRejected, onEnter, onZero:
		}
		return false
	}
	maySupersede := sharedSlot
	if !maySupersede {
		pendingGraph := newDigraph(n)
		var pending []int32
		for i := range n {
			for w := range chain[i] {
				pendingGraph.add(int32(i), w)
			}
			for k := range m.states[i].next {
				if tr := &m.states[i].next[k]; isExternal(tr.on) {
					pendingGraph.add(int32(i), tr.to)
				}
			}
		}
		for _, p := range publishers {
			pending = append(pending, p.destinations.list()...)
		}
	search:
		for _, j := range reachableFrom(pendingGraph, pending).list() {
			for k := range m.states[j].next {
				tr := &m.states[j].next[k]
				if !isExternal(tr.on) {
					continue
				}
				for _, v := range reachableFrom(chain, []int32{tr.to}).list() {
					if _, ok := publishers[v]; ok {
						maySupersede = true
						break search
					}
				}
			}
		}
	}
	if maySupersede {
		for i, p := range publishers {
			for _, j := range p.destinations.list() {
				m.states[j].targets(onInjectionRejected, 0, func(to int32) { graph.add(i, to) })
			}
		}
	}

	// A timer inherited from outside a component can enter it, but cannot
	// sustain it unless an entry inside can re-arm that slot.
	withTimers := func(in nodes) digraph {
		slots := map[int32]bool{}
		for _, i := range in.list() {
			for s := range timerArms[i] {
				slots[s] = true
			}
		}
		g := newDigraph(n)
		for _, i := range in.list() {
			for w := range graph[i] {
				if in[w] {
					g.add(i, w)
				}
			}
			for s := range slots {
				m.states[i].targets(onTimer, s, func(to int32) {
					if in[to] {
						g.add(i, to)
					}
				})
			}
		}
		return g
	}
	check := func(producers nodes) error {
		all := make(nodes, n)
		for i := range all {
			all[i] = true
		}
		todo := []nodes{all}
		for len(todo) > 0 {
			in := todo[len(todo)-1]
			todo = todo[:len(todo)-1]
			causal := withTimers(in)
			if producers != nil {
				for _, i := range in.list() {
					m.states[i].targets(onInjectionAccepted, 0, func(to int32) {
						if in[to] {
							causal.add(i, to)
						}
					})
				}
			}
			for _, group := range causal.cycles(in) {
				member := make(nodes, n)
				for _, v := range group {
					member[v] = true
				}
				// Counting down can bound valid feedback, but it cannot make a
				// cover-generated plan or outbound callback a valid input.
				for _, e := range layoutEdges {
					if member[e.from] && member[e.to] {
						return fail("zero_delay_cycle", "state %d: cover layout re-enters an ordinary entry", e.from)
					}
				}
				if producers != nil {
					hit := false
					for _, v := range group {
						hit = hit || producers[v]
					}
					if !hit {
						continue
					}
				}
				if !member.equal(in) {
					todo = append(todo, member)
				} else if !m.provesCountdown(causal, member) {
					return fail("zero_delay_cycle", "state %d", group[0])
				}
			}
		}
		return nil
	}
	if err := check(nil); err != nil {
		return err
	}
	// Acceptance is broadcast: an alternating loop can return through
	// another machine's acceptance, but some machine must keep producing
	// zero-time cover.
	if sharedAccept && !zeroAccept.empty() {
		return check(zeroAccept)
	}
	return nil
}

// provesCountdown looks for a cut set of unconditional zero exits on one
// monotonically decreasing counter.
func (m *machineDef) provesCountdown(g digraph, group nodes) bool {
	n := len(m.states)
	slots := map[int32]bool{}
	for _, i := range group.list() {
		for _, a := range m.states[i].played() {
			if a.op == opSub {
				slots[a.slot] = true
			}
		}
	}
next:
	for slot := range slots {
		for _, i := range group.list() {
			for _, a := range m.states[i].played() {
				if (a.op == opSet || a.op == opAdd) && a.slot == slot {
					continue next
				}
			}
		}
		cuts := make(nodes, n)
		for _, i := range group.list() {
			st := &m.states[i]
			played := st.played()
			zero := st.possible(onZero, slot)
			if len(zero) == 0 || conditional(zero[len(zero)-1]) {
				continue
			}
			inside, restart := false, false
			for _, tr := range zero {
				inside = inside || group[tr.to]
			}
			for k := range played {
				restart = restart || played[k].op == opRestart
			}
			if inside || restart {
				continue
			}
			for k := range played {
				a := &played[k]
				if a.op == opSub && a.slot == slot && a.a.lower() > 0 {
					cuts[i] = true
					break
				}
				if isCounter(a.op) && enqueuesZero(a) && len(st.possible(onZero, a.slot)) > 0 {
					break // a competing zero transition may run first
				}
			}
		}
		rest := make(nodes, n)
		for i := range rest {
			rest[i] = group[i] && !cuts[i]
		}
		if len(g.cycles(rest)) == 0 {
			return true
		}
	}
	return false
}
