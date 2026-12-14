package machine

import (
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping"
)

func micros(x uint64) time.Duration { return time.Duration(x) * time.Microsecond }

// compiledMachines are machines with their shared values drawn and pipe
// values given slots. They are read only.
type compiledMachines struct {
	o        *Options
	names    *names // what the machines name; read only
	ms       []machineDef
	ncounter int
	ntimer   int
	queue    int // the most triggers pending in one call
	npipe    int32
	caps     shaping.Caps
}

func compileMachines(defs []machineDef, names *names, includeControl bool, src rand.Source, shared *[]uint64, o *Options) *compiledMachines {
	c := &compiledMachines{caps: shaping.CapPlan, o: o, names: names, ms: make([]machineDef, len(defs))}
	if includeControl {
		c.caps |= shaping.CapIncludeControl
	}
	fix := func(v *value) {
		if !v.set {
			return
		}
		*v = v.resolved(src, shared)
		if v.sc == scopePipe && v.segs != nil {
			v.slot = c.npipe
			c.npipe++
		}
	}
	for i := range defs {
		d := defs[i]
		d.states = slices.Clone(d.states)
		c.queue++
		for j := range d.states {
			st := &d.states[j]
			if st.datagram != nil {
				c.caps |= shaping.CapDatagramPlan
			}
			for _, plan := range []**record{&st.rec, &st.datagram} {
				if *plan != nil {
					r := **plan
					*plan = &r
					for _, v := range []*value{&r.target, &r.maxLen, &r.padTo, &r.padMul, &r.pad, &r.delay} {
						fix(v)
					}
				}
			}
			st.enter = slices.Clone(st.enter)
			c.queue++
			for k := range st.enter {
				a := &st.enter[k]
				fix(&a.a)
				fix(&a.b)
				if a.op == opReset || a.op == opInject && a.to {
					c.caps |= shaping.CapBudget
				}
				if a.op == opSet || a.op == opAdd || a.op == opSub {
					c.queue++
				}
			}
			st.next = slices.Clone(st.next)
			for k := range st.next {
				t := &st.next[k]
				fix(&t.val)
				fix(&t.prob)
				switch t.on {
				case onOutbound:
					c.caps |= shaping.CapOutbound
				case onDatagramPlan:
					c.caps |= shaping.CapDatagramPlan
				case onStreamOpen, onStreamEnd:
					c.caps |= shaping.CapStreams
				case onRecordPlan, onInjectionAccepted, onInjectionRejected, onEnter, onTimer, onZero:
				}
				if t.cond && t.what >= whatStallLeft {
					c.caps |= shaping.CapBudget
				}
			}
		}
		c.ms[i] = d
		c.ncounter += d.counters
		c.ntimer += d.timers
	}
	return c
}

// Factory returns the zmux.ShaperFactory of the machines; nil without
// machines. Every pipe runs them as defined, whatever its ShapedPipe says.
func (c *Compiled) factory() zmux.ShaperFactory {
	if c.machines == nil {
		return nil
	}
	m := c.machines
	return func(zmux.ShapedPipe) shaping.Shaper { return m.newShaper() }
}

// Policy returns the candidate plans and their rate certificate. A whole
// bundle is installed with bundle.Bundle.Policy, which shapes each kind by
// its candidate's Policy and carries the bundle's direction budgets.
func (c *Compiled) Policy() *zmux.ShapingPolicy {
	p := &zmux.ShapingPolicy{Factory: c.factory(), Handshake: c.handshake()}
	if gate := c.c.gate; gate.MinGateRate != 0 {
		p.Budget = func() shaping.Budget { return gate }
	}
	return p
}

type mstate struct {
	ctr    []uint64
	tm     []int64 // deadlines; noTime: none
	gen    uint64
	rate   uint64
	burst  uint64
	window uint64 // the observation window
	cur    int32
	weight uint32
	reset  bool // the window moved in this entry
}

const noTime = int64(math.MinInt64)

type item struct {
	m    int32
	slot int32
	gen  uint64
	t    trigger
}

type due struct {
	at      int64
	m, slot int32
}

// shaper is the Shaper of one pipe.
type shaper struct {
	src                       Source
	records                   *recordCursor
	c                         *compiledMachines
	ms                        []mstate
	q                         []item
	dues                      []due
	pk                        []uint64
	pset                      []bool
	m                         shaping.Meters
	injection                 shaping.Injection // the current request; ID 0: none
	resets                    []shaping.WindowReset
	transfers                 []shaping.Transfer // the release and credit actions of the current entry
	charges                   []shaping.Charge   // the installed handles of c.names, by place
	accounts                  []shaping.AccountRef
	stream                    uint64 // the entry's stream context
	now                       int64  // microseconds on the session clock
	n                         uint64
	seq                       uint64
	pauseUntil                int64
	requestSeq, lastInjection uint64
	lastWake                  int64
	lastPause                 int64
	lastRate, lastBurst       uint64
	lastWeight                uint32
	hasStream, streamOpen     bool
	peerUni                   bool
	stopped                   bool
}

func (c *compiledMachines) newShaper() *shaper {
	s := &shaper{c: c, lastWake: noTime}
	s.src = c.o.source()
	s.ms = make([]mstate, len(c.ms))
	ctr := make([]uint64, c.ncounter)
	tm := make([]int64, c.ntimer)
	for i := range tm {
		tm[i] = noTime
	}
	for i := range c.ms {
		m := &s.ms[i]
		d := &c.ms[i]
		m.cur = int32(d.start)
		m.ctr, ctr = ctr[:d.counters:d.counters], ctr[d.counters:]
		m.tm, tm = tm[:d.timers:d.timers], tm[d.timers:]
	}
	s.q = make([]item, 0, c.queue)
	s.dues = make([]due, 0, c.ntimer)
	s.resets = make([]shaping.WindowReset, 0, len(c.ms))
	s.pk = make([]uint64, c.npipe)
	s.pset = make([]bool, c.npipe)
	s.charges = make([]shaping.Charge, len(c.names.charges))
	s.accounts = make([]shaping.AccountRef, len(c.names.accounts))
	return s
}

// Bind resolves the names the machines use to the handles of the installed
// budget. Until it has, a plan or an injection names no charge, a condition
// reads zero and release and credit do nothing.
func (s *shaper) Bind(in *shaping.Installed) bool {
	n := s.c.names
	return n.resolve(in, nil, nil) && n.resolve(in, s.charges, s.accounts)
}

func (s *shaper) Capabilities() shaping.Caps { return s.c.caps }

func (s *shaper) val(v *value) uint64 {
	if v.segs == nil {
		return v.c
	}
	if v.sc == scopePipe {
		if !s.pset[v.slot] {
			s.pk[v.slot], s.pset[v.slot] = v.drawTable(s.src), true
		}
		return s.pk[v.slot]
	}
	return v.drawTable(s.src)
}

// Plan draws the record's fields and advances its planning entrance.
func (s *shaper) drawRecord(v *shaping.RecordView, p *shaping.RecordPlan) {
	s.begin(int64(v.Now/time.Microsecond), &v.Meters, nil)
	var charge int32
	for i := range s.ms {
		r := s.c.ms[i].states[s.ms[i].cur].rec
		if r == nil {
			continue
		}
		m := s.drawUnit(r, &p.UnitPlan)
		if m > 0 && (p.MaxLen == 0 || m < p.MaxLen) {
			p.MaxLen = m
		}
		p.Flush = p.Flush || r.flush
		// The first machine that names a charge decides.
		if charge == 0 {
			charge = r.charge
		}
	}
	p.Charge = s.charge(charge)
	s.fire(onRecordPlan, 0, 0, -1)
	s.seq++
	p.Stop = s.stopped
	s.effects(&p.Effects)
}

func (s *shaper) PlanDatagram(v *shaping.DatagramView, p *shaping.DatagramPlan) {
	s.begin(int64(v.Now/time.Microsecond), &v.Meters, nil)
	var charge int32
	for i := range s.ms {
		if r := s.c.ms[i].states[s.ms[i].cur].datagram; r != nil {
			s.drawUnit(r, &p.UnitPlan)
			if charge == 0 {
				charge = r.charge
			}
		}
	}
	p.Charge = s.charge(charge)
	s.fire(onDatagramPlan, 0, uint64(v.Len), -1)
	s.effects(&p.Effects)
	if s.stopped {
		p.Effects.Set |= shaping.EffectStop
	}
}

// charge returns the handle of the charge at place; 0: none.
func (s *shaper) charge(place int32) shaping.Charge {
	if place == 0 {
		return 0
	}
	return s.charges[place-1]
}

// reading returns what the entry's meters say of the account at place.
func (s *shaper) reading(place int32) shaping.AccountReading {
	if ref := int(s.accounts[place-1]); ref != 0 && ref <= len(s.m.Accounts) {
		return s.m.Accounts[ref-1]
	}
	return shaping.AccountReading{}
}

func (s *shaper) drawUnit(r *record, p *shaping.UnitPlan) (target int) {
	if r.target.set {
		target = int(s.val(&r.target))
		p.PadTo = max(p.PadTo, target)
	} else if r.maxLen.set {
		target = int(s.val(&r.maxLen))
	}
	if r.padTo.set {
		p.PadTo = max(p.PadTo, int(s.val(&r.padTo)))
	}
	if r.padMul.set {
		p.PadMultiple = max(p.PadMultiple, int(s.val(&r.padMul)))
	}
	if r.pad.set {
		p.Pad = min(p.Pad+int(s.val(&r.pad)), math.MaxInt32)
	}
	if r.delay.set {
		p.Delay = max(p.Delay, micros(s.val(&r.delay)))
	}
	return target
}

// begin starts an entry at now (microseconds); e is its event, if any. The
// enter, zero and restart chain inherits the time and stream context.
func (s *shaper) begin(now int64, m *shaping.Meters, e *shaping.Event) {
	s.now, s.m = now, *m
	s.stream, s.hasStream, s.streamOpen, s.peerUni = 0, false, false, false
	if e != nil {
		s.stream, s.hasStream = e.Stream, e.HasStream
		s.streamOpen, s.peerUni = e.Kind == shaping.EventStreamOpen, e.PeerUni
	}
	for i := range s.ms {
		s.ms[i].reset = false
	}
	s.transfers = s.transfers[:0]
}

// OnEvent runs an event entrance. Exit notifications and carrier completion
// are read only.
func (s *shaper) OnEvent(e *shaping.Event, r *shaping.Effects) {
	if s.stopped || e.Kind.ReadOnly() {
		return
	}
	s.begin(int64(e.Now/time.Microsecond), &e.Meters, e)
	switch e.Kind {
	case shaping.EventStart:
		for i := range s.ms {
			s.enter(int32(i), int32(s.c.ms[i].start))
		}
		s.drain()
	case shaping.EventOutbound:
		s.fire(onOutbound, 0, uint64(e.Len), -1)
	case shaping.EventInjectionAccepted, shaping.EventInjectionRejected:
		// The host adjudicated the request: its feedback runs whether or
		// not a newer request took the slot, which it does not clear.
		// A request in the slot must match its owner too; the answer to the
		// one dispatch carries what its transitions arm.
		if e.RequestID != 0 && int(e.RequestOwner) < len(s.ms) &&
			(s.injection.ID != e.RequestID || s.injection.Owner == e.RequestOwner) {
			if s.injection.ID == e.RequestID {
				s.injection = shaping.Injection{}
			}
			if e.Kind == shaping.EventInjectionAccepted {
				s.fire(onInjectionAccepted, 0, uint64(max(e.Len, 0)), -1)
			} else {
				s.fire(onInjectionRejected, 0, 0, int32(e.RequestOwner))
			}
		}
	case shaping.EventTimer:
		s.wake()
	case shaping.EventStreamOpen:
		s.fire(onStreamOpen, 0, 0, -1)
	case shaping.EventStreamEnd:
		s.fire(onStreamEnd, 0, 0, -1)
	default:
		return
	}
	s.effects(r)
	if s.stopped {
		r.Set |= shaping.EffectStop
	}
}

func (s *shaper) wake() {
	s.dues = s.dues[:0]
	for i := range s.ms {
		for j, at := range s.ms[i].tm {
			if at != noTime && at <= s.now {
				s.dues = append(s.dues, due{at, int32(i), int32(j)})
			}
		}
	}
	slices.SortFunc(s.dues, func(a, b due) int {
		switch {
		case a.at != b.at:
			if a.at < b.at {
				return -1
			}
			return 1
		case a.m != b.m:
			return int(a.m - b.m)
		}
		return int(a.slot - b.slot)
	})
	for _, d := range s.dues {
		if s.ms[d.m].tm[d.slot] != d.at {
			continue
		}
		s.ms[d.m].tm[d.slot] = noTime
		s.fire(onTimer, d.slot, 0, d.m)
	}
}

// fire offers a trigger to every machine, or to machine only.
func (s *shaper) fire(t trigger, slot int32, n uint64, only int32) {
	s.n = n
	if only >= 0 {
		s.q = append(s.q, item{only, slot, s.ms[only].gen, t})
	} else {
		for i := range s.ms {
			s.q = append(s.q, item{int32(i), slot, s.ms[i].gen, t})
		}
	}
	s.drain()
}

// drain runs the queue first in, first out; a trigger of an earlier entry of
// its machine's state is dropped.
func (s *shaper) drain() {
	for i := 0; i < len(s.q); i++ { //nolint:intrange // step appends to s.q; the bound is re-read
		g := s.q[i]
		if g.gen == s.ms[g.m].gen {
			s.step(g.m, g.t, g.slot)
		}
	}
	s.q = s.q[:0]
}

func (s *shaper) step(m int32, t trigger, slot int32) {
	st := &s.c.ms[m].states[s.ms[m].cur]
	for i := range st.next {
		tr := &st.next[i]
		if tr.on != t || tr.slot != slot {
			continue
		}
		if tr.cond && !s.cond(m, tr) {
			continue
		}
		if tr.prob.set && !probTrue(s.val(&tr.prob), s.src) {
			continue
		}
		s.enter(m, tr.to)
		return
	}
}

func (s *shaper) cond(m int32, tr *transition) bool {
	var x uint64
	switch tr.what {
	case whatCounter:
		x = s.ms[m].ctr[tr.cslot]
	case whatLen:
		x = s.n
	case whatSeq:
		x = s.seq
	case whatStallLeft:
		x = s.m.StallLeft
	case whatEarnedBytes:
		x = s.m.EarnedBytes
	case whatLeft:
		x = s.reading(tr.account).Left
	case whatConsumed:
		x = s.reading(tr.account).Consumed
	case whatPPM:
		r := s.reading(tr.account)
		x = shaping.SpentPPM(r.Consumed, r.Earned)
	case whatWireOut:
		x = s.m.WireOut
	case whatWindowOut:
		// A window moved in this entry has nothing dispatched yet.
		switch {
		case s.ms[m].reset:
		case int(m) < len(s.m.WindowOut):
			x = s.m.WindowOut[m]
		case s.ms[m].window == 0:
			x = s.m.WireOut // the first window spans the lifetime
		}
	}
	y := s.val(&tr.val)
	switch tr.cmp {
	case cmpLT:
		return x < y
	case cmpLE:
		return x <= y
	case cmpEQ:
		return x == y
	case cmpNE:
		return x != y
	case cmpGE:
		return x >= y
	case cmpGT:
	}
	return x > y
}

func (s *shaper) enter(m, to int32) {
	ms := &s.ms[m]
	ms.cur = to
	ms.gen++
	st := &s.c.ms[m].states[to]
	for i := range st.enter {
		a := &st.enter[i]
		if a.op == opRestart {
			s.enter(m, int32(s.c.ms[m].start))
			return
		}
		s.act(m, a)
	}
	s.q = append(s.q, item{m, 0, ms.gen, onEnter})
}

func (s *shaper) act(m int32, a *action) {
	ms := &s.ms[m]
	switch a.op {
	case opInject:
		if a.cancel {
			if s.injection.ID != 0 && s.injection.Owner == uint32(m) {
				s.injection = shaping.Injection{}
			}
			return
		}
		after, amount := s.val(&a.a), s.val(&a.b)
		first := a.place == shaping.PlaceMergeStreamFirstFrame && s.streamOpen
		if first && s.peerUni {
			return // no local first frame: no intent
		}
		s.requestSeq++
		in := shaping.Injection{ID: s.requestSeq, NotBefore: micros(uint64(s.now) + after), Owner: uint32(m), Place: a.place, Charge: s.charge(a.name)}
		if a.to {
			in.Target, in.To, in.Window = true, amount, ms.window
		} else {
			in.PadBytes = int(amount)
		}
		if first {
			in.Stream, in.HasStream = s.stream, s.hasStream
		}
		s.injection = in
	case opReset:
		ms.window++
		ms.reset = true
		if s.injection.ID != 0 && s.injection.Owner == uint32(m) && s.injection.Target {
			s.injection = shaping.Injection{} // its window is gone
		}
	case opPause:
		s.pauseUntil = max(s.pauseUntil, s.now+int64(s.val(&a.a)))
	case opRate:
		ms.rate = s.val(&a.a)
		ms.burst = 0
		if a.b.set {
			ms.burst = s.val(&a.b)
		}
	case opTimer:
		if a.cancel {
			ms.tm[a.slot] = noTime
			return
		}
		ms.tm[a.slot] = s.now + int64(s.val(&a.a))
	case opSet, opAdd, opSub:
		c := &ms.ctr[a.slot]
		was, x := *c, s.val(&a.a)
		switch a.op {
		case opSet:
			*c = x
		case opAdd:
			*c = was + x
			if *c < was {
				*c = math.MaxUint64
			}
		default:
			*c = was - min(was, x)
		}
		if *c == 0 && (was != 0 || a.op != opSet) {
			s.q = append(s.q, item{m, a.slot, ms.gen, onZero})
		}
	case opWeight:
		if w := s.val(&a.a); w != 0 {
			ms.weight = uint32(w)
		}
	case opRelease:
		if n := s.val(&a.a); n > 0 {
			s.transfer(shaping.Transfer{Op: shaping.Release, Account: s.accounts[a.name-1], Len: n, For: micros(s.val(&a.b))})
		}
	case opCredit:
		if n := s.val(&a.a); n > 0 {
			t := shaping.Transfer{Op: shaping.Credit, Account: s.accounts[a.name-1], Len: n}
			if a.to {
				t.Len, t.To = 0, n
			}
			s.transfer(t)
		}
	case opStop:
		s.stopped = true
	case opRestart:
	}
}

// transfer adds t to the entry's answer; an account not bound takes none.
func (s *shaper) transfer(t shaping.Transfer) {
	if t.Account != 0 {
		s.transfers = append(s.transfers, t)
	}
}

// effects sets r to what differs from the last answer.
func (s *shaper) effects(r *shaping.Effects) {
	if s.injection.ID != s.lastInjection {
		s.lastInjection = s.injection.ID
		r.Set |= shaping.EffectInject
		r.Injection = s.injection
	}
	s.resets = s.resets[:0]
	for i := range s.ms {
		if s.ms[i].reset {
			s.resets = append(s.resets, shaping.WindowReset{Owner: uint32(i), Window: s.ms[i].window})
		}
	}
	if len(s.resets) > 0 {
		r.Set |= shaping.EffectReset
		r.Resets = s.resets
	}
	if len(s.transfers) > 0 {
		r.Set |= shaping.EffectTransfer
		r.Transfers = s.transfers
	}
	wake := noTime
	for i := range s.ms {
		for _, at := range s.ms[i].tm {
			if at != noTime && (wake == noTime || at < wake) {
				wake = at
			}
		}
	}
	if wake != s.lastWake {
		s.lastWake = wake
		r.Set |= shaping.EffectWake
		if wake != noTime {
			r.HasWake, r.Wake = true, micros(uint64(wake))
		}
	}
	var rate, burst uint64
	var weight uint32
	for i := range s.ms {
		m := &s.ms[i]
		if m.rate != 0 && (rate == 0 || m.rate < rate) {
			rate, burst = m.rate, m.burst
		}
		if m.weight != 0 && (weight == 0 || m.weight < weight) {
			weight = m.weight
		}
	}
	if s.pauseUntil != s.lastPause || rate != s.lastRate || burst != s.lastBurst {
		s.lastPause, s.lastRate, s.lastBurst = s.pauseUntil, rate, burst
		r.Set |= shaping.EffectGate
		r.PauseUntil, r.Rate, r.Burst = micros(uint64(s.pauseUntil)), rate, burst
	}
	if weight != s.lastWeight {
		s.lastWeight = weight
		r.Set |= shaping.EffectWeight
		r.Weight = weight
	}
}
