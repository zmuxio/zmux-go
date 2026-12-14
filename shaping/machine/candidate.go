package machine

import (
	"encoding/json"
	"math/rand/v2"
	"sync"

	"github.com/zmuxio/zmux-go/shaping"
)

// DefaultMaxSlots is the bound on a candidate's counters and timers when
// SizeLimits.MaxSlots is 0.
const DefaultMaxSlots = 4096

// SizeLimits bound a candidate or the session budget. Zero values are
// unbounded, except MaxSlots.
type SizeLimits struct {
	MaxBytes       int // JSON bytes of the definition and the tables it references
	MaxMachines    int
	MaxStates      int // per machine
	MaxActions     int // per state
	MaxTransitions int // per state
	MaxSegments    int // per value or table
	// MaxSlots bounds the counters and timers of all machines together. They
	// are declared by a number and allocated for each pipe, so a short document
	// could otherwise ask for any amount of memory. 0 is DefaultMaxSlots and a
	// negative value is no bound.
	MaxSlots int
}

func (l SizeLimits) maxSlots() int64 {
	switch {
	case l.MaxSlots == 0:
		return DefaultMaxSlots
	case l.MaxSlots < 0:
		return -1
	}
	return int64(l.MaxSlots)
}

// Options configure compilation and what a compiled candidate makes. The
// zero value is valid.
type Options struct {
	// NewSource returns a random source: one for compilation, one per pipe,
	// one per pool policy and one each for the handshake shaper and session
	// budget function, which guard their sources with a lock. With nil, sources
	// are seeded from crypto/rand and handshakes use the runtime generator.
	NewSource func() Source
}

func (o *Options) source() Source {
	if o.NewSource != nil {
		return o.NewSource()
	}
	return newSource()
}

// Handshake names, in the order values are drawn when compiling.
var handshakeOrder = [...]struct{ hs, msg string }{
	{"establish", "finish"}, {"establish", "hello"}, {"establish", "reply"},
	{"join", "confirm"}, {"join", "hello"}, {"join", "hello_early"}, {"join", "reply"},
}

func handshakeIndex(hs, msg string) int {
	for i := range handshakeOrder {
		if handshakeOrder[i].hs == hs && handshakeOrder[i].msg == msg {
			return i
		}
	}
	return -1
}

func knownHandshake(hs string) bool {
	for i := range handshakeOrder {
		if handshakeOrder[i].hs == hs {
			return true
		}
	}
	return false
}

// unitValues are the values of one handshake message.
type unitValues struct {
	padTo, padMul, pad, dly value
	charge                  string // "": the default charge of handshake messages
	set                     bool
}

// Candidate is a validated candidate of a kind: handshakes, machines
// and pool, each possibly absent. It is immutable.
type Candidate struct {
	gate           shaping.Budget // rate certificate only
	pool           *poolDef
	machines       []machineDef
	names          names // what the machines name
	hs             [len(handshakeOrder)]unitValues
	includeControl bool
}

// ParseCandidate reads a candidate's JSON. A member named in requires is not
// its concern: the reader of a bundle chooses the candidate. t holds the
// bundle's tables by name, each parsed once, at its first reference.
func ParseCandidate(b []byte, t map[string]json.RawMessage, l SizeLimits) (*Candidate, error) {
	return parseCandidate(b, t, l, nil)
}

// parseCandidate checks the machines against a host whose cover layouts feed
// the ordinary entries layout; the core feeds none.
func parseCandidate(b []byte, t map[string]json.RawMessage, l SizeLimits, layout []trigger) (*Candidate, error) {
	tt := &tables{raw: t, l: l}
	if err := tt.useBytes(len(b)); err != nil {
		return nil, err
	}
	x, err := decode(b)
	if err != nil {
		return nil, err
	}
	o, err := members(x, "candidate", "requires", "handshakes", "machines", "pool", "include_control")
	if err != nil {
		return nil, err
	}
	c := &Candidate{}
	if v := o.get("include_control"); v != nil {
		b, ok := v.(bool)
		if !ok {
			return nil, fail("type", "include_control")
		}
		c.includeControl = b
	}
	if v := o.get("handshakes"); v != nil {
		if err := c.parseHandshakes(v, tt); err != nil {
			return nil, err
		}
	}
	if v := o.get("machines"); v != nil {
		if c.machines, err = parseMachines(v, tt, layout); err != nil {
			return nil, err
		}
	}
	if v := o.get("pool"); v != nil {
		if c.pool, err = parsePool(v, tt); err != nil {
			return nil, err
		}
	}
	c.names = tt.names
	c.gate = c.gateCertificate()
	return c, nil
}

func (c *Candidate) parseHandshakes(x any, t *tables) error {
	o, ok := x.(*jobject)
	if !ok {
		return fail("type", "handshakes")
	}
	for _, hs := range o.keys {
		if !knownHandshake(hs) || o.vals[hs] == nil {
			continue // a handshake not known here is data
		}
		msgs, ok := o.vals[hs].(*jobject)
		if !ok {
			return fail("type", "%s", hs)
		}
		for _, msg := range msgs.keys {
			i := handshakeIndex(hs, msg)
			if i < 0 || msgs.vals[msg] == nil {
				continue
			}
			u, err := members(msgs.vals[msg], "message", "pad_to", "pad_multiple", "pad", "delay", "charge")
			if err != nil {
				return err
			}
			e := &c.hs[i]
			e.set = true
			if v := u.get("charge"); v != nil {
				if e.charge, err = nameOf(v, "charge"); err != nil {
					return err
				}
			}
			for _, f := range []struct {
				to  *value
				k   string
				fam family
			}{{k: "pad_to", to: &e.padTo, fam: famLength}, {k: "pad_multiple", to: &e.padMul, fam: famLength}, {k: "pad", to: &e.pad, fam: famLength}, {k: "delay", to: &e.dly, fam: famTime}} {
				if v := u.get(f.k); v != nil {
					if *f.to, err = parseValue(v, f.fam, t, false, f.k); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// HasMachines reports whether the candidate shapes records.
func (c *Candidate) HasMachines() bool { return len(c.machines) > 0 }

// HasPool reports whether the candidate has a pool policy.
func (c *Candidate) HasPool() bool { return c.pool != nil }

// Compiled is a Candidate with its shared values drawn. It is immutable and
// safe for concurrent use.
type Compiled struct {
	c        *Candidate
	o        Options
	machines *compiledMachines
	pool     *poolDef
	shared   []uint64 // in the order drawn
	hs       [len(handshakeOrder)]unitValues
}

// Compile draws the shared values of c from one source, in a fixed order.
func (c *Candidate) Compile(o Options) *Compiled {
	src := o.source()
	cc := &Compiled{c: c, o: o}
	for i := range c.hs {
		e := c.hs[i]
		e.padTo = e.padTo.resolved(src, &cc.shared)
		e.padMul = e.padMul.resolved(src, &cc.shared)
		e.pad = e.pad.resolved(src, &cc.shared)
		e.dly = e.dly.resolved(src, &cc.shared)
		cc.hs[i] = e
	}
	if len(c.machines) > 0 {
		cc.machines = compileMachines(c.machines, &c.names, c.includeControl, src, &cc.shared, &o)
	}
	if c.pool != nil {
		cc.pool = c.pool.resolved(src, &cc.shared)
	}
	return cc
}

// Handshake returns the shaper of handshake messages. Values of scope each
// are drawn at each call; a message without an entry leaves the plan zero.
// A plan's charge is resolved in the view's Charges, and stays the default
// where they do not hold it.
func (c *Compiled) handshake() shaping.HandshakeShaper {
	draw := func(v *value) uint64 { return v.drawTable(runtimeSource{}) }
	if c.o.NewSource != nil {
		var mu sync.Mutex
		src := c.o.NewSource()
		draw = func(v *value) uint64 {
			mu.Lock()
			defer mu.Unlock()
			return v.drawTable(src)
		}
	}
	return func(v *shaping.HandshakeView, p *shaping.UnitPlan) bool {
		i := handshakeIndex(v.Handshake, v.Message)
		if i < 0 || !c.hs[i].set {
			return false
		}
		e := &c.hs[i]
		if charge, ok := v.Charges.Charge(e.charge); ok {
			p.Charge = charge
		}
		if e.padTo.set {
			p.PadTo = int(draw(&e.padTo))
		}
		if e.padMul.set {
			p.PadMultiple = int(draw(&e.padMul))
		}
		if e.pad.set {
			p.Pad = int(draw(&e.pad))
		}
		if e.dly.set {
			p.Delay = micros(draw(&e.dly))
		}
		return true
	}
}

// runtimeSource is the runtime's per-thread generator; it takes no lock.
type runtimeSource struct{}

func (runtimeSource) Uint64() uint64 { return rand.Uint64() } //nolint:gosec // G404: shaping draws hide no secret
