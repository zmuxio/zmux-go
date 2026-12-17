package shapeacct

import "github.com/zmuxio/zmux-go/shaping"

// TransferHandshake moves the completed messages of an Establish to the
// instances of attachment sc as one unit: each pays its optional bytes in
// full under its charge, after the messages before it. When one cannot,
// every reservation goes back, the instances of sc are discarded without a
// trace in the readings and it reports false. Otherwise each message is
// proved in the dispatch second bin gives it: its optional bytes to the
// accounts that paid them, its ordinary bytes to the history of its scope.
func (b *Book) TransferHandshake(sc *Scope, writes []shaping.HandshakeWrite, bin func(*shaping.HandshakeWrite) int64) bool {
	var inline [len(shaping.HandshakeWrites{})]Payment
	pms := inline[:min(len(writes), len(inline))]
	if len(writes) > len(inline) {
		pms = make([]Payment, len(writes))
	}
	if !b.reserveHandshake(sc, writes, pms, 0) {
		return false
	}
	for i := range writes {
		u := &writes[i]
		if u.At.IsZero() {
			continue
		}
		at := bin(u)
		b.CommitAt(&pms[i], at)
		b.Prove(&pms[i], u.Extra)
		b.Settle(&pms[i])
		b.Ordinary(sc, at, u.Baseline, false)
	}
	return true
}

// reserveHandshake adds the remaining receipts to a pending transfer.
// Earlier reservations count against admission, but the ordinary bytes
// only become available once the whole transfer succeeds.
func (b *Book) reserveHandshake(sc *Scope, writes []shaping.HandshakeWrite, pms []Payment, from int) bool {
	if sc != nil && sc.ended {
		return false
	}
	if !b.enabled {
		return true
	}
	for i := from; i < len(writes); i++ {
		u := &writes[i]
		if u.At.IsZero() || u.Extra == 0 || b.Pay(&pms[i], sc, b.handshakeCharge(u), u.Extra) == u.Extra {
			continue
		}
		for j := i; j >= 0; j-- {
			b.Settle(&pms[j])
		}
		b.Discard(sc)
		return false
	}
	return true
}

// handshakeCharge resolves a sender's selection in this installation. A
// missing or redirected charge cannot pay. Local chains belong to the
// receiving session and follow the budget chains.
func (b *Book) handshakeCharge(u *shaping.HandshakeWrite) *Charge {
	src := u.Binding
	if src == nil {
		return b.Charge(shaping.ClassHandshake, u.Charge)
	}
	h, ok := b.names.Charge(src.Name)
	if !ok {
		return nil
	}
	c := b.Charge(shaping.ClassHandshake, h)
	chains := c.policyChains()
	if len(chains) != len(src.Chains) {
		return nil
	}
	for i, ch := range chains {
		if len(src.Chains[i]) != len(ch.accounts) {
			return nil
		}
		for j, r := range ch.accounts {
			if b.defs[policyTable][r.idx].identity() != src.Chains[i][j] {
				return nil
			}
		}
	}
	return c
}

func (c *Charge) policyChains() []chain {
	for i, ch := range c.chains {
		if ch.accounts[0].table == localTable {
			return c.chains[:i]
		}
	}
	return c.chains
}

// Handshake is what the messages of one Establish pay before the session
// exists: the instances of a new attachment, which start with its first
// message under the budget and limits it is sent under.
type Handshake struct {
	b        Book
	sc       *Scope
	held     [len(shaping.HandshakeWrites{})]Payment
	reserved int // receipts already reserved in held
}

// Allowance is what the charge c admits for the optional bytes of the next
// message, after the completed messages in writes. A final unwritten
// message receives the charge binding for transfer to the session.
func (h *Handshake) Allowance(budget shaping.Budget, l shaping.Limits, writes []shaping.HandshakeWrite, c shaping.Charge) uint64 {
	if h.sc == nil {
		h.sc = NewScope()
		h.b.Attach(h.sc)
		h.b.Install(&budget, &l)
	}
	prior := writes
	if n := len(writes); n > 0 && writes[n-1].At.IsZero() {
		prior = writes[:n-1]
	}
	if len(prior) > len(h.held) || !h.b.reserveHandshake(h.sc, prior, h.held[:len(prior)], h.reserved) {
		return 0
	}
	h.reserved = max(h.reserved, len(prior))
	charge := h.b.Charge(shaping.ClassHandshake, c)
	room := h.b.Room(h.sc, charge)
	if room != 0 && len(prior) < len(writes) {
		name := budget.Resolved().Defaults[shaping.ClassHandshake]
		if c != 0 {
			name = h.b.names.Charges()[c-1]
		}
		chains := charge.policyChains()
		binding := &shaping.HandshakeCharge{Name: name, Chains: make([][]shaping.AccountIdentity, len(chains))}
		for i, ch := range chains {
			ids := make([]shaping.AccountIdentity, len(ch.accounts))
			for j, r := range ch.accounts {
				ids[j] = h.b.defs[policyTable][r.idx].identity()
			}
			binding.Chains[i] = ids
		}
		writes[len(prior)].Binding = binding
	}
	return room
}
