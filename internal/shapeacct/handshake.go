package shapeacct

import (
	"github.com/zmuxio/zmux-go/internal/shapereceipt"
	"github.com/zmuxio/zmux-go/shaping"
)

// RecordPayment names the optional bytes of a standalone record submitted
// before classification. Hold the destination reservation until the writer
// reports its terminal prefix, which can arrive after attachment.
type RecordPayment struct {
	Charge  shaping.HandshakeCharge
	Extra   uint64
	Payment Payment
}

// TransferHandshake moves the completed messages of an Establish to the
// instances of attachment sc as one unit: each pays its optional bytes in
// full under its charge, after the messages before it. When one cannot,
// every reservation goes back, the instances of sc are discarded without a
// trace in the readings and it reports false. Otherwise each message is
// proved in the dispatch second bin gives it: its optional bytes to the
// accounts that paid them, its ordinary bytes to the history of its scope.
func (b *Book) TransferHandshake(sc *Scope, writes []shaping.HandshakeWrite, bin func(*shaping.HandshakeWrite) int64, record *RecordPayment) bool {
	var inline [len(shaping.HandshakeWrites{})]Payment
	pms := inline[:min(len(writes), len(inline))]
	if len(writes) > len(inline) {
		pms = make([]Payment, len(writes))
	}
	if !b.reserveHandshake(sc, writes, pms, 0) {
		return false
	}
	if record != nil && record.Extra != 0 && !b.reserveReceipt(&record.Payment, sc, shaping.ClassRecord, record.Charge, record.Extra) {
		for i := range pms {
			b.Settle(&pms[i])
		}
		b.Discard(sc)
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
	for i := from; i < len(writes); i++ {
		u := &writes[i]
		if u.At.IsZero() || u.Extra == 0 {
			continue
		}
		if b.reserveReceipt(&pms[i], sc, shaping.ClassHandshake, u.Charge, u.Extra) {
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

// reserveReceipt checks the entire selection before reserving. A charge
// cannot be redirected, even when another account could cover a shortfall.
func (b *Book) reserveReceipt(pm *Payment, sc *Scope, class shaping.UnitClass, charge shaping.HandshakeCharge, extra uint64) bool {
	if !b.enabled {
		return false
	}
	src := shapereceipt.Open(shapereceipt.Charge(charge))
	if src == nil {
		return false
	}
	h, ok := b.names.Charge(src.Name)
	if !ok {
		return false
	}
	c := b.Charge(class, h)
	if c == nil {
		// The class has no budget, so the named charge has no chains.
		return false
	}
	var paid [shaping.MaxAccounts]uint64
	parts := src.Accounts
	for i, ch := range c.chains {
		if ch.accounts[0].table == localTable {
			if b.chainRoom(sc, &ch) < extra {
				return false
			}
			continue
		}
		left := extra
		for _, r := range ch.accounts {
			if len(parts) == 0 {
				return false
			}
			p := parts[0]
			parts = parts[1:]
			d := &b.defs[policyTable][r.idx]
			if int(p.Chain) != i || p.Name != d.name || p.Scope != uint8(d.a.Scope) || p.Kind != uint8(d.a.Kind) || p.Paid > left {
				return false
			}
			if a := b.inst(sc, r); p.Paid != 0 && (a == nil || a.available(b) < p.Paid) {
				return false
			}
			paid[r.idx] = p.Paid
			left -= p.Paid
		}
		if left != 0 {
			return false
		}
	}
	return len(parts) == 0 && b.reserve(pm, sc, c, extra, &paid) == extra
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
	b           Book
	sc          *Scope
	defaultName string
	held        [len(shaping.HandshakeWrites{})]Payment
	reserved    int // receipts already reserved in held
}

// Allowance is what c admits after the completed messages in prior.
func (h *Handshake) Allowance(budget shaping.Budget, l shaping.Limits, prior []shaping.HandshakeWrite, c shaping.Charge) uint64 {
	if h.sc == nil {
		h.sc = NewScope()
		h.b.Attach(h.sc)
		budget = budget.Resolved()
		h.b.Install(&budget, &l)
		h.defaultName = budget.Defaults[shaping.ClassHandshake]
	}
	if len(prior) > len(h.held) || !h.b.reserveHandshake(h.sc, prior, h.held[:len(prior)], h.reserved) {
		return 0
	}
	h.reserved = max(h.reserved, len(prior))
	return h.b.Room(h.sc, h.b.Charge(shaping.ClassHandshake, c))
}

// Receipt reserves the actual padding after Allowance. Keep the payment
// for the next message and export only the policy part, never local limits.
// false: no Allowance came first, every message already carries a receipt,
// or c does not admit extra; nothing is paid then.
func (h *Handshake) Receipt(c shaping.Charge, extra uint64) (shaping.HandshakeCharge, bool) {
	if h.sc == nil || h.reserved >= len(h.held) {
		return shaping.HandshakeCharge{}, false
	}
	if extra == 0 {
		return shaping.HandshakeCharge{}, true
	}
	charge := h.b.Charge(shaping.ClassHandshake, c)
	if extra > h.b.Room(h.sc, charge) {
		return shaping.HandshakeCharge{}, false
	}
	pm := &h.held[h.reserved]
	h.b.Pay(pm, h.sc, charge, extra)
	h.reserved++
	return h.b.Receipt(h.sc, charge, pm, c, h.defaultName), true
}

// Receipt exports the original policy chains and their exact shares.
// The receiving attachment adds its own local requirements.
func (b *Book) Receipt(sc *Scope, charge *Charge, pm *Payment, c shaping.Charge, name string) shaping.HandshakeCharge {
	if c != 0 {
		name = b.names.Charges()[c-1]
	}
	data := shapereceipt.Data{Name: name}
	parts := pm.parts
	for i, ch := range charge.policyChains() {
		for _, r := range ch.accounts {
			d := &b.defs[policyTable][r.idx]
			p := shapereceipt.Account{Name: d.name, Scope: uint8(d.a.Scope), Kind: uint8(d.a.Kind), Chain: uint8(i)}
			for len(parts) > 0 && parts[0].inst == b.inst(sc, r) {
				p.Paid += parts[0].n
				parts = parts[1:]
			}
			data.Accounts = append(data.Accounts, p)
		}
	}
	return shaping.HandshakeCharge(shapereceipt.Seal(data))
}
