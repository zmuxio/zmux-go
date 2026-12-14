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
		if u.At.IsZero() || u.Extra == 0 || b.Pay(&pms[i], sc, b.Charge(shaping.ClassHandshake, u.Charge), u.Extra) == u.Extra {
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
// message, after the completed messages in prior. budget and l are those
// of the Establish: the first message starts its accounts under them.
func (h *Handshake) Allowance(budget shaping.Budget, l shaping.Limits, prior []shaping.HandshakeWrite, c shaping.Charge) uint64 {
	if h.sc == nil {
		h.sc = NewScope()
		h.b.Attach(h.sc)
		h.b.Install(&budget, &l)
	}
	if len(prior) > len(h.held) || !h.b.reserveHandshake(h.sc, prior, h.held[:len(prior)], h.reserved) {
		return 0
	}
	h.reserved = max(h.reserved, len(prior))
	return h.b.Room(h.sc, h.b.Charge(shaping.ClassHandshake, c))
}
