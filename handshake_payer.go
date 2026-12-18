package zmux

import (
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
)

// The largest allowance a session accepts for one handshake message is
// its largest handshake message, which MinMaxRecord names publicly.
const _ = uint(MinMaxRecord-join.HandshakeFloor) + uint(join.HandshakeFloor-MinMaxRecord)

// HandshakePayer pays the optional bytes (padding) of the outbound
// messages of one handshake that runs before its session exists, such as
// a secure layer's, under a shaping budget and local limits, exactly as
// seal pays its own. Its receipts go in PipeIO.HandshakeWrites; the
// session funds the same shares again from its own accounts when the
// carrier attaches, and refuses the carrier when it cannot. A receipt
// can only come from a payer: its shares are what the payer reserved. It
// is a record of payment, not a proof of the bytes actually sent.
//
// Use one zero HandshakePayer for the messages one end sends in one
// handshake, from one goroutine: for each message Allowance, then
// Receipt. At most len(shaping.HandshakeWrites) messages carry a receipt.
type HandshakePayer struct {
	h       shapeacct.Handshake
	charge  shaping.Charge
	allowed uint64
	asked   bool // an Allowance awaits its Receipt
}

// Allowance is how many optional bytes the next message, charged to c,
// may carry under budget and limits; never more than MinMaxRecord, the
// largest allowance a session accepts for one message. prior holds the
// HandshakeWrites of the messages this payer already paid and that were
// written, in order. The first call fixes budget and limits.
//
// budget must be the shaping budget of the session the carrier attaches
// to, in the direction of these messages, as far as the charge names and
// the accounts (name, scope, kind) go; usually the Budget of that
// direction in the session's configuration, as seal's ShapingBudget is.
// A receipt under other charges or accounts refuses the carrier at
// attachment. Only balances may differ: the session funds the shares
// from its own.
func (p *HandshakePayer) Allowance(budget shaping.Budget, limits shaping.Limits, prior []shaping.HandshakeWrite, c shaping.Charge) uint64 {
	p.allowed = min(p.h.Allowance(budget, limits, prior, c), join.HandshakeFloor)
	p.charge, p.asked = c, true
	return p.allowed
}

// Receipt pays extra optional bytes of the message the last Allowance was
// for and returns its receipt, the zero receipt for no bytes. Record it
// with extra in that message's HandshakeWrite. false, with nothing paid
// and the zero receipt: no Allowance for this message came first, c is
// not the charge it was asked for, extra exceeds it, or every message
// already carries a receipt. Such a message must carry no optional
// bytes.
func (p *HandshakePayer) Receipt(c shaping.Charge, extra uint64) (shaping.HandshakeCharge, bool) {
	if !p.asked || c != p.charge || extra > p.allowed {
		return shaping.HandshakeCharge{}, false
	}
	p.asked = false
	return p.h.Receipt(c, extra)
}
