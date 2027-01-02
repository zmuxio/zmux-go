package core

import "unsafe"

// The original owns its descriptor until final settlement, even for an
// empty packet. Shared submissions retain the same storage and charge.
const (
	originalCost = int64(unsafe.Sizeof(outDgram{}) + unsafe.Sizeof(Buf{}))
	capsuleCost  = int64(unsafe.Sizeof(capsuleEntry{}) + unsafe.Sizeof(CapsuleWait{}) + unsafe.Sizeof(Buf{}))
	// sendEntryCost is the fixed charge of every entry against the send
	// bounds, the largest of the descriptors that can hold one.
	sendEntryCost = int(max(originalCost, capsuleCost, int64(unsafe.Sizeof(datagramCopy{}))))
)

// impossible reports a need that no independent release can meet under the
// current limit. The allowance's own workspace is already paid, so what
// fits in it stays possible even with the budget over its limit. The
// caller holds the ledger lock.
func (a *budgetAllowance) impossible(need, fixed uint64) bool {
	if a.kind == beyondCredit {
		return false // the peer's credit moves the request to the workspace
	}
	limit := a.b.Limit()
	return limit != UnlimitedBudget && need > max(uint64(a.floor), limit-min(fixed, limit))
}

// Only the operation's own workspace can serve its request. Closing the
// same session is not an independent source of progress.
func (s *Session) fixedBeside(a *budgetAllowance) uint64 {
	if s.cfg.receiveHold == 0 {
		return 0
	}
	fixed := s.cfg.receiveHold - uint64(a.floor)
	fixed += (s.rem[0].slots + s.rem[1].slots) * s.cfg.slotCost()
	if b := s.cfg.Budget; b != nil {
		b.mu.Lock()
		fixed += uint64(s.readers.bootstrap)
		b.unlock()
	}
	return fixed
}

func (r *DatagramRequest) fundingSignal() *Signal {
	if r.Wait != nil || r.Stream == nil {
		return r.Wait
	}
	return r.Stream.wsig
}

// BeginFunding and EndFunding bracket one attempt under the session lock.
func (r *DatagramRequest) BeginFunding() {
	if r.Funding != nil {
		r.prior, *r.Funding = *r.Funding, nil
		if sig := r.fundingSignal(); sig != nil {
			sig.Funding = nil
		}
		r.prior.Claim()
	}
}
func (r *DatagramRequest) EndFunding() {
	if r.Funding == nil {
		return
	}
	if sig := r.fundingSignal(); sig != nil {
		sig.Funding = *r.Funding
	}
	if r.prior != nil && *r.Funding != r.prior {
		r.prior.Recycle()
	}
	r.prior = nil
}

// sendFits reports whether entries datagrams of payload bytes in all fit
// the session bounds and those of st. A lone datagram may exceed the byte
// bounds of a side that holds nothing. Waiting copies give way to
// originals and take no room here.
func (s *Session) sendFits(st *Stream, entries, payload int) bool {
	d, need := s.dg, payload+entries*sendEntryCost
	slots, room := s.datagramSendSlots(), s.datagramSendRoom()+d.copyBytes+d.copyCount*sendEntryCost
	if s.cfg.DgramSendQ > 0 {
		slots += d.copyCount
	}
	if entries > slots || entries > s.streamSendSlots(st) {
		return false
	}
	return (need <= room || entries == 1 && d.sendEntries() == d.copyCount) &&
		(need <= s.streamSendRoom(st) || entries == 1 && s.streamSendEntries(st) == 0)
}

// A waiting original cannot buy room by evicting a queued original.
func (s *Session) datagramRoom(st *Stream, n int) bool {
	return s.dg == nil || s.sendFits(st, 1, n)
}
