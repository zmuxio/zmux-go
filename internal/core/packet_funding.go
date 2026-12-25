package core

import "unsafe"

// The original owns its descriptor until final settlement, even for an
// empty packet. Shared submissions retain the same storage and charge.
const (
	originalCost = int64(unsafe.Sizeof(outDgram{}) + unsafe.Sizeof(Buf{}))
	capsuleCost  = int64(unsafe.Sizeof(capsuleEntry{}) + unsafe.Sizeof(CapsuleWait{}) + unsafe.Sizeof(Buf{}))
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

// A waiting original cannot buy room by evicting a queued original.
func (s *Session) datagramRoom(st *Stream, n int) bool {
	if s.dg == nil {
		return true
	}
	if s.datagramSendSlots() <= 0 || s.streamSendSlots(st) <= 0 {
		return false
	}
	if s.datagramSendRoom() < n && s.datagramSendSlots() != s.cfg.DgramSendQ {
		return false
	}
	return s.streamSendRoom(st) >= n || s.streamSendEntries(st) == 0
}
