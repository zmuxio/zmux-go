package core

import "unsafe"

// The original owns its descriptor until final settlement, even for an
// empty packet. Shared submissions retain the same storage and charge.
const (
	originalCost = int64(unsafe.Sizeof(outDgram{}) + unsafe.Sizeof(Buf{}))
	capsuleCost  = int64(unsafe.Sizeof(capsuleEntry{}) + unsafe.Sizeof(CapsuleWait{}) + unsafe.Sizeof(Buf{}))
)

func impossible(need, fixed, limit uint64) bool {
	return limit != UnlimitedBudget && need > limit-min(fixed, limit)
}

// Only the operation's own workspace can serve its request. Closing the
// same session is not an independent source of progress.
func (s *Session) fixedBeside(a *budgetAllowance) uint64 {
	if s.cfg.receiveHold == 0 {
		return 0
	}
	fixed := s.cfg.receiveHold
	if a == s.sendMemory {
		fixed -= sendWorkingSpace
	}
	fixed += (s.rem[0].slots + s.rem[1].slots) * s.cfg.slotCost()
	if f := s.flightMemory; f != nil {
		f.mu.Lock()
		fixed += uint64(max(0, s.externalReaders))
		f.mu.Unlock()
	}
	return fixed
}

func (s *Session) packetBacking(r DatagramRequest, a *budgetAllowance, n int, capsule bool) *Buf {
	meta := originalCost
	if capsule {
		meta = capsuleCost
	}
	need := int64(n) + meta
	if !s.fundPacket(r, a, need, capsule, meta) {
		return nil
	}
	b := reservedBacking(a, n)
	b.capsule, b.descriptor = capsule, uint16(meta)
	return b
}

func (s *Session) fundPacket(r DatagramRequest, a *budgetAllowance, need int64, capsule bool, meta int64) bool {
	if a.adjustBacking(need, capsule, meta) {
		return true
	}
	if r.Funding != nil {
		fixed := s.fixedBeside(a)
		if !impossible(uint64(need), fixed, a.b.Limit()) {
			*r.Funding = a.subscribe(uint64(need), fixed)
			return false
		}
	}
	s.packetStats().PacketResourceRefusals++
	return false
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
