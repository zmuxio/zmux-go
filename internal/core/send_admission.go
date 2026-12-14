package core

type grantState uint8

const (
	grantEnded grantState = iota
	grantReady
	grantPrefix
	grantShort
	grantImpossible
)

// sendOffer describes the same minimum for a query, an attempt and
// the subscription after it. Bytes of a view are never its root price.
type sendOffer struct {
	state      grantState
	room, need uint64
	root       *Buf
	err        error
}

func (s *Session) offerWrite(st *Stream, want uint64, buf *Buf, whole bool) sendOffer {
	if err := s.writeErr(st); err != nil {
		return sendOffer{state: grantEnded, err: err}
	}
	if want == 0 {
		return sendOffer{state: grantReady}
	}
	room := s.queueRoom(st)
	if whole && want > min(s.SendBuffer(st), max(uint64(smallHeld), s.cfg.SendBuffer)) {
		return sendOffer{state: grantImpossible, err: ErrMemoryBudget}
	}
	if room == 0 || whole && want > room {
		return sendOffer{state: grantShort}
	}
	room = min(room, want)
	a := s.sendMemory
	plan := a.blockPlan()
	index := st.snd.q.indexGrowth(1)
	need := uint64(plan.charge) + index
	var root *Buf
	if buf != nil {
		src := buf.memory.Load()
		if sameDomain(src, a) || room == want && buf.movable(src, a) {
			cost := index
			if src == nil || !sameDomain(src, a) {
				cost += uint64(cap(buf.B))
			}
			if a == nil || cost <= a.room() {
				root = buf
			} else {
				need = min(need, cost)
			}
		}
	}
	if root == nil {
		room = s.copyRoom(st, room)
		if whole && room < want {
			tail := uint64(st.snd.q.tailRoom())
			blocks := 1 + (want-tail-1)/uint64(plan.width)
			need = blocks*uint64(plan.charge) + st.snd.q.indexGrowth(blocks)
			room = 0
		}
	}
	if room == 0 {
		if a != nil && impossible(need, s.fixedBeside(a), a.b.Limit()) {
			return sendOffer{state: grantImpossible, err: ErrMemoryBudget}
		}
		return sendOffer{state: grantShort, need: need}
	}
	state := grantReady
	if room < want {
		state = grantPrefix
	}
	// Also quote a ready offer. A refund can race with registration.
	if root != nil {
		if root.memory.Load() != nil && sameDomain(root.memory.Load(), a) {
			need = index
		} else {
			need = uint64(cap(root.B)) + index
		}
	} else if st.snd.q.tailRoom() != 0 {
		need = 0
	}
	return sendOffer{state: state, room: room, need: need, root: root}
}
