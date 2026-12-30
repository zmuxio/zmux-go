package core

// Stream scheduling: strict priority by urgency, deficit round robin with a
// 16 KiB quantum within a level.

const quantum = 16384

type schedLink struct {
	prev, next *Stream
	turn       uint64 // its place: a level is in the order of its turns
	in         bool
	connWait   bool
	level      uint8
	deficit    int32
}

type scheduler struct {
	head     *[8]*Stream
	connWait *Stream
	turns    uint64
	mask     uint8
}

// sendable reports whether the stream has anything for the data scheduler:
// unsent bytes, a FIN, or an owed opening frame.
func (st *Stream) sendable() bool {
	if !st.hasS || st.cancelled || st.discarded {
		return false
	}
	sp := &st.snd
	if sp.state == sendDataRecvd || sp.state == sendResetRecvd || sp.state == sendResetSent {
		return false
	}
	if st.unsent() > 0 {
		return true
	}
	if m := sp.mps; m != nil && (m.resend.len() > 0 || m.finResend) {
		return true
	}
	if sp.finWr && !sp.finSent && !sp.reset {
		return true
	}
	return (st.pinned || st.openWant) && !st.opened || (!st.idSet && (sp.finWr || sp.q.end > sp.q.base))
}

// ensure gives a stream with something to send a new turn behind its level.
func (sc *scheduler) ensure(st *Stream) {
	if st.sch.in || st.sch.connWait || !st.sendable() {
		return
	}
	sc.newTurn(st)
	sc.link(st, nil)
}

func (sc *scheduler) newTurn(st *Stream) {
	sc.turns++
	st.sch.turn, st.sch.deficit = sc.turns, 0
}

// link puts st in its level at its turn. after, when set, is a stream just
// linked, from which the search goes on.
func (sc *scheduler) link(st, after *Stream) {
	l := st.urgency
	st.sch.level = l
	st.sch.in = true
	if sc.head == nil {
		sc.head = new([8]*Stream)
	}
	h := sc.head[l]
	if h == nil {
		sc.mask |= 1 << l
	}
	if h == nil || h.sch.prev.sch.turn < st.sch.turn {
		linkSched(&sc.head[l], st)
		return
	}
	at := h
	if after != nil && after.sch.level == l && after.sch.turn < st.sch.turn {
		at = after.sch.next
	}
	for at.sch.turn < st.sch.turn { // the last turn of the level is later
		at = at.sch.next
	}
	next := at
	linkSched(&next, st) // ahead of at
	if at == h {
		sc.head[l] = st
	}
}

func linkSched(head **Stream, st *Stream) {
	h := *head
	if h == nil {
		st.sch.prev, st.sch.next = st, st
		*head = st
		return
	}
	tail := h.sch.prev
	st.sch.prev, st.sch.next = tail, h
	tail.sch.next = st
	h.sch.prev = st
}

func (sc *scheduler) remove(st *Stream) {
	if st.sch.connWait {
		st.sch.connWait = false
		unlinkSched(&sc.connWait, st)
		return
	}
	if !st.sch.in {
		return
	}
	l := st.sch.level
	st.sch.in = false
	unlinkSched(&sc.head[l], st)
	if sc.head[l] == nil {
		sc.mask &^= 1 << l
	}
}

func unlinkSched(head **Stream, st *Stream) {
	if st.sch.next == st {
		*head = nil
	} else {
		st.sch.prev.sch.next = st.sch.next
		st.sch.next.sch.prev = st.sch.prev
		if *head == st {
			*head = st.sch.next
		}
	}
	st.sch.prev, st.sch.next = nil, nil
}

// waitConnectionCredit takes st out of its level while the session has no
// credit. It keeps its turn and what it used of its quantum: small refills
// would otherwise all go to the stream that took the last one.
func (sc *scheduler) waitConnectionCredit(st *Stream) {
	if !st.sch.connWait {
		if st.sch.in {
			sc.remove(st)
		} else {
			sc.newTurn(st)
		}
		st.sch.connWait = true
		linkSched(&sc.connWait, st)
	}
}

func (sc *scheduler) releaseConnectionCredit() {
	var after *Stream
	for st := sc.connWait; st != nil; st = sc.connWait {
		if sc.resume(st, after) {
			after = st
		}
	}
}

// resume returns a stream that waited for session credit to its turn.
func (sc *scheduler) resume(st, after *Stream) bool {
	sc.remove(st)
	if !st.sendable() {
		return false
	}
	sc.link(st, after)
	return true
}

func (sc *scheduler) reinstate(st *Stream) {
	if st.sch.connWait {
		sc.resume(st, nil)
	} else {
		sc.ensure(st)
	}
}

func (sc *scheduler) reprio(st *Stream) {
	if st.sch.in && st.sch.level != st.urgency {
		sc.remove(st)
		sc.ensure(st)
	}
}

// rotate ends st's turn: it goes behind its level, also when streams ahead
// of it were passed over.
func (sc *scheduler) rotate(st *Stream) {
	if !st.sch.in {
		return
	}
	sc.newTurn(st)
	head := &sc.head[st.sch.level]
	if *head == st {
		*head = st.sch.next
	} else {
		unlinkSched(head, st)
		linkSched(head, st)
	}
}

// iterator over ready streams in priority order, each visited once.
type schedIter struct {
	sc    *scheduler
	cur   *Stream // next to return, captured before current can be unlinked
	last  *Stream
	level int
}

func (sc *scheduler) iter() schedIter { return schedIter{sc: sc, level: -1} }

func (it *schedIter) next() *Stream {
	if it.cur == nil {
		it.level++
		for it.level < 8 && it.sc.mask&(1<<it.level) == 0 {
			it.level++
		}
		if it.level >= 8 {
			return nil
		}
		it.cur = it.sc.head[it.level]
		it.last = it.cur.sch.prev
	}
	st := it.cur
	it.cur = st.sch.next
	if st == it.last {
		it.cur = nil
	}
	return st
}
