package core

import "math"

// WriteWait carries a failed attempt's dependency across local signal
// registration. A zero price waits only for a change of logical room.
type WriteWait struct {
	need, minimum, fixed uint64
	from                 *budgetAllowance // pays for need
	progress             bool
}

// creditRoom is how much more st can queue within the peer's stream
// credit. Only these bytes may use the workspace. A stream without
// identifier has no credit yet, and bytes behind a queued capsule no offset.
func (st *Stream) creditRoom() uint64 {
	sp := &st.snd
	switch pq := st.optional().pkt; {
	case sp.q.budget == nil || sp.q.budget.beyond == nil:
		return math.MaxUint64
	case pq != nil && (len(pq.q) != 0 || pq.suffix != nil):
		return 0
	}
	return sp.maxData - min(sp.maxData, sp.q.end)
}

// adopts reports a root without a charge in this ledger. Its owner may
// keep it for any time, so the workspace never pays for it.
func (q *sendQ) adopts(root *Buf) bool {
	return root != nil && q.budget != nil && q.budget.beyond != nil &&
		(root.memory.Load() == nil || !sameDomain(root.memory.Load(), q.budget))
}

// retains reports whether the queue may reference input without a copy.
// A full budget lends no backing to bytes beyond the credit.
func (q *sendQ) retains(input pin) bool {
	if q.beyond && !q.adopts(input.rb) && q.budget.b.over.Load() {
		return false
	}
	return input.rb != nil || input.blk != nil && input.shared(q.budget)
}

// short distinguishes a temporary allocation peak from the minimum
// after independent progress, e.g. draining a full segment table.
func (s *Session) short(a *budgetAllowance, w *WriteWait, need, minimum uint64) error {
	own := a
	if a.kind == beyondCredit {
		own = s.sendMemory
	}
	fixed := s.fixedBeside(own)
	a.b.mu.Lock()
	impossible := own.impossible(minimum, fixed)
	a.b.unlock()
	if impossible {
		return ErrMemoryBudget
	}
	if w != nil {
		w.from, w.need, w.minimum, w.fixed = a, need, minimum, fixed
	}
	return nil
}

// prefix chooses the longest allowed representation. A root can take
// the entire logical prefix. A foreign move requires the entire view.
// Shared room pays for a prefix that exceeds the stream credit. Without
// it the prefix ends at the credit.
func (s *Session) prefix(st *Stream, maximum, minimum int, input pin, commit bool, w *WriteWait) (int, bool, error) {
	if w != nil {
		*w = WriteWait{}
	}
	if maximum == 0 {
		return 0, false, nil
	}
	room := min(uint64(maximum), s.queueRoom(st))
	if room < uint64(minimum) {
		if w != nil {
			w.minimum = uint64(minimum)
		}
		if uint64(minimum) > min(s.SendBuffer(st), max(uint64(smallHeld), s.cfg.SendBuffer)) {
			return 0, false, ErrMemoryBudget
		}
		return 0, false, nil
	}
	q := &st.snd.q
	credit, whole := st.creditRoom(), room == uint64(maximum)
	if adopts := q.adopts(input.rb); room > credit || adopts {
		q.beyond = true
		if q.retains(input) {
			if ok, _, _ := q.reserveIndex(input.rb, whole, commit); ok {
				return int(room), true, nil
			}
		}
		if room > credit {
			if n := q.copyPrefix(int(room), max(minimum, int(credit)+1), commit); n > 0 {
				return n, false, nil
			}
			room, whole = credit, false
		}
		if adopts {
			input = pin{}
		}
	}
	q.beyond = false
	if room >= uint64(minimum) {
		if q.retains(input) {
			if ok, _, _ := q.reserveIndex(input.rb, whole, commit); ok {
				return int(room), true, nil
			}
		}
		if n := q.copyPrefix(int(room), minimum, commit); n > 0 {
			return n, false, nil
		}
	} else if !st.idSet && (commit || w != nil) {
		// The opening frame reveals the credit.
		if _, err := s.Flush(st); err != nil || st.idSet {
			if err != nil {
				return 0, false, err
			}
			return s.prefix(st, maximum, minimum, input, commit, w)
		}
	}
	return 0, false, s.shortage(st, maximum, minimum, input, w)
}

// shortage prices the next unit after a failed or partial admission.
func (s *Session) shortage(st *Stream, maximum, minimum int, input pin, w *WriteWait) error {
	q := &st.snd.q
	q.beyond = st.creditRoom() < uint64(minimum)
	need, floor := q.copyCost(minimum)
	if q.retains(input) && (q.beyond || !q.adopts(input.rb)) {
		_, peak, base := q.reserveIndex(input.rb, uint64(maximum) <= s.queueRoom(st), false)
		need, floor = min(need, peak), min(floor, base)
	}
	return s.short(q.payer(), w, need, floor)
}

// Writable observes the ordinary copy path without changing writer state.
func (w *WriteWait) Writable(s *Session, st *Stream) (uint64, error) {
	if err := s.writeErr(st); err != nil {
		return 0, err
	}
	n, _, err := s.prefix(st, math.MaxInt, 1, pin{}, false, w)
	return uint64(n), err
}

// Write admits the actual remaining view, optionally recording handoffs.
func (w *WriteWait) Write(s *Session, st *Stream, p []byte, buf *Buf, report func(sent, unsent int)) (int, error) {
	return s.write(st, p, buf, false, report, w)
}

// fundWhole charges the complete operation or registers its actual cost.
// A local wake can change the representation before an offer arrives.
func (s *Session) fundWhole(a *budgetAllowance, need, meta int64, capsule bool, slot **BudgetWait, prior *BudgetWait) bool {
	if a.adjustBacking(need, capsule, meta) {
		return true
	}
	var wait WriteWait
	if slot != nil && s.short(a, &wait, uint64(need), uint64(need)) == nil {
		if prior != nil && prior.send == a && prior.reprice(&wait) {
			*slot = prior
		} else {
			*slot = a.register(wait.need, wait.minimum, wait.fixed, false)
		}
	}
	return false
}
