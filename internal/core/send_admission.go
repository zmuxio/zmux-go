package core

import "math"

// WriteWait carries a failed attempt's dependency across local signal
// registration. A zero price waits only for a change of logical room.
type WriteWait struct {
	need, minimum, fixed uint64
	progress             bool
}

// short distinguishes a temporary allocation peak from the minimum
// after independent progress, e.g. draining a full segment table.
func (s *Session) short(a *budgetAllowance, w *WriteWait, need, minimum uint64) error {
	fixed := s.fixedBeside(a)
	if impossible(minimum, fixed, a.b.Limit()) {
		return ErrMemoryBudget
	}
	if w != nil {
		w.need, w.minimum, w.fixed = need, minimum, fixed
	}
	return nil
}

// prefix chooses the longest allowed representation. A root can take
// the entire logical prefix. A foreign move requires the entire view.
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
	peak, base := uint64(math.MaxUint64), uint64(math.MaxUint64)
	if input.rb != nil || input.blk != nil && input.shared(q.budget) {
		var ok bool
		ok, peak, base = q.reserveIndex(input.rb, int(room) == maximum, commit)
		if ok {
			return int(room), true, nil
		}
	}
	n := q.copyPrefix(int(room), minimum, commit)
	if n > 0 {
		return n, false, nil
	}
	cost, floor := q.copyCost(minimum)
	return 0, false, s.short(s.sendMemory, w, min(peak, cost), min(base, floor))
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
