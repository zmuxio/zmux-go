package core

import (
	"slices"
	"sync/atomic"
)

// WriteSignal coalesces a lane's requests for a transmit poll. The core
// sets it and the driver clears it immediately before polling, under the
// same session lock. A request made by the poll itself survives that poll.
type WriteSignal struct {
	Ready  atomic.Bool
	queued bool // queue membership only, including driver-requested shutdown
}

// PollRequest identifies a lane to check for a writer reservation.
type PollRequest struct {
	signal     *WriteSignal
	Pipe, Lane uint64
}

// Matches rejects a reservation from a replaced attachment or lane.
func (r PollRequest) Matches(w *WriteSignal) bool { return r.signal == w }

func (s *Session) requestPoll(pipe, lane uint64, w *WriteSignal) {
	if w != nil && !w.Ready.Load() {
		w.Ready.Store(true)
		s.QueueWriter(pipe, lane, w)
	}
}

// QueueWriter schedules a reservation check for a poll, a shutdown, or a
// writer becoming eligible with work already pending.
func (s *Session) QueueWriter(pipe, lane uint64, w *WriteSignal) {
	if !w.queued {
		w.queued = true
		s.pollRequests = append(s.pollRequests, PollRequest{Pipe: pipe, Lane: lane, signal: w})
	}
}

// TakePollRequests borrows the session's list until the next QueueWriter.
// The driver resolves all entries under the lock before producing more work.
func (s *Session) TakePollRequests() []PollRequest {
	requests := s.pollRequests
	for _, req := range requests {
		req.signal.queued = false
	}
	s.pollRequests = requests[:0]
	return requests
}

// Signal carries one buffered token. A lazy slot is armed under the
// session lock after testing the condition. A queued delivery covers all
// later changes until the next test, even across unlocks.
type Signal struct {
	C          chan struct{}
	next       *Signal
	Funding    *BudgetWait            // current operation, under the session lock
	Hook       atomic.Pointer[func()] // pending readability callback, delivered outside the lock
	waiters    atomic.Int32
	queued     bool
	armed      bool
	continuous bool
	turn       bool
	credit     uint64
}

// Hooked reports a pending readability callback.
func (s *Signal) Hooked() bool { return s.Hook.Load() != nil }

// NewSignal returns a subscription for the lifetime of a dedicated slot.
func NewSignal() *Signal {
	s := new(Signal)
	s.Watch()
	return s
}

// Watch subscribes a consumer that polls several conditions between
// receives (e.g. a splice relay). It does not rearm before each select.
func (s *Signal) Watch() {
	s.makeChannel()
	s.continuous = true
	s.waiters.Add(1)
}

// Arm subscribes one select under the lock. Concurrent readers pass
// their token on after rechecking the condition.
func (s *Signal) Arm() {
	s.Drain()
	s.continuous = false
	s.waiters.Add(1)
}

// Leave withdraws an Arm or Watch, including cancellation or a different
// select case winning. It does not need the session lock.
func (s *Signal) Leave() { s.waiters.Add(-1) }

// Drain discards a token for changes already observed under the lock.
func (s *Signal) Drain() {
	s.armed = true
	if s.C == nil {
		s.makeChannel()
		return
	}
	select {
	case <-s.C:
	default:
	}
}

// makeChannel initializes a channel under the session lock.
func (s *Signal) makeChannel() {
	if s.C == nil {
		s.C = make(chan struct{}, 1)
	}
}

// Fire delivers a token only while a subscriber remains. A hook may be
// the only observer and needs no channel.
func (s *Signal) Fire() {
	if s.waiters.Load() != 0 {
		s.fire()
	}
}

// FireLocked wakes a parked lane writer once per Drain.
func (s *Signal) FireLocked() {
	if s.armed {
		s.armed = false
		s.fire()
	}
}

func (s *Signal) fire() {
	select {
	case s.C <- struct{}{}:
	default:
	}
}

func (s *Session) wake(sig *Signal) {
	for ; sig != nil; sig = sig.next {
		s.wakeOne(sig)
	}
}
func (s *Session) wakeOne(sig *Signal) {
	if sig.queued || (!sig.armed && !sig.continuous || sig.waiters.Load() == 0) && sig.Hook.Load() == nil {
		return
	}
	sig.armed = false
	sig.queued = true
	s.wakes = append(s.wakes, sig)
}

// HasWakes reports whether the driver needs a signal buffer.
func (s *Session) HasWakes() bool { return len(s.wakes) != 0 }

// TakeWakes returns the queued signals and clears their queued flags. The
// caller fires them, and calls their Hooks, after unlocking.
func (s *Session) TakeWakes(dst []*Signal) []*Signal {
	for _, w := range s.wakes {
		w.queued = false
	}
	dst = append(dst, s.wakes...)
	clear(s.wakes)
	s.wakes = s.wakes[:0]
	return dst
}

// WakeSignal schedules a driver deadline wake with the other notifications
// of this turn, including the readability hook after unlocking.
func (s *Session) WakeSignal(sig *Signal) { s.wake(sig) }

// WatchTurn subscribes to termination and deadlines. Only the FIFO
// owner can pass this operation its turn.
func (st *Stream) WatchTurn() *Signal {
	sig := st.WatchWrite()
	sig.turn = true
	return sig
}

// WatchWrite gives a concurrent observer its own slot for state and
// deadline changes. It cannot drain the active writer's signal.
func (st *Stream) WatchWrite() *Signal {
	sig := NewSignal()
	sig.next, st.wsig.next = st.wsig.next, sig
	return sig
}

func (st *Stream) observed() bool {
	return st.wsig != nil && st.wsig.next != nil
}

func (s *Session) UnwatchWrite(st *Stream, sig *Signal) {
	sig.Leave()
	for link := &st.wsig.next; *link != nil; link = &(*link).next {
		if *link == sig {
			*link, sig.next = sig.next, nil
			break
		}
	}
	if !st.observed() && !st.snd.wwait && s.streamQueues != nil {
		if i := slices.Index(s.roomWatch, st); i >= 0 {
			s.roomWatch = slices.Delete(s.roomWatch, i, i+1)
		}
	}
}
