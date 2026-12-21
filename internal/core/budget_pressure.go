package core

import "unsafe"

func (b *Budget) SetGrowthLimit(n int64) {
	b.mu.Lock()
	if b.receiveGrowthLimit != n {
		b.receiveGrowthLimit = n
		b.observers.refresh()
		b.signalRelease()
	}
	b.unlock()
}

// Keep the sequence on every ledger, even when nobody observes edges.
// The host hook and subscribers share one lazily created dispatch state.
type pressureNotifications struct {
	changed, wake chan struct{}
	hook          pressureSink
	subs          map[*pressureSink]struct{}
	coalesced     uint64
}

func (b *Budget) notificationsLocked() *pressureNotifications {
	if b.notifications == nil {
		b.notifications = new(pressureNotifications)
	}
	return b.notifications
}

func (p *pressureNotifications) coalescedCount() uint64 {
	if p == nil {
		return 0
	}
	return p.coalesced
}

// Changed returns the broadcast generation for pressure transitions.
func (b *Budget) Changed() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.notificationsLocked()
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}

// PressureEvent is a detached snapshot of a host pressure transition.
type PressureEvent struct {
	Sequence    uint64
	Used, Limit int64
	Pressure    bool
}

type pressureSink struct {
	fn               func(PressureEvent)
	next             PressureEvent
	running, pending bool
}

func (b *Budget) OnPressure(fn func(PressureEvent)) {
	b.mu.Lock()
	// A replacement shares the running slot. A previous invocation may
	// finish, but cannot overlap the first delivery to its successor.
	if fn != nil || b.notifications != nil {
		p := b.notificationsLocked()
		p.hook.fn, p.hook.pending = fn, false
	}
	b.mu.Unlock()
}

// One registered sink, one detached running snapshot, and registration
// links in the listener and budget. The host hook is intrinsic to Budget.
const subscriptionCost = uint64(unsafe.Sizeof(pressureSink{}) + unsafe.Sizeof(PressureEvent{}) + 8*unsafe.Sizeof(uintptr(0)))

func (b *Budget) SubscribePressure(fn func(PressureEvent)) (func(), error) {
	b.mu.Lock()
	defer b.unlock()
	if b.room() < subscriptionCost {
		return nil, ErrMemoryBudget
	}
	b.reserves.subscriptions += subscriptionCost
	b.chargeLocked(subscriptionCost)
	s := &pressureSink{fn: fn}
	p := b.notificationsLocked()
	if p.subs == nil {
		p.subs = make(map[*pressureSink]struct{})
	}
	p.subs[s] = struct{}{}
	return func() {
		b.mu.Lock()
		defer b.unlock()
		if _, ok := p.subs[s]; !ok {
			return
		}
		delete(p.subs, s)
		if len(p.subs) == 0 {
			p.subs = nil
		}
		s.fn, s.pending = nil, false
		if !s.running {
			b.refundSubscription()
		}
	}, nil
}
func (b *Budget) refundSubscription() {
	b.reserves.subscriptions -= subscriptionCost
	b.releaseLocked(subscriptionCost)
}

// unlock is the publication boundary. Never take allocator locks or wake
// a waiter under the budget lock.
func (b *Budget) unlock() {
	var pressure chan struct{}
	if p := b.notifications; p != nil {
		pressure, p.wake = p.wake, nil
	}
	purge, dispatch := b.purge, b.dispatch
	b.dispatch = nil
	b.purge = false
	b.mu.Unlock()
	if purge {
		trimReceive(true)
	}
	if dispatch != nil {
		for w := dispatch; w != nil; w = w.nextWake {
			if w.send == nil {
				close(w.done)
			} else {
				w.done <- struct{}{}
			}
		}
		b.mu.Lock()
		for w := dispatch; w != nil; {
			next := w.nextWake
			w.nextWake, w.delivering = nil, false
			if w.recyclable {
				b.saveTicket(w)
			}
			w = next
		}
		b.mu.Unlock()
	}
	if pressure != nil {
		close(pressure)
	}
}

func (b *Budget) Exhausted() bool {
	limit := b.Limit()
	return limit != UnlimitedBudget && b.used.Load() >= limit
}

func (b *Budget) updatePressure() {
	u, limit, over := b.used.Load(), b.Limit(), b.over.Load()
	short := b.Exhausted()
	if short {
		b.startRelief()
	}
	if short == over || over && limit != UnlimitedBudget && u >= limit-limit/4 {
		return
	}
	b.over.Store(short)
	b.observers.refresh()
	b.purge = short
	seq := b.sequence.Add(1)
	p := b.notifications
	if p == nil {
		return
	}
	if p.changed != nil {
		p.wake = p.changed
		p.changed = nil
	}
	ev := PressureEvent{seq, int64(u), int64(limit), short}
	if p.hook.fn != nil {
		b.queuePressure(&p.hook, ev)
	}
	for sub := range p.subs {
		b.queuePressure(sub, ev)
	}
}

func (b *Budget) queuePressure(s *pressureSink, ev PressureEvent) {
	if s.pending {
		b.notifications.coalesced++
	}
	s.next, s.pending = ev, true
	if !s.running {
		s.running = true
		go b.deliverPressure(s)
	}
}
func (b *Budget) deliverPressure(s *pressureSink) {
	for {
		// A release can be nested inside a drive. Detach each event
		// at the same publication boundary as a host snapshot.
		b.cut.Lock()
		b.mu.Lock()
		if !s.pending {
			s.running = false
			if s != &b.notifications.hook && s.fn == nil {
				b.refundSubscription()
			}
			b.unlock()
			b.cut.Unlock()
			return
		}
		fn, ev := s.fn, s.next
		s.pending = false
		b.mu.Unlock()
		b.cut.Unlock()
		func() { defer func() { _ = recover() }(); fn(ev) }()
	}
}

// Suspension identifies one suspension generation. Both operations take
// the session lock and revalidate the ticket outside the ledger lock.
type Suspension interface {
	SuspendedBytes() (uint64, bool)
	CloseSuspended()
}

func (b *Budget) TrackSuspension(t Suspension, live bool) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !live {
		if _, ok := b.suspended[t]; ok {
			delete(b.suspended, t)
			b.generation++
		}
		return
	}
	if b.suspended == nil {
		b.suspended = make(map[Suspension]struct{})
	}
	b.suspended[t] = struct{}{}
	b.generation++
	b.startRelief()
}

func (b *Budget) startRelief() {
	if b.Exhausted() && len(b.suspended) > 0 && !b.relieving {
		b.relieving = true
		go b.relieve()
	}
}

func (b *Budget) LargestSuspended() Suspension {
	b.mu.Lock()
	candidates := make([]Suspension, 0, len(b.suspended))
	for t := range b.suspended {
		candidates = append(candidates, t)
	}
	b.mu.Unlock()
	var best Suspension
	var most uint64
	for _, t := range candidates {
		if n, ok := t.SuspendedBytes(); !ok {
			b.TrackSuspension(t, false)
		} else if n > most {
			best, most = t, n
		}
	}
	return best
}

func (b *Budget) relieve() {
	for {
		b.mu.Lock()
		cut := b.generation
		b.mu.Unlock()
		t := b.LargestSuspended()
		b.mu.Lock()
		// A new candidate or changed charge invalidates the ranking.
		if b.Exhausted() && b.generation != cut {
			b.mu.Unlock()
			continue
		}
		if !b.Exhausted() || len(b.suspended) == 0 || t == nil {
			b.relieving = false
			b.mu.Unlock()
			return
		}
		_, live := b.suspended[t]
		delete(b.suspended, t)
		b.mu.Unlock()
		if live {
			t.CloseSuspended()
		}
	}
}
