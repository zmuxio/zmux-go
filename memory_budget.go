package zmux

import (
	"net"
	"sync"

	"github.com/zmuxio/zmux-go/internal/core"
)

// MemoryBudget bounds commitments across listeners and outgoing sessions.
// Share a pointer. Its zero value selects a private 1 GiB budget.
type MemoryBudget struct {
	once sync.Once
	b    *core.Budget
}

// NewMemoryBudget creates a budget in bytes. A negative limit is unlimited.
func NewMemoryBudget(limit int64) *MemoryBudget {
	return &MemoryBudget{b: core.NewBudget(memoryLimit(limit))}
}

func memoryLimit(n int64) uint64 {
	if n < 0 {
		return core.UnlimitedBudget
	}
	return uint64(n)
}
func (m *MemoryBudget) ledger() *core.Budget {
	m.once.Do(func() {
		if m.b == nil {
			m.b = core.NewBudget(core.DefaultMemoryBudget)
		}
	})
	return m.b
}

// Limit returns the current limit or -1 for unlimited.
func (m *MemoryBudget) Limit() int64 { return int64(m.ledger().Limit()) }

// Used returns committed bytes, including reservations and outstanding loans.
// It exceeds Limit after the limit was set below it.
func (m *MemoryBudget) Used() int64 { return int64(m.ledger().Used()) }

// Pressure reports whether sessions sharing this budget are under pressure.
func (m *MemoryBudget) Pressure() bool { return m.ledger().Pressure() }

// SetLimit changes the limit atomically. A negative limit removes the
// bound. The limit can be below Used: nothing is taken back, sessions keep
// working on the memory they hold, and nothing more is granted until
// releases bring Used below the limit. Pressure is on meanwhile, which
// closes suspended sessions. Work that cannot fit under the new
// limit fails with ErrMemoryBudget.
func (m *MemoryBudget) SetLimit(n int64) { m.ledger().SetLimit(memoryLimit(n)) }

// PressureEvent captures the budget state at one transition.
// A sequence gap means intervening notifications were coalesced.
type PressureEvent struct {
	Sequence    uint64
	Used, Limit int64
	Pressure    bool
}

// OnPressure replaces the host hook. Pass nil to cancel pending delivery.
func (m *MemoryBudget) OnPressure(fn func(PressureEvent)) {
	if fn == nil {
		m.ledger().OnPressure(nil)
		return
	}
	m.ledger().OnPressure(func(ev core.PressureEvent) { fn(PressureEvent(ev)) })
}

// SubscribePressure registers an independent observer and returns its
// cancellation function. A running call can finish after cancellation.
// Registration can fail with ErrMemoryBudget before installing the observer.
func (l *Listener) SubscribePressure(fn func(PressureEvent)) (func(), error) {
	if fn == nil {
		return nil, configError("SubscribePressure needs a function")
	}
	if !l.ok() {
		return nil, net.ErrClosed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, net.ErrClosed
	}
	cancel, err := l.budget.SubscribePressure(func(ev core.PressureEvent) { fn(PressureEvent(ev)) })
	if err != nil {
		return nil, err
	}
	if l.pressureSubscriptions == nil {
		l.pressureSubscriptions = make(map[*func()]struct{})
	}
	l.pressureSubscriptions[&cancel] = struct{}{}
	return func() {
		l.mu.Lock()
		delete(l.pressureSubscriptions, &cancel)
		cancel()
		l.mu.Unlock()
	}, nil
}

// SessionMemory reports a session's physical commitments and logical queues.
type SessionMemory core.SessionMemory

// MemorySnapshot reports one generation of the shared ledger. Limit is
// -1 for unlimited. Overflow indicates a saturated byte count.
type MemorySnapshot struct {
	SessionMemory
	Limit                                  int64
	Pressure                               bool
	Sequence, PressureCoalesced, IdleCache uint64
	// Unmet registrations exclude outstanding offers. Only offers
	// contribute to committed memory. Protection limits new spending.
	WaitingConsumers, WaitingObservers, OfferedBytes, ProtectedBytes uint64
}

// Snapshot returns detached totals without traversing sessions.
func (m *MemoryBudget) Snapshot() MemorySnapshot {
	v := m.ledger().Snapshot()
	return MemorySnapshot{SessionMemory(v.SessionMemory), v.Limit, v.Pressure, v.Sequence, v.PressureCoalesced, v.IdleCache, v.WaitingConsumers, v.WaitingObservers, v.OfferedBytes, v.ProtectedBytes}
}
