package zmux

import "testing"

func TestListenerBudgetRegistration(t *testing.T) {
	b := NewMemoryBudget(1 << 30)
	l := mustNewListener(&ListenerConfig{MemoryBudget: b, Config: mpConfig()})
	changed := l.budget.Changed()
	b.SetLimit(768 << 10)
	if b.Pressure() {
		t.Fatal("registration changed pressure")
	}
	if err := l.Close(); err != nil || b.Pressure() {
		t.Fatal("close changed pressure", err)
	}
	select {
	case <-changed:
		t.Fatal("spurious pressure transition")
	default:
	}
}
