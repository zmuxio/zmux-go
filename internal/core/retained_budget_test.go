package core

import "testing"

// Every pipe may fill its own flight, so the allowances add up. The session
// budget still bounds what all of them retain together.
func TestBudgetBoundsRetainedAcrossPipes(t *testing.T) {
	const budget = 8 << 20
	cfg := cwMPConfigs()
	cfg[0].Budget = NewBudget(budget)
	if err := cfg[0].ReserveReceive(); err != nil {
		t.Fatal(err)
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 10*Millisecond)
	m.seed([2]uint64{15, 23})
	m.established()
	id := m.join()
	m.run(Second, func() bool { return false })
	s := m.end[0]
	if p := s.pipe(id); p == nil || p.out == nil {
		t.Fatal("no second pipe")
	}
	// Deep pipes that stop reporting.
	for _, p := range s.pipes {
		p.path().setRate(s.now, 5e9, true)
		m.link(0, p.id, 0).silent = true
	}
	st := laneStream(t, s, 64<<10)
	s.conn.sendMax, st.snd.maxData = 1<<40, 1<<40 // the peer's credit is not what stops it
	buf := make([]byte, 64<<10)
	var retained, used uint64
	for range 400 {
		if _, err := s.Write(st, buf, false); err != nil {
			t.Fatal(err)
		}
		m.step()
		retained = max(retained, s.mp.retained)
		used = max(used, s.cfg.Budget.Used())
	}
	var allowed uint64
	for _, p := range s.pipes {
		allowed += s.flightLimit(p)
	}
	t.Logf("pipes %d target %d allowances %d retained %d used %d of %d", len(s.pipes), s.retransmitTarget(), allowed, retained, used, budget)
	if allowed <= budget || retained == 0 || used > budget || retained > used {
		t.Fatal("the budget does not bound the retained bytes")
	}
}
