package core

import (
	"fmt"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
)

// crossPair has one slot for each joiner and no headroom. The peer joined
// the returned pipe, so it takes no slot of end 0.
func crossPair(t *testing.T) (*cwSim, uint64) {
	t.Helper()
	cfg := cwMPConfigs()
	cfg[0].Local.Locator = []byte("locator0")
	for i := range cfg {
		cfg[i].SessionPolicy.Limits.SteadyAttachments = 1
		cfg[i].SessionPolicy.Limits.JoinHeadroom = 0
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
	m.seed([2]uint64{3, 4})
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.established()
	m.end[0], m.end[1] = m.end[1], m.end[0]
	peer := m.join()
	m.end[0], m.end[1] = m.end[1], m.end[0]
	m.run(100*Millisecond, func() bool { return false })
	return m, peer
}

// waitTarget lets a join wait at the cap and asks again only when woken.
func waitTarget(t *testing.T, m *cwSim, d Duration, tick func()) (Time, bool) {
	t.Helper()
	s := m.end[0]
	id, _, err := s.AddPipe(JoinOptions{Dir: 2, Mode: join.Sealed, In: m.info, Out: m.info})
	if err != nil {
		t.Fatal(err)
	}
	defer s.FailJoin(id, errCWDead)
	watch := s.WatchCapacity()
	for end := m.now.Add(d); m.now < end; {
		sig := NewSignal()
		_, ready, err := s.JoinPrepare(id, sig)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			if s.pipe(id).mp.replace != 1 {
				t.Fatalf("named %d", s.pipe(id).mp.replace)
			}
			select {
			case <-watch:
			default:
				t.Error("controller not woken")
			}
			sig.Leave()
			return m.now, true
		}
		m.run(end.Sub(m.now), func() bool { tick(); return sig.queued })
		s.CancelJoinWait(sig)
		sig.Leave()
	}
	return m.now, false
}

func TestReplaceReceivingPipe(t *testing.T) {
	for _, downlink := range []string{"once", "steady"} {
		for _, other := range []string{"none", "stalled", "healthy"} {
			t.Run(downlink+"/"+other, func(t *testing.T) {
				var m *cwSim
				var ids []uint64
				if other == "none" {
					m, ids = quietPair(t, 1, false, 0), []uint64{0}
				} else {
					var peer uint64
					m, peer = crossPair(t)
					ids = []uint64{0, peer}
				}
				a, b := m.end[0], m.end[1]
				p := a.pipe(0)
				for _, id := range ids {
					m.link(0, id, 0).silent = id == 0 || other == "stalled"
				}
				m.outageProbe(0, 0)
				m.run(50*Millisecond, func() bool { return false })
				m.outageProbe(1, 0)
				m.run(20*Millisecond, func() bool { return false })
				if p.mp.dataAt < m.now.Add(-20*Millisecond) {
					t.Fatal("no input after the stall began")
				}
				next := m.now.Add(200 * Millisecond)
				tick := func() {
					if downlink == "steady" && m.now >= next && b.pipe(0) != nil {
						next = m.now.Add(200 * Millisecond)
						m.outageProbe(1, 0)
					}
				}
				if downlink == "once" {
					for _, id := range ids {
						m.link(1, id, 0).silent = id == 0 || other == "stalled"
					}
				}
				at, ok := waitTarget(t, m, 5*Second, tick)
				if downlink == "steady" && other == "healthy" {
					if ok || p.mp.out != OutSuspect {
						t.Fatal("gave up a receiver although sending was covered")
					}
					return
				}
				want := p.mp.stallStart.Add(a.suspectFail(p))
				if downlink == "once" {
					want = p.mp.dataAt.Add(a.tSuspect(p))
				}
				if !ok || at < want || at > want.Add(2*Millisecond) {
					t.Fatalf("eligible %t %d ms into the stall, want %d ms", ok, at.Sub(p.mp.stallStart)/Millisecond, want.Sub(p.mp.stallStart)/Millisecond)
				}
				if a.pipe(0) != p || p.mp.out != OutSuspect || a.ownGoing() != 1 {
					t.Fatal("lost the old pipe to an abandoned attempt")
				}
				failures := a.pathStats().PipeFailures
				id := m.join()
				if a.pipe(0) != p || b.pipe(0) == nil {
					t.Fatal("old pipe retired without peer evidence")
				}
				m.run(200*Millisecond, func() bool { return false })
				if c, _ := a.Coverage(nil); c != DirectionBoth {
					t.Fatal("no recovery")
				}
				for i, s := range m.end {
					if s.state != StateActive || s.pipe(0) != nil || s.pipe(id) == nil || s.pathStats().Suspensions != 0 {
						t.Fatalf("end %d: %v", i, s.state)
					}
				}
				if p.mp.ackLags.longest() != 0 || a.pipe(id).mp.ackLags.longest() != 0 {
					t.Error("lost records taken for late ACKs")
				}
				if got := a.pathStats().PipeFailures - failures; got != 1 {
					t.Errorf("%d failures, want only the named pipe", got)
				}
			})
		}
	}
}

func TestReplacePrefersSilentPipe(t *testing.T) {
	m := blockedJoinPair(t, 2, false)
	a := m.end[0]
	heard, silent := a.pipes[0], a.pipes[1]
	m.link(1, silent.id, 0).silent = true
	m.outageProbe(1, heard.id)
	m.run(20*Millisecond, func() bool { return false })
	m.link(1, heard.id, 0).silent = true
	m.run(Second, func() bool { return false })
	silent.mp.lastRecord = m.now // even with the newer record
	if got, n := a.replacementSlots(true, DirectionBoth); got != silent || n != 2 {
		t.Fatalf("got %v of %d", got.id, n)
	}
}

// stallMove is a replacement that began age after the stall of the old pipe.
type stallMove struct {
	from Time
	age  Duration
}

// saturate runs a download through carriers that take every write at once
// and drain at a fixed rate, so each ACK waits behind all bytes queued
// before it. Shared carriers drain through one bottleneck. A replacement
// starts whenever nothing covers sending and a slot is available.
func saturate(t *testing.T, rate float64, every Duration, shared bool) (moves []stallMove) {
	t.Helper()
	m := quietPair(t, 1, false, 0)
	a, b := m.end[0], m.end[1]
	st, err := b.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<20)
	r := cwReader{m: m, i: 0}
	probe := m.now.Add(500 * Millisecond)
	free := map[uint64]Time{}
	var last *Pipe
	seen := map[uint64]int{}
	for end := m.now.Add(120 * Second); m.now < end; {
		if _, err := b.Write(st, data, false); err != nil {
			t.Fatal(err)
		}
		m.flush(1)
		for _, p := range b.pipes {
			link, l := p.id, m.link(1, p.id, 0)
			if shared {
				link = 0
			}
			for k := seen[p.id]; k < len(l.q); k++ {
				free[link] = max(free[link], m.now).Add(Duration(float64(len(l.q[k].data)) / rate * float64(Second)))
				l.q[k].at = free[link].Add(m.delay)
			}
			left := slices.IndexFunc(l.q, func(q cwMsg) bool { return q.at > m.now.Add(Millisecond) })
			if left < 0 {
				left = len(l.q)
			}
			seen[p.id] = len(l.q) - left // this step delivers the others
		}
		if m.now >= probe {
			probe = m.now.Add(every)
			for _, p := range a.pipes {
				p.mp.needPing, p.mp.pingSince = true, m.now
				a.armPathDeadline(p, pathProbe)
			}
		}
		m.step()
		for _, p := range slices.Clone(b.pipes) {
			l := m.link(1, p.id, 0)
			if q := a.pipe(p.id); q == nil {
				// The reset carrier drops what it had not sent.
				if n := len(l.q); shared && n > 0 {
					free[0] = m.now
				}
				l.q = nil
				if p.mp.out != OutFailed {
					b.PipeEnded(p.id, 0, false, false, errCWDead, nil, m.now)
				}
			} else if len(l.q) > 0 {
				a.receiveProgress(q) // part of the next record
			}
		}
		r.read()
		for i, s := range m.end {
			if s.state != StateActive {
				t.Fatalf("end %d: %v %v", i, s.state, s.err)
			}
		}
		if c, _ := a.Coverage(nil); c&DirectionSend == 0 && a.JoinReady() {
			old, _ := a.replacementSlots(true, DirectionBoth)
			if old != last { // else the last attempt timed out
				moves = append(moves, stallMove{old.mp.stallStart, m.now.Sub(old.mp.stallStart)})
				last = old
			}
			m.join()
		}
	}
	if float64(len(r.got)) < rate*60 {
		t.Errorf("received %d bytes", len(r.got))
	}
	return moves
}

func TestSaturatedDownlinkSettles(t *testing.T) {
	skipUnderRace(t)
	for _, rate := range []float64{20e3, 60e3, 200e3} {
		for _, every := range []Duration{100 * Millisecond, Second, 5 * Second} {
			for _, shared := range []bool{false, true} {
				t.Run(fmt.Sprintf("%.0f/%d/%t", rate, every/Millisecond, shared), func(t *testing.T) {
					moves := saturate(t, rate, every, shared)
					t.Logf("%d ms", func() (ms []Duration) {
						for _, v := range moves {
							ms = append(ms, v.age/Millisecond)
						}
						return ms
					}())
					for i, v := range moves {
						least := 2 * Second
						if i > 0 {
							// The late ACK of the last move proved a lag of at
							// least its age. It counts for twice that long.
							last := moves[i-1]
							if v.from.Sub(last.from.Add(last.age)) <= 2*last.age {
								least = max(least, 2*last.age)
							}
						}
						if v.age < least {
							t.Errorf("moved after %d ms, before the %d ms that the proven lag asks for", v.age/Millisecond, least/Millisecond)
						}
					}
				})
			}
		}
	}
}
