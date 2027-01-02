package core

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Leave both bootstrap and joined paths idle. In particular, do not
// revalidate every path at the start of the outage.
func quietPair(t *testing.T, count int, resume bool, keep Duration) *cwSim {
	t.Helper()
	return quietPairDelay(t, count, resume, keep, 5*Millisecond)
}
func quietPairDelay(t *testing.T, count int, resume bool, keep, delay Duration) *cwSim {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		c := &cfg[i]
		c.Local.MaxIdleTimeout = 30000
		c.KeepAlive, c.ProbeInterval, c.ProbeJitter = keep, 15*Second, 0
		c.SessionPolicy.Limits.SteadyAttachments = count
		c.SessionPolicy.Limits.JoinHeadroom = 0
		if keep > 0 {
			c.ProbeInterval = 0
			c.SessionPolicy.Limits.JoinHeadroom = 1
		}
		if resume {
			c.Local.Has |= wire.HasResume
			c.Local.ResumeGrace, c.Resume = 30000, 30*Second
		}
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, delay)
	m.seed([2]uint64{1, 2})
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.established()
	if count == 2 {
		m.join()
	}
	m.run(2*Second, func() bool { return false })
	for _, s := range m.end {
		for _, p := range s.pipes {
			if p.mp.unacked {
				t.Fatal("expected idle path")
			}
		}
	}
	return m
}

func (m *cwSim) outageProbe(i int, id uint64) {
	s := m.end[i]
	p := nonNil(s.pipe(id))
	p.mp.needPing, p.mp.pingSince = true, m.now
	s.armPathDeadline(p, pathProbe)
	m.flush(i)
	if !p.mp.unacked {
		m.t.Fatal("probe not sent")
	}
}

func TestIdleAlternative(t *testing.T) {
	m := quietPair(t, 2, false, 0)
	s := m.end[1]
	p, q := s.pipes[0], s.pipes[1]
	m.link(1, p.id, 0).silent = true
	m.outageProbe(1, p.id)
	if !m.run(Second, func() bool { return p.mp.out == OutSuspect }) {
		t.Fatal("no suspicion")
	}
	if !q.mp.unacked {
		t.Error("idle alternative not probed immediately")
	}
	if c, _ := s.Coverage(nil); c&DirectionSend != 0 || s.pipeUsable(q, false) {
		t.Error("stale path still preferred or suppressing recovery")
	}
	m.run(100*Millisecond, func() bool { return false })
	if c, _ := s.Coverage(nil); c != DirectionBoth || !s.pipeUsable(q, false) {
		t.Fatal("new ACK did not restore coverage")
	}
	// Probes of the peer that still arrive show that the carrier lives.
	failed := func() bool { return p.mp.out == OutFailed || p.mp.retired }
	if !m.run(4*Second, failed) || m.now.Sub(max(p.mp.dataAt, p.mp.stallStart)) > s.suspectFail(p)+10*Millisecond {
		t.Fatal("isolated failure delayed")
	}
}

func TestKernelBackoff(t *testing.T) {
	for _, tc := range []struct{ rtt, fast, slow Duration }{
		{10, 2040, 5100}, {200, 2040, 5100},
		{200, 1000, 1000}, {200, 2000, 2000}, {200, 4000, 4000}, {200, 6000, 6000},
	} {
		for first := range 2 {
			if first == 1 && tc.fast == tc.slow {
				continue
			}
			for ping := range 2 {
				name := fmt.Sprintf("rtt=%d/outage=%d-%d/fast=%d/ping=%d", tc.rtt, tc.fast, tc.slow, first, ping)
				t.Run(name, func(t *testing.T) {
					checkKernelBackoff(t, tc.rtt*Millisecond, tc.fast*Millisecond, tc.slow*Millisecond, first, ping)
				})
			}
		}
	}
}

func (l *cwLink) retryAfterOutage(now, up Time, delay Duration, at *Time) {
	if l.silent && len(l.q) > 0 {
		if *at == 0 {
			*at = now
			for wait := 200 * Millisecond; *at < up; wait *= 2 {
				*at = at.Add(wait)
			}
		}
		if now >= *at {
			l.silent = false
			for k := range l.q {
				l.q[k].at = now.Add(delay)
			}
		}
	}
}

func checkKernelBackoff(t *testing.T, rtt, fast, slow Duration, first, ping int) {
	t.Helper()
	m := quietPairDelay(t, 2, false, 0, rtt/2)
	// Exercise a running upload with measured paths. Confirm
	// all warmup probes before the asymmetric stall begins.
	for range 8 {
		for i, end := range m.end {
			for _, p := range end.pipes {
				m.outageProbe(i, p.id)
			}
		}
		m.run(600*Millisecond, func() bool { return false })
	}
	for _, end := range m.end {
		for _, p := range end.pipes {
			if p.mp.unacked {
				t.Fatal("warmup not acknowledged")
			}
		}
	}
	start := m.now
	// The head of each TCP queue is retransmitted after 200, 400,
	// 800, 1600, ... ms. Subsequent records cannot pass it.
	ids := [2]uint64{0, m.end[0].pipes[1].id}
	for i := range 2 {
		for _, id := range ids {
			m.link(i, id, 0).silent = true
		}
	}
	m.outageProbe(1, ids[ping])
	st, err := m.end[0].TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := cwPayload(32768, 4)
	if n, err := m.end[0].Write(st, data, true); err != nil || n != len(data) {
		t.Fatal(n, err)
	}
	m.flush(0)
	var retry [2][2]Time
	var prev [2][2]OutState
	r := cwReader{m: m, i: 1}
	for m.now.Sub(start) < 14*Second {
		for i, s := range m.end {
			for j, id := range ids {
				l := m.link(i, id, 0)
				up := start.Add(slow)
				if j == first {
					up = start.Add(fast)
				}
				l.retryAfterOutage(m.now, up, m.delay, &retry[i][j])
				p := s.pipe(id)
				if p == nil || p.mp.out == OutFailed {
					t.Fatalf("end %d lost pipe %d at %d ms (up %d, retry %d)", i, id, m.now.Sub(start)/Millisecond, up.Sub(start)/Millisecond, retry[i][j].Sub(start)/Millisecond)
				}
				if prev[i][j] != p.mp.out {
					prev[i][j] = p.mp.out
					if p.mp.out != OutSuspect {
						continue
					}
					for _, q := range s.pipes {
						a := q.mp
						t.Logf("%dms end=%d pipe=%d out=%v unacked=%t oldest=%d advance=%d active=%d altSince=%d cause=%v", m.now.Sub(start)/Millisecond, i, q.id, a.out, a.unacked, a.oldestAt, a.lastAdvance, s.mp.clock.activeOut, a.altSince, a.failCause)
					}
				}
			}
		}
		m.step()
		r.read()
	}
	if !bytes.Equal(r.got, data) || !st.sendDone() {
		t.Fatal("upload lost or duplicated")
	}
	for _, s := range m.end {
		for _, p := range s.pipes {
			if p.mp.out != OutActive {
				t.Fatal("path did not recover")
			}
		}
	}
}

func TestFullUploadRecovery(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(strconv.FormatBool(resume), func(t *testing.T) {
			m := quietPair(t, 1, resume, 0)
			for i := range 2 {
				m.link(i, 0, 0).silent = true
			}
			a, b := m.end[0], m.end[1]
			st, err := a.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.Write(st, []byte("upload"), true); err != nil {
				t.Fatal(err)
			}
			m.run(500*Millisecond, func() bool { return false })
			if a.pipe(0).mp.out != OutSuspect || b.pipe(0).mp.out != OutActive {
				t.Fatal("expected only the sender to suspect the path")
			}
			if old, _ := a.replacementSlots(true, DirectionSend); old != nil {
				t.Fatal("lost unique receive direction")
			}
			if _, ok := b.peerJoinSlot(1); !a.JoinReady() || !ok {
				t.Errorf("join refused: local=%v peer=%v", a.JoinReady(), ok)
			}
			id := m.join()
			r := cwReader{m: m, i: 1}
			if !m.run(Second, func() bool { r.read(); return st.sendDone() && string(r.got) == "upload" }) {
				t.Fatal("replacement did not deliver")
			}
			for i, s := range m.end {
				if s.state != StateActive || len(s.pipes) != 1 || s.pipe(id) == nil || s.pathStats().Suspensions != 0 {
					t.Fatalf("end %d state=%v count=%d", i, s.state, len(s.pipes))
				}
			}
		})
	}
}

func TestFailedDialKeepsSuspects(t *testing.T) {
	m := quietPair(t, 2, true, 0)
	s := m.end[0]
	for _, p := range s.pipes {
		m.link(0, p.id, 0).silent = true
		m.outageProbe(0, p.id)
	}
	m.run(500*Millisecond, func() bool { return false })
	b, err := s.BeginRecoveryBatch(s.policy.Revision)
	if err != nil {
		t.Fatal(err)
	}
	member, _, err := b.StartAlternative(ChangeMember{Candidate: "repair", Directions: DirectionBoth, Attachments: 1})
	if err != nil {
		t.Fatal(err)
	}
	b.DiscardAlternative(member)
	b.FinishRecovery()
	if len(s.pipes) != 2 || s.pathStats().PipeFailures != 0 {
		t.Fatal("dial reservation destroyed recoverable path")
	}
}

func TestIdleOutage(t *testing.T) {
	for _, count := range []int{1, 2} {
		for _, repair := range []bool{false, true} {
			t.Run(fmt.Sprintf("count=%d/repair=%t", count, repair), func(t *testing.T) {
				m := quietPair(t, count, true, 15*Second)
				for i, s := range m.end {
					for _, p := range s.pipes {
						m.link(i, p.id, 0).silent = true
					}
				}
				for _, end := range m.end {
					end.noteActivity(m.now)
				}
				s := m.end[0]
				idle := s.timers.lastActivity.Add(30 * Second)
				m.run(idle.Sub(m.now)-10*Second, func() bool { return false })
				for _, end := range m.end {
					if end.pipe(0).mp.out != OutSuspect {
						t.Fatal("keepalive did not stall")
					}
				}
				if repair {
					m.join()
				}
				m.run(idle.Sub(m.now)+100*Millisecond, func() bool { return false })
				for i, end := range m.end {
					if repair {
						if end.state != StateActive || end.timers.lastActivity <= idle.Add(-10*Second) {
							t.Errorf("end %d lost healthy join: %v", i, end.state)
						}
					} else if end.state != StateSuspended || end.suspendedAt != idle || end.RecoveryGraceDeadline() != idle.Add(30*Second) {
						t.Errorf("end %d state=%v suspended=%d idle=%d", i, end.state, end.suspendedAt, idle)
					}
				}
			})
		}
	}
}

func TestKeepRetryOnce(t *testing.T) {
	m := quietPair(t, 2, true, 15*Second)
	s := m.end[0]
	m.end[1].cfg.KeepAlive = 0
	s.noteActivity(m.now)
	before := s.ping.next
	orig, _ := s.primary()
	m.link(0, orig.id, 0).silent = true
	m.run(18*Second, func() bool { return false })
	if s.ping.next != before+2 {
		t.Errorf("sent %d keep-alives, want one plus one retry", s.ping.next-before)
	}
	if s.ping.pipe == orig.id || s.ping.outstanding != 0 {
		t.Fatal("retry not answered on another path")
	}
}

// The common outage starts with the oldest outstanding record. The
// suspicion time is later, and is never the origin for the allowance.
func TestRecoveryAllowance(t *testing.T) {
	for _, tc := range []struct{ ack, want Duration }{
		{100, 2000}, {300, 2300}, {1200, 3200}, {3010, 7525}, {6000, 15000}, {8000, 15000},
	} {
		t.Run(strconv.FormatInt(tc.ack, 10), func(t *testing.T) {
			m := quietPair(t, 2, false, 0)
			s := m.end[1]
			p, q := s.pipes[0], s.pipes[1]
			start := m.now
			m.outageProbe(1, p.id)
			at := start.Add(tc.ack * Millisecond)
			if tc.ack < 250 {
				q.mp.ackedSent = at
			}
			s.mpHandleTimeout(start.Add(250 * Millisecond))
			if p.mp.out != OutSuspect || p.mp.stallStart != start {
				t.Fatal("wrong stall anchor")
			}
			if tc.ack >= 250 {
				s.SetNow(at)
				q.mp.ackedSent = at
				s.mpAdvanced(q, q.out.lanes[0], &q.out.snd, at, true)
			}
			want := start.Add(tc.want * Millisecond)
			if got := s.pathDeadlineAt(p, pathStall); got != want {
				t.Errorf("deadline %d ms, want %d ms", got.Sub(start)/Millisecond, tc.want)
			}
			s.mpHandleTimeout(want - 1)
			if p.mp.out != OutSuspect {
				t.Fatal("early death")
			}
			s.mpHandleTimeout(want)
			if p.mp.out != OutFailed {
				t.Fatal("late death")
			}
		})
	}
}
