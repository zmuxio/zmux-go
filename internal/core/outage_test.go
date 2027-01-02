package core

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func outagePair(t *testing.T, resume bool, dead Duration) (*cwSim, uint64) {
	t.Helper()
	return lanedPair(t, resume, dead, 1)
}

// lanedPair is outagePair with pipes of up to lanes lanes.
func lanedPair(t *testing.T, resume bool, dead Duration, lanes uint64) (*cwSim, uint64) {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		c := &cfg[i]
		c.SessionPolicy.Limits.SteadyAttachments = 4
		c.Local.MaxIdleTimeout = 30000
		c.ProbeInterval, c.ProbeJitter, c.DeadTimeout = Second, 0, dead
		if lanes > 1 {
			c.Local.MaxLanes = lanes
		}
		if resume {
			c.Local.Has |= wire.HasResume
			c.Local.ResumeGrace, c.Resume = 30000, 30*Second
		}
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, Lanes: lanes > 1}, 5*Millisecond)
	m.seed([2]uint64{1, 2})
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.established()
	id := m.join()
	for i, s := range m.end {
		s.SetCarrierConn(id, m.conn[i^1])
	}
	m.run(3*Second, func() bool { return false })
	for _, s := range m.end {
		if s.feat.Resume != resume {
			t.Fatal("unexpected negotiation")
		}
		for _, p := range []uint64{0, id} {
			if err := s.RevalidatePipe(p, m.now); err != nil {
				t.Fatal(err)
			}
		}
	}
	return m, id
}

func TestAllPathsSilent(t *testing.T) {
	for _, tc := range []struct {
		gap             Duration
		resume, partial bool
	}{
		{500 * Millisecond, true, false}, {2 * Second, true, false}, {5 * Second, true, false}, {5 * Second, false, false}, {5 * Second, true, true},
	} {
		t.Run(fmt.Sprintf("%dms/resume=%t/partial=%t", tc.gap/Millisecond, tc.resume, tc.partial), func(t *testing.T) {
			m, id := outagePair(t, tc.resume, 0)
			for i := range 2 {
				m.link(i, 0, 0).silent = true
				m.link(i, id, 0).silent = true
			}
			st, err := m.end[0].TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			data := cwPayload(8192, 7)
			if n, err := m.end[0].Write(st, data[:512], false); n != 512 || err != nil {
				t.Fatalf("write: %d %v", n, err)
			}
			start := m.now
			for m.now < start.Add(tc.gap) {
				m.step()
				for i, s := range m.end {
					if s.state != StateActive {
						t.Fatalf("end %d left service after %dms: %v", i, m.now.Sub(start)/Millisecond, s.state)
					}
				}
			}
			for i, s := range m.end {
				for _, p := range []uint64{0, id} {
					if out, _, _ := s.PipeState(p); out != OutSuspect {
						t.Fatalf("end %d pipe %d: %v, want suspect", i, p, out)
					}
					m.link(i, p, 0).silent = tc.partial && p == id
				}
			}
			if n, err := m.end[0].Write(st, data[512:], true); n != len(data)-512 || err != nil {
				t.Fatalf("write during outage: %d %v", n, err)
			}
			r := cwReader{m: m, i: 1}
			back := m.now
			if !m.run(2*Second, func() bool { r.read(); return len(r.got) >= len(data) && st.sendDone() }) {
				t.Fatal("no delivery within two probe intervals")
			}
			t.Logf("delivery after %dms", m.now.Sub(back)/Millisecond)
			// The first ACK follows a five-second common stall. The
			// remaining path still has 7.5 s to complete a retry.
			if tc.partial {
				m.run(7*Second, func() bool { return false })
				for _, end := range m.end {
					if out, _, _ := end.PipeState(id); out != OutSuspect {
						t.Fatal("partial outage lost retry allowance")
					}
				}
				m.run(Second, func() bool { return false })
			} else {
				m.run(3*Second, func() bool { return false })
			}
			r.read()
			if !bytes.Equal(r.got, data) || m.end[0].mp.retained != 0 {
				t.Fatalf("received %d bytes, want %d exactly once, retained %d", len(r.got), len(data), m.end[0].mp.retained)
			}
			for i, s := range m.end {
				for _, p := range []uint64{0, id} {
					out, _, ok := s.PipeState(p)
					if tc.partial && p == id {
						if ok && out != OutFailed {
							t.Fatalf("end %d retained stalled pipe %d: %v", i, p, out)
						}
					} else if out != OutActive || !ok {
						t.Fatalf("end %d lost recovered pipe %d: %v", i, p, out)
					}
				}
			}
		})
	}
}

func TestStallFailureClocks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		one        bool
		dead, want Duration
	}{
		{"one", true, 0, 2 * Second}, {"both", false, 0, 15 * Second}, {"explicit", false, 3 * Second, 3 * Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, id := outagePair(t, true, tc.dead)
			for i := range 2 {
				m.link(i, id, 0).silent = true
				m.link(i, 0, 0).silent = !tc.one
			}
			start := m.now
			if tc.one {
				// Both initial probes were sent at the same instant.
				// Supply actual post-stall progress on the surviving path.
				m.run(50*Millisecond, func() bool { return false })
				for i := range m.end {
					m.outageProbe(i, 0)
				}
			}
			for i, s := range m.end {
				if !m.run(tc.want+Second, func() bool { out, _, ok := s.PipeState(id); return !ok || out == OutFailed }) {
					t.Fatal("still live")
				}
				elapsed := m.now.Sub(start)
				t.Logf("end %d failed after %dms", i, elapsed/Millisecond)
				if elapsed < tc.want || elapsed > tc.want+10*Millisecond {
					t.Errorf("end %d: want %dms", i, tc.want/Millisecond)
				}
				if !tc.one && (s.state != StateSuspended || s.RecoveryGraceDeadline() != s.suspendedAt.Add(30*Second)) {
					t.Errorf("end %d: state %v, grace %v", i, s.state, s.RecoveryGraceDeadline())
				}
			}
		})
	}
}

func TestSplitOutage(t *testing.T) {
	cfg := cwMPConfigs()
	for i := range cfg {
		c := &cfg[i]
		c.Local.Has |= wire.HasResume
		c.Local.ResumeGrace, c.Resume = 30000, 30*Second
		c.Local.MaxIdleTimeout = 60000
		c.SessionPolicy.Limits.SteadyAttachments = 4
		c.ProbeInterval, c.ProbeJitter = Second, 0
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
	m.seed([2]uint64{1, 2})
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.established()
	ids := [2]uint64{m.joinDirection(0), m.joinDirection(1)}
	m.fail(0)
	m.run(3*Second, func() bool { return false })
	var probes [2]uint64
	for i, id := range ids {
		m.link(i, id, 0).silent = true
		probes[i] = nonNil(m.end[i].pipe(id)).mp.pingsSent
	}
	m.run(21*Second, func() bool { return false })
	for i, id := range ids {
		out, _, _ := m.end[i].PipeState(id)
		_, in, _ := m.end[i^1].PipeState(id)
		if out != OutSuspect || in != InOpen {
			t.Fatalf("path %d: %v/%v", id, out, in)
		}
		if m.end[i].pipe(id).mp.pingsSent-probes[i] < 3 {
			t.Error("probes stopped during outage")
		}
		m.link(i, id, 0).silent = false
	}
	m.run(2*Second, func() bool { return false })
	for i, id := range ids {
		out, _, _ := m.end[i].PipeState(id)
		if out != OutActive || m.end[i].state != StateActive {
			t.Fatalf("path %d failed to recover: %v", id, out)
		}
	}
}

func TestUnconfirmedAlternative(t *testing.T) {
	m, id := outagePair(t, true, 0)
	for i := range 2 {
		m.link(i, id, 0).silent = true
		m.link(i, 0, 0).silent = true
	}
	m.run(3*Second, func() bool { return false })
	replacement := m.join()
	m.link(1, replacement, 0).silent = true
	m.run(100*Millisecond, func() bool { return false })
	s := m.end[0]
	if out, _, _ := s.PipeState(id); out != OutSuspect {
		t.Fatalf("unconfirmed replacement cost the old pipe: %v", out)
	}
	m.link(1, replacement, 0).silent = false
	// Proof of delivery follows a 3.1 s outage. The old path gets
	// at least 4.65 s from that proof, even though T_fail is 2 s.
	m.run(4600*Millisecond, func() bool { return false })
	if out, _, _ := s.PipeState(id); out != OutSuspect {
		t.Fatalf("lost old path at confirmation: %v", out)
	}
	m.run(300*Millisecond, func() bool { return false })
	if out, _, ok := s.PipeState(id); ok && out != OutFailed {
		t.Fatalf("confirmed replacement left the old pipe %v", out)
	}
}

// The drain and both half closes can precede the ACK for our PIPE_ABANDON.
func TestDrainedCarrierBeforeRetirement(t *testing.T) {
	m, id := outagePair(t, true, 0)
	s := m.end[0]
	p := nonNil(s.pipe(id))
	s.startDrain(p)
	m.flush(0)
	if !p.mp.abandonSent || p.mp.abandonAcked {
		t.Fatal("expected an outstanding abandon")
	}
	s.peerAbandon(p, wire.NoError)
	closed := func() bool {
		for _, a := range s.TakeActions(nil) {
			if a.Pipe == id && a.Dir == DirBidi && (a.Kind == ActClose || a.Kind == ActAbort) {
				return true
			}
		}
		return false
	}
	if closed() {
		t.Fatal("closed while the peer was still sending")
	}
	s.PipeEnded(id, 0, true, false, nil, nil, m.now)
	if !closed() || p.mp.retired {
		t.Fatal("carrier completion should precede retirement")
	}
	p.mp.abandonAcked = true
	s.maybeRetire(p)
	if !p.mp.retired || closed() {
		t.Fatal("retirement must not close the carrier twice")
	}
}

// Neither receive-only path can cover the other during a common outage.
func TestParallelInboundSilence(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeadTimeout = 30 * Second
	s, p := probeSession(cfg)
	s.feat.Resume = true
	p.out, p.mp.out = nil, OutNone
	q := &Pipe{id: 1, in: &inDir{lanes: []*inLane{{}}}, mp: &attach{in: InOpen, lastRecord: s.now}}
	s.pipes = append(s.pipes, q)
	s.refreshPathTopology()
	s.mpHandleTimeout(s.now.Add(21 * Second))
	if p.mp.in != InOpen || q.mp.in != InOpen {
		t.Fatal("silent paths treated as alternatives")
	}
	s.inboundRecord(p)
	// The first record can precede the other pipe's by a full RTT.
	s.mpHandleTimeout(s.now.Add(100 * Millisecond))
	if q.mp.in != InOpen {
		t.Fatal("first resumed record killed the other path")
	}
	// Later records must not restart the allowance.
	s.inboundRecord(p)
	s.mpHandleTimeout(Time(21 * Second).Add(8 * s.initialPTO()))
	if p.mp.in != InOpen || q.mp.in != InEnded {
		t.Fatal("did not re-evaluate silence on resumed input")
	}
}

// The idle clock runs until suspension. Grace then replaces it in full.
func TestOutageSessionTimers(t *testing.T) {
	for _, tc := range []struct {
		name string
		dead Duration
		want CloseKind
	}{
		{"suspended", 0, CloseResumeTimeout},
		{"suspect", 60 * Second, CloseIdle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, id := outagePair(t, true, tc.dead)
			for i := range 2 {
				m.link(i, 0, 0).silent = true
				m.link(i, id, 0).silent = true
			}
			start := m.now
			m.run(46*Second, func() bool { return m.end[0].Err() != nil && m.end[1].Err() != nil })
			for i, s := range m.end {
				if err := s.Err(); err == nil || err.Kind != tc.want {
					t.Fatalf("end %d: %v, want %v", i, err, tc.want)
				}
				elapsed := m.now.Sub(start)
				t.Logf("end %d closed after %dms", i, elapsed/Millisecond)
				if tc.want == CloseResumeTimeout && m.now != s.suspendedAt.Add(30*Second) {
					t.Errorf("end %d did not receive the full grace period", i)
				}
			}
		})
	}
}

func TestStaggeredRecovery(t *testing.T) {
	for _, gap := range []Duration{2 * Second, 5 * Second} {
		for fast := range 2 {
			t.Run(fmt.Sprintf("%dms/fast=%d", gap/Millisecond, fast), func(t *testing.T) {
				m, id := outagePair(t, true, 0)
				ids := [2]uint64{0, id}
				for i := range 2 {
					m.link(i, ids[fast^1], 0).delay = 80 * Millisecond
					for _, path := range ids {
						m.link(i, path, 0).silent = true
					}
				}
				m.run(gap, func() bool { return false })
				// Both links resume now. Their queued records reach each
				// receiver after 5 and 80 ms respectively.
				for i := range 2 {
					for j, path := range ids {
						l := m.link(i, path, 0)
						l.silent = false
						delay := 80 * Millisecond
						if j == fast {
							delay = 5 * Millisecond
						}
						for k := range l.q {
							l.q[k].at = m.now.Add(delay)
						}
					}
				}
				m.run(2*Second, func() bool { return false })
				for i, s := range m.end {
					for _, path := range ids {
						if out, in, _ := s.PipeState(path); out != OutActive || in != InOpen {
							t.Errorf("end %d pipe %d: %v/%v", i, path, out, in)
						}
					}
				}
			})
		}
	}
}

func TestStaggeredInboundSilence(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeadTimeout = 30 * Second
	s, p := probeSession(cfg)
	p.out, p.mp.out = nil, OutNone
	q := &Pipe{id: 1, in: &inDir{lanes: []*inLane{{}}}, mp: &attach{in: InOpen}}
	s.pipes = append(s.pipes, q)
	s.refreshPathTopology()
	s.inboundRecord(p)
	s.SetNow(Time(10 * Second))
	s.inboundRecord(q)
	// Outage at 14.5 s, just before p's next idle probe.
	s.mpHandleTimeout(Time(18500 * Millisecond))
	if p.mp.in != InOpen {
		t.Fatal("an earlier record on the other idle pipe masked common silence")
	}
	s.inboundRecord(q)
	s.mpHandleTimeout(s.now.Add(80 * Millisecond))
	if p.mp.in != InOpen {
		t.Fatal("no allowance for the later probe")
	}
	s.inboundRecord(p)
	s.mpHandleTimeout(Time(30 * Second))
	if p.mp.in != InOpen || q.mp.in != InOpen {
		t.Fatal("stale silence timer survived recovery")
	}
}

func TestPipeFailureAfterOutboundDrain(t *testing.T) {
	m, id := outagePair(t, true, 0)
	s := m.end[0]
	p := nonNil(s.pipe(id))
	s.startDrain(p)
	m.flush(0)
	s.peerAbandon(p, wire.NoError)
	if p.mp.out != OutClosed || p.mp.in != InOpen {
		t.Fatal("expected drained outbound half")
	}
	s.PipeEnded(id, 0, false, false, errCWDead, nil, m.now)
	if p.mp.failures != 0 || s.pathStats().PipeFailures != 0 {
		t.Error("reset after graceful outbound close counted as failure")
	}
	recv := m.joinDirection(1)
	s.PipeEnded(recv, 0, false, false, errCWDead, nil, m.now)
	s.PipeEnded(recv, 0, false, false, errCWDead, nil, m.now)
	if nonNil(s.pipe(recv)).mp.failures != 1 || s.pathStats().PipeFailures != 1 {
		t.Error("receive-only fault must count exactly once")
	}
}

func TestSuspectJoinAtCap(t *testing.T) {
	m, id := outagePair(t, true, 0)
	for i, s := range m.end {
		s.policy.Limits.SteadyAttachments = 2
		s.policy.Limits.JoinHeadroom = 0
		m.link(i, id, 0).silent = true
		m.link(i, 0, 0).silent = true
	}
	m.run(500*Millisecond, func() bool { return false })
	a, b := m.end[0], m.end[1]
	_, inbound := b.peerJoinSlot(0)
	_, bidi := b.peerJoinSlot(1)
	if inbound || !bidi {
		t.Error("wrong peer recovery admission")
	}
	if !a.JoinReady() {
		t.Error("no local recovery admission")
	}
	replacement := m.join()
	m.run(200*Millisecond, func() bool { return false })
	for i, s := range m.end {
		if out, in, _ := s.PipeState(replacement); out != OutActive || in != InOpen || len(s.pipes) != 2 || s.state != StateActive {
			t.Fatalf("end %d replacement: %v/%v, pipes=%d state=%v", i, out, in, len(s.pipes), s.state)
		}
	}
}

func TestWaitingJoinOnCoverageLoss(t *testing.T) {
	m, id := outagePair(t, true, 0)
	s := m.end[0]
	s.policy.Limits.SteadyAttachments = 2
	s.policy.Limits.JoinHeadroom = 0
	next, _, err := s.AddPipe(JoinOptions{In: m.info, Out: m.info, Dir: 2, Mode: join.Sealed})
	if err != nil {
		t.Fatal(err)
	}
	sig := NewSignal()
	defer sig.Leave()
	if _, ready, err := s.JoinPrepare(next, sig); ready || err != nil {
		t.Fatalf("healthy at cap: ready=%v err=%v", ready, err)
	}
	for i := range 2 {
		m.link(i, 0, 0).silent = true
		m.link(i, id, 0).silent = true
	}
	m.run(500*Millisecond, func() bool { return false })
	if !sig.queued {
		t.Fatal("pending join was not woken by coverage loss")
	}
	if _, ready, err := s.JoinPrepare(next, sig); !ready || err != nil {
		t.Fatalf("missing coverage at cap: ready=%v err=%v", ready, err)
	}
}

// A succession of short-lived alternatives cannot move the absolute cap.
func TestAlternativeClockBound(t *testing.T) {
	m, id := outagePair(t, true, 0)
	for i := range 2 {
		m.link(i, id, 0).silent = true
		m.link(i, 0, 0).silent = true
	}
	m.run(3*Second, func() bool { return false })
	s := m.end[0]
	p, other := nonNil(s.pipe(id)), nonNil(s.pipe(0))
	limit := s.pathDeadlineAt(p, pathStall)
	for _, remaining := range []Duration{11 * Second, 10 * Second, 3 * Second, Second} {
		s.SetNow(limit.Add(-remaining))
		other.mp.out = OutActive
		other.mp.ackedSent = s.now
		s.refreshPathTopology()
		gap := s.now.Sub(p.mp.tref())
		want := min(s.now.Add(max(2*Second, gap+gap/2)), limit)
		s.SetNow(s.now.Add(100 * Millisecond))
		s.refreshPathTopology()
		if got := s.pathDeadlineAt(p, pathStall); got != want {
			t.Fatalf("remaining %v: deadline %v, want %v", remaining, got, want)
		}
		other.mp.out = OutSuspect
		s.refreshPathTopology()
	}
}
