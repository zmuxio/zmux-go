package core

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// halfDead is a session whose two pipes stopped delivering from side dead,
// while the other way goes on, and that joined a third pipe 3 s later. It
// returns that pipe and when the outage began.
func halfDead(t *testing.T, dead int) (*cwSim, uint64, Time) {
	t.Helper()
	m, id := outagePair(t, true, 0)
	for _, s := range m.end {
		s.policy.Limits.SteadyAttachments, s.policy.Limits.JoinHeadroom = 2, 1
	}
	at := m.now
	m.link(dead, 0, 0).silent, m.link(dead, id, 0).silent = true, true
	m.run(3*Second, func() bool { return false })
	third := m.join()
	return m, third, at
}

func livePipes(s *Session) (ids []uint64) {
	for _, p := range s.pipes {
		if p.mp.alive() && !p.mp.retired {
			ids = append(ids, p.id)
		}
	}
	return ids
}

// What still arrives on a pipe that delivers nothing keeps it only while
// nothing else brings it: once another pipe works both ways the dead ones go
// T_dead after the new one brought the last ACKs, at both ends, and leave their
// places.
func TestHalfDeadPipesRetire(t *testing.T) {
	for dead := range 2 {
		t.Run(fmt.Sprintf("end%d", dead), func(t *testing.T) {
			m, id, at := halfDead(t, dead)
			gone := func() bool { return len(livePipes(m.end[0])) == 1 && len(livePipes(m.end[1])) == 1 }
			if !m.run(30*Second, gone) {
				t.Fatalf("after %d s the ends keep %v and %v", m.now.Sub(at)/Second, livePipes(m.end[0]), livePipes(m.end[1]))
			}
			if d := m.now.Sub(at); d < 15*Second || d > 19*Second {
				t.Errorf("gone after %d ms", d/Millisecond)
			}
			for i, s := range m.end {
				if live := livePipes(s); live[0] != id || s.state != StateActive {
					t.Errorf("end %d: %v with %v", i, s.state, live)
				}
			}
			m.join() // there is room again
		})
	}
}

// Two pipes that each deliver one way make one session together: both stay,
// whenever each of them broke.
func TestSplitPipesStay(t *testing.T) {
	skipUnderRace(t)
	for _, later := range []Duration{0, 300 * Millisecond, Second, 3 * Second, 10 * Second} {
		for first := range 2 {
			t.Run(fmt.Sprintf("%dms/end%d", later/Millisecond, first), func(t *testing.T) {
				m, id := outagePair(t, true, 0)
				m.link(first, 0, 0).silent = true
				m.run(later, func() bool { return false })
				m.link(first^1, id, 0).silent = true
				m.run(60*Second, func() bool { return false })
				for i, s := range m.end {
					if live := livePipes(s); len(live) != 2 || s.state != StateActive {
						t.Errorf("end %d: %v with %v", i, s.state, live)
					}
				}
			})
		}
	}
}

// An outage of one way that ends, and ACKs that take long, retire no pipe.
func TestHalfOutageKeepsPipes(t *testing.T) {
	skipUnderRace(t)
	for _, c := range []struct {
		name     string
		outage   Duration
		ackDelay Duration // of the other pipe, on the way back
		delay    Duration // of both pipes on the way out
		side     int
		traffic  bool
	}{
		{"1 s", Second, 0, 0, 1, true}, {"2.5 s", 2500 * Millisecond, 0, 0, 1, true}, {"5 s", 5 * Second, 0, 0, 1, true}, {"5 s, idle", 5 * Second, 0, 0, 1, false},
		{"5 s, joiner", 5 * Second, 0, 0, 0, true},
		{"slow ACKs", 0, 900 * Millisecond, 0, 1, true}, {"5 s, slow ACKs", 5 * Second, 900 * Millisecond, 0, 1, true},
		{"asymmetric", 0, 0, 1500 * Millisecond, 1, true}, {"5 s, asymmetric", 5 * Second, 0, 1500 * Millisecond, 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, id := outagePair(t, true, 0)
			m.link(c.side^1, 0, 0).delay = c.ackDelay
			if c.delay != 0 {
				m.link(c.side, 0, 0).delay, m.link(c.side, id, 0).delay = c.delay, c.delay
			}
			s := m.end[c.side]
			st, err := s.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := &cwReader{m: m, i: c.side ^ 1}
			var sent []byte
			for step := range 400 { // 40 s
				at := Duration(step) * 100 * Millisecond
				m.link(c.side, id, 0).silent = at >= 5*Second && at < 5*Second+c.outage
				if c.traffic {
					b := cwPayload(2<<10, byte(step))
					n, err := s.Write(st, b, false)
					if err != nil {
						t.Fatal(err)
					}
					sent = append(sent, b[:n]...)
				}
				m.run(100*Millisecond, func() bool { return false })
				r.read()
				for i, s := range m.end {
					if live := livePipes(s); len(live) != 2 {
						t.Fatalf("end %d keeps %v after %d ms", i, live, at/Millisecond)
					}
				}
			}
			m.run(5*Second, func() bool { r.read(); return len(r.got) == len(sent) })
			if !bytes.Equal(r.got, sent) {
				t.Errorf("%d of %d bytes arrived", len(r.got), len(sent))
			}
		})
	}
}

// A path whose round trip grows to several seconds still works, whether the
// other pipe stays fast or not: no pipe goes.
func TestLengtheningPathKeepsPipes(t *testing.T) {
	skipUnderRace(t)
	for _, rtt := range []Duration{6 * Second, 9 * Second} {
		for _, over := range []Duration{30 * Second, 120 * Second} {
			for _, both := range []bool{false, true} {
				for _, busy := range []bool{false, true} {
					t.Run(fmt.Sprintf("%ds/over%ds/both=%t/busy=%t", rtt/Second, over/Second, both, busy), func(t *testing.T) {
						m, id := outagePair(t, true, 0)
						talk := newChatter(t, m, 4)
						slow := []*cwLink{m.link(0, id, 0), m.link(1, id, 0)}
						if both {
							slow = append(slow, m.link(0, 0, 0), m.link(1, 0, 0))
						}
						for at := Duration(0); at < over+60*Second; at += Millisecond {
							for _, l := range slow {
								l.delay = 5*Millisecond + Duration(float64(rtt/2)*min(1, float64(at)/float64(over)))
							}
							if busy && at%(50*Millisecond) == 0 {
								talk.talk()
							}
							m.step()
							for i, s := range m.end {
								if live := livePipes(s); len(live) != 2 || s.state != StateActive {
									t.Fatalf("end %d: %v with %v after %d ms", i, s.state, live, at/Millisecond)
								}
							}
						}
					})
				}
			}
		}
	}
}

// A close does not wait for records on a suspect pipe that carry nothing, or
// only what went again on a working one.
func TestCloseBesideHalfDeadPipes(t *testing.T) {
	for _, data := range []bool{false, true} {
		for dead := range 2 {
			t.Run(fmt.Sprintf("data=%t/end%d", data, dead), func(t *testing.T) {
				m, id := outagePair(t, true, 0)
				m.link(dead, 0, 0).silent, m.link(dead, id, 0).silent = true, true
				s := m.end[dead]
				r := &cwReader{m: m, i: dead ^ 1}
				var sent []byte
				if data {
					st, err := s.TryOpen(true, nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					sent = cwPayload(8<<10, 1)
					if n, err := s.Write(st, sent, true); err != nil || n != len(sent) {
						t.Fatalf("write: %d %v", n, err)
					}
				}
				m.run(3*Second, func() bool { return false })
				m.join()
				m.run(2*Second, func() bool { return false })
				if out, _, _ := s.PipeState(0); out != OutSuspect {
					t.Fatalf("pipe 0 is %v", out)
				}
				at := m.now
				s.Close(0, nil)
				if !m.run(35*Second, func() bool { r.read(); return !s.closeFr.waitLanes && m.closeSent(dead) }) || m.now.Sub(at) > Second {
					t.Errorf("CONNECTION_CLOSE left after %d ms", m.now.Sub(at)/Millisecond)
				}
				if !bytes.Equal(r.got, sent) {
					t.Errorf("%d of %d bytes arrived", len(r.got), len(sent))
				}
			})
		}
	}
}

// splitPair is outagePair over a path with the given round trip.
func splitPair(t *testing.T, resume bool, rtt Duration) (*cwSim, uint64) {
	t.Helper()
	m, id := outagePair(t, resume, 0)
	m.delay = max(rtt/2, Millisecond)
	m.run(10*Second, func() bool { return false })
	return m, id
}

// Two pipes that each delivered one way come back together. Each end then
// hears the pipe it can spare the other for, and both must not act on it.
func TestSplitPipesReturnTogether(t *testing.T) {
	skipUnderRace(t)
	for _, resume := range []bool{false, true} {
		for _, rtt := range []Duration{Millisecond, 50 * Millisecond, 600 * Millisecond} {
			for _, half := range []Duration{-2, -1, 0, 1, 2} { // in halves of a one-way delay
				// The path can also come back slower than either end knew.
				for _, slower := range []Duration{1, 20} {
					t.Run(fmt.Sprintf("resume=%t/%dms/%d/x%d", resume, rtt/Millisecond, half, slower), func(t *testing.T) {
						m, id := splitPair(t, resume, rtt)
						m.link(0, 0, 0).silent, m.link(1, id, 0).silent = true, true
						m.run(40*Second, func() bool { return false })
						for i, s := range m.end {
							if live := livePipes(s); len(live) != 2 {
								t.Fatalf("end %d keeps %v before the return", i, live)
							}
						}
						m.delay *= slower
						back := [2]Duration{0, half * m.delay / 2}
						if half < 0 {
							back = [2]Duration{-half * m.delay / 2, 0}
						}
						for at := Duration(0); at < 40*Second; at += Millisecond {
							m.link(0, 0, 0).silent = m.link(0, 0, 0).silent && at < back[0]
							m.link(1, id, 0).silent = m.link(1, id, 0).silent && at < back[1]
							m.step()
							for i, s := range m.end {
								if len(livePipes(s)) == 0 || s.state != StateActive {
									t.Fatalf("end %d: %v with %v after %d ms", i, s.state, livePipes(s), at/Millisecond)
								}
							}
						}
						if a, b := livePipes(m.end[0]), livePipes(m.end[1]); !slices.Equal(a, b) {
							t.Errorf("the ends keep %v and %v", a, b)
						}
					})
				}
			}
		}
	}
}

// pipeWay is one direction of a pipe: what its lanes do in an outage and how
// they come back.
type pipeWay struct {
	lanes []*cwLink
	back  []Time // when each lane delivers again
	full  Time   // when the carrier takes no more writes
	clear Time   // and when it takes them again
	open  Time   // since when all lanes deliver and take writes
}

func newPipeWay(m *cwSim, from int, pipe, lanes uint64) *pipeWay {
	w := &pipeWay{back: make([]Time, lanes), open: m.now}
	for l := range lanes {
		w.lanes = append(w.lanes, m.link(from, pipe, l))
	}
	return w
}

func (w *pipeWay) isOpen() bool { return w.open != Never }

// stop ends delivery. At full the carrier's buffer is full as well.
func (w *pipeWay) stop(full Time) {
	w.open, w.full, w.clear = Never, full, Never
	for i, l := range w.lanes {
		l.silent = true
		w.back[i] = Never
	}
}

// start ends the outage: lane i delivers after lag(i), a record every pace
// until the carrier takes writes again after held.
func (w *pipeWay) start(now Time, held, pace Duration, lag func(i int) Duration) {
	w.full, w.clear = min(w.full, now), now.Add(held)
	for i, l := range w.lanes {
		w.back[i], l.pace, l.next = now.Add(lag(i)), pace, now.Add(pace)
	}
}

func (w *pipeWay) step(now Time) {
	if w.isOpen() {
		return
	}
	all := now >= w.clear
	for i, l := range w.lanes {
		l.silent = l.silent && now < w.back[i]
		l.blocked = now >= w.full && now < w.clear
		if now >= w.clear {
			l.pace, l.next = 0, 0
		}
		all = all && !l.silent
	}
	if all {
		w.open = now
	}
}

// chatter is streams both ways that always have a little to send.
type chatter struct {
	m       *cwSim
	out     [2][]*Stream
	readers []*cwReader
}

func newChatter(t *testing.T, m *cwSim, streams int) *chatter {
	t.Helper()
	c := &chatter{m: m}
	for i := range 2 {
		for range streams {
			st, err := m.end[i].TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.out[i] = append(c.out[i], st)
			c.readers = append(c.readers, &cwReader{m: m, i: i ^ 1})
		}
	}
	return c
}

func (c *chatter) talk() {
	for i, sts := range c.out {
		for _, st := range sts {
			_, _ = c.m.end[i].Write(st, make([]byte, 300), false)
		}
	}
	for _, r := range c.readers {
		r.read()
		r.got = r.got[:0]
	}
}

// Whatever two pipes do, two ways that each worked on some pipe for T_dead and
// a PTO keep the session from ending for want of pipes.
func TestRandomHalfOutages(t *testing.T) {
	skipUnderRace(t)
	const held = 17 * Second // T_dead and more than any PTO here
	for seed := range uint64(60) {
		lanes := []uint64{1, 2, 4}[seed/3%3]
		t.Run(fmt.Sprintf("%d/lanes%d", seed, lanes), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			rtt := []Duration{2, 50, 600}[seed%3] * Millisecond
			m, id := lanedPair(t, seed%2 == 1, 0, lanes)
			m.delay = rtt / 2
			ids := [2]uint64{0, id}
			talk := newChatter(t, m, int(lanes))
			for range 50 {
				talk.talk()
				m.run(200*Millisecond, func() bool { return false })
			}
			if lanes > 1 && len(m.end[0].pipe(0).out.lanes)+len(m.end[0].pipe(id).out.lanes) < 3 {
				t.Fatal("no data lanes")
			}
			var ways [2][2]*pipeWay // by pipe and sender
			for i, p := range ids {
				ways[i] = [2]*pipeWay{newPipeWay(m, 0, p, lanes), newPipeWay(m, 1, p, lanes)}
			}
			random := func(most Duration) Duration { return rng.Int64N(most) }
			// Ways that come back together do it alike: at once, or with some
			// lanes behind the others.
			start := func(ws ...*pipeWay) {
				most := []Duration{1, 2 * rtt, 5 * Second}[rng.IntN(3)]
				held, pace, late := random(most), random(Second), rng.IntN(1<<lanes)
				for _, w := range ws {
					if w.clear == Never {
						w.start(m.now, held, pace, func(i int) Duration {
							if late>>i&1 == 0 {
								return 0
							}
							return random(most)
						})
					}
				}
			}
			stop := func(w *pipeWay) {
				full := Never
				if rng.IntN(2) == 0 {
					full = m.now.Add(random(10 * Second))
				}
				w.stop(full)
			}
			gone := [2]Time{Never, Never} // when an end gave the pipe up
			next := m.now
			if rng.IntN(2) == 0 { // begin with one way each
				i := rng.IntN(2)
				stop(ways[0][i])
				stop(ways[1][i^1])
				next = m.now.Add(random(40 * Second))
			}
			for end, n := m.now.Add(120*Second), 0; m.now < end; n++ {
				if n%200 == 0 {
					talk.talk()
				}
				if m.now >= next {
					if rng.IntN(3) == 0 { // one cause ends for all
						start(ways[0][0], ways[0][1], ways[1][0], ways[1][1])
					} else if w := ways[rng.IntN(2)][rng.IntN(2)]; w.isOpen() {
						stop(w)
					} else {
						start(w)
					}
					next = m.now.Add(random([]Duration{50 * Millisecond, 3 * Second, 30 * Second}[rng.IntN(3)]))
				}
				m.step()
				var served [2]bool
				for i, w := range ways {
					w[0].step(m.now)
					w[1].step(m.now)
					if gone[i] == Never && (!slices.Contains(livePipes(m.end[0]), ids[i]) || !slices.Contains(livePipes(m.end[1]), ids[i])) {
						gone[i] = m.now
					}
					// A pipe that was given up counts while what the other end
					// did at that time can still be under way.
					for dir := range 2 {
						served[dir] = served[dir] || w[dir].isOpen() && min(m.now, gone[i]).Sub(w[dir].open) > held && m.now.Sub(min(m.now, gone[i])) <= 2*rtt
					}
				}
				for i, s := range m.end {
					if len(livePipes(s)) != 0 && s.state == StateActive {
						continue
					}
					if served[0] && served[1] {
						t.Fatalf("end %d: %v with %v though both ways worked", i, s.state, livePipes(s))
					}
					return // some way worked on no pipe for long enough
				}
			}
		})
	}
}

// A pipe's carrier that is still full, or a lane that is still missing, keeps a
// pipe suspect although the peer hears it again. Neither end may then give up
// its pipe for the other.
func TestSplitPipesReturnInPart(t *testing.T) {
	skipUnderRace(t)
	for _, c := range []struct {
		name  string
		lanes uint64
		full  bool
	}{{"full carrier", 1, true}, {"lane 0 later", 2, false}, {"lane 0 later", 4, false}, {"lane 0 later, full carrier", 2, true}} {
		for _, rtt := range []Duration{2 * Millisecond, 50 * Millisecond, 600 * Millisecond} {
			t.Run(fmt.Sprintf("%s/%d/%dms", c.name, c.lanes, rtt/Millisecond), func(t *testing.T) {
				m, id := lanedPair(t, false, 0, c.lanes)
				m.delay = rtt / 2
				talk := newChatter(t, m, int(c.lanes))
				run := func(d Duration, each func()) {
					for n := range int(d / Millisecond) {
						if n%200 == 0 {
							talk.talk()
						}
						m.step()
						each()
					}
				}
				run(10*Second, func() {})
				up, down := newPipeWay(m, 0, 0, c.lanes), newPipeWay(m, 1, id, c.lanes)
				full := Never
				if c.full {
					full = m.now.Add(5 * Second)
				}
				up.stop(full)
				down.stop(full)
				both := func() {
					up.step(m.now)
					down.step(m.now)
				}
				run(40*Second, both)
				for i, s := range m.end {
					if live := livePipes(s); len(live) != 2 {
						t.Fatalf("end %d keeps %v before the return", i, live)
					}
				}
				var held, pace Duration
				if c.full {
					held, pace = 10*Second, 400*Millisecond+2*rtt
				}
				lag := func(i int) Duration {
					if i == 0 && c.lanes > 1 {
						return 10 * Second
					}
					return 0
				}
				up.start(m.now, held, pace, lag)
				down.start(m.now, held, pace, lag)
				back := m.now
				run(40*Second, func() {
					both()
					for i, s := range m.end {
						if len(livePipes(s)) == 0 || s.state != StateActive {
							t.Fatalf("end %d: %v with %v after %d ms", i, s.state, livePipes(s), m.now.Sub(back)/Millisecond)
						}
					}
				})
			})
		}
	}
}

// Evidence from before the alternative failed retires nothing afterwards.
func TestReliefNeedsLastingAlternative(t *testing.T) {
	m, id, _ := halfDead(t, 1)
	s := m.end[1]
	old := nonNil(s.pipe(0))
	if !m.run(30*Second, func() bool { return s.mp.clock.relief.by != nil }) {
		t.Fatal("no evidence")
	}
	m.link(1, id, 0).silent, m.link(0, id, 0).silent = true, true
	m.run(Second, func() bool { return false })
	if old.mp.hasAlternative || s.mp.clock.relief.by != nil || old.mp.relievedAt != 0 {
		t.Errorf("alternative %t, evidence %v, relieved %d", old.mp.hasAlternative, s.mp.clock.relief.by, old.mp.relievedAt)
	}
	if old.mp.out != OutSuspect {
		t.Errorf("pipe 0 is %v", old.mp.out)
	}
}
