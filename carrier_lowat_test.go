//go:build linux || darwin

package zmux

import (
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type lowWaterSocket struct {
	syscall.RawConn
	limit, mark, calls, writes int
	fail                       bool
}

func (s *lowWaterSocket) Control(f func(uintptr)) error {
	f(0)
	return nil
}

func (s *lowWaterSocket) driver() *pipeDrv {
	q := newTCPQuery()
	q.control = func(uintptr) {
		if q.op != setLowWater {
			return
		}
		s.calls++
		q.applyMark(s.limit, func(n int) error {
			s.writes++
			if s.fail {
				return syscall.EINTR
			}
			s.mark = n
			return nil
		})
	}
	return &pipeDrv{tcp: tcpInfo{rc: s, q: q}}
}

func TestLowWaterTracksSocket(t *testing.T) {
	const want = 512 << 10
	s := &lowWaterSocket{limit: 64 << 10}
	pd := s.driver()
	if !pd.initLowWater(want) || pd.tcp.q.lowSet != 64<<10 {
		t.Errorf("initial set=%d, actual=%d", pd.tcp.q.lowSet, s.mark)
	}
	pd.tcp.setLowWater(want)
	if s.writes != 1 {
		t.Error("unchanged limit rewrote the mark")
	}
	for _, step := range []struct {
		limit, want, mark int
		fail              bool
	}{
		{1 << 20, want, want, false},
		{0, want, want, false},
		{want - 1, want, want - 1, false},
		{64 << 10, want, 64 << 10, false},
		{1 << 20, want, 64 << 10, true},
		{1 << 20, want, want, false},
		{1 << 20, 2 * want, want, true},
		{1 << 20, 2 * want, 2 * want, false},
	} {
		s.limit, s.fail = step.limit, step.fail
		pd.tcp.setLowWater(step.want)
		if s.mark != step.mark || pd.tcp.q.lowSet != uint64(step.mark) {
			t.Errorf("limit=%d fail=%t set=%d actual=%d want=%d", step.limit, s.fail, pd.tcp.q.lowSet, s.mark, step.mark)
		}
	}
	s.fail = true
	pd = s.driver()
	if pd.initLowWater(want) || !pd.tuneLowWater {
		t.Error("initial failure suppressed retries")
	}
	s.fail = false
	pd.tcp.setLowWater(want)
	if pd.tcp.q.lowSet != want {
		t.Error("did not recover")
	}
	calls := s.calls
	for range 2 {
		shared := s.driver()
		shared.sharedSocket = true
		if shared.initLowWater(want) || shared.tuneLowWater || s.calls != calls {
			t.Error("marked shared socket")
		}
	}
}

func TestBootstrapLowWaterRetune(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, sc := fakeConfigs(func(*Config) {})
		env := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, env, clk)
		synctest.Wait()
		c := env.client
		socket := &lowWaterSocket{limit: 1 << 20}
		c.peek(func() {
			pd := c.pipes.get(0)
			pd.tcp = socket.driver().tcp
			if !pd.initLowWater(128 << 10) {
				t.Error("initial low water")
			}
			pd.lowAt = c.clk.now()
		})
		var aborted *Pipe // its removal may end at any time
		check := func(d time.Duration, want int) {
			t.Helper()
			advanceClock(clk, d)
			for _, p := range c.Pipes() {
				if aborted != nil && p.ID() == aborted.ID() {
					continue
				}
				if err := p.Revalidate(); err != nil {
					t.Fatal(err)
				}
			}
			synctest.Wait()
			if socket.mark != want {
				t.Fatalf("mark %d, want %d", socket.mark, want)
			}
		}
		interval := time.Duration(lowWaterRetune)
		check(interval-time.Nanosecond, 128<<10)
		check(time.Nanosecond, 32<<10) // multipath was negotiated
		p := env.addPipe(t, PipeOptions{})
		check(interval, 32<<10)
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		aborted = p
		check(interval, 32<<10) // one pipe left
	})
}
