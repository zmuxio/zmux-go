package zmux

import (
	"testing"
	"testing/synctest"
	"time"
)

// The suspension list closes the oldest beyond MaxSuspended and drops any
// member in constant time.
func TestListenerSuspendedList(t *testing.T) {
	l := &Listener{}
	l.lim.Store(&ListenerLimits{MaxSuspended: 2})
	a, b, c, d := &Conn{}, &Conn{}, &Conn{}, &Conn{}
	l.sessionSuspended(a)
	l.sessionSuspended(b)
	if over := l.sessionSuspended(c); len(over) != 1 || over[0].c != a || a.inSusp.Load() {
		t.Fatalf("over %v", over)
	}
	l.sessionResumed(b)
	l.sessionSuspended(d)
	l.sessionSuspended(c) // again: moves to the end
	var got []*Conn
	for x := l.suspHead; x != nil; x = x.suspNext {
		got = append(got, x)
	}
	if len(got) != 2 || got[0] != d || got[1] != c || l.suspN != 2 || l.suspTail != c {
		t.Fatalf("list %v", got)
	}
}

func BenchmarkListenerSuspendResume(b *testing.B) {
	for _, n := range []int{1, 10000} {
		b.Run(map[int]string{1: "1", 10000: "10000"}[n], func(b *testing.B) {
			l := &Listener{}
			l.lim.Store(&ListenerLimits{MaxSuspended: n + 1})
			for range n {
				l.sessionSuspended(&Conn{})
			}
			c := l.suspHead
			b.ReportAllocs()
			for b.Loop() {
				l.sessionResumed(c)
				l.sessionSuspended(c)
			}
		})
	}
}

// HS-56.
func TestSuspensionSnapshotCannotEvictRecoveredSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Multipath.ResumeTimeout = time.Minute
		e := newMemMPEnv(t, cfg, cfg)
		p, _ := e.client.Pipe(0)
		_ = p.Abort()
		synctest.Wait()
		candidate := e.lst.budget.LargestSuspended().(suspension)
		if candidate.c != e.server {
			t.Fatal("missing suspended session")
		}
		joined := e.addPipe(t, PipeOptions{})
		candidate.close()
		echoOnce(t, t.Context(), e.client, e.server)
		_ = joined.Abort()
		synctest.Wait()
		if next := e.lst.budget.LargestSuspended().(suspension); next.c != e.server || next.generation == candidate.generation {
			t.Fatal("suspension generation reused")
		}
		candidate.close()
		e.addPipe(t, PipeOptions{})
		echoOnce(t, t.Context(), e.client, e.server)
	})
}

func TestSharedBudgetEvictsLargestAcrossListeners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBudget(32 << 20)
		env := func(window int64) *mpEnv {
			cfg := mpConfig()
			cfg.Multipath.ResumeTimeout = time.Minute
			cfg.Windows.InitialConnectionReceiveWindow = window
			e := newMemMPEnvOn(t, cfg, &ListenerConfig{Config: cfg, MemoryBudget: b})
			p, _ := e.client.Pipe(0)
			_ = p.Abort()
			synctest.Wait()
			return e
		}
		small, large := env(256<<10), env(5<<20)
		held := b.Limit() - b.Used()
		if !small.lst.Adapter().ChargeMemory(held) {
			t.Fatal("failed to trigger pressure")
		}
		synctest.Wait()
		if large.server.Context().Err() == nil || small.server.Context().Err() != nil || b.Pressure() {
			t.Fatal("wrong suspension closed")
		}
		small.lst.Adapter().ChargeMemory(-held)
		small.addPipe(t, PipeOptions{})
		echoOnce(t, t.Context(), small.client, small.server)
	})
}
