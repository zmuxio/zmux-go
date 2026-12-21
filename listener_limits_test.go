package zmux

import (
	"context"
	"errors"
	"net"
	"reflect"
	"runtime"
	"testing"
	"testing/synctest"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/setting"
)

func TestListenerSetLimitsResumesFundedStagedUni(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Windows: Windows{InitialConnectionReceiveWindow: core.MinConnWindow}, MaxIncomingStreams: -1}
		l := mustNewListener(&ListenerConfig{Config: cfg, MemoryBudget: NewMemoryBudget(16 << 20)})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		handled := make(chan error, 1)
		go func() { handled <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		c, err := Start(t.Context(), NetPipe(a), RoleClient, &Config{Runtime: RuntimeConfig{ClockDomain: cfg.Runtime.ClockDomain}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { c.Abort(0, ""); _ = c.Wait() }()
		if err := <-handled; err != nil {
			t.Fatal(err)
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { s.Abort(0, ""); _ = s.Wait() }()
		synctest.Wait()

		if err := l.cfg.MemoryBudget.SetLimit(l.Adapter().MemoryUsed()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		accepted := make(chan error, 1)
		go func() { _, err := s.AcceptUni(ctx); accepted <- err }()
		synctest.Wait()
		if wait := lockedValue(s, s.s.MemoryWait).Slots[1]; wait == nil {
			t.Fatal("first accept did not wait for budget")
		}
		if err := l.cfg.MemoryBudget.SetLimit(16 << 20); err != nil {
			t.Fatal(err)
		}
		lim := l.Limits()
		lim.SessionReceiveGrowthLimit = -9
		if err := l.SetLimits(lim); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if l.Limits().SessionReceiveGrowthLimit != -1 {
			t.Fatal("negative growth cap did not resolve to unlimited")
		}
		var streams [17]*SendStream
		for i := range streams {
			streams[i], err = c.TryOpenUni()
			if err != nil {
				t.Fatalf("open %d after SetLimits, without peer traffic: %v", i+1, err)
			}
		}
		runtime.KeepAlive(streams)
		cancel()
		if err := <-accepted; !errors.Is(err, context.Canceled) {
			t.Fatalf("accept returned %v without an opened stream on the wire", err)
		}
	})
}

// SetLimits validates, fills defaults, reaches the slot table and trims
// the suspension list at once.
func TestListenerSetLimits(t *testing.T) {
	l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{MaxSuspended: 3}})
	defer func() { _ = l.Close() }()
	if got := l.Limits(); got.MaxSuspended != 3 || got.FirstRecordTimeout != DefaultFirstRecordTimeout {
		t.Fatalf("initial %+v", got)
	}
	if err := l.SetLimits(ListenerLimits{MaxPendingPerSource: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid: %v", err)
	}
	if l.Limits().MaxSuspended != 3 {
		t.Fatal("invalid limits changed the listener")
	}
	a, b, c := &Conn{}, &Conn{}, &Conn{}
	for _, x := range []*Conn{a, b, c} {
		l.sessionSuspended(x)
	}
	r, err := ListenerLimits{MaxPending: 7, MaxSuspended: 1, FirstRecordTimeout: -1}.resolve()
	if err != nil {
		t.Fatal(err)
	}
	// SetLimits closes these; the stand-ins have no session to close.
	if over := l.applyLimits(&r); len(over) != 2 || over[0].c != a || over[1].c != b {
		t.Fatalf("over %v", over)
	}
	l.suspMu.Lock()
	n, head := l.suspN, l.suspHead
	l.suspMu.Unlock()
	if n != 1 || head != c {
		t.Fatalf("suspended %d, head %p", n, head)
	}
	l.pmu.Lock()
	total, per := l.pending.MaxTotal, l.pending.MaxPerSource
	l.pmu.Unlock()
	if total != 7 || per != core.DefaultMaxPendingPerSource || l.Limits().FirstRecordTimeout != -1 || l.lim.Load().firstRecord() != setting.NoTimeout {
		t.Fatalf("pending %d/%d, limits %+v", total, per, l.Limits())
	}
	if l.budget.Limit() != 1<<30 {
		t.Fatalf("budget %d", l.budget.Limit())
	}
}

// A lowered MemoryBudget starts pressure at once; unlimited ends it.
func TestListenerSetMemoryBudget(t *testing.T) {
	l := mustNewListener(&ListenerConfig{})
	defer func() { _ = l.Close() }()
	if !l.budget.TryCharge(4096) {
		t.Fatal("test budget rejected 4096 bytes")
	}
	original := l.Limits()
	if err := l.cfg.MemoryBudget.SetLimit(1024); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("limit below commitment: %v", err)
	}
	if l.budget.Pressure() || !reflect.DeepEqual(l.Limits(), original) {
		t.Fatal("rejected limits changed the listener")
	}
	if err := l.cfg.MemoryBudget.SetLimit(-1); err != nil {
		t.Fatal(err)
	}
	if l.budget.Pressure() || l.cfg.MemoryBudget.Limit() != -1 {
		t.Fatalf("pressure %v, limits %+v", l.budget.Pressure(), l.Limits())
	}
}

func TestListenerPendingPerSourceMinimum(t *testing.T) {
	if l, err := NewListener(&ListenerConfig{Limits: ListenerLimits{MaxPendingPerSource: 1}}); !errors.Is(err, ErrInvalidConfig) {
		if l != nil {
			_ = l.Close()
		}
		t.Fatalf("source limit of one: %v", err)
	}
	l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{MaxPendingPerSource: 2}})
	defer func() { _ = l.Close() }()
	lim := l.Limits()
	if lim.MaxPendingPerSource != 2 {
		t.Fatalf("minimum limit changed: %+v", lim)
	}
	lim.MaxPendingPerSource = 1
	if err := l.SetLimits(lim); !errors.Is(err, ErrInvalidConfig) || l.Limits().MaxPendingPerSource != 2 {
		t.Fatalf("lowered limit committed: %+v, %v", l.Limits(), err)
	}
}
