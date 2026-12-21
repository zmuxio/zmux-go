package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/shaping"
)

func TestEstablishStallKeepsArrivalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{
			Limits:   ListenerLimits{HandshakeTimeout: 10 * time.Second},
			Config:   &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}},
			OnReject: func(RejectInfo) RejectAction { return RejectStall },
			WrapPipe: WrapPipeFunc(func(ctx context.Context, _ PipeIO, h PipeHint) (PipeIO, error) {
				h.Setup.BeginHandshake()
				time.Sleep(9 * time.Second)
				if ctx.Err() != nil {
					t.Error("early timeout")
				}
				return PipeIO{}, &RejectError{Profile: 1, Reason: "denied"}
			}),
		})
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		start := time.Now()
		if err := l.HandlePipe(t.Context(), raw.pipe(), PipeHint{}); !errors.Is(err, errRejected) {
			t.Fatal(err)
		}
		<-raw.done
		if elapsed := time.Since(start); elapsed != 10*time.Second {
			t.Errorf("stalled until %v from arrival", elapsed)
		}
		synctest.Wait()
		checkPendingEmpty(t, l)
		raw.checkOnce(t)
	})
}

func TestSharedParametersUseDispatchClock(t *testing.T) {
	t.Run("blocked write", func(t *testing.T) { checkDispatchClock(t, time.Unix(1, 0), 0) })
	t.Run("zero instant", func(t *testing.T) { checkDispatchClock(t, time.Time{}, 0) })
	t.Run("before session", func(t *testing.T) { checkDispatchClock(t, time.Unix(1, 0), time.Millisecond) })
}

func checkDispatchClock(t *testing.T, start time.Time, classificationDelay time.Duration) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		const floor = 4096
		clk := timeshim.NewFake(start)
		var planned atomic.Bool
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{
			Budget: func() shaping.Budget { return windowBudget(50000, floor, time.Second) },
			Factory: func(ShapedPipe) shaping.Shaper {
				return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) {
					if !planned.Swap(true) {
						p.PadTo = 300
					}
				}}
			},
		}}}
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: 30 * time.Second}, Config: cfg})
		defer func() { _ = l.Close() }()
		x, y := net.Pipe()
		defer func() { _ = x.Close() }()
		w := &deliverBeforeReturn{Conn: y, release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(w.release) })
		defer release()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(w), PipeHint{}) }()
		rec := readParamsRecord(t, x)
		if paramsPadding(rec) == 0 {
			t.Fatal("no padding")
		}
		clk.Advance(classificationDelay)
		if _, err := x.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(l.registry.snapshot(false)) != 1 {
			t.Fatal("no session for in-flight offer")
		}
		// Expire the ten-second window without moving host time.
		// For a dispatch just before creation, the charge belongs to
		// second -1 and must be gone in second 10.
		if classificationDelay != 0 {
			clk.Advance(10 * time.Second)
		} else {
			clk.Advance(11 * time.Second)
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		c, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Abort(0, "")
		if m := c.Shaping().Readings().Accounts["ongoing"]; m.Left != floor || m.ConsumedBytes == 0 || m.ReservedBytes != 0 {
			t.Errorf("offer charged at completion: %+v", m)
		}
		_ = x.Close()
		synctest.Wait()
		clk.Advance(time.Minute)
	})
}

type failingOffer struct {
	*countingCarrier
	err error
}

func (w *failingOffer) Write(p []byte) (int, error) {
	if w.err != nil {
		return len(p), w.err
	}
	return 1, nil
}

func TestJoinRetainsSharedWriteFailure(t *testing.T) {
	for _, failure := range []error{nil, io.ErrClosedPipe, context.Canceled} {
		synctest.Test(t, func(t *testing.T) {
			l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
			defer func() { _ = l.Close() }()
			raw := &failingOffer{newCountingCarrier(), failure}
			p := PipeIO{R: io.NopCloser(bytes.NewReader([]byte{2, 1, 0xff, 0})), W: raw}
			err := l.HandlePipe(t.Context(), p, PipeHint{})
			synctest.Wait()
			want := failure
			if want == nil {
				want = io.ErrShortWrite
			}
			if st := l.Stats(); !errors.Is(err, want) || errors.Is(err, ErrJoinTimeout) || st.Rejected != 1 || st.Refused != 0 || st.TimedOut != 0 || st.SetupFailures != 0 {
				t.Errorf("write failure %v: %v, stats %+v", want, err, st)
			}
			raw.checkOnce(t)
			checkPendingEmpty(t, l)
		})
	}
}

func TestClassifiedCancellationCountedOnce(t *testing.T) {
	for _, first := range [][]byte{{2, 1, 0xff, 0}, append([]byte{22, 0xba, 5, 0xa1, 0xc9}, make([]byte, 18)...)} {
		synctest.Test(t, func(t *testing.T) {
			l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}, WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, h PipeHint) (PipeIO, error) {
				h.Setup.Existing()
				return p, nil
			})})
			defer func() { _ = l.Close() }()
			a := newAttachment(l, false)
			defer a.release()
			raw := newCountingCarrier()
			a.pipe = owned(PipeIO{R: io.NopCloser(bytes.NewReader(first)), W: raw})
			a.parentsEnded = func() bool { return true }
			err := l.handleAdmitted(t.Context(), PipeHint{}, a)
			if st := l.Stats(); !errors.Is(err, context.Canceled) || st != (ListenerStats{Rejected: 1}) {
				t.Errorf("first %x: %v, stats %+v", first, err, st)
			}
			raw.checkOnce(t)
		})
	}
}

func TestListenerRejectsUnrepresentableBacklog(t *testing.T) {
	l, err := NewListener(&ListenerConfig{Backlog: math.MaxInt})
	if l != nil {
		_ = l.Close()
	}
	if l != nil || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("listener %v, error %v", l, err)
	}
}

// A session queued for Accept when the listener closes is abandoned once,
// with the identity SessionConfig saw; an accepted one never is.
func TestListenerCloseAbandonsBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		type call struct {
			src netip.AddrPort
			err error
		}
		calls := make(chan call, 4)
		l := mustNewListener(&ListenerConfig{Config: cfg, OnAbandon: func(id CarrierIdentity, err error) {
			calls <- call{id.Info.Source, err}
		}})
		defer func() { _ = l.Close() }()
		sources := []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.2:2")}
		var clients []*Conn
		defer func() {
			for _, c := range clients {
				c.Abort(0, "")
			}
		}()
		for _, src := range sources {
			x, y := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(t.Context(), NetPipe(y), PipeHint{Source: src}) }()
			c, err := Start(t.Context(), NetPipe(x), RoleClient, cfg)
			if err != nil {
				t.Fatal(err)
			}
			clients = append(clients, c)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Abort(0, "")
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(calls) != 1 {
			t.Fatalf("abandoned %d sessions", len(calls))
		}
		if c := <-calls; c.src != sources[1] || !errors.Is(c.err, net.ErrClosed) {
			t.Fatalf("abandoned %v for %v", c.src, c.err)
		}
		if st := l.Stats(); st.Sessions != 2 {
			t.Fatalf("stats %+v", st)
		}
	})
}
