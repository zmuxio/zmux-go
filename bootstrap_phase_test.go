package zmux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/shaping"
)

func TestBootstrapZeroClockOrigins(t *testing.T) {
	for _, mode := range []string{"shared", "paired", "commit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := timeshim.NewFake(time.Time{})
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
					clk.Advance(time.Second)
					return &Config{}, nil
				}}
				if mode == "commit" {
					cfg.WrapPipe = WrapPipeFunc(customEstablish)
				}
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				raw := newCountingCarrier()
				p := PipeIO{R: io.NopCloser(bytes.NewReader(peerParameters(t))), W: raw}
				var hint PipeHint
				if mode == "paired" {
					hint.Pair = "AAAAAAAAAAAAAAAAAAAAAA"
					first := make(chan error, 1)
					go func() { first <- l.HandlePipe(t.Context(), PipeIO{R: p.R}, PipeHint{Pair: hint.Pair, Uplink: true}) }()
					synctest.Wait()
					p.R = nil
					defer func() {
						if err := <-first; !errors.Is(err, ErrHandshakeTimeout) {
							t.Errorf("uplink: %v", err)
						}
					}()
				}
				err := l.HandlePipe(t.Context(), p, hint)
				synctest.Wait()
				if !errors.Is(err, ErrHandshakeTimeout) || l.Stats().Sessions != 0 || l.Stats().TimedOut != 1 || l.Stats().Rejected != 0 {
					t.Errorf("expired selection: %v, stats %+v", err, l.Stats())
				}
				raw.checkOnce(t)
				checkPendingEmpty(t, l)
			})
		})
	}
}

func TestFirstStreamZeroClock(t *testing.T) {
	for _, waiting := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			clk := timeshim.NewFake(time.Time{})
			l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second, FirstRecordTimeout: 5 * time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}})
			defer func() { _ = l.Close() }()
			a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Release()
			ready := make(chan struct{})
			if !waiting {
				close(ready)
			}
			raw := newCountingCarrier()
			ctx := t.Context()
			a.HandshakePending(ready)
			p, ok := a.AdmitFirst(ctx, func(bound context.Context) (PipeIO, error) {
				if waiting {
					close(ready)
					synctest.Wait()
				}
				clk.Advance(2 * time.Second)
				return PipeIO{R: raw}, bound.Err()
			})
			if !ok {
				t.Fatalf("first stream refused: %+v", l.Stats())
			}
			done := make(chan error, 1)
			go func() { done <- a.HandlePipe(ctx, p, PipeHint{}) }()
			synctest.Wait()
			clk.Advance(3 * time.Second)
			synctest.Wait()
			if l.Stats().TimedOut != 1 {
				t.Errorf("first record deadline lost: %+v", l.Stats())
			}
			_ = l.Close()
			clk.Advance(10 * time.Second)
			if err := <-done; err == nil {
				t.Error("an expired first record succeeded")
			}
		})
	}
}

func TestPairDeadlineBeforeTimerWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := &skewClock{Fake: timeshim.NewFake(time.Time{})}
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}})
		defer func() { _ = l.Close() }()
		const token = "AAAAAAAAAAAAAAAAAAAAAA"
		up, down := newCountingCarrier(), newCountingCarrier()
		one, two := make(chan error, 1), make(chan error, 1)
		go func() { one <- l.HandlePipe(t.Context(), PipeIO{R: up}, PipeHint{Pair: token, Uplink: true}) }()
		synctest.Wait()
		// Move the verdict clock alone. The first waiter's timer is still asleep.
		clk.skew.Store(int64(time.Second))
		go func() { two <- l.HandlePipe(t.Context(), PipeIO{W: down}, PipeHint{Pair: token}) }()
		synctest.Wait()
		if l.Stats().TimedOut != 1 || up.closes.Load() != 1 || down.writes.Load() != 0 {
			t.Errorf("late pair: %+v, closes %d, writes %d", l.Stats(), up.closes.Load(), down.writes.Load())
		}
		_ = l.Close()
		clk.Advance(time.Minute)
		if err := <-one; !errors.Is(err, errTimedOut) {
			t.Errorf("first half: %v", err)
		}
		if err := <-two; err == nil {
			t.Error("the second half completed an expired pair")
		}
		up.checkOnce(t)
		down.checkOnce(t)
		checkPendingEmpty(t, l)
	})
}

func TestUpgradeBeforeFirstStream(t *testing.T) {
	for _, mode := range []string{"direct", "head", "defer"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := timeshim.NewFake(time.Time{})
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second, FirstRecordTimeout: 5 * time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}}
				if mode != "direct" {
					cfg.Admission = &Admission{PeekTimeout: 3 * time.Second, Decide: func(_ context.Context, info CarrierInfo, _ []byte) Decision {
						if mode == "defer" && info.Stage == StageHead {
							return Decision{Verdict: VerdictDefer}
						}
						return Decision{Verdict: VerdictAccept}
					}}
				}
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				a, ok := l.Adapter().AdmitUpgrade(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", http.NoBody), nil, nil)
				if !ok {
					t.Fatal("upgrade rejected")
				}
				defer a.Release()
				err := a.PrepareCarrier(t.Context(), func(context.Context) error {
					clk.Advance(800 * time.Millisecond)
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				start := clk.Now()
				want := start.Add(cfg.Limits.FirstRecordTimeout)
				if mode == "defer" {
					want = time.Time{}.Add(3 * time.Second)
				}
				raw := newCountingCarrier()
				_, ok = a.AdmitFirst(t.Context(), func(bound context.Context) (PipeIO, error) {
					if d, _ := bound.Deadline(); !d.Equal(want) {
						t.Errorf("stream deadline %v, want %v", d, want)
					}
					clk.Advance(400 * time.Millisecond)
					return raw.pipe(), bound.Err()
				})
				if !ok || !a.first.clock.exchange.Equal(start) {
					t.Errorf("stream lost upgrade origin: accepted %t, stats %+v", ok, l.Stats())
				}
			})
		})
	}
}

type blockedHandshakeClose struct {
	*countingCarrier
	failed, closing, release chan struct{}
}

func (*blockedHandshakeClose) HandshakeComplete() <-chan struct{} { return nil }
func (h *blockedHandshakeClose) HandshakeFailed() <-chan struct{} { return h.failed }
func (h *blockedHandshakeClose) Close() error {
	close(h.closing)
	<-h.release
	return h.countingCarrier.Close()
}

func TestOuterFailureWithdrawsBeforeClose(t *testing.T) {
	for _, failure := range []string{"failed", "deadline", "late timer"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := &skewClock{Fake: timeshim.NewFake(time.Time{})}
				l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Millisecond}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
					return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { p.Delay = 2 * time.Millisecond }}
				}}}}})
				defer func() { _ = l.Close() }()
				h := &blockedHandshakeClose{newCountingCarrier(), make(chan struct{}), make(chan struct{}), make(chan struct{})}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(t.Context(), PipeIO{R: h, W: h}, PipeHint{}) }()
				synctest.Wait()
				switch failure {
				case "failed":
					close(h.failed)
				case "deadline":
					clk.Advance(time.Millisecond)
				case "late timer":
					clk.skew.Store(int64(time.Millisecond))
					clk.Advance(2 * time.Millisecond)
				}
				<-h.closing
				clk.Advance(2 * time.Millisecond)
				synctest.Wait()
				close(h.release)
				err := <-done
				synctest.Wait()
				want := ListenerStats{TimedOut: 1, PeakPending: 1}
				if failure == "failed" {
					want = ListenerStats{SetupFailures: 1, PeakPending: 1}
				}
				if err == nil || h.writes.Load() != 0 || l.Stats() != want || l.budget.Used() != 0 {
					t.Errorf("setup %v, writes %d, stats %+v, memory %d", err, h.writes.Load(), l.Stats(), l.budget.Used())
				}
				h.checkOnce(t)
				checkPendingEmpty(t, l)
			})
		})
	}
}

func TestBootstrapNoWriterRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Unix(1, 0))
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}, WrapPipe: WrapPipeFunc(customEstablish)})
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		p := raw.pipe()
		p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Extra: 1}
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), p, PipeHint{}) }()
		synctest.Wait()
		if len(done) != 1 {
			t.Error("rejection waited for a nonexistent parameters write")
			clk.Advance(time.Minute)
		}
		if err := <-done; !errors.Is(err, errHandshakePayment) {
			t.Fatal(err)
		}
		synctest.Wait()
		raw.checkOnce(t)
		if raw.writes.Load() != 0 || l.budget.Used() != 0 {
			t.Errorf("writes %d, memory %d", raw.writes.Load(), l.budget.Used())
		}
		checkPendingEmpty(t, l)
	})
}

func TestBootstrapResponseUsesSessionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Time{}.Add(-2 * time.Second))
		l := mustNewListener(&ListenerConfig{
			Limits: ListenerLimits{HandshakeTimeout: 2 * time.Second},
			Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}},
			SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
				return &Config{}, nil
			},
		})
		defer func() { _ = l.Close() }()
		a := newAttachment(l, false)
		defer a.release()
		a.clock.outerComplete(clk.Now())
		a.policy.draining = true // a refusal must also commit the response head
		called := false
		a.head = func(ctx context.Context) error {
			called = true
			if due, ok := ctx.Deadline(); !ok || !due.Equal(time.Time{}) {
				t.Errorf("unexpected head deadline %v (%v)", due, ok)
			}
			return nil
		}
		clk.Advance(time.Second)
		bp := l.newBootstrap(a)
		defer bp.discardTest()
		if err := bp.establish(t.Context(), a, CarrierIdentity{Info: new(CarrierInfo)}); !errors.Is(err, errRefused) || !called {
			t.Errorf("head after outer handshake: called %v, err %v", called, err)
		}
	})
}

// lateHandshakeHalf ignores its context and fails after took.
type lateHandshakeHalf struct {
	*countingCarrier
	took time.Duration
}

func (h *lateHandshakeHalf) HandshakeContext(context.Context) error {
	time.Sleep(h.took)
	return io.ErrUnexpectedEOF
}

// Every setup deadline counts in TimedOut, wherever setup stands when it
// expires: in the outer handshake, before the first record, inside a
// transform's handshake, or in the session handshake. The listener's clock
// decides, not the error a handshake ended with.
func TestSetupDeadlinesCountTimedOut(t *testing.T) {
	cases := []struct {
		name string
		cfg  func(*ListenerConfig)
		pipe func(*testing.T, *countingCarrier) PipeIO
		want error
	}{
		{"TLS handshake", func(*ListenerConfig) {}, func(t *testing.T, raw *countingCarrier) PipeIO {
			t.Helper()
			x, y := net.Pipe()
			t.Cleanup(func() { _ = y.Close() })
			return PipeIO{R: tls.Server(x, &tls.Config{}), W: raw}
		}, errTimedOut},
		{"late handshake error", func(*ListenerConfig) {}, func(_ *testing.T, raw *countingCarrier) PipeIO {
			return PipeIO{R: &lateHandshakeHalf{raw, 2 * time.Second}, W: raw}
		}, errTimedOut},
		{"first record", func(*ListenerConfig) {}, func(_ *testing.T, raw *countingCarrier) PipeIO { return raw.pipe() }, errTimedOut},
		{"transform handshake", func(cfg *ListenerConfig) {
			cfg.WrapPipe = WrapPipeFunc(func(ctx context.Context, _ PipeIO, h PipeHint) (PipeIO, error) {
				h.Setup.BeginHandshake()
				<-ctx.Done()
				return PipeIO{}, ctx.Err()
			})
		}, func(_ *testing.T, raw *countingCarrier) PipeIO { return raw.pipe() }, errTimedOut},
		{"session handshake", func(cfg *ListenerConfig) {
			cfg.SessionConfig = func(context.Context, *SessionRequest) (*Config, error) {
				time.Sleep(time.Minute)
				return &Config{}, nil
			}
		}, func(t *testing.T, raw *countingCarrier) PipeIO {
			t.Helper()
			return PipeIO{R: io.NopCloser(bytes.NewReader(peerParameters(t))), W: raw}
		}, ErrHandshakeTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second, FirstRecordTimeout: time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}}
				tc.cfg(cfg)
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				raw := newCountingCarrier()
				err := l.HandlePipe(t.Context(), tc.pipe(t, raw), PipeHint{})
				synctest.Wait()
				st := l.Stats()
				if !errors.Is(err, tc.want) || st.TimedOut != 1 || st.Rejected != 0 || st.SetupFailures != 0 {
					t.Errorf("%v, stats %+v", err, st)
				}
				checkPendingEmpty(t, l)
			})
		})
	}
}
