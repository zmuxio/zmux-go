package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

type layerWriteCloser struct {
	io.WriteCloser
	closes int
}

func (w *layerWriteCloser) Close() error {
	w.closes++
	return w.WriteCloser.Close()
}

func TestWrapSuccessAfterInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		raw := newCountingCarrier()
		var outer layerWriteCloser
		l := mustNewListener(&ListenerConfig{WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			outer.WriteCloser = p.W
			p.W = &outer
			cancel()
			<-raw.done
			// A layer can also abort a lower write before returning it.
			if abort, ok := outer.WriteCloser.(adapter.Aborter); ok {
				abort.Abort(ctx.Err())
			}
			return p, nil
		})})
		defer func() { _ = l.Close() }()
		if err := l.HandlePipe(ctx, raw.pipe(), PipeHint{}); !errors.Is(err, context.Canceled) || outer.closes != 1 {
			t.Fatalf("setup %v, outer closes %d", err, outer.closes)
		}
		raw.checkOnce(t)
		checkPendingEmpty(t, l)
	})
}

type takingReader struct {
	io.ReadCloser
	calls int
	fail  bool
}

func (r *takingReader) CarrierTaken() {
	r.calls++
	if r.fail || r.calls > 1 {
		panic("unexpected take")
	}
}

func TestWrapperTakesReceiverOnce(t *testing.T) {
	for _, name := range []string{"write only", "stall", "panic"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				l := mustNewListener(&ListenerConfig{Config: bubbleConfig(), WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
					if name == "stall" {
						return PipeIO{}, &RejectError{Reason: "refuse"}
					}
					p.W = &layerWriteCloser{WriteCloser: p.W}
					return p, nil
				})})
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				r := &takingReader{ReadCloser: b, fail: name == "panic"}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, PipeIO{R: r, W: b}, PipeHint{}) }()
				if name != "stall" {
					c, err := Start(ctx, NetPipe(a), RoleClient, bubbleConfig())
					if name == "write only" {
						if err != nil {
							t.Fatal(err)
						}
						s, err := l.Accept(ctx)
						if err != nil {
							t.Fatal(err)
						}
						c.Abort(0, "")
						s.Abort(0, "")
						<-s.Done()
						<-c.Done()
					} else if c != nil {
						_ = c.Wait()
					}
				}
				err := <-done
				cancel()
				synctest.Wait()
				if r.calls != 1 || (err == nil) != (name == "write only") || l.budget.Used() != 0 {
					t.Fatalf("taken %d, setup %v, retained %d", r.calls, err, l.budget.Used())
				}
				checkPendingEmpty(t, l)
			})
		})
	}
}

type establishedWriter struct{ io.WriteCloser }

func (establishedWriter) RecordMode() RecordMode { return RecordTrusted }
func (establishedWriter) ExportKeyingMaterial(_ string, _ []byte, n int) ([]byte, error) {
	return make([]byte, n), nil
}

func customEstablish(_ context.Context, p PipeIO, h PipeHint) (PipeIO, error) {
	p.W = establishedWriter{p.W}
	h.Setup.Authenticate(p)
	return p, nil
}

func TestDeclaredEstablishFailsBeforeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		denied := errors.New("denied")
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{FirstRecordTimeout: -1}, WrapPipe: WrapPipeFunc(customEstablish),
			SessionConfig: func(context.Context, *SessionRequest) (*Config, error) { return nil, denied }})
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		if err := l.HandlePipe(ctx, raw.pipe(), PipeHint{}); !errors.Is(err, denied) || ctx.Err() != nil || raw.writes.Load() != 0 {
			t.Fatalf("setup %v, ctx %v, writes %d", err, ctx.Err(), raw.writes.Load())
		}
		raw.checkOnce(t)
	})
}

func TestEstablishedFirstRecordProtocolClose(t *testing.T) {
	for _, first := range [][]byte{{0}, {2}, {22, 0xba, 5, 0xa1, 0xc9}} {
		synctest.Test(t, func(t *testing.T) {
			l := mustNewListener(&ListenerConfig{Config: bubbleConfig(), Limits: ListenerLimits{FirstRecordTimeout: -1}, WrapPipe: WrapPipeFunc(customEstablish)})
			defer func() { _ = l.Close() }()
			a, b := net.Pipe()
			defer func() { _ = a.Close() }()
			_ = a.SetDeadline(time.Now().Add(2 * time.Second))
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
			readParamsRecord(t, a)
			if _, err := a.Write(first); err != nil {
				t.Fatal(err)
			}
			want := []byte{4, 0x1c, byte(wire.ProtocolViolation), 0, 0}
			got := make([]byte, len(want))
			if _, err := io.ReadFull(a, got); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("prefix %x: close %x, %v", first, got, err)
			}
			_ = a.Close()
			if err := <-done; !errors.Is(err, errRejected) || l.budget.Used() != 0 {
				t.Fatalf("setup %v, retained %d", err, l.budget.Used())
			}
		})
	}
}

func TestOfferCopyCommitsOriginal(t *testing.T) {
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	defer func() { _ = l.Close() }()
	bp := l.newBootstrap(newAttachment(l, false))
	defer bp.discardTest()
	o, err := bp.replyOffer(t.Context(), nil, RecordTrusted, FramingByteStream, nil, new(SetupControl))
	if err != nil || len(o.Record()) == 0 {
		t.Fatal("no reply offer")
	}
	if err := o.Prepare(); err != nil {
		t.Fatal(err)
	}
	o.Commit()
	pending := bp.ticket
	err = bp.prepare(t.Context(), CarrierIdentity{})
	if err != nil || !bp.replied() || len(bp.offer.record) != len(o.Record()) || bp.ticket != pending {
		t.Fatalf("copied commit lost its offer: %v", err)
	}
	bp.dropCandidate()
	o.Commit()
	if bp.offer != nil {
		t.Fatal("a second Commit restored a released offer")
	}
}

func TestSharedOfferRejectsChangedParameters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		l := mustNewListener(&ListenerConfig{Config: &Config{MaxIncomingStreams: 16}, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			calls.Add(1)
			return &Config{MaxIncomingStreams: 7}, nil
		}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		readParamsRecord(t, a)
		if calls.Load() != 0 {
			t.Error("selected session before classification")
		}
		cfg := core.DefaultConfig()
		rec, e := paramsRecordBytes(&cfg.Local, core.FramingBytes)
		if e != nil {
			t.Fatal(e)
		}
		if _, err := a.Write(rec); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(a)
		if err != nil || !bytes.Equal(got, []byte{4, 0x1c, byte(wire.ConnectionRefused), 0, 0}) {
			t.Fatalf("close %x, %v", got, err)
		}
		if err := <-done; !errors.Is(err, ErrInvalidConfig) || calls.Load() != 1 || l.budget.Used() != 0 {
			t.Fatalf("setup %v, calls %d, retained %d", err, calls.Load(), l.budget.Used())
		}
	})
}

// A planned write binds as a sent one: a conflicting selection is refused
// even while shaping still delays the write.
func TestPlannedOfferRejectsChangedParameters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, MaxIncomingStreams: 16, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
			return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { p.Delay = time.Second }}
		}}}}
		l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			return &Config{MaxIncomingStreams: 7}, nil
		}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		g := &gatedParameters{Conn: b, release: make(chan struct{})}
		close(g.release)
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(g), PipeHint{}) }()
		if _, err := a.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("setup %v", err)
		}
		synctest.Wait()
		if g.calls.Load() != 0 || l.Stats().Sessions != 0 || l.budget.Used() != 0 {
			t.Errorf("writes %d, sessions %d, retained %d", g.calls.Load(), l.Stats().Sessions, l.budget.Used())
		}
		checkPendingEmpty(t, l)
	})
}

func TestHandshakeHostClockTranslation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Now().Add(24 * time.Hour))
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}, Security: SecurityConfig{EarlyData: EarlyData{ReturnBeforeEstablished: true}}}
		raw := newCountingCarrier()
		p := raw.pipe()
		p.HandshakeWrites[0] = shaping.HandshakeWrite{At: time.Now(), Baseline: 10000}
		c, err := Start(t.Context(), p, RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { c.Abort(0, ""); clk.Advance(time.Minute); <-c.Done() }()
		if got := c.Shaping().Readings().Accounts["ongoing"].BaselineBytes; got < 10000 {
			t.Fatalf("recent host-clock write outside session window: %d", got)
		}
	})
}

func TestBinderOnceAndPanicIsolation(t *testing.T) {
	for _, fault := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			c, s, _ := shapedPair(t, &Config{}, false)
			var calls int
			err := c.Shaping().SetShaper(&ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
				return &bindShaper{fnShaper: &fnShaper{}, bind: func(*shaping.Installed) bool {
					calls++
					if fault {
						panic("bind")
					}
					return calls == 1
				}}
			}})
			if err != nil || calls != 1 || (c.Shaping().Stats().Faults == 1) != fault {
				t.Fatalf("fault %v, calls %d, stats %+v, err %v", fault, calls, c.Shaping().Stats(), err)
			}
			transfer(t, c, s, 32)
		})
	}
}

func TestShutdownRefusesEstablishedCarrier(t *testing.T) {
	for _, phase := range []string{"present", "read"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := mustNewListener(&ListenerConfig{Config: bubbleConfig(), WrapPipe: WrapPipeFunc(customEstablish)})
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				done := make(chan error, 1)
				resume := make(chan struct{})
				owner := newAttachment(l, false)
				owner.pipe = owned(NetPipe(b))
				if phase == "present" {
					// Hold the cancellation check between installing the writer and reading.
					owner.parentsEnded = func() bool {
						if owner.boot.phase == bootInstalled {
							<-resume
							return true
						}
						return false
					}
				}
				go func() { defer owner.release(); done <- l.handleAdmitted(t.Context(), PipeHint{}, owner) }()
				readParamsRecord(t, a)
				synctest.Wait()
				if err := l.Shutdown(t.Context(), 0, "exit"); err != nil {
					t.Fatal(err)
				}
				close(resume)
				want := []byte{8, 0x1c, byte(wire.ConnectionRefused), 0, 4, 'e', 'x', 'i', 't'}
				got := make([]byte, len(want))
				if _, err := io.ReadFull(a, got); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("close %x, %v", got, err)
				}
				_ = a.Close()
				if err := <-done; !errors.Is(err, errRefused) || l.Stats().Refused != 1 {
					t.Fatalf("setup %v, stats %+v", err, l.Stats())
				}
			})
		})
	}
}
