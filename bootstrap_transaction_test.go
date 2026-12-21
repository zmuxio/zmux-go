package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

func peerParameters(t *testing.T) []byte {
	t.Helper()
	params := core.DefaultConfig().Local
	b, err := paramsRecordBytes(&params, core.FramingBytes)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type gatedParameters struct {
	net.Conn
	release chan struct{}
	outcome string
	calls   atomic.Int32
}

func (p *gatedParameters) Write(b []byte) (int, error) {
	if p.calls.Add(1) == 1 {
		<-p.release
		switch p.outcome {
		case "zero":
			return 0, io.ErrClosedPipe
		case "partial":
			return 3, io.ErrClosedPipe
		case "terminal":
			return len(b), io.ErrClosedPipe
		}
	}
	return len(b), nil
}

func TestBootstrapPublicationRequiresBothParameters(t *testing.T) {
	for _, outcome := range []string{"success", "early", "zero", "partial", "terminal", "cancel", "close"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var attached atomic.Int32
				l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Security: SecurityConfig{EarlyData: EarlyData{ReturnBeforeEstablished: outcome == "early"}}}, OnPipeAttached: func(*Conn, *Pipe) { attached.Add(1) }})
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				g := &gatedParameters{Conn: b, release: make(chan struct{}), outcome: outcome}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, NetPipe(g), PipeHint{}) }()
				if _, err := a.Write(peerParameters(t)); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				l.pmu.Lock()
				pending := l.pending.Total()
				l.pmu.Unlock()
				if l.Stats().Sessions != 0 || attached.Load() != 0 || len(l.accept) != 0 || pending != 1 || g.calls.Load() != 1 {
					t.Errorf("blocked writer: sessions %d, callbacks %d, queued %d, pending %d, writes %d", l.Stats().Sessions, attached.Load(), len(l.accept), pending, g.calls.Load())
				}
				switch outcome {
				case "cancel":
					cancel()
				case "close":
					_ = l.Close()
				}
				synctest.Wait()
				close(g.release)
				err := <-done
				synctest.Wait()
				success := outcome == "success" || outcome == "early"
				if (err == nil) != success || (l.Stats().Sessions == 1) != success || (attached.Load() == 1) != success {
					t.Errorf("outcome %v, sessions %d, callbacks %d", err, l.Stats().Sessions, attached.Load())
				}
				if len(l.accept) > 0 {
					c, err := l.Accept(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					c.Abort(0, "")
				}
				_ = a.Close()
			})
		})
	}
}

func TestBootstrapAdapterOrigins(t *testing.T) {
	for _, kind := range []string{"request", "stream"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := timeshim.NewFake(time.Unix(1, 0))
				start := clk.Now()
				var first time.Time
				l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}, Limits: ListenerLimits{FirstRecordTimeout: 3 * time.Second, HandshakeTimeout: 1500 * time.Millisecond},

					Admission: &Admission{PeekTimeout: 5 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision { clk.Advance(time.Second); return Decision{} }},
					WrapPipe: WrapPipeFunc(func(ctx context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
						first, _ = ctx.Deadline()
						return p, nil
					}),
					SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
						return &Config{}, nil
					}})
				defer func() { _ = l.Close() }()
				var a *Arrival
				raw := newCountingCarrier()
				p := raw.pipe()
				p.R = io.NopCloser(bytes.NewReader(peerParameters(t)))
				if kind == "request" {
					var ok bool
					a, ok = l.Adapter().AdmitRequest(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", http.NoBody), nil, nil)
					if !ok {
						t.Fatal("request rejected")
					}
					if err := a.PrepareCarrier(t.Context(), func(context.Context) error { clk.Advance(time.Second); return nil }); err != nil {
						t.Fatal(err)
					}
				} else {
					var err error
					a, err = l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
					if err != nil {
						t.Fatal(err)
					}
					if err = a.PrepareCarrier(t.Context(), func(context.Context) error { return nil }); err != nil {
						t.Fatal(err)
					}
					var ok bool
					p, ok = a.AdmitFirst(t.Context(), func(context.Context) (PipeIO, error) { clk.Advance(time.Second); return p, nil })
					if !ok {
						t.Fatal("first stream rejected")
					}
				}
				defer a.Release()
				done := make(chan error, 1)
				go func() { done <- a.HandlePipe(t.Context(), p, PipeHint{}) }()
				synctest.Wait()
				want := start.Add(4 * time.Second)
				if kind == "stream" {
					want = start.Add(5 * time.Second)
				}
				if !first.Equal(want) {
					t.Errorf("first deadline %v, want %v", first, want)
				}
				select {
				case err := <-done:
					if !errors.Is(err, ErrHandshakeTimeout) {
						t.Errorf("got %v", err)
					}
				default:
					t.Error("session deadline restarted")
					_ = l.Close()
					_ = raw.Close()
					clk.Advance(time.Minute)
				}
			})
		})
	}
}

// The stream wait can start before or after QUIC handshake completion.
// In both orders the subsequent first read gets only the remaining time.
func TestBootstrapFirstStreamClock(t *testing.T) {
	for _, early := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var first time.Time
			l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}, Limits: ListenerLimits{FirstRecordTimeout: time.Second},
				WrapPipe: WrapPipeFunc(func(ctx context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
					first, _ = ctx.Deadline()
					return p, nil
				})})
			defer func() { _ = l.Close() }()
			a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			defer a.Release()
			ready := make(chan struct{})
			if !early {
				close(ready)
			}
			ctx := t.Context()
			a.HandshakePending(ready)
			raw := newCountingCarrier()
			start := time.Now()
			p, ok := a.AdmitFirst(ctx, func(context.Context) (PipeIO, error) {
				if early {
					time.Sleep(time.Second)
					close(ready)
					start = time.Now()
				}
				time.Sleep(750 * time.Millisecond)
				return raw.pipe(), nil
			})
			if !ok {
				t.Fatal("stream refused")
			}
			if err := a.HandlePipe(ctx, p, PipeHint{}); !errors.Is(err, errTimedOut) || first.Sub(start) != time.Second {
				t.Fatalf("first deadline after %v, %v", first.Sub(start), err)
			}
		})
	}
}

func TestDrainAtEstablishWithoutFirstRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{WrapPipe: WrapPipeFunc(customEstablish)})
		defer func() { _ = l.Close() }()
		l.Drain("")
		start := time.Now()
		raw := newCountingCarrier()
		err := l.HandlePipe(t.Context(), raw.pipe(), PipeHint{})
		synctest.Wait()
		if !errors.Is(err, errRefused) || time.Since(start) != 0 || raw.writes.Load() != 2 {
			t.Errorf("draining after %v: %v, writes %d", time.Since(start), err, raw.writes.Load())
		}
		_ = raw.Close()
		synctest.Wait()
		checkPendingEmpty(t, l)
	})
}

func TestBootstrapWithdrawDelayedPlan(t *testing.T) {
	for _, why := range []string{"cancel", "close", "deny", "adopted"} {
		t.Run(why, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
					return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { p.Delay = time.Millisecond; p.PadTo = 300 }}
				}}}}
				l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(ctx context.Context, _ *SessionRequest) (*Config, error) {
					if why == "adopted" {
						return nil, ctx.Err()
					}
					return nil, errRejected
				}})
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				g := &gatedParameters{Conn: b, release: make(chan struct{})}
				close(g.release)
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, NetPipe(g), PipeHint{}) }()
				synctest.Wait()
				switch why {
				case "cancel":
					cancel()
				case "close":
					_ = l.Close()
				case "deny", "adopted":
					if _, err := a.Write(peerParameters(t)); err != nil {
						t.Fatal(err)
					}
					if why == "adopted" {
						synctest.Wait()
						if len(l.registry.snapshot(false)) != 1 {
							t.Fatal("driver did not adopt delayed plan")
						}
						cancel()
					}
				}
				synctest.Wait()
				if g.calls.Load() != 0 || len(done) != 1 {
					t.Error("unsubmitted plan retained setup or wrote after withdrawal")
				}
				_ = a.Close()
				if err := <-done; err == nil {
					t.Error("accepted")
				}
				synctest.Wait()
				if g.calls.Load() != 0 || l.budget.Used() != 0 {
					t.Errorf("writes %d, retained %d", g.calls.Load(), l.budget.Used())
				}
				checkPendingEmpty(t, l)
			})
		})
	}
}

func TestBootstrapJoinReceiveOnlyTicket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Runtime.Accounting.Enabled = true
		e := newMemMPEnv(t, mpConfig(), cfg)
		p := e.addPipe(t, PipeOptions{Direction: DirectionSendOnly})
		synctest.Wait()
		peer, ok := e.server.Pipe(p.ID())
		if !ok {
			t.Fatal("missing join")
		}
		ticket, err := peer.Accounting()
		if err != nil {
			t.Fatal(err)
		}
		got := ticket.Snapshot()
		if len(got.Send) != 1 || got.Send[0].Retired.Records != 1 || got.Send[0].Retired.Bytes == 0 {
			t.Errorf("receive-only offer %+v", got.Send)
		}
	})
}

type earlyChannel struct {
	*chanConn
	registered atomic.Int32
	stopped    atomic.Int32
}

func (p *earlyChannel) ReceiveChannelDatagrams(deliver func([]byte)) func() {
	p.registered.Add(1)
	stop := p.chanConn.ReceiveChannelDatagrams(deliver)
	return func() { p.stopped.Add(1); stop() }
}

func TestBootstrapChannelBeforeOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := dgramCfg()
		cfg.Datagram.ReceiveQueue = 1
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.Runtime.Accounting.Enabled = true
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		left, right := newChanPair(a, b)
		s := &earlyChannel{chanConn: right}
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(s), PipeHint{}) }()
		readParamsRecord(t, a)
		if s.registered.Load() != 1 {
			t.Error("parameters preceded channel receiver")
		}
		for _, body := range []string{"first", "overflow"} {
			if err := left.SendChannelDatagram(wire.AppendChannelDatagram(nil, true, left.id, append([]byte{0, 0}, body...))); err != nil {
				t.Fatal(err)
			}
		}
		peer, err := cfg.coreSettings(core.RoleInitiator, core.RoleInitiator)
		if err != nil {
			t.Fatal(err)
		}
		peer.PresentParams(true)
		record, we := paramsRecordBytes(&peer.Local, core.FramingBytes)
		if we != nil {
			t.Fatal(we)
		}
		if _, err := a.Write(record); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		c, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if body, err := c.ReceiveDatagram(ctx); err != nil || string(body) != "first" {
			t.Errorf("early datagram %q, %v", body, err)
		}
		p, _ := c.Pipe(0)
		ticket, err := p.Accounting()
		if err != nil {
			t.Fatal(err)
		}
		c.Abort(0, "")
		_ = a.Close()
		got, err := ticket.Wait(t.Context())
		if err != nil || got.Receive[0].Retired.ChannelDatagrams != 2 || s.registered.Load() != 1 || s.stopped.Load() != 1 {
			t.Fatalf("receiver %d/%d, %+v, %v", s.registered.Load(), s.stopped.Load(), got, err)
		}
	})
}

func TestBootstrapReceiveRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		wait := newAttachment(l, false)
		wait.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
		defer wait.release()
		wait.pipe = owned(NetPipe(b))
		wait.boot = l.newBootstrap(wait)
		defer wait.boot.discardTest()
		if err := wait.boot.establish(t.Context(), wait, CarrierIdentity{}); err != nil {
			t.Fatal(err)
		}
		readParamsRecord(t, a)
		if err := l.cfg.MemoryBudget.SetLimit(l.cfg.MemoryBudget.Used()); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- l.startSession(t.Context(), wait.pipe, nil, nil, wait) }()
		got, err := io.ReadAll(a)
		if setup := <-done; !errors.Is(setup, ErrMemoryBudget) || err != nil || !bytes.Equal(got, []byte{4, 0x1c, byte(wire.ConnectionRefused), 0, 0}) {
			t.Errorf("receive admission %v, close %x, %v", setup, got, err)
		}
		if st := l.Stats(); st.Refused != 1 || st.Rejected != 0 {
			t.Errorf("refused/rejected %d/%d", st.Refused, st.Rejected)
		}
	})
}

type countingMessageWriter struct{ *countingCarrier }

func (w countingMessageWriter) WriteMessage(p []byte) error {
	_, err := w.Write(p)
	return err
}

func TestBootstrapSplitFraming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
		defer func() { _ = l.Close() }()
		const token = "AAAAAAAAAAAAAAAAAAAAAA"
		r, w := newCountingCarrier(), newCountingCarrier()
		done := make(chan error, 2)
		go func() { done <- l.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{Pair: token, Uplink: true}) }()
		go func() {
			done <- l.HandlePipe(t.Context(), PipeIO{W: countingMessageWriter{w}, Framing: FramingRecords}, PipeHint{Pair: token})
		}()
		synctest.Wait()
		if len(done) != 2 || w.writes.Load() != 0 {
			t.Errorf("mixed pair entered classification, writes %d", w.writes.Load())
			_ = l.Close()
		}
		for range 2 {
			if err := <-done; !errors.Is(err, errRejected) {
				t.Errorf("pair returned %v", err)
			}
		}
		r.checkOnce(t)
		w.checkOnce(t)
		if l.Stats().Rejected != 1 {
			t.Error("pair must count once")
		}
	})
}

type invalidValidator struct{ WrapPipeFunc }

func (invalidValidator) Validate() error { panic("private value") }

func TestBootstrapValidatorPanic(t *testing.T) {
	defer func() {
		if recover() != nil {
			t.Error("Validate panic escaped NewListener")
		}
	}()
	l, err := NewListener(&ListenerConfig{WrapPipe: invalidValidator{}})
	if l != nil || !errors.Is(err, ErrInvalidConfig) || strings.Contains(err.Error(), "private value") {
		t.Fatalf("listener %v, err %v", l, err)
	}
}

func TestBootstrapClassificationBudget(t *testing.T) {
	l := mustNewListener(&ListenerConfig{MemoryBudget: NewMemoryBudget(1)})
	defer func() { _ = l.Close() }()
	raw := newCountingCarrier()
	err := l.HandlePipe(t.Context(), raw.pipe(), PipeHint{})
	if st := l.Stats(); !errors.Is(err, ErrMemoryBudget) || st.Refused != 1 || st.Rejected != 0 {
		t.Errorf("classification %v, refused/rejected %d/%d", err, st.Refused, st.Rejected)
	}
	raw.checkOnce(t)
}
