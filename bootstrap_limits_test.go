package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

type bootstrapCapture struct{ bytes.Buffer }

func (*bootstrapCapture) Close() error                  { return nil }
func (w *bootstrapCapture) WriteMessage(p []byte) error { _, err := w.Write(p); return err }
func (w *bootstrapCapture) pipe(input []byte) PipeIO {
	return PipeIO{R: io.NopCloser(bytes.NewReader(input)), W: w}
}

func TestSharedWriteDeadlineDuringSelection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: func(ShapedPipe) shaping.Shaper {
			return &fnShaper{caps: shaping.CapPlan, plan: func(_ *shaping.RecordView, p *shaping.RecordPlan) { p.Delay = 2 * time.Millisecond }}
		}}}}
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Millisecond}, Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			<-time.After(3 * time.Millisecond)
			return cfg, nil
		}})
		defer func() { _ = l.Close() }()
		var w bootstrapCapture
		err := l.HandlePipe(t.Context(), w.pipe(peerParameters(t)), PipeHint{})
		synctest.Wait()
		if !errors.Is(err, ErrHandshakeTimeout) || w.Len() != 0 {
			t.Fatalf("selection: %v, wrote %d bytes", err, w.Len())
		}
	})
}

func TestBootstrapClassificationRefusals(t *testing.T) {
	for _, protocol := range []bool{false, true} {
		t.Run(map[bool]string{false: "budget", true: "protocol"}[protocol], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				input, code, want := peerParameters(t), wire.ConnectionRefused, ErrMemoryBudget
				var l *Listener
				if protocol {
					l = delayedBootstrapListener()
					input, code, want = []byte{0}, wire.ProtocolViolation, errFirstProtocol
				} else {
					l = mustNewListener(&ListenerConfig{MemoryBudget: NewMemoryBudget(256 << 10), Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}})
				}
				defer func() { _ = l.Close() }()
				var w bootstrapCapture
				err := l.HandlePipe(t.Context(), w.pipe(input), PipeHint{})
				synctest.Wait()
				if !errors.Is(err, want) || l.budget.Used() != 0 || !protocol && l.Stats().Refused != 1 {
					t.Fatalf("setup %v, held %d, refused %d", err, l.budget.Used(), l.Stats().Refused)
				}
				cls, n := core.Classify(w.Bytes(), MaxRecordSize)
				if cls != core.ClassSession || n <= 0 || !bytes.Equal(w.Bytes()[n:], []byte{4, 0x1c, byte(code), 0, 0}) {
					t.Errorf("want parameters and close %d, got %x", code, w.Bytes())
				}
			})
		})
	}
}

func TestSharedWriteChecksCarrier(t *testing.T) {
	for _, records := range []bool{false, true} {
		t.Run(map[bool]string{false: "accounting", true: "records"}[records], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
				var w bootstrapCapture
				p := w.pipe(peerParameters(t))
				if records {
					p.Framing = FramingRecords
				} else {
					cfg.Runtime.Accounting = AccountingPolicy{Enabled: true, Strict: true}
				}
				l := mustNewListener(&ListenerConfig{Config: cfg})
				defer func() { _ = l.Close() }()
				err := l.HandlePipe(t.Context(), p, PipeHint{})
				synctest.Wait()
				if err == nil || !records && !errors.Is(err, ErrAccountingSourceMissing) || w.Len() != 0 {
					t.Errorf("records=%v: %v, wrote %d bytes", records, err, w.Len())
				}
			})
		})
	}
}

func TestEarlyReturnSetupContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		raw := newCountingCarrier()
		c, err := Start(ctx, raw.pipe(), RoleClient, &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, Security: SecurityConfig{EarlyData: EarlyData{ReturnBeforeEstablished: true}}, Timeouts: Timeouts{HandshakeTimeout: -1}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { c.Abort(0, ""); _ = c.Wait() }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-c.Done():
		case <-time.After(time.Minute):
			t.Fatal("setup survived cancellation and linger")
		}
		_ = c.Wait()
		raw.checkOnce(t)
	})
}

func TestListenerDatagramDeadlineRange(t *testing.T) {
	cfg := new(Config)
	cfg.Datagram.Defaults.Deadline = Set(DatagramAfter(time.Duration(math.MaxInt64)))
	l, err := NewListener(&ListenerConfig{Config: cfg})
	if l != nil {
		_ = l.Close()
	}
	if err != nil {
		t.Fatalf("saturating deadline: %v", err)
	}
}
