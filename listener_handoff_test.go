package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/shaping"
)

func TestBootstrapExpiredBeforeAdoption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: time.Second}, Config: cfg})
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		wait := newAttachment(l, true)
		wait.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
		defer wait.release()
		wait.pipe = owned(raw.pipe())
		bp := l.newBootstrap(wait)
		wait.boot = bp
		defer bp.discardTest()
		if err := bp.establish(t.Context(), wait, CarrierIdentity{}); err != nil {
			t.Fatal(err)
		}
		// The setup clock alone judges the deadline until adoption; the
		// session takes it over then.
		time.Sleep(2 * time.Second)
		var state core.State
		bp.driver.c.locked(func() { state = bp.driver.c.s.State() })
		if state >= core.StateClosing {
			t.Fatal("provisional session judged the setup deadline")
		}
		err := l.startSession(t.Context(), wait.pipe, nil, nil, wait)
		synctest.Wait()
		if !errors.Is(err, ErrHandshakeTimeout) || len(l.registry.snapshot(false)) != 0 || wait.refs.Load() != 1 || l.budget.Used() != 0 {
			t.Fatalf("setup %v, sessions %d, references %d, retained %d", err, len(l.registry.snapshot(false)), wait.refs.Load(), l.budget.Used())
		}
		raw.checkOnce(t)
	})
}

func TestBootstrapChannelAccounting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := dgramCfg()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.Runtime.Accounting.Enabled = true
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		a, b := net.Pipe()
		client, server := newChanPair(a, b)
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, NetPipe(server), PipeHint{}) }()
		c, err := Start(ctx, NetPipe(client), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Abort(0, "")
		s, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Abort(0, "")
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if exchangeDatagrams(t, c, s, 1, 10) != 1 {
			t.Fatal("missing datagram")
		}
		var pd *pipeDrv
		s.peek(func() { pd = s.pipes.get(0) })
		s.Abort(0, "")
		totals, err := pd.end.accounting.Wait(ctx)
		if err != nil || totals.Receive[0].Retired.ChannelDatagrams != 1 || !pd.channel.accountingClosed {
			t.Fatalf("channel accounting %+v, closed %v, %v", totals, pd.channel.accountingClosed, err)
		}
	})
}

func TestSessionDeadlineIncludesSelection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{
			Limits:   ListenerLimits{HandshakeTimeout: 500 * time.Millisecond},
			Config:   &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}},
			WrapPipe: WrapPipeFunc(customEstablish),
			SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
				time.Sleep(time.Second)
				return &Config{}, nil
			},
		})
		defer func() { _ = l.Close() }()
		raw := newCountingCarrier()
		if err := l.HandlePipe(t.Context(), raw.pipe(), PipeHint{}); !errors.Is(err, ErrHandshakeTimeout) || raw.writes.Load() != 0 {
			t.Fatalf("expired session got %v, writes %d", err, raw.writes.Load())
		}
		raw.checkOnce(t)
		checkPendingEmpty(t, l)
	})
}

func TestDrainAfterSharedOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(nil)
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		readParamsRecord(t, a)
		l.Drain("maintenance")
		local := core.DefaultConfig().Local
		first, e := paramsRecordBytes(&local, core.FramingBytes)
		if e != nil {
			t.Fatal(e)
		}
		if _, err := a.Write(first); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, errRefused) {
			t.Fatalf("setup %v, expected refusal", err)
		}
		got, err := io.ReadAll(a)
		if err != nil || !bytes.Contains(got, []byte("maintenance")) {
			t.Fatalf("refusal %x, %v", got, err)
		}
		if class, _ := core.Classify(got, MaxRecordSize); class == core.ClassSession {
			t.Fatal("repeated parameters")
		}
	})
}

func TestSplitBootstrapAccounting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real), Accounting: AccountingPolicy{Enabled: true, Strict: true}}}})
		defer func() { _ = l.Close() }()
		const pair = "AAAAAAAAAAAAAAAAAAAAAA"
		up, read := net.Pipe()
		write, down := net.Pipe()
		recv, send := CarrierHalfSource{Route: "uplink"}, CarrierHalfSource{Route: "downlink"}
		writes := shaping.HandshakeWrites{paidWrite(shaping.Lightweight(), 17)}
		done := make(chan error, 2)
		go func() {
			done <- l.HandlePipe(t.Context(), PipeIO{R: read, ReceiveSource: recv}, PipeHint{Pair: pair, Uplink: true})
		}()
		go func() {
			done <- l.HandlePipe(t.Context(), PipeIO{W: write, SendSource: send, HandshakeWrites: writes}, PipeHint{Pair: pair})
		}()
		c, err := Start(t.Context(), PipeIO{R: down, W: up}, RoleClient, bubbleConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Abort(0, "")
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Abort(0, "")
		p, _ := s.Pipe(0)
		ticket, err := p.Accounting()
		if err != nil {
			t.Fatal(err)
		}
		snapshot := ticket.Snapshot()
		if snapshot.Receive[0].Source != recv || snapshot.Send[0].Source != send || s.Shaping().Readings().Accounts["handshake"].ConsumedBytes != 17 {
			t.Fatalf("accounting %+v, readings %+v", snapshot, s.Shaping().Readings())
		}
	})
}

func TestWrapperPreservesDirections(t *testing.T) {
	for _, change := range []func(*PipeIO){
		func(p *PipeIO) { p.R = nil },
		func(p *PipeIO) { p.W = nil },
	} {
		l := mustNewListener(&ListenerConfig{WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
			change(&p)
			return p, nil
		})})
		for _, split := range []bool{false, true} {
			r := newCountingCarrier()
			w := r
			if split {
				w = newCountingCarrier()
			}
			err := l.HandlePipe(t.Context(), PipeIO{R: r, W: w}, PipeHint{})
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("changed carrier: %v", err)
			}
			r.checkOnce(t)
			w.checkOnce(t)
		}
		_ = l.Close()
	}
}

type failedParameters struct {
	*countingCarrier
	result  string
	proceed chan struct{}
}

func (p *failedParameters) Write(b []byte) (int, error) {
	<-p.proceed
	switch p.result {
	case "complete":
		return len(b), io.ErrClosedPipe
	case "partial":
		return 3, io.ErrClosedPipe
	case "padding":
		return len(b) - 1, io.ErrClosedPipe
	default:
		panic("unknown progress")
	}
}

func TestSharedWriteFailureAccounting(t *testing.T) {
	for _, failure := range []string{"complete", "partial", "padding", "unknown"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real), Accounting: AccountingPolicy{Enabled: true}}}
				cfg.Shaping.Shaper = &ShapingPolicy{Factory: (&kindRecorder{padTo: 300}).factory}
				l := mustNewListener(&ListenerConfig{Config: cfg})
				defer func() { _ = l.Close() }()
				p := &failedParameters{countingCarrier: newCountingCarrier(), result: failure, proceed: make(chan struct{})}
				wait := newAttachment(l, true)
				wait.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
				defer wait.release()
				wait.pipe = owned(PipeIO{R: p, W: p})
				bp := l.newBootstrap(wait)
				defer bp.discardTest()
				if err := bp.sendShared(t.Context(), wait); err != nil {
					t.Fatal(err)
				}
				if err := bp.establish(t.Context(), wait, CarrierIdentity{}); err != nil {
					t.Fatal(err)
				}
				ticket := bp.driver.pd.end.accounting
				if st := bp.driver.c.Stats(); st.RecordsSent != 0 || st.BytesSent != 0 {
					t.Errorf("pending write counted %d records and %d bytes", st.RecordsSent, st.BytesSent)
				}
				if st := bp.driver.c.Observation().PipeStats(); len(st) != 1 || st[0].RecordsSent != 0 || st[0].BytesSent != 0 {
					t.Error("pending position visible in pipe totals")
				}
				close(p.proceed)
				synctest.Wait()
				got := ticket.Snapshot().Send[0]
				all := got.Active
				all.merge(got.Retired)
				want := RecordTotals{Imprecise: true}
				pad := uint64(paramsPadding(bp.offer.record))
				size := uint64(len(bp.offer.record))
				var base, paid, unresolved uint64
				switch failure {
				case "complete":
					want = RecordTotals{Bytes: size, Records: 1}
					base, paid = size-pad, pad
				case "partial":
					want = RecordTotals{PartialBytes: 3}
					base = 3
				case "padding":
					want = RecordTotals{PartialBytes: size - 1}
					base, paid = size-pad, pad-1
				case "unknown":
					unresolved = pad
				}
				if st := bp.driver.c.Stats(); st.RecordsSent != want.Records || st.BytesSent != want.Bytes+want.PartialBytes {
					t.Errorf("terminal write counted %d records and %d bytes, want %+v", st.RecordsSent, st.BytesSent, want)
				}
				if st := bp.driver.c.Observation().PipeStats(); len(st) != 0 && (st[0].RecordsSent != want.Records || st[0].BytesSent != want.Bytes+want.PartialBytes) {
					t.Errorf("terminal pipe counted %d records and %d bytes, want %+v", st[0].RecordsSent, st[0].BytesSent, want)
				}
				r := bp.driver.c.Shaping().Readings().Accounts["ongoing"]
				if r.ReservedBytes != 0 || r.BaselineBytes != base || r.ConsumedBytes != paid || r.UnresolvedBytes != unresolved {
					t.Errorf("incorrect terminal payment %+v, want baseline %d, consumed %d, unresolved %d", r, base, paid, unresolved)
				}
				if all != want {
					t.Errorf("got %+v, want %+v", all, want)
				}
			})
		})
	}
}

// discardTest gives back what a test's bootstrap holds without deciding
// an outcome.
func (bp *bootstrap) discardTest() {
	if d := bp.driver; d != nil {
		bp.driver = nil
		d.discard()
	}
	bp.dispose()
}
