package zmux

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
)

// Hundreds of carriers from as many sources send nothing. They must not
// exhaust the budget, and a resume and a new session still go through.
func TestSilentCarriersLeaveRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Multipath.ResumeTimeout = time.Hour
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		b := new(MemoryBudget)
		e := newMemMPEnvOn(t, cfg, &ListenerConfig{Config: cfg, MemoryBudget: b, Limits: ListenerLimits{FirstRecordTimeout: time.Minute}})
		p, _ := e.client.Pipe(0)
		_ = p.Abort()
		synctest.Wait()
		base := b.Used()

		ctx, cancel := context.WithCancel(t.Context())
		offered := 0
		const silent = core.DefaultMaxPending - 2
		for i := range silent {
			r, w := io.Pipe()
			t.Cleanup(func() { _ = w.Close() })
			var out bootstrapCapture
			src := netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 1)
			go func() { _ = e.lst.HandlePipe(ctx, PipeIO{R: r, W: &out}, PipeHint{Source: src}) }()
			synctest.Wait()
			if out.Len() != 0 {
				offered++
			}
		}
		free := b.Limit() - b.Used()
		t.Logf("%d silent carriers, %d offers, hold %d, free %d", silent, offered, b.Used()-base, free)
		if st := e.lst.Stats(); st.Refused != 0 || b.Pressure() || free < b.Limit()/4 {
			t.Errorf("pressure %v, free %d, stats %+v", b.Pressure(), free, st)
		}
		if e.server.Context().Err() != nil {
			t.Fatal("silent carriers closed a suspended session")
		}
		e.addPipe(t, PipeOptions{})
		echoOnce(t, t.Context(), e.client, e.server)
		nc, err := e.dial(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c, err := Start(t.Context(), NetPipe(nc), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err := e.lst.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if w := s.s.LocalParams().InitialMaxData; w != core.DefaultConfig().Local.InitialMaxData {
			t.Errorf("identified session got a window of %d", w)
		}
		c.Abort(0, "")
		s.Abort(0, "")
		_, _ = c.Wait(), s.Wait()
		cancel()
		synctest.Sleep(time.Minute)
	})
}

// With no room for an early offer the host's answer still reaches the peer
// and takes nothing from the budget.
func TestRefusalWithoutOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		b := NewMemoryBudget(classificationSpace)
		l := mustNewListener(&ListenerConfig{Config: cfg, MemoryBudget: b, SessionConfig: func(_ context.Context, r *SessionRequest) (*Config, error) {
			if r.Offered != nil {
				t.Error("unfunded offer was made")
			}
			return nil, &RefusalError{Code: 42, Reason: "full"}
		}})
		defer func() { _ = l.Close() }()
		var w bootstrapCapture
		err := l.HandlePipe(t.Context(), w.pipe(peerParameters(t)), PipeHint{})
		synctest.Wait()
		if _, ok := errors.AsType[*RefusalError](err); !ok || b.Used() != 0 || l.Stats().Rejected != 1 {
			t.Errorf("setup %v, used %d, stats %+v", err, b.Used(), l.Stats())
		}
		frame := closeFrame(&closeReason{app: true, code: 42, reason: "full"})
		cls, n := core.Classify(w.Bytes(), MaxRecordSize)
		if cls != core.ClassSession || n <= 0 || !bytes.Equal(w.Bytes()[n:], append([]byte{byte(len(frame))}, frame...)) {
			t.Errorf("want parameters and the application close, got %x", w.Bytes())
		}
		checkPendingEmpty(t, l)
	})
}

// An offer that the host made and never sent gives its grant back when the
// host refuses the peer.
func TestRefusalReleasesUnsentOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		b := new(MemoryBudget)
		l := mustNewListener(&ListenerConfig{Config: cfg, MemoryBudget: b, WrapPipe: WrapPipeFunc(func(_ context.Context, p PipeIO, h PipeHint) (PipeIO, error) {
			if o, err := h.Setup.Offer(RecordSealed, FramingRecords, nil); err != nil || len(o.Record()) == 0 || b.Used() == 0 {
				t.Errorf("offer %v, used %d", err, b.Used())
			}
			h.Setup.Authenticate(p)
			return PipeIO{}, &RefusalError{Code: 42, Reason: "full"}
		})})
		defer func() { _ = l.Close() }()
		var w bootstrapCapture
		err := l.HandlePipe(t.Context(), w.pipe(peerParameters(t)), PipeHint{})
		synctest.Wait()
		if _, ok := errors.AsType[*RefusalError](err); !ok || b.Used() != 0 {
			t.Errorf("setup %v, used %d", err, b.Used())
		}
		checkPendingEmpty(t, l)
	})
}

// A shaped offer that still waits for its turn is completed, not dropped.
func TestRefusalBehindDelayedOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := delayedBootstrapListener()
		defer func() { _ = l.Close() }()
		l.cfg.SessionConfig = func(_ context.Context, r *SessionRequest) (*Config, error) {
			if r.Offered == nil {
				t.Error("missing offer")
			}
			return nil, &RefusalError{Code: 42, Reason: "full"}
		}
		var w bootstrapCapture
		err := l.HandlePipe(t.Context(), w.pipe(peerParameters(t)), PipeHint{})
		synctest.Wait()
		frame := closeFrame(&closeReason{app: true, code: 42, reason: "full"})
		cls, n := core.Classify(w.Bytes(), MaxRecordSize)
		if err == nil || cls != core.ClassSession || n <= 0 || !bytes.HasSuffix(w.Bytes()[n:], frame) || l.budget.Used() != 0 {
			t.Errorf("setup %v, held %d, wrote %x", err, l.budget.Used(), w.Bytes())
		}
		checkPendingEmpty(t, l)
	})
}

// Any other selection failure without parameters stays silent.
func TestSelectionFailureWithoutOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		l := mustNewListener(&ListenerConfig{Config: cfg, MemoryBudget: NewMemoryBudget(classificationSpace),
			SessionConfig: func(context.Context, *SessionRequest) (*Config, error) { return nil, errors.New("no") }})
		defer func() { _ = l.Close() }()
		var w bootstrapCapture
		err := l.HandlePipe(t.Context(), w.pipe(peerParameters(t)), PipeHint{})
		synctest.Wait()
		if err == nil || w.Len() != 0 {
			t.Errorf("setup %v, wrote %x", err, w.Bytes())
		}
	})
}

// Both ends keep working far above a lowered limit, resume on the
// workspace they already hold, and give everything back.
func TestSessionsProgressOverLimit(t *testing.T) {
	for _, limit := range []int64{0, 1, 1 << 20} {
		synctest.Test(t, func(t *testing.T) {
			b := NewMemoryBudget(-1)
			cfg := mpConfig()
			cfg.Multipath.ResumeTimeout = time.Minute
			cfg.MemoryBudget = b
			inbound := cfg.Clone()
			inbound.MemoryBudget = nil
			t.Cleanup(func() {
				synctest.Wait()
				if b.Used() != 0 {
					t.Errorf("limit %d: %d bytes left", limit, b.Used())
				}
			})
			e := newMemMPEnvOn(t, cfg, &ListenerConfig{Config: inbound, MemoryBudget: b})
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			echoOnce(t, ctx, e.client, e.server)
			b.SetLimit(limit)
			start := b.Used()
			if start <= limit || !b.Pressure() {
				t.Fatalf("used %d, limit %d", start, limit)
			}
			// Several windows of data, in both directions at once.
			const size = 8 << 20
			for _, x := range [][2]*Conn{{e.client, e.server}, {e.server, e.client}} {
				payload := make([]byte, size)
				for i := 0; i < size; i += 8 {
					binary.BigEndian.PutUint64(payload[i:], uint64(i))
				}
				st, err := x[0].OpenUni(ctx)
				if err != nil {
					t.Fatal(err)
				}
				sent := make(chan error, 1)
				go func() {
					_, err := st.Write(payload)
					if err == nil {
						err = st.Close()
					}
					sent <- err
				}()
				in, err := x[1].AcceptUni(ctx)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(in)
				if err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("limit %d: read %d, %v", limit, len(got), err)
				}
				if err := <-sent; err != nil {
					t.Fatal(err)
				}
			}
			for range 200 { // more streams than one funded batch
				echoOnce(t, ctx, e.client, e.server)
			}
			e.addPipe(t, PipeOptions{})
			echoOnce(t, ctx, e.client, e.server)
			if n := b.Used(); n > start {
				t.Errorf("limit %d: use grew from %d to %d", limit, start, n)
			}
			// A new session is refused, not started.
			nc, sv := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- e.lst.HandlePipe(ctx, NetPipe(sv), PipeHint{}) }()
			if err := <-done; !errors.Is(err, ErrMemoryBudget) {
				t.Errorf("new carrier: %v", err)
			}
			_ = nc.Close()
		})
	}
}
