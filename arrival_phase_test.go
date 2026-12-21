package zmux

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// Completing the outer handshake retires its timer. The original deadline
// still bounds a subsequent secure Establish on the same carrier.
func TestArrivalFirstStreamPhases(t *testing.T) {
	for _, mode := range []string{"ready", "waiting", "prepared", "peek"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: 10 * time.Second, FirstRecordTimeout: 2 * time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}}
				if mode == "peek" {
					cfg.Admission = &Admission{PeekTimeout: 2 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision { return Decision{Verdict: VerdictAccept} }}
				}
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				start := time.Now()
				a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
				if err != nil {
					t.Fatal(err)
				}
				defer a.Release()
				ready := make(chan struct{})
				const elapsed = 9500 * time.Millisecond
				ctx := t.Context()
				switch mode {
				case "ready", "waiting":
					a.HandshakePending(ready)
					if mode == "ready" {
						time.Sleep(elapsed)
						close(ready)
					}
				default:
					if err := a.PrepareCarrier(ctx, func(context.Context) error { time.Sleep(elapsed); return nil }); err != nil {
						t.Fatal(err)
					}
				}
				raw := newCountingCarrier()
				_, ok := a.AdmitFirst(ctx, func(bound context.Context) (PipeIO, error) {
					if mode == "waiting" {
						time.Sleep(elapsed)
						close(ready)
					}
					time.Sleep(800 * time.Millisecond)
					return raw.pipe(), bound.Err()
				})
				if !ok {
					t.Fatalf("stream refused 800ms after handshake, stats %+v", l.Stats())
				}
				if c := &a.first.clock; !c.carrierDeadline().Equal(start.Add(10*time.Second)) || !c.exchange.Equal(start.Add(elapsed)) {
					t.Fatalf("carrier deadline %v, outer completion %v", c.carrierDeadline(), c.exchange)
				}
			})
		})
	}
}

func TestArrivalFirstStreamTimeoutCategory(t *testing.T) {
	for _, phase := range []string{"handshake", "first", "waiting", "peek"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: 10 * time.Second, FirstRecordTimeout: 2 * time.Second}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}}
				if phase == "peek" {
					cfg.Admission = &Admission{PeekTimeout: 2 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
						t.Fatal("decision without stream")
						return Decision{}
					}}
				}
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				start := time.Now()
				a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
				if err != nil {
					t.Fatal(err)
				}
				defer a.Release()
				ctx := t.Context()
				d := 10 * time.Second
				ready := make(chan struct{})
				switch phase {
				case "handshake":
					a.HandshakePending(make(chan struct{}))
				case "first":
					a.HandshakePending(closedChan)
					d = cfg.Limits.FirstRecordTimeout
				case "waiting":
					a.HandshakePending(ready)
					d = 11 * time.Second
				case "peek":
					if err := a.PrepareCarrier(ctx, func(context.Context) error { time.Sleep(9 * time.Second); return nil }); err != nil {
						t.Fatal(err)
					}
					d = 11 * time.Second
				}
				_, ok := a.AdmitFirst(ctx, func(bound context.Context) (PipeIO, error) {
					if phase == "waiting" {
						time.Sleep(9 * time.Second)
						close(ready)
					}
					<-bound.Done()
					return PipeIO{}, bound.Err()
				})
				s := l.Stats()
				if ok || time.Since(start) != d || s.SetupFailures != 0 || (s.TimedOut == 1) != (phase != "peek") || (s.Admission.PeekTimedOut == 1) != (phase == "peek") || s.Admission.HandshakeFailed != 0 {
					t.Errorf("elapsed %v, stats %+v", time.Since(start), s)
				}
				checkPendingEmpty(t, l)
			})
		})
	}
}

// AdmitFirst also performs HTTP upgrades. For these arrivals the adapter
// is still completing the outer handshake when it acquires the carrier.
func TestArrivalFirstStreamUpgrade(t *testing.T) {
	for _, withAdmission := range []bool{false, true} {
		for _, expire := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				handshake, first := 5*time.Second, time.Second
				if expire {
					handshake, first = first, handshake
				}
				cfg := &ListenerConfig{Limits: ListenerLimits{HandshakeTimeout: handshake, FirstRecordTimeout: first}, Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}}
				if withAdmission {
					cfg.Admission = &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision { return Decision{Verdict: VerdictAccept} }}
				}
				l := mustNewListener(cfg)
				defer func() { _ = l.Close() }()
				start := time.Now()
				a, ok := l.Adapter().AdmitUpgrade(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", http.NoBody), nil, nil)
				if !ok {
					t.Fatal("upgrade denied")
				}
				defer a.Release()
				raw := newCountingCarrier()
				_, ok = a.AdmitFirst(t.Context(), func(bound context.Context) (PipeIO, error) {
					if expire {
						<-bound.Done()
						return PipeIO{}, bound.Err()
					}
					time.Sleep(2 * time.Second)
					return raw.pipe(), bound.Err()
				})
				if expire {
					st := l.Stats()
					want := ListenerStats{TimedOut: 1, PeakPending: 1}
					if withAdmission {
						want = ListenerStats{Admission: AdmissionStats{HandshakeFailed: 1}, PeakPending: 1}
					}
					if ok || time.Since(start) != handshake || st != want {
						t.Fatalf("upgrade timeout after %v, stats %+v", time.Since(start), st)
					}
				} else if c := &a.first.clock; !ok || c.current() != clockFirst || !c.exchange.Equal(time.Now()) || !c.at(boundFirst).Equal(time.Now().Add(first)) {
					t.Fatalf("first-record clock started before upgrade completion, accepted %t", ok)
				}
			})
		}
	}
}
