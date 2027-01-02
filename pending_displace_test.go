package zmux

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// A carrier of the source that holds the most gives way at every stage of
// its setup once a source with a smaller share needs the slot: it is closed
// at once without a byte and counted as refused, and nothing of it remains.
func TestPendingDisplacedAtEveryStage(t *testing.T) {
	block := func(ctx context.Context) { <-ctx.Done() }
	half := func(c net.Conn) PipeIO { return PipeIO{R: c} }
	accept := func(context.Context, CarrierInfo, []byte) Decision { return Decision{Verdict: VerdictAccept} }
	for _, stage := range []struct {
		name string
		cfg  ListenerConfig
		pipe func(net.Conn) PipeIO
		pair [2]string
	}{
		{name: "first record"},
		{name: "transform", cfg: ListenerConfig{WrapPipe: WrapPipeFunc(func(ctx context.Context, _ PipeIO, _ PipeHint) (PipeIO, error) {
			block(ctx)
			return PipeIO{}, ctx.Err()
		})}},
		{name: "split half", pipe: half, pair: [2]string{"AAAAAAAAAAAAAAAAAAAAAA", "AQAAAAAAAAAAAAAAAAAAAA"}},
		{name: "admission", cfg: ListenerConfig{Admission: &Admission{Decide: func(ctx context.Context, _ CarrierInfo, _ []byte) Decision {
			block(ctx)
			return Decision{Verdict: VerdictAccept}
		}}}},
		{name: "outer handshake", pipe: func(c net.Conn) PipeIO { return NetPipe(tls.Server(c, &tls.Config{})) }},
		{name: "admission handshake", cfg: ListenerConfig{Admission: &Admission{Decide: accept}},
			pipe: func(c net.Conn) PipeIO { return NetPipe(tls.Server(c, &tls.Config{})) }},
		{name: "admission peek", cfg: ListenerConfig{Admission: &Admission{Decide: accept, Peek: 8, PeekTimeout: -1}}},
	} {
		t.Run(stage.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := stage.cfg
				cfg.Config = bubbleMPConfig()
				cfg.Limits.MaxPending = 2
				l := mustNewListener(&cfg)
				defer func() { _ = l.Close() }()
				offer := func(source, pair string) (net.Conn, <-chan error) {
					a, b := net.Pipe()
					p := NetPipe(b)
					if stage.pipe != nil {
						p = stage.pipe(b)
					}
					hint := PipeHint{Source: netip.MustParseAddrPort(source), Pair: pair, Uplink: pair != ""}
					done := make(chan error, 1)
					go func() { done <- l.HandlePipe(t.Context(), p, hint) }()
					synctest.Wait()
					return a, done
				}
				first, firstDone := offer("192.0.2.1:1", stage.pair[0])
				second, secondDone := offer("192.0.2.1:2", stage.pair[1])
				if len(firstDone)+len(secondDone) != 0 {
					t.Fatal("a carrier did not wait at the stage")
				}
				before := l.Stats()
				ar, err := l.Adapter().Arrive(netip.MustParseAddrPort("198.51.100.1:1"), netip.AddrPort{})
				if err != nil {
					t.Fatalf("a source without a slot was refused: %v", err)
				}
				if err := <-secondDone; !errors.Is(err, errRefused) {
					t.Fatalf("displaced carrier: %v", err)
				}
				if n, err := second.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
					t.Fatalf("displaced carrier: %d bytes, %v", n, err)
				}
				synctest.Wait()
				if len(firstDone) != 0 {
					t.Fatal("the older carrier was displaced")
				}
				if st := l.Stats(); st.Refused != before.Refused+1 || st.Admission != before.Admission || st.Rejected != before.Rejected || st.SetupFailures != before.SetupFailures || st.TimedOut != before.TimedOut {
					t.Fatalf("stats %+v", st)
				}
				ar.Release()
				_ = first.Close()
				_ = l.Close()
				if err := <-firstDone; err == nil {
					t.Error("the older carrier ended without an error")
				}
				synctest.Wait()
				l.pmu.Lock()
				left := l.pending.Total()
				l.pmu.Unlock()
				if left != 0 || l.budget.Used() != 0 {
					t.Fatalf("%d slots and %d bytes left", left, l.budget.Used())
				}
			})
		})
	}
}

// An arrival displaced between an adapter's stages gives its slot back and
// ends the operation in progress. It counts as refused and as nothing else,
// whether the adapter reports the operation's failure or not.
func TestPendingDisplacedArrival(t *testing.T) {
	for _, reported := range []bool{false, true} {
		t.Run(strconv.FormatBool(reported), func(t *testing.T) { testPendingDisplacedArrival(t, reported) })
	}
}

func testPendingDisplacedArrival(t *testing.T, reported bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig(), Limits: ListenerLimits{MaxPending: 2}, Admission: &Admission{
			Decide: func(context.Context, CarrierInfo, []byte) Decision { return Decision{Verdict: VerdictAccept} }}})
		defer func() { _ = l.Close() }()
		heavy, light := netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("198.51.100.1:1")
		arrive := func(s netip.AddrPort) *Arrival {
			t.Helper()
			a, err := l.Adapter().Arrive(s, s)
			if err != nil {
				t.Fatal(err)
			}
			return a
		}
		old, newest := arrive(heavy), arrive(heavy)
		prepared := make(chan error, 1)
		go func() {
			err := newest.PrepareCarrier(t.Context(), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
			if reported {
				newest.HandshakeFailed()
			}
			prepared <- err
		}()
		synctest.Wait()
		other := arrive(light)
		if err := <-prepared; err == nil {
			t.Fatal("the displaced arrival's operation went on")
		}
		synctest.Wait()
		newest.Release()
		if st := l.Stats(); st.Refused != 1 || st.Admission != (AdmissionStats{}) {
			t.Fatalf("stats %+v", st)
		}
		if _, err := l.Adapter().Arrive(light, light); !errors.Is(err, errRefused) {
			t.Fatalf("an equal share was displaced: %v", err)
		}
		old.Release()
		other.Release()
		if l.pending.Total() != 0 {
			t.Fatalf("%d slots left", l.pending.Total())
		}
	})
}

// Many sources that open a silent carrier each, again and again, hold every
// slot. Devices that take their time for a handshake still get through as
// long as a slot is held longer than that: MaxPending carriers arrive in
// half a second here.
func TestPendingFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			rate      = 2000 // silent carriers a second, each from a /64 of its own
			handshake = 200 * time.Millisecond
			devices   = 500
		)
		l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig()})
		defer func() { _ = l.Close() }()
		arrive := func(block, i int) (*Arrival, error) {
			from := netip.AddrPortFrom(netip.AddrFrom16([16]byte{0x20, 0x01, 0x0d, 0xb8, byte(block), byte(i >> 16), byte(i >> 8), byte(i)}), 1)
			return l.Adapter().Arrive(from, from)
		}
		ctx, stop := context.WithCancel(t.Context())
		var flood, work sync.WaitGroup
		flood.Go(func() {
			tick := time.NewTicker(time.Second / rate)
			defer tick.Stop()
			for i := 0; ctx.Err() == nil; i++ {
				if a, err := arrive(1, i); err == nil {
					context.AfterFunc(ctx, a.Release)
				}
				<-tick.C
			}
		})
		time.Sleep(2 * time.Second) // every slot is taken
		through := 0
		var mu sync.Mutex
		for i := range devices {
			work.Go(func() {
				a, err := arrive(2, i)
				if err != nil {
					return
				}
				defer a.Release()
				if a.PrepareCarrier(ctx, func(ctx context.Context) error {
					select {
					case <-time.After(handshake):
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}) == nil {
					mu.Lock()
					through++
					mu.Unlock()
				}
			})
			time.Sleep(20 * time.Millisecond)
		}
		work.Wait()
		stop()
		flood.Wait()
		if through != devices {
			t.Errorf("%d of %d devices got through", through, devices)
		}
	})
}

// A callback that ignores the end of its context runs on after its carrier
// gave way. The calls in progress stay bounded.
func TestPendingDisplacedCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 4
		running, most := 0, 0
		var mu sync.Mutex
		end := make(chan struct{})
		l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig(), Limits: ListenerLimits{MaxPending: limit},
			Admission: &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision {
				mu.Lock()
				running++
				most = max(most, running)
				mu.Unlock()
				<-end
				mu.Lock()
				running--
				mu.Unlock()
				return Decision{Verdict: VerdictClose}
			}}})
		defer func() { _ = l.Close() }()
		offer := func(i byte) {
			a, b := net.Pipe()
			go func() {
				_ = l.HandlePipe(t.Context(), NetPipe(b), PipeHint{Source: netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, i}), 1)})
				_ = a.Close()
			}()
			synctest.Wait()
		}
		for i := range byte(5 * limit) {
			offer(i)
		}
		if most != 2*limit || l.Stats().Refused != 4*limit {
			t.Errorf("%d calls at once, stats %+v", most, l.Stats())
		}
		close(end)
		synctest.Wait()
		_ = l.Close()
		synctest.Wait()
		l.pmu.Lock()
		defer l.pmu.Unlock()
		if running != 0 || l.pending.Total() != 0 {
			t.Errorf("%d calls and %d slots left", running, l.pending.Total())
		}
	})
}

// Joins beyond the host's authorization calls in progress wait their turn
// within the join timeout; by default every attachment the policy allows
// can be joining at once.
func TestPeerJoinsWaitForAuthorization(t *testing.T) {
	for _, limit := range []int{0, 1} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const joins = 7
				ccfg, scfg := mpConfig(), mpConfig()
				ccfg.Multipath.SteadyAttachments, scfg.Multipath.SteadyAttachments = joins+1, joins+1
				scfg.Multipath.PendingPeerJoins = limit
				calls, most := 0, 0
				var mu sync.Mutex
				scfg.Multipath.AuthorizeJoin = func(context.Context, JoinAuthorization) (JoinVerdict, error) {
					mu.Lock()
					calls++
					most = max(most, calls)
					mu.Unlock()
					time.Sleep(100 * time.Millisecond)
					mu.Lock()
					calls--
					mu.Unlock()
					return JoinPermit, nil
				}
				e := newMemMPEnv(t, ccfg, scfg)
				start := time.Now()
				errs := make(chan error, joins)
				for range joins {
					go func() {
						p, err := e.pipeDialer()(t.Context())
						if err == nil {
							_, err = e.client.AddPipe(t.Context(), p, PipeOptions{})
						}
						errs <- err
					}()
				}
				for range joins {
					if err := <-errs; err != nil {
						t.Errorf("join: %v", err)
					}
				}
				if want := cmp.Or(limit, joins); most != want || limit == 0 && time.Since(start) >= 200*time.Millisecond {
					t.Errorf("%d authorizations at once, want %d; the joins took %v", most, want, time.Since(start))
				}
			})
		})
	}
}

// bubbleMPConfig is mpConfig on the bubble's clock.
func bubbleMPConfig() *Config {
	cfg := mpConfig()
	cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
	return cfg
}
