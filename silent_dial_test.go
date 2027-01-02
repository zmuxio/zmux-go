package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// silentNet is a network whose dials are not answered when they begin while
// it is dark: they stay silent, as a connection attempt whose packets are
// dropped does between two distant retransmissions.
type silentNet struct {
	dial   func(context.Context) (net.Conn, error)
	takes  time.Duration
	deaf   time.Duration // a silent dial ends this much later whatever its context says, with a pipe
	mu     sync.Mutex
	dark   bool
	dials  []time.Time
	open   int // the dials in progress whose context has not ended
	most   int
	inside int
	late   []net.Conn // what the deaf dials returned
}

func (n *silentNet) set(dark bool, takes time.Duration) {
	n.mu.Lock()
	n.dark, n.takes = dark, takes
	n.mu.Unlock()
}

func (n *silentNet) count() (dials, most, inside int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.dials), n.most, n.inside
}

func (n *silentNet) opener(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
	n.mu.Lock()
	dark, takes := n.dark, n.takes
	n.dials = append(n.dials, time.Now())
	n.open++
	n.inside++
	n.mu.Unlock()
	time.AfterFunc(time.Millisecond, func() { // the one it takes the place of has ended
		n.mu.Lock()
		n.most = max(n.most, n.open)
		n.mu.Unlock()
	})
	over := sync.OnceFunc(func() {
		n.mu.Lock()
		n.open--
		n.mu.Unlock()
	})
	stop := context.AfterFunc(ctx, over)
	defer func() {
		stop()
		over()
		n.mu.Lock()
		n.inside--
		n.mu.Unlock()
	}()
	if dark && n.deaf != 0 {
		time.Sleep(n.deaf)
		c, far := net.Pipe()
		n.mu.Lock()
		n.late = append(n.late, far)
		n.mu.Unlock()
		return []PipeIO{NetPipe(c)}, nil
	}
	if dark {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-time.After(takes):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	c, err := n.dial(ctx)
	return []PipeIO{NetPipe(c)}, err
}

// silentSession is a session whose only candidate "a", with key "one", dials n.
func silentSession(t *testing.T, n *silentNet, grace time.Duration) (*mpEnv, *SessionController) {
	t.Helper()
	ccfg, scfg := bubbleMPConfig(), bubbleMPConfig()
	ccfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = grace, grace
	e := newMemMPEnv(t, ccfg, scfg)
	n.dial = e.dial
	a := recoveryTestCandidate("a", "one", Both)
	a.Opener = n.opener
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: ccfg.Runtime.ClockDomain,
		Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: ccfg.Runtime.ClockDomain}), Candidates: []Candidate{a}})
	if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
		t.Fatal(err)
	}
	return e, ctl
}

func dropPipes(e *mpEnv) {
	for _, p := range e.server.Pipes() {
		_ = p.Abort()
	}
	synctest.Wait()
}

// waitPipe is how long the session takes to get a pipe, at most limit.
func waitPipe(t *testing.T, c *Conn, limit time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for c.Info().Suspended || c.Context().Err() != nil {
		if time.Since(start) > limit || c.Context().Err() != nil {
			t.Fatalf("no pipe after %v: %v", time.Since(start), context.Cause(c.Context()))
		}
		time.Sleep(5 * time.Millisecond)
	}
	return time.Since(start)
}

// A host that names a new network has the candidate dialed there at once:
// the silent dial on the old one is stopped, does not hold the candidate even
// if its opener ignores that, and a pipe it still returns is closed.
func TestNewNetworkRedialsAtOnce(t *testing.T) {
	const takes = 50 * time.Millisecond
	tell := map[string]func(*SessionController){
		"rekey": func(ctl *SessionController) {
			if err := ctl.RekeyCandidates(map[CandidateID]string{"a": "two"}); err != nil {
				panic(err)
			}
		},
		"changed": func(ctl *SessionController) { ctl.cache.NetworkChanged() },
	}
	check := func(t *testing.T, n *silentNet, took time.Duration) {
		t.Helper()
		if took > takes+10*time.Millisecond {
			t.Errorf("a pipe after %v", took)
		}
		time.Sleep(time.Minute)
		if _, _, inside := n.count(); inside != 0 {
			t.Errorf("%d openers still run", inside)
		}
		for _, far := range n.late {
			_ = far.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := far.Read(make([]byte, 1)); !isClosedPipe(err) {
				t.Errorf("a late pipe is open: %v", err)
			}
		}
	}
	for name, tell := range tell {
		for _, deaf := range []time.Duration{0, 30 * time.Second} {
			t.Run(fmt.Sprintf("session/%s/deaf=%v", name, deaf), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := &silentNet{dark: true, deaf: deaf}
					e, ctl := silentSession(t, n, time.Minute)
					dropPipes(e)
					time.Sleep(100 * time.Millisecond)
					n.set(false, takes)
					tell(ctl)
					check(t, n, waitPipe(t, e.client, 20*time.Second))
				})
			})
			t.Run(fmt.Sprintf("open/%s/deaf=%v", name, deaf), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig()})
					defer func() { _ = l.Close() }()
					ctx, cancel := context.WithCancel(t.Context())
					defer func() { cancel(); time.Sleep(2 * time.Second) }()
					n := &silentNet{dark: true, deaf: deaf, dial: func(context.Context) (net.Conn, error) {
						c, s := net.Pipe()
						go func() { _ = l.HandlePipe(ctx, NetPipe(s), PipeHint{}) }()
						return c, nil
					}}
					cfg := bubbleMPConfig()
					a := recoveryTestCandidate("a", "one", Both)
					a.CanStart, a.Opener = true, n.opener
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: cfg.Runtime.ClockDomain,
						Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain}), Candidates: []Candidate{a}})
					var told time.Time
					time.AfterFunc(100*time.Millisecond, func() {
						told = time.Now()
						n.set(false, takes)
						tell(ctl)
					})
					c, _, err := ctl.Open(ctx, cfg, SessionTarget{})
					if err != nil {
						t.Fatal(err)
					}
					took := time.Since(told)
					defer c.Abort(0, "")
					check(t, n, took)
				})
			})
		}
	}
}

// A session survives an outage that ends shortly before its grace does, when
// its dials are silent: one begins after the peer's return and early enough.
func TestSilentOutageShorterThanGrace(t *testing.T) {
	const takes = 90 * time.Millisecond
	for _, measured := range []bool{false, true} {
		left := 3 * time.Second // what the grace has left at the least
		if measured {
			left = 1500 * time.Millisecond
		}
		for i := range 12 {
			outage := 45*time.Second - left - time.Duration(i)*250*time.Millisecond
			t.Run(fmt.Sprintf("measured=%v/%v", measured, outage), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := &silentNet{takes: takes}
					e, _ := silentSession(t, n, 45*time.Second)
					if measured {
						dropPipes(e)
						waitPipe(t, e.client, time.Second)
						time.Sleep(time.Minute + time.Second)
					}
					n.set(true, takes)
					dropPipes(e)
					time.Sleep(outage)
					n.set(false, takes)
					waitPipe(t, e.client, 45*time.Second)
					if _, most, _ := n.count(); most > 2 {
						t.Errorf("%d dials at once", most)
					}
				})
			})
		}
	}
}

// The dials of a session that nears its end become denser, but do not bunch:
// they keep the least distance, except for the one that leaves the session
// just the time that a dial needs.
func TestDialsBeforeGraceEndKeepApart(t *testing.T) {
	for i := range 20 {
		synctest.Test(t, func(t *testing.T) {
			n := &silentNet{takes: 50 * time.Millisecond}
			e, _ := silentSession(t, n, 45*time.Second)
			dropPipes(e)
			waitPipe(t, e.client, time.Minute) // a measured dial
			n.set(true, 0)
			before, _, _ := n.count()
			dropPipes(e)
			<-e.client.Context().Done()
			var near int
			for j, at := range n.dials[before+1:] {
				if at.Sub(n.dials[before+j]) < 500*time.Millisecond {
					near++
				}
			}
			if count := len(n.dials) - before; near > 1 || count > 24 {
				t.Errorf("run %d: %d dials, %d of them too close", i, count, near)
			}
		})
	}
}

// Silent dials neither pile up nor become frequent in a long outage.
func TestSilentDialsStaySparse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &silentNet{takes: 50 * time.Millisecond}
		e, _ := silentSession(t, n, 2*time.Hour)
		dropPipes(e)
		waitPipe(t, e.client, time.Second)
		time.Sleep(2 * time.Minute)
		n.set(true, 50*time.Millisecond)
		dropPipes(e)
		time.Sleep(10 * time.Minute)
		early, _, _ := n.count()
		time.Sleep(50 * time.Minute)
		dials, most, inside := n.count()
		// A wait is 30 s to 60 s in a long outage.
		if perHour := (dials - early) * 60 / 50; most > 2 || inside > 2 || perHour > 120 {
			t.Errorf("%d dials, %d of them an hour late in the outage, up to %d at once", dials, perHour, most)
		}
		n.set(false, 50*time.Millisecond)
		if took := waitPipe(t, e.client, 2*time.Minute); took > 62*time.Second {
			t.Errorf("a pipe %v after the outage", took)
		}
	})
}

// When dials take far longer than they used to, the first one is not given
// up for a later one.
func TestSlowDialIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := &silentNet{takes: 50 * time.Millisecond}
		e, _ := silentSession(t, n, time.Minute)
		dropPipes(e)
		waitPipe(t, e.client, time.Second)
		time.Sleep(2 * time.Minute)
		n.set(false, 6*time.Second)
		dropPipes(e)
		if took := waitPipe(t, e.client, 20*time.Second); took > 6100*time.Millisecond {
			t.Errorf("a pipe after %v", took)
		}
	})
}

// Silent dials give their permits to starts that lack them: candidates that
// never answer hold up the one that does for their usual time only.
func TestSilentDialsYieldPermits(t *testing.T) {
	const limit = 2 * time.Second
	for _, tc := range []struct {
		openers, cleanup int
		within           time.Duration
	}{{0, 0, 2 * limit}, {1, 8, 7 * limit}, {4, 1, 7 * limit}} {
		t.Run(fmt.Sprintf("%d/%d", tc.openers, tc.cleanup), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ccfg, scfg := bubbleMPConfig(), bubbleMPConfig()
				ccfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = time.Minute, time.Minute
				e := newMemMPEnv(t, ccfg, scfg)
				good, bad := &silentNet{dial: e.dial, takes: 50 * time.Millisecond}, &silentNet{dark: true}
				var candidates []Candidate
				for i := range 12 {
					c := recoveryTestCandidate(CandidateID(strconv.Itoa(i)), strconv.Itoa(i), Both)
					c.Opener = bad.opener
					if i == 11 {
						c.Opener = good.opener
					}
					candidates = append(candidates, c)
				}
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: ccfg.Runtime.ClockDomain,
					Limits:     ControllerLimits{ConcurrentOpeners: tc.openers, CleanupAttachments: tc.cleanup, AttemptTimeout: limit},
					Cache:      testCarrierCache(t, CarrierCacheOptions{ClockDomain: ccfg.Runtime.ClockDomain}),
					Candidates: candidates})
				if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
					t.Fatal(err)
				}
				dropPipes(e)
				if took := waitPipe(t, e.client, time.Minute); took > tc.within {
					t.Errorf("a pipe after %v", took)
				}
			})
		})
	}
}

// Dials that take longer than they used to, as after an outage that many
// hosts return from, succeed although others wait for their permits.
func TestSlowedDialsKeepPermits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ccfg, scfg := bubbleMPConfig(), bubbleMPConfig()
		ccfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = time.Minute, time.Minute
		e := newMemMPEnv(t, ccfg, scfg)
		n := &silentNet{dial: e.dial, takes: 400 * time.Millisecond}
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: ccfg.Runtime.ClockDomain})
		var candidates []Candidate
		for i := range 4 {
			c := recoveryTestCandidate(CandidateID(strconv.Itoa(i)), strconv.Itoa(i), Both)
			c.Opener = n.opener
			candidates = append(candidates, c)
			key := candKey(c.CacheKey, c)
			if err := cache.update(key, CacheUsable, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
			cache.confirmRecovery(key, 50*time.Millisecond)
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: ccfg.Runtime.ClockDomain,
			Limits: ControllerLimits{ConcurrentOpeners: 1}, Cache: cache, Candidates: candidates})
		if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
			t.Fatal(err)
		}
		dropPipes(e)
		if took := waitPipe(t, e.client, time.Minute); took > time.Second {
			t.Errorf("a pipe after %v and %d dials", took, len(n.dials))
		}
	})
}

func isClosedPipe(err error) bool { return err != nil && err.Error() == "EOF" }

// The network changes again and again while a dial needs longer than the time
// between two changes. One dial always gets that time, and the others keep the
// least distance however often the change is reported.
func TestRepeatedNetworkChanges(t *testing.T) {
	const takes = 600 * time.Millisecond
	for _, open := range []bool{false, true} {
		for _, every := range []time.Duration{20 * time.Millisecond, 200 * time.Millisecond, 2 * time.Second} {
			t.Run(fmt.Sprintf("open=%v/%v", open, every), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := &silentNet{dark: true}
					connected, cache := n.connect(t, open)
					time.Sleep(3 * time.Second) // a dial of the old network is silent
					n.set(false, takes)
					before, _, _ := n.count()
					start := time.Now()
					for !connected() {
						if time.Since(start) > 3*time.Second {
							t.Fatalf("no session in %v", time.Since(start))
						}
						if time.Since(start)%every == 0 {
							cache.NetworkChanged()
						}
						time.Sleep(10 * time.Millisecond)
					}
					took := time.Since(start)
					dials, most, _ := n.count()
					// At once, then half a second apart at the least.
					if limit := 1 + int(took/(500*time.Millisecond)); took > takes+50*time.Millisecond || dials-before > limit || most > 2 {
						t.Errorf("%d dials, %d at once, in %v", dials-before, most, took)
					}
				})
			})
		}
	}
}

// A host leaves Wi-Fi for a mobile network and comes back while nothing
// answers on one of them. It connects through the one that works, and a long
// series of reports in an outage does not add dials without bound.
func TestNetworkTakesTurns(t *testing.T) {
	const takes = 600 * time.Millisecond
	for _, open := range []bool{false, true} {
		for _, wifi := range []bool{false, true} { // the network that works
			t.Run(fmt.Sprintf("open=%v/wifi=%v", open, wifi), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := &silentNet{dark: true}
					connected, cache := n.connect(t, open)
					time.Sleep(3 * time.Second)
					for i := range 3 { // Wi-Fi, mobile, Wi-Fi
						n.set((i%2 == 0) != wifi, takes)
						cache.NetworkChanged()
						time.Sleep(300 * time.Millisecond)
					}
					if !wifi {
						n.set(false, takes)
						cache.NetworkChanged()
					}
					for range 200 {
						if connected() {
							return
						}
						time.Sleep(10 * time.Millisecond)
					}
					t.Error("no session 2s after the last change")
				})
			})
		}
	}
	synctest.Test(t, func(t *testing.T) {
		n := &silentNet{dark: true}
		_, cache := n.connect(t, false)
		for range 600 {
			time.Sleep(100 * time.Millisecond)
			cache.NetworkChanged()
		}
		if dials, most, _ := n.count(); dials > 122 || most > 2 {
			t.Errorf("%d dials in a minute, %d at once", dials, most)
		}
	})
}

// connect has a session without pipes, or an Open, dial n, and reports
// whether it has one.
func (n *silentNet) connect(t *testing.T, open bool) (connected func() bool, cache *CarrierCache) {
	t.Helper()
	if !open {
		e, ctl := silentSession(t, n, 2*time.Minute)
		dropPipes(e)
		return func() bool { return !e.client.Info().Suspended }, ctl.cache
	}
	ccfg := bubbleMPConfig()
	l := mustNewListener(&ListenerConfig{Config: bubbleMPConfig()})
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		_ = l.Close()
		time.Sleep(2 * time.Second)
	})
	n.dial = func(context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go func() { _ = l.HandlePipe(ctx, NetPipe(s), PipeHint{}) }()
		return c, nil
	}
	a := recoveryTestCandidate("a", "one", Both)
	a.CanStart, a.Opener = true, n.opener
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: ccfg.Runtime.ClockDomain,
		Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: ccfg.Runtime.ClockDomain}), Candidates: []Candidate{a}})
	var done atomic.Bool
	go func() {
		c, _, err := ctl.Open(ctx, ccfg, SessionTarget{})
		if err != nil {
			t.Error(err)
			return
		}
		done.Store(true)
		c.Abort(0, "")
	}()
	return done.Load, ctl.cache
}

// A start that lacks a permit stops one overdue attempt and waits for its
// permits before it stops another. Growth stops none.
func TestOneAttemptYieldsAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := bubbleMPConfig()
		var candidates []Candidate
		for i := range 3 {
			candidates = append(candidates, recoveryTestCandidate(CandidateID(strconv.Itoa(i)), strconv.Itoa(i), Both))
		}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: cfg.Runtime.ClockDomain,
			Limits:     ControllerLimits{ConcurrentOpeners: 2, AttemptTimeout: 10 * time.Second},
			Cache:      testCarrierCache(t, CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain}),
			Candidates: candidates})
		var stops atomic.Int32
		var works []*controllerWork
		for i := range 2 {
			w, _, err := ctl.acquire(candidates[i], AttemptBootstrap, new(controllerDemand), 1, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			deadline := w.reservedAt.Add(10 * time.Second)
			if _, err := w.key.start(deadline, func() { stops.Add(1); w.releaseKey() }); err != nil {
				t.Fatal(err)
			}
			w.overdue(deadline)
			works = append(works, w)
		}
		var demand controllerDemand
		want := func(intent AttemptCause, n int32) {
			t.Helper()
			for range 3 {
				if _, _, err := ctl.acquire(candidates[2], intent, &demand, 1, time.Time{}); !errors.Is(err, ErrControllerExecution) {
					t.Fatalf("start: %v", err)
				}
				synctest.Wait()
			}
			if got := stops.Load(); got != n {
				t.Fatalf("%d attempts stopped, want %d", got, n)
			}
		}
		time.Sleep(4 * time.Second)
		want(AttemptBootstrap, 0) // they have half of their time
		time.Sleep(time.Second)
		want(AttemptGrowth, 0)
		want(AttemptBootstrap, 1)
		time.Sleep(5 * time.Second) // the opener ignores its end
		want(AttemptBootstrap, 2)
		for _, w := range works {
			w.releaseWork()
			w.releaseCleanup()
		}
		w, _, err := ctl.acquire(candidates[2], AttemptBootstrap, &demand, 1, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		w.releaseKey()
		w.releaseWork()
		w.releaseCleanup()
	})
}
