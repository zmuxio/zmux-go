package zmux

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
)

// skewClock reads ahead of its fake by skew: a checker that runs late
// sees a time past the deadline before the deadline timer has fired.
type skewClock struct {
	*timeshim.Fake
	skew atomic.Int64
}

func (c *skewClock) Now() time.Time { return c.Fake.Now().Add(time.Duration(c.skew.Load())) }

func skewConfigs(edit func(*Config)) (*skewClock, *Config, *Config) {
	clk := &skewClock{Fake: timeshim.NewFake(time.Now())}
	domain := NewClockDomain(clk)
	mk := func() *Config {
		c := mpConfig()
		c.ClockDomain = domain
		edit(c)
		return c
	}
	return clk, mk(), mk()
}

// lateJoinVerdict makes the first successful join of c be judged after
// its attempt deadline: the success was applied in time, the checker
// reads the clock late.
func lateJoinVerdict(t *testing.T, c *Conn, clk *skewClock) *atomic.Pointer[Attempt] {
	t.Helper()
	var seen atomic.Pointer[Attempt]
	hook := func(o *joinOutcome) {
		if o.c != c || o.attempt == nil || !seen.CompareAndSwap(nil, o.attempt) {
			return
		}
		clk.skew.Store(int64(o.attempt.deadlineAt().Sub(clk.Fake.Now())))
	}
	testHookJoinSucceeded.Store(&hook)
	t.Cleanup(func() { testHookJoinSucceeded.Store(nil) })
	return &seen
}

func TestAttemptConfirmedBeforeDeadlineSurvivesLateVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := skewConfigs(func(c *Config) { c.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk.Fake)
		seen := lateJoinVerdict(t, env.client, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		a, err := tx.StartMember(0, testMemberOpener(env))
		if err != nil {
			t.Fatal(err)
		}
		r, err := a.Wait(t.Context())
		if seen.Load() != a {
			t.Fatal("the confirmation did not reach the late verdict")
		}
		if err != nil || r.Reason != ReasonConfirmed || r.Err != nil {
			t.Fatalf("confirmed attempt judged at check time: %+v, %v", r, err)
		}
	})
}

func TestRecoveryConfirmedBeforeDeadlineSurvivesLateVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := skewConfigs(func(c *Config) {
			c.MaxIdleTimeout = -1
			c.ResumeTimeout = time.Minute
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk.Fake)
		dropBootstrapSend(t, env)
		synctest.Wait()
		seen := lateJoinVerdict(t, env.client, clk)
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.ClockDomain,
			Candidates: []Candidate{{ID: "c", CacheKey: "c", Kind: CarrierRaw, Attachments: []AttachmentSpec{{Directions: Both}}, Open: testMemberOpener(env)}}})
		if _, err := ctl.Manage(env.client, SessionTarget{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		a := seen.Load()
		if a == nil {
			t.Fatal("no recovery attempt reached the late verdict")
		}
		if r := a.Snapshot().Result; a.tx.cause != AttemptRecovery || r.Reason != ReasonConfirmed {
			t.Fatalf("recovery %v confirmed before its deadline judged at check time: %+v", a.tx.cause, r)
		}
	})
}

func TestBootstrapEstablishedBeforeDeadlineSurvivesLateCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Now())
		domain := NewClockDomain(clk)
		cfg := &Config{ClockDomain: domain}
		lst := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = lst.Close() }()
		ln := netx.NewChanListener(nil, 0)
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() { _ = lst.HandlePipe(t.Context(), NetPipe(c), PipeHint{}) }()
			}
		}()
		id := CandidateID(t.Name())
		var deadline atomic.Pointer[time.Time]
		hook := func(c CandidateID) {
			if at := deadline.Load(); c == id && at != nil {
				clk.AdvanceTo(*at) // the controller takes the session late
			}
		}
		testHookBootstrapStarted.Store(&hook)
		defer testHookBootstrapStarted.Store(nil)
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: domain,
			Limits: ControllerLimits{AttemptTimeout: time.Second},
			Candidates: []Candidate{{ID: id, CacheKey: string(id), Kind: CarrierRaw, CanStart: true,
				Open: func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					at, _ := ctx.Deadline()
					deadline.Store(&at)
					c, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					return []PipeIO{NetPipe(c)}, nil
				}}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); <-ctl.Done() }()
		c, _, err := ctl.Open(t.Context(), cfg, SessionTarget{})
		if err != nil {
			t.Fatalf("session established before its deadline judged at check time: %v", err)
		}
		server, err := lst.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Abort(0, "")
		server.Abort(0, "")
		advanceClock(clk, time.Minute)
		waitDone(t, c)
		waitDone(t, server)
	})
}

func TestBatchReadyBeforeDeadlineCommitsAtVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		r := startTestMember(t, tx, testMemberOpener(env))
		// Nobody commits before the deadline: its verdict does.
		advanceClock(clk, tx.deadline.Sub(clk.Now()))
		got, err := tx.Commit()
		if err != nil {
			t.Fatalf("a batch committable before its deadline was rolled back: %v", err)
		}
		var present bool
		env.client.peek(func() { _, present = env.client.s.MemberPipes(r.Member, nil) })
		if !present {
			t.Fatalf("committed member %d missing: %+v", r.Member, got)
		}
	})
}

func TestBatchNotReadyByDeadlineRollsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		a, err := tx.StartMember(0, func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, tx.deadline.Sub(clk.Now()))
		if _, err := tx.Commit(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("an unready batch at its deadline: %v", err)
		}
		if res := a.Snapshot().Result; res.Reason != ReasonDeadline {
			t.Fatalf("attempt of the expired batch: %+v", res)
		}
	})
}

func TestJoinConfirmationReceivedBeforeDeadlineBeatsTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) { c.MaxIdleTimeout = -1 })
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		synctest.Wait()
		c := env.client
		// The client's readers hold whatever they read from now on, so
		// the confirmation below is the only one applied.
		var holding atomic.Bool
		gate := make(chan struct{})
		hook := func(conn *Conn, _ uint64, _ int) {
			if conn == c && holding.Load() {
				<-gate
			}
		}
		testHookInputAnnounced.Store(&hook)
		defer testHookInputAnnounced.Store(nil)
		defer func() {
			if holding.CompareAndSwap(true, false) {
				close(gate)
			}
		}()
		holding.Store(true)
		tx := testChange(t, c, []MemberSpec{testMemberSpec("", Both)})
		a, err := tx.StartMember(0, testMemberOpener(env))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if v := a.Snapshot(); len(v.Attachments) != 1 || !v.Finished.IsZero() {
			t.Fatalf("expected a pending join: %+v", v)
		}
		// A reader has read the confirmation; the attempt and batch
		// deadlines fire before it takes the session lock.
		slot := c.announceInput()
		clk.AdvanceTo(a.deadlineAt())
		if !a.Snapshot().Finished.IsZero() {
			t.Fatalf("a deadline timer judged before announced input was applied: %+v", a.Snapshot().Result)
		}
		c.locked(func() {
			a.attachedLocked(0, nil) // the confirmation it read
			c.inputAppliedLocked(slot)
		})
		holding.Store(false)
		close(gate)
		r, err := a.Wait(t.Context())
		if err != nil || r.Reason != ReasonConfirmed {
			t.Fatalf("a confirmation read before the deadline lost to the timers: %+v, %v", r, err)
		}
	})
}

func TestOpenTakesSessionEstablishedBeforeCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := timeshim.NewFake(time.Now())
		domain := NewClockDomain(clk)
		cfg := &Config{ClockDomain: domain}
		lst := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = lst.Close() }()
		ln := netx.NewChanListener(nil, 0)
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() { _ = lst.HandlePipe(t.Context(), NetPipe(c), PipeHint{}) }()
			}
		}()
		id := CandidateID(t.Name())
		ctx, cancel := timeshim.WithTimeout(t.Context(), clk, time.Second)
		defer cancel()
		callerDeadline, _ := ctx.Deadline()
		// The session is established; the caller's deadline passes and
		// the open sees it before the handshake's result.
		hook := func(c CandidateID) {
			if c == id {
				clk.AdvanceTo(callerDeadline)
				synctest.Wait()
			}
		}
		testHookBootstrapStarted.Store(&hook)
		defer testHookBootstrapStarted.Store(nil)
		ctl, err := NewSessionController(ControllerOptions{Domain: t.Name(), ClockDomain: domain,
			Candidates: []Candidate{{ID: id, CacheKey: string(id), Kind: CarrierRaw, CanStart: true,
				Open: func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					c, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					return []PipeIO{NetPipe(c)}, nil
				}}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ctl.Close(); <-ctl.Done() }()
		c, _, err := ctl.Open(ctx, cfg, SessionTarget{})
		if err != nil {
			t.Fatalf("a session established before the caller's deadline was discarded: %v", err)
		}
		if err := c.Context().Err(); err != nil {
			t.Fatalf("returned session already ended: %v", err)
		}
		server, err := lst.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Abort(0, "")
		server.Abort(0, "")
		advanceClock(clk, time.Minute)
		waitDone(t, c)
		waitDone(t, server)
	})
}
