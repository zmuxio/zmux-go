package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// ioProbe records the engine's I/O on a carrier and flags any while the
// host's BeforeActive runs.
type ioProbe struct {
	net.Conn
	holding         *atomic.Bool
	during          atomic.Int32
	reads, writes   atomic.Int32
	writesAtRelease atomic.Int32
	closed          atomic.Bool
}

func (p *ioProbe) Close() error {
	p.closed.Store(true)
	return p.Conn.Close()
}

func (p *ioProbe) Read(b []byte) (int, error) {
	if p.holding.Load() {
		p.during.Add(1)
	}
	p.reads.Add(1)
	return p.Conn.Read(b)
}

func (p *ioProbe) Write(b []byte) (int, error) {
	if p.holding.Load() {
		p.during.Add(1)
	}
	p.writes.Add(1)
	return p.Conn.Write(b)
}

type activeRig struct {
	entered  chan ActivePoint
	release  chan error
	reports  chan JoinReport
	auths    chan JoinAuthorization
	ctxErr   chan error
	tokens   chan any
	holding  atomic.Bool
	waitCtx  bool
	bootHold bool
}

func newActiveRig() *activeRig {
	return &activeRig{entered: make(chan ActivePoint, 8), release: make(chan error, 8),
		reports: make(chan JoinReport, 16), auths: make(chan JoinAuthorization, 8), ctxErr: make(chan error, 8), tokens: make(chan any, 8)}
}

// configure installs the rig on an acceptor configuration. The bootstrap
// pipe is released at once unless bootHold is set.
func (r *activeRig) configure(cfg *Config) {
	cfg.Hooks.BeforeActive = func(ctx context.Context, p ActivePoint) error {
		if p.Bootstrap && !r.bootHold {
			return nil
		}
		r.holding.Store(true)
		defer r.holding.Store(false)
		r.entered <- p
		if r.waitCtx {
			<-ctx.Done()
		}
		err := <-r.release
		r.ctxErr <- ctx.Err()
		return err
	}
	cfg.Hooks.JoinReport = func(_ *Conn, rep JoinReport) { r.reports <- rep }
	cfg.Multipath.AuthorizeJoin = func(_ context.Context, a JoinAuthorization) (JoinVerdict, error) {
		r.auths <- a
		return JoinPermit, nil
	}
}

type admissionToken struct{ n int }

// env starts a client and an acceptor whose admission gives every carrier
// a fresh *admissionToken.
func (r *activeRig) env(t *testing.T, scfg *Config) *mpEnv {
	t.Helper()
	var n int
	e := newMemMPEnvOn(t, mpConfig(), &ListenerConfig{Config: scfg, InstanceID: []byte("instance"),
		Admission: &Admission{PeekTimeout: 5 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
			n++
			tok := &admissionToken{n}
			r.tokens <- tok
			return Decision{Verdict: VerdictAccept, Value: tok}
		}}})
	<-r.tokens // the bootstrap carrier's
	return e
}

// join attaches one pipe through the listener and returns its admission value.
func (r *activeRig) join(t *testing.T, e *mpEnv) (*ioProbe, *Pipe, any) {
	t.Helper()
	a, b := net.Pipe()
	probe := &ioProbe{Conn: b, holding: &r.holding}
	go func() { _ = e.lst.HandlePipe(t.Context(), NetPipe(probe), PipeHint{}) }()
	p, err := e.client.AddPipe(t.Context(), NetPipe(a), PipeOptions{ReturnOnReply: true})
	if err != nil {
		t.Fatal(err)
	}
	return probe, p, <-r.tokens
}

func noReport(t *testing.T, r *activeRig) {
	t.Helper()
	synctest.Wait()
	select {
	case rep := <-r.reports:
		t.Fatalf("unexpected report %+v", rep)
	default:
	}
}

// ZA-01, ZA-03, ZA-04, ZA-11, ZA-12.
func TestBeforeActiveHoldsJoinedPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		r.configure(scfg)
		e := r.env(t, scfg)
		probe, cp, tok := r.join(t, e)
		auth := <-r.auths
		if auth.Admitted != tok || auth.Ref == 0 {
			t.Fatalf("authorization %+v", auth)
		}
		point := <-r.entered
		if point.Admitted != tok || point.Ref != auth.Ref || point.Pipe != cp.ID() || point.Bootstrap || point.Session != e.server.ID() {
			t.Fatalf("active point %+v", point)
		}
		probe.writesAtRelease.Store(probe.writes.Load())
		// The joiner sends right away; the held pipe neither reads nor writes.
		s, err := e.client.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write([]byte("early")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		noReport(t, r)
		if n := probe.during.Load(); n != 0 {
			t.Fatalf("%d carrier operations during BeforeActive", n)
		}
		r.release <- nil
		rep := <-r.reports
		if rep.Err != nil || !rep.Inbound || rep.Ref != auth.Ref || rep.Admitted != tok || rep.Pipe != cp.ID() {
			t.Fatalf("report %+v", rep)
		}
		got, err := e.server.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(got, buf); err != nil || string(buf) != "early" {
			t.Fatalf("read %q %v", buf, err)
		}
		if _, err := e.client.Observation().Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if probe.reads.Load() == 0 || probe.writes.Load() <= probe.writesAtRelease.Load() {
			t.Fatalf("no I/O after release: %d reads, %d writes", probe.reads.Load(), probe.writes.Load())
		}
		if ac, ok := AdmittedAs[*admissionToken](serverPipe(t, e.server, cp.ID())); !ok || ac != tok {
			t.Fatalf("Pipe admitted %v", ac)
		}
		noReport(t, r)
		if got := <-r.ctxErr; got != nil {
			t.Fatalf("callback context %v", got)
		}
	})
}

// A pipe that replaces the lost ones ends the suspension of the end that
// accepted it once BeforeActive has released it, not before.
func TestBeforeActiveReleaseResumes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		ccfg, scfg := mpConfig(), mpConfig()
		ccfg.Multipath.ResumeTimeout, scfg.Multipath.ResumeTimeout = 10*time.Second, 10*time.Second
		r.configure(scfg)
		e := newMemMPEnv(t, ccfg, scfg)
		p0, _ := e.client.Pipe(0)
		if err := p0.Abort(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !e.client.Info().Suspended || !e.server.Info().Suspended {
			t.Fatal("the loss of the only pipe did not suspend both ends")
		}
		nc, err := e.dial(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.client.AddPipe(t.Context(), NetPipe(nc), PipeOptions{ReturnOnReply: true}); err != nil {
			t.Fatal(err)
		}
		<-r.entered
		synctest.Wait()
		if !e.server.Info().Suspended {
			t.Fatal("resumed on a pipe that BeforeActive still holds")
		}
		start := time.Now()
		r.release <- nil
		synctest.Wait()
		if c, s := e.client.Info().Suspended, e.server.Info().Suspended; c || s {
			t.Fatalf("suspended after the release: client %t, server %t", c, s)
		}
		for {
			ev, err := e.server.NextEvent(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if ev.Kind == EventSessionResumed {
				break
			}
		}
		if d := time.Since(start); d != 0 {
			t.Fatalf("resumed after %v", d)
		}
	})
}

func serverPipe(t *testing.T, c *Conn, id PipeID) *Pipe {
	t.Helper()
	for _, p := range c.Pipes() {
		if p.ID() == id {
			return p
		}
	}
	t.Fatalf("pipe %d missing", id)
	return nil
}

// ZA-07, ZA-11.
func TestBeforeActiveErrorRetiresPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		r.configure(scfg)
		e := r.env(t, scfg)
		probe, _, _ := r.join(t, e)
		<-r.auths
		<-r.entered
		before := probe.writes.Load()
		hostErr := errors.New("node stream closed")
		r.release <- hostErr
		rep := <-r.reports
		if !errors.Is(rep.Err, ErrJoinRefused) || !errors.Is(rep.Err, hostErr) {
			t.Fatalf("report %v", rep.Err)
		}
		synctest.Wait()
		if probe.writes.Load() != before {
			t.Fatal("a record was written on the refused pipe")
		}
		if _, err := e.client.Observation().Ping(t.Context()); err != nil {
			t.Fatalf("session lost: %v", err)
		}
		noReport(t, r)
	})
}

// ZA-08, ZA-09.
func TestBeforeActiveContextBounds(t *testing.T) {
	for _, why := range []string{"timeout", "listener"} {
		t.Run(why, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newActiveRig()
				scfg := mpConfig()
				scfg.Timeouts.JoinTimeout = time.Second
				scfg.Hooks.BeforeActiveTimeout = 5 * time.Second
				r.configure(scfg)
				r.waitCtx = why == "timeout"
				e := r.env(t, scfg)
				_, cp, _ := r.join(t, e)
				<-r.auths
				<-r.entered
				start := time.Now()
				if why == "listener" {
					_ = e.lst.Close()
					synctest.Wait()
				}
				r.release <- nil
				if err := <-r.ctxErr; why == "timeout" && !errors.Is(err, context.DeadlineExceeded) || why == "listener" && err != nil {
					t.Fatalf("context %v", err)
				}
				if why == "timeout" && time.Since(start) != 5*time.Second {
					t.Fatalf("bound %v", time.Since(start))
				}
				if rep := <-r.reports; rep.Err != nil || rep.Pipe != cp.ID() {
					t.Fatalf("report %+v", rep)
				}
				if _, err := e.client.Observation().Ping(t.Context()); err != nil {
					t.Fatal(err)
				}
				serverPipe(t, e.server, cp.ID())
			})
		})
	}
}

// ZA-10, ZA-11: Close and Wait do not wait for a held pipe.
func TestBeforeActiveCloseDuringHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		r.configure(scfg)
		e := r.env(t, scfg)
		probe, _, _ := r.join(t, e)
		<-r.auths
		<-r.entered
		before := probe.writes.Load()
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = e.server.Close()
			_ = e.server.Wait()
		})
		wg.Wait()
		if probe.writes.Load() != before {
			t.Fatal("CONNECTION_CLOSE written on the held pipe")
		}
		r.release <- nil
		if err := <-r.ctxErr; err == nil {
			t.Fatal("callback context survived the session")
		}
		if rep := <-r.reports; rep.Err == nil {
			t.Fatal("success after the session ended")
		}
		noReport(t, r)
	})
}

// Session end during Activating: the held Join pipe is never released or
// written on, and its carrier is closed only once the hook returned, even
// when the hook succeeds.
func TestBeforeActiveJoinCarrierClosedAfterHook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		r.configure(scfg)
		e := r.env(t, scfg)
		probe, _, _ := r.join(t, e)
		<-r.auths
		<-r.entered
		before := probe.writes.Load()
		_ = e.server.Close()
		_ = e.server.Wait()
		synctest.Wait()
		if probe.closed.Load() {
			t.Fatal("the held carrier was closed while the hook ran")
		}
		r.release <- nil
		if err := <-r.ctxErr; err == nil {
			t.Fatal("hook context was not canceled by the close")
		}
		synctest.Wait()
		if !probe.closed.Load() {
			t.Fatal("the held carrier was not closed after the hook returned")
		}
		if probe.writes.Load() != before {
			t.Fatal("a record was written on the held pipe")
		}
		if rep := <-r.reports; rep.Err == nil {
			t.Fatal("the pipe was released after the session ended")
		}
	})
}

// ZA-12, ZA-14.
func TestJoinReportReferences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ccfg := mpConfig()
		reports := make(chan JoinReport, 8)
		ccfg.Hooks.JoinReport = func(_ *Conn, r JoinReport) { reports <- r }
		e := newMemMPEnv(t, ccfg, mpConfig())
		seen := map[JoinRef]bool{}
		for range 2 {
			p := e.addPipe(t, PipeOptions{})
			rep := <-reports
			if rep.Err != nil || rep.Inbound || rep.Pipe != p.ID() || rep.Ref != p.JoinRef() || rep.Ref == 0 || seen[rep.Ref] || rep.Attempt != 0 {
				t.Fatalf("report %+v for pipe %d ref %d", rep, p.ID(), p.JoinRef())
			}
			seen[rep.Ref] = true
		}
		synctest.Wait()
		select {
		case rep := <-reports:
			t.Fatalf("extra report %+v", rep)
		default:
		}
	})
}

// ZA-05, ZA-07: the responder's bootstrap pipe.
func TestBeforeActiveBootstrap(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "release", true: "error"}[fail], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var holding atomic.Bool
				entered := make(chan ActivePoint, 1)
				release := make(chan error, 1)
				scfg := mpConfig()
				scfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				scfg.Hooks.BeforeActive = func(_ context.Context, p ActivePoint) error {
					holding.Store(true)
					defer holding.Store(false)
					entered <- p
					return <-release
				}
				tok := &admissionToken{-1}
				lst := mustNewListener(&ListenerConfig{Config: scfg, InstanceID: []byte("instance"),
					Admission: &Admission{PeekTimeout: 5 * time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
						return Decision{Verdict: VerdictAccept, Value: tok}
					}}})
				defer func() { _ = lst.Close() }()
				a, b := net.Pipe()
				probe := &ioProbe{Conn: b, holding: &holding}
				go func() { _ = lst.HandlePipe(t.Context(), NetPipe(probe), PipeHint{}) }()
				ccfg := mpConfig()
				ccfg.Runtime.ClockDomain = scfg.Runtime.ClockDomain
				var client *Conn
				var cerr error
				done := make(chan struct{})
				go func() { client, cerr = Start(t.Context(), NetPipe(a), RoleClient, ccfg); close(done) }()
				p := <-entered
				if !p.Bootstrap || p.Pipe != 0 || p.Ref != 0 || p.Admitted != tok {
					t.Fatalf("point %+v", p)
				}
				<-done
				if cerr != nil {
					t.Fatal(cerr)
				}
				defer func() { _ = client.Close(); waitDone(t, client) }()
				synctest.Wait()
				writes := probe.writes.Load()
				if writes == 0 || probe.during.Load() != 0 {
					t.Fatalf("%d writes before, %d operations during the hold", writes, probe.during.Load())
				}
				if fail {
					release <- errors.New("refused")
					if err := client.Wait(); err == nil {
						t.Fatal("client survived")
					}
					return
				}
				release <- nil
				server, err := lst.Accept(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = server.Close(); waitDone(t, server) }()
				if _, err := client.Observation().Ping(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// pipeRecordingPick records every pipe offered to the host scheduler and
// picks the last one.
type pipeRecordingPick struct {
	mu      sync.Mutex
	offered map[PipeID]bool
	asks    int
}

func (p *pipeRecordingPick) Pick(reqs []PickRequest, pipes []PickPipe, out []PickAnswer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asks++
	for _, q := range pipes {
		p.offered[q.PipeID] = true
	}
	for i := range reqs {
		out[i] = PickAnswer{Index: len(pipes) - 1}
	}
}

// A pipe held for BeforeActive is never offered to a host Pick policy.
func TestBeforeActiveHeldPipeNotPicked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		pick := &pipeRecordingPick{offered: map[PipeID]bool{}}
		scfg.Scheduling.Scheduler = SchedulerCustom(pick)
		r.configure(scfg)
		e := r.env(t, scfg)
		_, cp, _ := r.join(t, e)
		<-r.auths
		<-r.entered
		s, err := e.server.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		c, err := e.client.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(c, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		runtime.KeepAlive(s) // an unreferenced stream is cancelled when collected
		pick.mu.Lock()
		asks, held := pick.asks, pick.offered[cp.ID()]
		pick.mu.Unlock()
		if held {
			t.Fatal("the held pipe was offered to Pick")
		}
		if asks == 0 {
			t.Fatal("Pick was never asked during the hold")
		}
		r.release <- nil
		if err := <-r.ctxErr; err != nil {
			t.Fatal(err)
		}
		<-r.reports
	})
}

// ZA-12: each member of a two-attachment attempt and an automatic recovery
// redial report under their Attempt, Index and Cause.
func TestJoinReportAttemptCorrelation(t *testing.T) {
	collect := func(c *Config) chan JoinReport {
		ch := make(chan JoinReport, 16)
		c.Hooks.JoinReport = func(_ *Conn, r JoinReport) { ch <- r }
		return ch
	}
	t.Run("two members", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, client, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
			reports := collect(client)
			env := newMemMPEnv(t, client, server)
			cleanupFakeMPEnv(t, env, clk)
			tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Send, Receive)})
			a, err := tx.StartMember(0, testMemberOpener(env))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
			snap := a.Snapshot()
			if _, err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			seen := map[int]bool{}
			for range 2 {
				rep := <-reports
				if rep.Err != nil || rep.Inbound || rep.Attempt != snap.ID || rep.Cause != AttemptManual || rep.Ref == 0 ||
					rep.Index < 0 || rep.Index > 1 || seen[rep.Index] || rep.Pipe != snap.Attachments[rep.Index].Pipe {
					t.Fatalf("report %+v, attempt %+v", rep, snap)
				}
				seen[rep.Index] = true
			}
			select {
			case rep := <-reports:
				t.Fatalf("extra report %+v", rep)
			default:
			}
		})
	})
	t.Run("recovery redial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk, client, server := fakeConfigs(func(c *Config) {
				c.Timeouts.MaxIdleTimeout = -1
				c.Multipath.ResumeTimeout = time.Minute
			})
			reports := collect(client)
			env := newMemMPEnv(t, client, server)
			cleanupFakeMPEnv(t, env, clk)
			dropBootstrapSend(t, env)
			synctest.Wait()
			for len(reports) > 0 {
				<-reports // the manual member that set the scene
			}
			ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain,
				Candidates: []Candidate{{ID: "c", CacheKey: "c", Kind: CarrierByteStream, Layout: []AttachmentSpec{{Directions: Both}}, Opener: testMemberOpener(env)}}})
			if _, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{}); err != nil {
				t.Fatal(err)
			}
			rep := <-reports
			if rep.Err != nil || rep.Cause != AttemptRecovery || rep.Attempt == 0 || rep.Index != 0 || rep.Pipe == UnassignedPipeID {
				t.Fatalf("report %+v", rep)
			}
		})
	})
}
